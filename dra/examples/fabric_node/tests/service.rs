use std::fs;

use camino::Utf8Path;
use camino::Utf8PathBuf;
use camino_tempfile::Utf8TempDir;

use k8s_device_plugin_dra::ClaimResolver;
use k8s_device_plugin_dra::DeviceMetadataOptions;
use k8s_device_plugin_dra::DraPluginService;
use k8s_device_plugin_proto::dra;
use k8s_device_plugin_proto::dra::v1::DraPlugin as _;

use super::*;

fn service(root: &Utf8Path, local: Local) -> (DraPluginService, kube_mock::MockKubeHandle) {
    let (client, api) = mock_kube_client();
    let driver = DRIVER.parse().unwrap();
    let resolver = ClaimResolver::new(client.clone(), driver);
    let options = DeviceMetadataOptions::v1beta1()
        .with_plugin_directories(root, root)
        .with_cdi_directory(root.join("cdi"));
    let service = DraPluginService::new(
        resolver,
        worker(client, pool(NodeOperations::Required), local),
    )
    .with_device_metadata(DRIVER.parse().unwrap(), options)
    .unwrap();
    (service, api)
}

fn reference(binding: &FabricAttachment) -> dra::v1::Claim {
    dra::v1::Claim {
        uid: binding.owner.uid.clone(),
        namespace: binding.owner.namespace.clone(),
        name: binding.owner.name.clone(),
    }
}

// Each invocation builds a fresh resolver, worker and metadata runtime.
async fn publish(
    root: &Utf8Path,
    local: Local,
    bindings: &[FabricAttachment],
) -> dra::v1::NodePrepareResourcesResponse {
    let (service, api) = service(root, local);
    let claims = bindings.iter().map(ready).collect::<Vec<_>>();
    let request = tonic::Request::new(dra::v1::NodePrepareResourcesRequest {
        claims: bindings.iter().map(reference).collect(),
    });
    serve(api, &claims, service.node_prepare_resources(request))
        .await
        .unwrap()
        .into_inner()
}

async fn cleanup(root: &Utf8Path, local: Local) -> String {
    let (service, api) = service(root, local);
    drop(api); // Neither a successful GET nor an API outage authorizes removal.
    let request = tonic::Request::new(dra::v1::NodeUnprepareResourcesRequest {
        claims: vec![reference(&bus())],
    });
    service
        .node_unprepare_resources(request)
        .await
        .unwrap()
        .into_inner()
        .claims
        .remove("bus-uid")
        .unwrap()
        .error
}

fn paths(root: &Utf8Path, uid: &str) -> [Utf8PathBuf; 2] {
    [
        root.join(format!("dra-device-metadata/{uid}/fabric/metadata.json")),
        root.join(format!("cdi/fabric.example.com_metadata_{uid}_fabric.json")),
    ]
}

fn artifacts(root: &Utf8Path, binding: &FabricAttachment) -> [Vec<u8>; 2] {
    let paths = paths(root, &binding.owner.uid);
    let bytes = paths.each_ref().map(|path| fs::read(path).unwrap());
    let [metadata, cdi] = bytes
        .each_ref()
        .map(|data| json::from_slice::<json::Value>(data).unwrap());
    assert_eq!(metadata["metadata"]["uid"], binding.owner.uid);
    let device = &metadata["requests"][0]["devices"][0];
    assert_eq!(device["driver"], DRIVER);
    assert_eq!(device["pool"], POOL);
    assert_eq!(device["name"], binding.device.as_str());
    let mount = &cdi["devices"][0]["containerEdits"]["mounts"][0];
    assert_eq!(mount["hostPath"], paths[0].as_str());
    assert_eq!(mount["options"], json::json!(["ro", "bind"]));
    bytes
}

#[tokio::test]
async fn recover_before_publication_and_preserve_files_on_device_history_loss() {
    let dir = Utf8TempDir::new().unwrap();
    let root = dir.path();
    let state = root.join("state");
    let sim = Simulation::create(&state, ["left"]).unwrap();
    sim.activate(None, bus()).unwrap();
    recovery::crash(root, 2, "attach");
    assert!(paths(root, "bus-uid").iter().all(|path| !path.exists()));
    let worker = Simulation::open(&state).unwrap().node("left");
    let reply = publish(root, worker, &[bus()]).await;
    assert!(reply.claims["bus-uid"].error.is_empty());
    let files = artifacts(root, &bus());
    assert_eq!(sim.node("left").effects(), 1);

    fs::remove_file(state.join("device")).unwrap();
    assert!(!cleanup(root, sim.node("left")).await.is_empty());
    assert_eq!(artifacts(root, &bus()), files);
}

#[tokio::test]
async fn failed_cdi_publication_replays_without_reprogramming_either_claim() {
    let dir = Utf8TempDir::new().unwrap();
    let root = dir.path();
    let sim = Simulation::new(["left"]);
    let local = sim.node("left");
    let bindings = [bus(), allocation("peer", "slot-1").unwrap()];
    for binding in &bindings {
        sim.activate(None, binding.clone()).unwrap();
    }
    let [metadata, blocked] = paths(root, "bus-uid");
    fs::create_dir(root.join("cdi")).unwrap();
    fs::write(&blocked, "foreign").unwrap();
    let first = publish(root, sim.node("left"), &bindings).await;
    assert_eq!(first.claims.len(), 2);
    let failed = &first.claims["bus-uid"];
    assert!(
        failed.error.contains("container metadata"),
        "{}",
        failed.error
    );
    assert!(failed.devices.is_empty());
    assert!(first.claims["peer-uid"].error.is_empty());
    assert_eq!(local.effects(), 2);
    let before = local.observe(&claim_ref(&bus().owner)).unwrap().unwrap();
    assert_eq!(before.phase, Phase::Attached);
    let partial = fs::read(metadata).unwrap();
    let sibling = artifacts(root, &bindings[1]);
    assert_eq!(fs::read_to_string(&blocked).unwrap(), "foreign");
    fs::remove_file(blocked).unwrap();

    let retry = publish(root, sim.node("left"), &bindings).await;
    assert_eq!(retry.claims["peer-uid"], first.claims["peer-uid"]);
    let prepared = &retry.claims["bus-uid"];
    assert!(prepared.error.is_empty(), "{}", prepared.error);
    assert_eq!(
        prepared
            .devices
            .iter()
            .flat_map(|device| &device.cdi_device_ids)
            .collect::<Vec<_>>(),
        ["fabric.example.com/metadata=bus-uid_fabric"]
    );
    assert_eq!(retry, publish(root, sim.node("left"), &bindings).await);
    assert_eq!(artifacts(root, &bindings[0])[0], partial);
    assert_eq!(artifacts(root, &bindings[1]), sibling);
    assert_eq!(
        local.observe(&claim_ref(&bus().owner)).unwrap().unwrap(),
        before
    );
    assert_eq!(local.effects(), 2);
}

#[tokio::test]
async fn offline_worker_loses_access_before_replacement_and_cleans_up_later() {
    let dir = Utf8TempDir::new().unwrap();
    let root = dir.path();
    let sim = Simulation::new(["left", "right"]);
    let old = bus();
    let mut replacement = allocation("replacement", "slot-0").unwrap();
    replacement.epoch = "store:2".into();
    sim.activate(None, old.clone()).unwrap();
    let first = publish(root, sim.node("left"), slice::from_ref(&old)).await;
    assert!(first.claims["bus-uid"].error.is_empty());
    let files = artifacts(root, &old);
    let claim = claim_ref(&old.owner);
    let endpoint = sim.node("left").observe(&claim).unwrap().unwrap();
    assert!(sim.connected(&endpoint).unwrap());

    // The left service has exited. Revocation needs no callback from it.
    assert!(revoke_once(&sim, &old).unwrap().is_none());
    let pending = sim.read(&old).unwrap();
    assert!(prepare(sim.node("right"), &old).await.is_err());
    assert!(sim.connected(&endpoint).unwrap());
    assert!(sim.activate(Some(&pending), replacement.clone()).is_err());
    sim.disable(&pending).unwrap();
    assert!(!sim.connected(&endpoint).unwrap());
    let confirmation = revoke_once(&sim, &old).unwrap().unwrap();
    sim.activate(Some(&confirmation), replacement.clone())
        .unwrap();
    prepare(sim.node("right"), &replacement).await.unwrap();
    let next_claim = claim_ref(&replacement.owner);
    let right = sim.node("right").observe(&next_claim).unwrap().unwrap();
    assert!(sim.connected(&right).unwrap());
    assert!(!sim.connected(&endpoint).unwrap());
    assert_eq!(artifacts(root, &old), files);

    // The returning worker can prepare another UID before late local cleanup.
    let left = sim.node("left");
    assert_eq!(left.observe(&claim).unwrap().unwrap(), endpoint);
    let second = publish(root, sim.node("left"), slice::from_ref(&replacement)).await;
    assert!(second.claims["replacement-uid"].error.is_empty());
    let current = left.observe(&next_claim).unwrap().unwrap();
    let new_files = artifacts(root, &replacement);
    assert!(sim.connected(&current).unwrap());
    assert!(!sim.connected(&endpoint).unwrap());
    assert!(cleanup(root, sim.node("left")).await.is_empty());
    assert!(paths(root, &claim.uid).iter().all(|path| !path.exists()));
    assert_eq!(artifacts(root, &replacement), new_files);
    assert!(sim.connected(&current).unwrap());
    assert!(sim.connected(&right).unwrap());
}

#[tokio::test]
async fn replacement_files_and_peer_survive_ambiguous_cleanup_and_late_completion() {
    let dir = Utf8TempDir::new().unwrap();
    let root = dir.path();
    let sim = Simulation::new(["left", "right"]);
    let left = sim.node("left");
    let right = sim.node("right");
    let claim = claim_ref(&bus().owner);
    sim.activate(None, bus()).unwrap();
    let first = publish(root, sim.node("left"), &[bus()]).await;
    assert!(first.claims["bus-uid"].error.is_empty());
    let old = left.observe(&claim).unwrap().unwrap();
    assert!(sim.connected(&old).unwrap());

    let mut new = bus();
    new.epoch = "store:2".into();
    transfer(&sim, &bus(), &new).unwrap();
    assert!(!sim.connected(&old).unwrap());
    assert!(prepare(sim.node("left"), &new).await.is_err());
    let late = pause_at(pin!(left.detach(&claim)), &left, &claim, Phase::Detaching).await;
    assert!(cleanup(root, sim.node("left")).await.is_empty());
    prepare(sim.node("right"), &new).await.unwrap();
    let peer = right.observe(&claim).unwrap().unwrap();
    let second = publish(root, sim.node("left"), slice::from_ref(&new)).await;
    assert!(second.claims["bus-uid"].error.is_empty());
    let current = left.observe(&claim).unwrap().unwrap();
    let files = artifacts(root, &new);
    assert!(sim.drain(&old).is_err());
    assert!(left.commit(&late).is_err());
    assert!(
        cleanup(root, sim.node("left"))
            .await
            .contains("confirm drain")
    );
    assert_eq!(left.observe(&claim).unwrap().unwrap(), current);
    assert!(sim.connected(&current).unwrap());
    assert!(sim.connected(&peer).unwrap());
    assert!(!sim.connected(&old).unwrap());
    assert_eq!(artifacts(root, &new), files);
    assert_eq!(right.observe(&claim).unwrap().unwrap(), peer);

    sim.drain(&current).unwrap();
    assert!(!sim.connected(&current).unwrap());
    for _ in 0..2 {
        assert!(cleanup(root, sim.node("left")).await.is_empty());
        assert_eq!(left.observe(&claim).unwrap().unwrap().phase, Phase::Empty);
        assert!(paths(root, &claim.uid).iter().all(|path| !path.exists()));
        assert_eq!(right.observe(&claim).unwrap().unwrap(), peer);
        assert!(sim.connected(&peer).unwrap());
        assert_eq!(left.active(&new.device).unwrap(), new);
    }
}
