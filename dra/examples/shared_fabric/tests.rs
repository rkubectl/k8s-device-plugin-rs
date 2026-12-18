use std::fs;

use camino::Utf8Path;
use camino_tempfile::Utf8TempDir;
use http_body_util::BodyExt as _;

use k8s_device_plugin_dra::DeviceMetadataOptions;
use k8s_device_plugin_dra::DraPluginService;
use k8s_device_plugin_proto::dra;
use k8s_device_plugin_proto::dra::v1::DraPlugin as _;
use k8s_device_plugin_test::kube_mock;
use k8s_device_plugin_test::kube_mock::mock_kube_client;
use k8s_device_plugin_test::kube_mock::respond;

use super::*;

fn allocation(uid: &str) -> resourcev1::ResourceClaim {
    let mut claim = kube_mock::resource_claim(
        "shared",
        NAMESPACE,
        uid,
        Some(kube_mock::allocated_claim_status(
            DRIVER, POOL, SLOT, "fabric",
        )),
    );
    claim.metadata.resource_version = Some("23".into());
    claim.allocation_results_mut().unwrap()[0].binding_conditions = Some(vec![READY.into()]);
    claim.allocation_results_mut().unwrap()[0].binding_failure_conditions =
        Some(vec![FAILED.into()]);
    let spec = resourcev1::ResourceClaimSpec {
        devices: Some(resourcev1::DeviceClaim {
            requests: Some(vec![resourcev1::DeviceRequest {
                name: "fabric".into(),
                exactly: Some(resourcev1::ExactDeviceRequest {
                    device_class_name: "fabric".into(),
                    ..default()
                }),
                ..default()
            }]),
            ..default()
        }),
    };
    k8s_openapi::k8s_if_ge_1_37! {
        let spec = Some(spec);
    }
    claim.spec = spec;
    claim
}

async fn body(request: http::Request<kube::client::Body>) -> json::Value {
    json::from_slice(&request.into_body().collect().await.unwrap().to_bytes()).unwrap()
}

#[tokio::test]
async fn advertises_only_one_island_slot_without_node_binding() {
    let (client, mut handle) = mock_kube_client();
    let publisher = publisher(client, Island::active().unwrap()).unwrap();
    let script = async {
        let list = respond(
            &mut handle,
            200,
            &k8s_openapi::List::<resourcev1::ResourceSlice>::default(),
        )
        .await;
        assert_eq!(list.uri().path(), "/apis/resource.k8s.io/v1/resourceslices");
        let (request, send) = handle.next_request().await.unwrap();
        assert_eq!(request.method(), http::Method::POST);
        let slice = body(request).await;
        assert_eq!(
            slice["spec"]["nodeSelector"]["nodeSelectorTerms"][0]["matchExpressions"][0],
            json::json!({
                "key": "fabric.example.com/island",
                "operator": "In",
                "values": ["a"]
            })
        );
        assert_eq!(
            slice["spec"]["devices"],
            json::json!([{
                "name": "slot-0",
                "bindingConditions": ["fabric.example.com/Ready"],
                "bindingFailureConditions": ["fabric.example.com/Failed"]
            }])
        );
        send.send_response(http::Response::new(kube::client::Body::from(
            json::to_vec(&slice).unwrap(),
        )));
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();
}

async fn list(handle: &mut kube_mock::MockKubeHandle, items: Vec<resourcev1::ResourceClaim>) {
    let request = respond(handle, 200, &k8s_openapi::List { items, ..default() }).await;
    assert_eq!(request.method(), http::Method::GET);
    assert_eq!(
        request.uri().path(),
        "/apis/resource.k8s.io/v1/namespaces/fabric-example/resourceclaims"
    );
}

async fn provision(mut owner: resourcev1::ResourceClaim) -> resourcev1::ResourceClaim {
    let (client, mut handle) = mock_kube_client();
    let script = async {
        let old = kube_mock::resource_claim("released", NAMESPACE, "previous", None);
        list(&mut handle, vec![old, owner.clone()]).await;
        let get = respond(&mut handle, 200, &owner).await;
        assert!(get.uri().path().ends_with("/resourceclaims/shared"));
        let patch = respond(&mut handle, 200, &owner).await;
        assert_eq!(patch.method(), http::Method::PATCH);
        assert!(
            patch
                .uri()
                .path()
                .ends_with("/resourceclaims/shared/status")
        );
        let patch = body(patch).await;
        assert_eq!(patch["metadata"]["uid"], owner.uid().unwrap());
        assert_eq!(patch["metadata"]["resourceVersion"], "23");
        assert_eq!(patch["status"].as_object().unwrap().len(), 1);
        let devices = &patch["status"]["devices"];
        assert_eq!(devices[0]["data"]["fabricID"], owner.uid().unwrap());
        assert_eq!(devices[0]["conditions"][0]["status"], "True");
        owner.status.as_mut().unwrap().devices = Some(json::from_value(devices.clone()).unwrap());
    };
    let (_, result) = tokio::join!(script, reconcile(&client));
    result.unwrap();
    owner
}

#[tokio::test]
async fn replay_is_quiet_and_replacement_disarms_stale_report() {
    let old = provision(allocation("old")).await;
    let (client, mut handle) = mock_kube_client();
    let script = async {
        list(&mut handle, vec![old]).await;
        list(&mut handle, vec![allocation("old")]).await;
        respond(&mut handle, 200, &allocation("old")).await;
        let conflict = kube::core::Status::failure("replaced", "Conflict").with_code(409);
        let patch = respond(&mut handle, 409, &conflict).await;
        assert_eq!(patch.method(), http::Method::PATCH);
        let retry = respond(&mut handle, 200, &allocation("new")).await;
        assert_eq!(retry.method(), http::Method::GET);
    };
    let run = async {
        reconcile(&client).await.unwrap();
        assert!(
            reconcile(&client)
                .await
                .unwrap_err()
                .to_string()
                .contains("uid mismatch")
        );
    };
    tokio::join!(script, run);
    provision(allocation("new")).await;
}

fn worker(root: &Utf8Path) -> (DraPluginService, kube_mock::MockKubeHandle) {
    let (client, handle) = mock_kube_client();
    let options = DeviceMetadataOptions::v1beta1()
        .with_plugin_directories(root, root)
        .with_cdi_directory(root.join("cdi"));
    (
        node::service(client, DRIVER.parse().unwrap(), options).unwrap(),
        handle,
    )
}

fn reference(uid: &str) -> dra::v1::Claim {
    dra::v1::Claim {
        uid: uid.into(),
        namespace: NAMESPACE.into(),
        name: "shared".into(),
    }
}

async fn prepare(
    root: &Utf8Path,
    initial: &resourcev1::ResourceClaim,
    current: &resourcev1::ResourceClaim,
) -> dra::v1::NodePrepareResourceResponse {
    // Rebuild the entire node service each time to exercise restart recovery.
    let (service, mut handle) = worker(root);
    let uid = initial.uid().unwrap();
    let script = async {
        for claim in [initial, current] {
            let get = respond(&mut handle, 200, claim).await;
            assert_eq!(get.method(), http::Method::GET);
            assert!(get.uri().path().ends_with("/resourceclaims/shared"));
        }
    };
    let request = tonic::Request::new(dra::v1::NodePrepareResourcesRequest {
        claims: vec![reference(&uid)],
    });
    let (_, response) = tokio::join!(script, service.node_prepare_resources(request));
    response.unwrap().into_inner().claims.remove(&uid).unwrap()
}

async fn detach(root: &Utf8Path, uid: &str) {
    let (service, handle) = worker(root);
    drop(handle); // Unprepare must work even after the claim has disappeared.
    let request = tonic::Request::new(dra::v1::NodeUnprepareResourcesRequest {
        claims: vec![reference(uid)],
    });
    let response = service
        .node_unprepare_resources(request)
        .await
        .unwrap()
        .into_inner();
    assert!(response.claims[uid].error.is_empty());
}

fn assert_attached(root: &Utf8Path, uid: &str) {
    let path = root.join(format!("dra-device-metadata/{uid}/fabric/metadata.json"));
    let metadata: json::Value = json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(metadata["metadata"]["uid"], uid);
    let spec = root.join(format!("cdi/fabric.example.com_metadata_{uid}_fabric.json"));
    let cdi: json::Value = json::from_slice(&fs::read(spec).unwrap()).unwrap();
    let mount = &cdi["devices"][0]["containerEdits"]["mounts"][0];
    assert_eq!(mount["hostPath"], path.as_str());
    assert_eq!(mount["options"], json::json!(["ro", "bind"]));
}

#[tokio::test]
async fn independent_workers_restart_and_delayed_detach() {
    let a = Utf8TempDir::new().unwrap();
    let b = Utf8TempDir::new().unwrap();
    let old = provision(allocation("old")).await;
    let first = prepare(a.path(), &old, &old).await;
    assert!(first.error.is_empty(), "{}", first.error);
    assert!(
        first
            .devices
            .iter()
            .any(|device| device.cdi_device_ids == ["fabric.example.com/metadata=old_fabric"])
    );
    assert_eq!(prepare(a.path(), &old, &old).await, first);
    assert_eq!(prepare(b.path(), &old, &old).await, first);
    assert_attached(a.path(), "old");
    detach(a.path(), "old").await;
    assert!(!a.path().join("dra-device-metadata/old").exists());
    assert_attached(b.path(), "old");

    let new = provision(allocation("new")).await;
    assert!(prepare(a.path(), &new, &new).await.error.is_empty());
    detach(a.path(), "old").await;
    detach(b.path(), "old").await;
    assert_attached(a.path(), "new");
    detach(a.path(), "new").await;
    for root in [a.path(), b.path()] {
        assert_eq!(fs::read_dir(root.join("cdi")).unwrap().count(), 0);
        assert_eq!(
            fs::read_dir(root.join("dra-device-metadata"))
                .unwrap()
                .count(),
            0
        );
    }
}

#[tokio::test]
async fn rejects_missing_readiness_wrong_owner_and_changed_allocations() {
    let root = Utf8TempDir::new().unwrap();
    let initial = provision(allocation("old")).await;
    let mut wrong = initial.clone();
    wrong.allocation_results_mut().unwrap()[0].pool = "foreign".into();
    let mut released = initial.clone();
    released.status = None;
    let mut stale = initial.clone();
    stale.metadata.uid = Some("new".into());
    let mut admin = initial.clone();
    admin.allocation_results_mut().unwrap()[0].admin_access = Some(true);
    for current in [allocation("old"), wrong, released, stale, admin] {
        let response = prepare(root.path(), &initial, &current).await;
        assert!(!response.error.is_empty());
        assert!(response.devices.is_empty());
    }
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn refuses_conflicting_owners_and_withdrawal_before_drain() {
    let (client, mut handle) = mock_kube_client();
    let script = async {
        let mut other = allocation("second");
        other.metadata.name = Some("competitor".into());
        list(&mut handle, vec![allocation("first"), other]).await;
        list(&mut handle, vec![allocation("first")]).await;
    };
    let run = async {
        assert!(
            reconcile(&client)
                .await
                .unwrap_err()
                .to_string()
                .contains("conflicting")
        );
        assert!(
            withdraw(client)
                .await
                .unwrap_err()
                .to_string()
                .contains("remove all")
        );
    };
    tokio::join!(script, run);
}
