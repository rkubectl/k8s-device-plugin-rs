use std::fs;

use camino::Utf8Path;
use camino_tempfile::Utf8TempDir;
use http_body_util::BodyExt as _;
use k8s_openapi::api::resource::v1 as resourcev1;
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;
use kube::ResourceExt as _;
use kube::client;

use k8s_device_plugin_dra::DeviceMetadataOptions;
use k8s_device_plugin_dra::DraPluginService;
use k8s_device_plugin_dra_controller::ResourceClaimExt as _;
use k8s_device_plugin_dra_controller::TimeExt as _;
use k8s_device_plugin_proto::dra;
use k8s_device_plugin_proto::dra::v1::DraPlugin as _;
use k8s_device_plugin_test::kube_mock;
use k8s_device_plugin_test::kube_mock::mock_kube_client;
use k8s_device_plugin_test::kube_mock::respond;

use super::*;

#[cfg(unix)]
mod apiserver;
mod disposable;
mod live;
mod pool;

const READY: &str = "fabric.example.com/Ready";
const FAILED: &str = "fabric.example.com/Failed";

fn required() -> FabricSlot {
    fabric(NodeOperations::Required).unwrap()
}

async fn reconcile(client: &kube::Client, slot: &FabricSlot) -> io::Result<()> {
    slot.reconcile(client, Backend::read(client, SINGLE, slot).await?)
        .await
}

fn allocation(uid: &str) -> resourcev1::ResourceClaim {
    let mut claim = kube_mock::resource_claim(
        "shared",
        NAMESPACE,
        uid,
        Some(kube_mock::allocated_claim_status(
            DRIVER, POOL, SLOT, "fabric",
        )),
    );
    claim.metadata_mut().resource_version = Some("23".into());
    claim.allocation_results_mut().unwrap()[0].binding_conditions = Some(vec![READY.into()]);
    claim.allocation_results_mut().unwrap()[0].binding_failure_conditions =
        Some(vec![FAILED.into()]);
    set_fabric_request(&mut claim);
    claim
}

fn set_fabric_request(claim: &mut resourcev1::ResourceClaim) {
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
}

async fn body(request: http::Request<client::Body>) -> json::Value {
    json::from_slice(&request.into_body().collect().await.unwrap().to_bytes()).unwrap()
}

#[tokio::test]
async fn advertises_only_one_island_slot_without_node_binding() {
    let (client, mut handle) = mock_kube_client();
    let publisher = required().publisher(client, WRITER, island()).unwrap();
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
        send.send_response(http::Response::new(client::Body::from(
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

const BACKEND: &str = "/api/v1/namespaces/fabric-system/configmaps/fabric-slot";

fn slot_record(
    binding: Binding,
    uid: String,
    counter: u64,
    state: &json::Value,
) -> corev1::ConfigMap {
    let record = json::json!({
        "version": 1,
        "driver": DRIVER,
        "pool": POOL,
        "device": binding.device,
        "counter": counter,
        "state": state
    });
    corev1::ConfigMap {
        metadata: metav1::ObjectMeta {
            namespace: Some("fabric-system".into()),
            name: Some(binding.name.into()),
            uid: Some(uid),
            resource_version: Some("store-rv".into()),
            ..default()
        },
        data: Some(BTreeMap::from([("slot.json".into(), record.to_string())])),
        ..default()
    }
}

fn slot(counter: u64, state: &json::Value) -> corev1::ConfigMap {
    slot_record(SINGLE, "backend".into(), counter, state)
}

pub(super) fn active(uid: &str, counter: u64) -> corev1::ConfigMap {
    slot(
        counter,
        &json::json!({
            "Active": {
                "namespace": NAMESPACE,
                "name": "shared",
                "uid": uid
            }
        }),
    )
}

async fn read_slot(handle: &mut kube_mock::MockKubeHandle, map: &corev1::ConfigMap) {
    let get = respond(handle, 200, map).await;
    assert_eq!(get.method(), http::Method::GET);
    assert_eq!(get.uri().path(), BACKEND);
}

// A new client/controller for each step. Only the wire state survives.
struct Fixture {
    slot: FabricSlot,
    map: corev1::ConfigMap,
    claim: resourcev1::ResourceClaim,
}

impl Fixture {
    fn new(claim: resourcev1::ResourceClaim) -> Self {
        Self {
            slot: required(),
            map: slot(0, &json::json!("Idle")),
            claim,
        }
    }

    fn record(&self) -> json::Value {
        json::from_str(&self.map.data.as_ref().unwrap()["slot.json"]).unwrap()
    }

    async fn step(&mut self, method: http::Method, code: u16) {
        let (client, mut handle) = mock_kube_client();
        let script = async {
            read_slot(&mut handle, &self.map).await;
            list(&mut handle, vec![self.claim.clone()]).await;
            let (request, send) = handle.next_request().await.unwrap();
            assert_eq!(request.method(), method);
            let path = request.uri().path().to_owned();
            let mut value = body(request).await;
            let result = if method == http::Method::PUT {
                assert_eq!(path, BACKEND);
                assert_eq!(value["metadata"]["uid"], "backend");
                assert_eq!(
                    value["metadata"]["resourceVersion"],
                    self.map.resource_version().unwrap()
                );
                if code != 409 {
                    self.map = json::from_value(value).unwrap();
                    self.map
                        .metadata_mut()
                        .resource_version
                        .as_mut()
                        .unwrap()
                        .push('x');
                }
                json::to_vec(&self.map).unwrap()
            } else {
                assert_eq!(
                    path,
                    "/apis/resource.k8s.io/v1/namespaces/fabric-example/resourceclaims/shared/status"
                );
                assert_eq!(value["metadata"]["uid"], self.claim.uid().unwrap());
                assert_eq!(
                    value["metadata"]["resourceVersion"],
                    self.claim.resource_version().unwrap()
                );
                assert_eq!(value["status"].as_object().unwrap().len(), 1);
                if code != 409 {
                    self.claim.status.as_mut().unwrap().devices =
                        Some(json::from_value(value["status"]["devices"].take()).unwrap());
                    self.claim
                        .metadata_mut()
                        .resource_version
                        .as_mut()
                        .unwrap()
                        .push('x');
                }
                json::to_vec(&self.claim).unwrap()
            };
            // 500 simulates a committed write whose successful reply was lost.
            let result = if code == 200 {
                result
            } else {
                json::to_vec(&kube::core::Status::failure("injected", "Conflict").with_code(code))
                    .unwrap()
            };
            send.send_response(
                http::Response::builder()
                    .status(code)
                    .body(client::Body::from(result))
                    .unwrap(),
            );
            drop(handle);
        };
        let (_, result) = tokio::join!(script, reconcile(&client, &self.slot));
        assert_eq!(result.is_ok(), code == 200, "{result:?}");
    }

    async fn acquire(&mut self, code: u16) {
        self.step(http::Method::PUT, code).await;
        let pending = self.record();
        assert_eq!(
            pending["state"]["Pending"]["owner"]["uid"],
            self.claim.uid().unwrap()
        );
        self.step(http::Method::PATCH, code).await;
        let entry = &self.claim.device_statuses().unwrap()[0];
        assert_eq!(entry.conditions.as_ref().unwrap()[0].status, "False");
        self.step(http::Method::PUT, code).await;
        assert_eq!(
            self.record()["state"]["Active"]["uid"],
            self.claim.uid().unwrap()
        );
        self.step(http::Method::PATCH, code).await;
        let entry = &self.claim.device_statuses().unwrap()[0];
        assert_eq!(entry.conditions.as_ref().unwrap()[0].status, "True");
        assert_eq!(
            entry.data.as_ref().unwrap().0,
            json::json!({
                "fabricID": self.claim.uid().unwrap(),
                "allocationEpoch": format!("backend:{}", pending["counter"])
            })
        );
    }

    async fn observe(&self) -> io::Result<()> {
        let (client, mut handle) = mock_kube_client();
        let script = async {
            read_slot(&mut handle, &self.map).await;
            list(&mut handle, vec![self.claim.clone()]).await;
            drop(handle);
        };
        tokio::join!(script, reconcile(&client, &self.slot)).1
    }
}

async fn provision(owner: resourcev1::ResourceClaim) -> resourcev1::ResourceClaim {
    let mut fixture = Fixture::new(owner);
    fixture.acquire(200).await;
    fixture.claim
}

#[tokio::test]
async fn lost_responses_and_same_uid_reacquisition() {
    let mut fixture = Fixture::new(allocation("old"));
    fixture.acquire(500).await;
    fixture.claim.metadata_mut().resource_version = Some("reservation-change".into());
    fixture.claim.status.as_mut().unwrap().reserved_for =
        Some(vec![resourcev1::ResourceClaimConsumerReference {
            name: "participant".into(),
            resource: "pods".into(),
            uid: "pod-uid".into(),
            ..default()
        }]);
    fixture.observe().await.unwrap();
    for (counter, uid) in [(2, "old"), (3, "old"), (4, "old"), (5, "new")] {
        fixture.claim = allocation(uid);
        fixture.claim.metadata_mut().resource_version = Some(format!("revision-{counter}"));
        // Exercise both absent timestamps and two allocations in the same second.
        if counter >= 3 {
            fixture.claim.allocation_mut().unwrap().allocation_timestamp =
                Some(metav1::Time::from_second(100).unwrap());
        }
        fixture.step(http::Method::PUT, 200).await;
        assert_eq!(fixture.record()["state"], "Idle");
        assert_eq!(fixture.record()["counter"], counter - 1);
        fixture.acquire(200).await;
        assert_eq!(fixture.record()["counter"], counter);
    }
}

#[tokio::test]
async fn conflicts_require_a_new_observation_and_never_rebase_readiness() {
    let mut fixture = Fixture::new(allocation("old"));
    fixture.step(http::Method::PUT, 200).await;
    fixture.step(http::Method::PATCH, 409).await;
    fixture.claim.metadata_mut().resource_version = Some("new".into());
    fixture.step(http::Method::PUT, 200).await;
    assert_eq!(fixture.record()["state"], "Idle");
    fixture.step(http::Method::PUT, 200).await;
    fixture.step(http::Method::PATCH, 200).await;
    fixture.step(http::Method::PUT, 409).await;
    assert_eq!(
        fixture.claim.device_statuses().unwrap()[0]
            .conditions
            .as_ref()
            .unwrap()[0]
            .status,
        "False"
    );
    fixture.step(http::Method::PUT, 200).await;
    fixture.step(http::Method::PATCH, 409).await;
    fixture.claim = allocation("old");
    fixture.step(http::Method::PUT, 200).await;
    assert_eq!(fixture.record()["state"], "Idle");
    assert_eq!(fixture.record()["counter"], 2);
}

#[tokio::test]
async fn rejects_corrupt_or_exhausted_state_and_ambiguous_holders() {
    let mut fixture = Fixture::new(allocation("old"));
    fixture.map = slot(u64::MAX, &json::json!("Idle"));
    assert!(
        fixture
            .observe()
            .await
            .unwrap_err()
            .to_string()
            .contains("exhausted")
    );
    fixture.map = active("old", 1);
    fixture.claim.allocation_results_mut().unwrap()[0].admin_access = Some(true);
    assert!(
        fixture
            .observe()
            .await
            .unwrap_err()
            .to_string()
            .contains("invalid")
    );
    fixture.claim = allocation("old");
    fixture.claim.metadata_mut().deletion_timestamp = Some(metav1::Time::now());
    fixture.observe().await.unwrap();
    let (client, _) = mock_kube_client();
    let policy = required();
    assert!(Backend::from_map(&client, SINGLE, &policy, active("old", 0)).is_err());
    assert!(Backend::from_map(&client, SINGLE, &policy, active("", 1)).is_err());
    assert!(Backend::from_map(&client, SINGLE, &policy, slot(1, &json::json!("unknown"))).is_err());
    fixture.map.data = None;
    assert!(Backend::from_map(&client, SINGLE, &policy, fixture.map).is_err());
}

#[tokio::test]
async fn stale_empty_observation_and_withdrawal_use_original_backend_revision() {
    for retire in [false, true] {
        let (client, mut handle) = mock_kube_client();
        let script = async {
            read_slot(&mut handle, &active("old", 4)).await;
            list(&mut handle, vec![]).await;
            let conflict = kube::core::Status::failure("new owner", "Conflict").with_code(409);
            let put = respond(&mut handle, 409, &conflict).await;
            assert_eq!(put.method(), http::Method::PUT);
            assert_eq!(body(put).await["metadata"]["resourceVersion"], "store-rv");
            drop(handle);
        };
        let run = async {
            if retire {
                withdraw(client, Deployment::Single).await
            } else {
                reconcile(&client, &required()).await
            }
        };
        assert!(tokio::join!(script, run).1.is_err());
    }
}

fn worker(root: &Utf8Path) -> (DraPluginService, kube_mock::MockKubeHandle) {
    worker_for(root, Deployment::Single)
}

fn worker_for(
    root: &Utf8Path,
    deployment: Deployment,
) -> (DraPluginService, kube_mock::MockKubeHandle) {
    let (client, handle) = mock_kube_client();
    (worker_service(client, root, deployment), handle)
}

fn worker_service(
    client: kube::Client,
    root: &Utf8Path,
    deployment: Deployment,
) -> DraPluginService {
    let options = DeviceMetadataOptions::v1beta1()
        .with_plugin_directories(root, root)
        .with_cdi_directory(root.join("cdi"));
    node::service(client, DRIVER.parse().unwrap(), options, deployment).unwrap()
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
    let map = active(&initial.uid().unwrap(), 1);
    prepare_with_backend(root, initial, current, &map, current).await
}

async fn prepare_with_backend(
    root: &Utf8Path,
    initial: &resourcev1::ResourceClaim,
    current: &resourcev1::ResourceClaim,
    map: &corev1::ConfigMap,
    latest: &resourcev1::ResourceClaim,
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
        if current.uid() == initial.uid()
            && required().allocated(current)
            && current.metadata().deletion_timestamp.is_none()
        {
            read_slot(&mut handle, map).await;
            if current.device_statuses().is_some() && map == &active(&uid, 1) {
                respond(&mut handle, 200, latest).await;
            }
        }
        drop(handle);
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

fn assert_attached(root: &Utf8Path, uid: &str) -> json::Value {
    let path = root.join(format!("dra-device-metadata/{uid}/fabric/metadata.json"));
    let metadata = json::from_slice::<json::Value>(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(metadata["metadata"]["uid"], uid);
    let spec = root.join(format!("cdi/fabric.example.com_metadata_{uid}_fabric.json"));
    let cdi = json::from_slice::<json::Value>(&fs::read(spec).unwrap()).unwrap();
    let mount = &cdi["devices"][0]["containerEdits"]["mounts"][0];
    assert_eq!(mount["hostPath"], path.as_str());
    assert_eq!(mount["options"], json::json!(["ro", "bind"]));
    metadata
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
    for (map, latest) in [
        (active("old", 2), old.clone()),
        (active("old", 1), allocation("old")),
    ] {
        let failed = prepare_with_backend(b.path(), &old, &old, &map, &latest).await;
        assert!(!failed.error.is_empty());
        assert!(failed.devices.is_empty());
        assert_eq!(fs::read_dir(b.path()).unwrap().count(), 0);
        assert_attached(a.path(), "old");
    }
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
    stale.metadata_mut().uid = Some("new".into());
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
        other.metadata_mut().name = Some("competitor".into());
        read_slot(&mut handle, &active("first", 1)).await;
        list(&mut handle, vec![allocation("first"), other]).await;
        read_slot(&mut handle, &active("first", 1)).await;
        list(&mut handle, vec![allocation("first")]).await;
    };
    let run = async {
        assert!(
            reconcile(&client, &required())
                .await
                .unwrap_err()
                .to_string()
                .contains("conflicting")
        );
        assert!(
            withdraw(client, Deployment::Single)
                .await
                .unwrap_err()
                .to_string()
                .contains("remove all")
        );
    };
    tokio::join!(script, run);
}

#[tokio::test]
async fn partial_claim_list_cannot_release_a_live_slot() {
    let (client, mut handle) = mock_kube_client();
    let script = async {
        read_slot(&mut handle, &active("old", 1)).await;
        let mut page = k8s_openapi::List::<resourcev1::ResourceClaim>::default();
        page.metadata_mut().continue_ = Some("next".into());
        respond(&mut handle, 200, &page).await;
        drop(handle);
    };
    let slot = required();
    let (_, result) = tokio::join!(script, reconcile(&client, &slot));
    assert!(result.unwrap_err().to_string().contains("partial"));
}

#[tokio::test]
async fn missing_or_replaced_config_map_is_never_adopted_by_a_write() {
    let (client, mut handle) = mock_kube_client();
    let script = async {
        let missing = kube::core::Status::failure("missing", "NotFound").with_code(404);
        let get = respond(&mut handle, 404, &missing).await;
        assert_eq!(get.uri().path(), BACKEND);
        let mut replaced = slot(4, &json::json!("Idle"));
        replaced.metadata_mut().uid = Some("replacement".into());
        let put = respond(&mut handle, 200, &replaced).await;
        assert_eq!(put.method(), http::Method::PUT);
        assert_eq!(body(put).await["metadata"]["uid"], "backend");
    };
    let run = async {
        let policy = required();
        assert!(Backend::read(&client, SINGLE, &policy).await.is_err());
        let original = Backend::from_map(&client, SINGLE, &policy, active("old", 4)).unwrap();
        assert!(original.release().await.is_err());
    };
    tokio::join!(script, run);
}

#[tokio::test]
async fn delayed_activation_and_release_cannot_overwrite_new_epoch() {
    let policy = required();
    for uid in ["old", "new"] {
        let mut fixture = Fixture::new(allocation("old"));
        fixture.step(http::Method::PUT, 200).await;
        let (client, mut handle) = mock_kube_client();
        let pending = Backend::from_map(&client, SINGLE, &policy, fixture.map.clone()).unwrap();
        fixture.step(http::Method::PATCH, 200).await;
        fixture.step(http::Method::PUT, 200).await;
        let first = Backend::from_map(&client, SINGLE, &policy, fixture.map.clone()).unwrap();
        fixture.claim = allocation(uid);
        fixture.step(http::Method::PUT, 200).await;
        fixture.acquire(200).await;
        let script = async {
            let conflict = kube::core::Status::failure("changed", "Conflict").with_code(409);
            for expected in ["store-rvx", "store-rvxx"] {
                let request = respond(&mut handle, 409, &conflict).await;
                assert_eq!(request.method(), http::Method::PUT);
                let put = body(request).await;
                assert_eq!(put["metadata"]["resourceVersion"], expected);
                assert_ne!(
                    put["metadata"]["resourceVersion"],
                    fixture.map.resource_version().unwrap()
                );
            }
            drop(handle);
        };
        let run = async {
            assert!(pending.activate().await.is_err());
            assert!(first.release().await.is_err());
        };
        tokio::join!(script, run);
        fixture.observe().await.unwrap();
    }
}

#[tokio::test]
async fn mismatched_markers_block_activation_and_reports_preserve_other_fields() {
    let mut fixture = Fixture::new(allocation("old"));
    fixture.step(http::Method::PUT, 200).await;
    fixture.step(http::Method::PATCH, 200).await;
    let entries = fixture
        .claim
        .status
        .as_mut()
        .unwrap()
        .devices
        .as_mut()
        .unwrap();
    let mut unrelated = entries[0].clone();
    unrelated.driver = "other.example.com".into();
    let mut condition = entries[0].conditions.as_ref().unwrap()[0].clone();
    condition.type_ = "example.com/Other".into();
    let network = resourcev1::NetworkDeviceData {
        interface_name: Some("eth0".into()),
        ..default()
    };
    entries[0].network_data = Some(network.clone());
    entries[0]
        .conditions
        .as_mut()
        .unwrap()
        .push(condition.clone());
    entries.push(unrelated.clone());
    let marker = entries[0].data.take();
    assert!(fixture.observe().await.is_err());
    fixture
        .claim
        .status
        .as_mut()
        .unwrap()
        .devices
        .as_mut()
        .unwrap()[0]
        .data = marker;
    fixture.step(http::Method::PUT, 200).await;
    fixture.step(http::Method::PATCH, 200).await;
    let entries = fixture.claim.device_statuses().unwrap();
    assert_eq!(entries[1], unrelated);
    assert_eq!(entries[0].network_data.as_ref(), Some(&network));
    assert!(entries[0].conditions.as_ref().unwrap().contains(&condition));
}

k8s_openapi::k8s_if_ge_1_37! {
    #[tokio::test]
    async fn controller_only_requires_exact_skip_policy_and_fences_reuse_without_a_plugin() {
        let mut fixture = Fixture::new(allocation("shared"));
        fixture.slot = fabric(NodeOperations::SkipAll).unwrap();
        for policy in [None, Some(vec![]), Some(vec!["NodeUnprepareResources".into()])] {
            fixture.claim.allocation_results_mut().unwrap()[0].skip_node_operations = policy;
            let error = fixture.observe().await.unwrap_err();
            assert!(error.to_string().contains("invalid fabric allocation"));
        }
        fixture.claim.allocation_results_mut().unwrap()[0].skip_node_operations =
            Some(vec!["*".into()]);
        assert!(!required().allocated(&fixture.claim));
        fixture.acquire(200).await;
        fixture.observe().await.unwrap();
        let (client, _) = mock_kube_client();
        let policy = fixture.slot.clone();
        let first = Backend::from_map(&client, SINGLE, &policy, fixture.map.clone()).unwrap();
        assert!(fixture.slot.ready(&fixture.claim, &first).unwrap());
        fixture.claim.status.as_mut().unwrap().devices = None;
        fixture.step(http::Method::PUT, 200).await;
        fixture.acquire(200).await;
        assert_eq!(fixture.record()["counter"], 2);
        assert!(fixture.slot.ready(&fixture.claim, &first).is_err());
        fixture.claim.status = None;
        fixture.step(http::Method::PUT, 200).await;
        assert_eq!(fixture.record()["state"], "Idle");
    }
}

k8s_openapi::k8s_if_ge_1_37! {
    // Simulate an API server that accepts the dry run but drops the gated field.
    async fn strip_skip_policy(handle: &mut kube_mock::MockKubeHandle, devices: usize) {
        respond(handle, 200, &k8s_openapi::List::<resourcev1::ResourceSlice>::default()).await;
        let (request, send) = handle.next_request().await.unwrap();
        assert!(request.uri().query().unwrap().contains("dryRun=All"));
        let mut probe = body(request).await;
        let spec = probe["spec"].as_object_mut().unwrap();
        assert_eq!(spec["devices"].as_array().unwrap().len(), devices);
        assert_eq!(spec.remove("skipNodeOperations"), Some(json::json!(["*"])));
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&probe).unwrap(),
        )));
    }
}

#[tokio::test]
async fn controller_only_never_starts_reconciliation_without_server_support() {
    let (client, mut handle) = mock_kube_client();
    let script = async {
        read_slot(&mut handle, &slot(0, &json::json!("Idle"))).await;
        k8s_openapi::k8s_if_ge_1_37! {
            strip_skip_policy(&mut handle, 1).await;
        }
        assert!(handle.next_request().await.is_none());
    };
    let (_, result) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(
            script,
            controller(client, NodeOperations::SkipAll, Deployment::Single)
        )
    })
    .await
    .unwrap();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("skipNodeOperations")
    );
}

pub(super) async fn active_claim() -> resourcev1::ResourceClaim {
    let mut fixture = Fixture::new(allocation("claim"));
    fixture.acquire(200).await;
    fixture.claim
}
