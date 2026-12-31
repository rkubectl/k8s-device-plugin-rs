use super::*;

#[cfg(unix)]
mod nats;

const CLAIMS: &str = "/apis/resource.k8s.io/v1/resourceclaims";

fn without_results(uid: &str, explicit_empty: bool) -> resourcev1::ResourceClaim {
    let mut claim = shared(0, "outside", uid);
    claim.metadata_mut().name = Some(uid.into());
    let devices = claim.allocation_mut().unwrap().devices.as_mut().unwrap();
    devices.results = explicit_empty.then(Vec::new);
    claim
}

#[tokio::test]
async fn outside_zero_request_claims_allow_provision_release_and_withdrawal() {
    let mut tenants = Tenants::new();
    let mut omitted = without_results("omitted", false);
    omitted.spec_mut().unwrap().devices = None;
    let mut empty = without_results("empty", true);
    let devices = empty.spec_mut().unwrap().devices.as_mut().unwrap();
    devices.requests = Some(vec![]);
    tenants.claims.extend([omitted, empty]);
    k8s_openapi::k8s_if_ge_1_37! {
        for (name, empty) in [("no-spec", false), ("empty-no-spec", true)] {
            let mut claim = without_results(name, empty);
            claim.spec = None;
            tenants.claims.push(claim);
        }
    }
    tenants.provision().await;
    assert_eq!(tenants.record(0)["state"]["Active"]["uid"], "a");
    tenants.claims.drain(..2);
    tenants.step().await.unwrap();
    for index in 0..2 {
        assert_eq!(tenants.record(index)["state"], "Idle");
    }

    let (client, mut handle) = mock_kube_client();
    let script = async {
        for _ in 0..2 {
            reads(&mut handle, &tenants.maps).await;
            all_claims(&mut handle, tenants.claims.clone()).await;
        }
        let slices = k8s_openapi::List::<resourcev1::ResourceSlice>::default();
        let get = respond(&mut handle, 200, &slices).await;
        assert!(get.uri().path().ends_with("/resourceslices"));
        assert!(handle.next_request().await.is_none());
    };
    tokio::join!(withdraw(client, Deployment::MultiNamespace), script)
        .0
        .unwrap();
}

#[tokio::test]
async fn requested_devices_without_results_prevent_release() {
    let mut tenants = Tenants::new();
    tenants.provision().await;
    let original = tenants.maps.clone();
    for explicit_empty in [false, true] {
        tenants.claims = vec![without_results("unknown", explicit_empty)];
        assert!(tenants.step().await.is_err());
        assert_eq!(tenants.maps, original);
    }
}

#[tokio::test]
async fn withdrawal_checks_both_namespaces_and_outside_allocations_twice() {
    let mut unrelated = shared(0, "outside", "gpu");
    unrelated.allocation_results_mut().unwrap()[0].driver = "gpu.example.com".into();
    let mut pending = shared(0, OTHER_NAMESPACE, "waiting");
    pending.status = None;
    let mut terminating = shared(0, NAMESPACE, "leaving");
    terminating.metadata_mut().deletion_timestamp = Some(metav1::Time::now());
    let foreign = shared(1, "outside", "unauthorized");
    let mut no_requests = without_results("no-requests", false);
    no_requests.metadata_mut().namespace = Some(NAMESPACE.into());
    no_requests.spec_mut().unwrap().devices = None;
    k8s_openapi::k8s_if_ge_1_37! {
        no_requests.spec = None;
    }
    for claim in [pending, terminating, foreign, no_requests] {
        for late in [false, true] {
            let (client, mut handle) = mock_kube_client();
            let script = async {
                let maps = [idle(0), idle(1)];
                reads(&mut handle, &maps).await;
                if late {
                    all_claims(&mut handle, vec![unrelated.clone()]).await;
                    reads(&mut handle, &maps).await;
                }
                all_claims(&mut handle, vec![claim.clone()]).await;
                assert!(handle.next_request().await.is_none());
            };
            let result = tokio::join!(withdraw(client, Deployment::MultiNamespace), script).0;
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("remove all fixture claims")
            );
        }
    }
}

#[tokio::test]
async fn withdrawal_cannot_drop_an_existing_owners_namespace() {
    let mut tenants = Tenants::new();
    tenants.provision().await;
    let (client, mut handle) = mock_kube_client();
    let script = async {
        reads(&mut handle, &tenants.maps).await;
        assert!(handle.next_request().await.is_none());
    };
    // Starting the original, narrower configuration must fail before
    // listing claims or releasing either backend.
    let result = tokio::join!(withdraw(client, Deployment::Multi), script).0;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("outside watched namespace")
    );
}

#[tokio::test]
async fn node_rechecks_the_requested_namespace_before_and_after_reading_the_backend() {
    let mut tenants = Tenants::new();
    tenants.provision().await;
    let claim = &tenants.claims[1];
    let map = &tenants.maps[1];
    let mut switched = claim.clone();
    switched.metadata_mut().namespace = Some(NAMESPACE.into());
    let switched = &switched;
    for changed_read in [None, Some(1), Some(2)] {
        let root = Utf8TempDir::new().unwrap();
        let (service, mut handle) = worker_for(root.path(), Deployment::MultiNamespace);
        let script = async move {
            for read in 0..3 {
                if read == 2 {
                    let get = respond(&mut handle, 200, map).await;
                    assert_eq!(get.uri().path(), map_path(1));
                }
                let item = if changed_read == Some(read) {
                    switched
                } else {
                    claim
                };
                let get = respond(&mut handle, 200, item).await;
                assert_eq!(
                    get.uri().path(),
                    "/apis/resource.k8s.io/v1/namespaces/fabric-second/resourceclaims/shared"
                );
                if changed_read == Some(read) {
                    break;
                }
            }
        };
        let mut requested = reference("b");
        requested.namespace = OTHER_NAMESPACE.into();
        let request = tonic::Request::new(dra::v1::NodePrepareResourcesRequest {
            claims: vec![requested],
        });
        let response = tokio::join!(service.node_prepare_resources(request), script)
            .0
            .unwrap()
            .into_inner();
        let result = &response.claims["b"];
        assert_eq!(
            result.error.is_empty(),
            changed_read.is_none(),
            "{}",
            result.error
        );
        assert_eq!(result.devices.is_empty(), changed_read.is_some());
    }
}

fn shared(index: usize, namespace: &str, uid: &str) -> resourcev1::ResourceClaim {
    let mut object = allocation(uid);
    object.metadata_mut().namespace = Some(namespace.into());
    object.allocation_results_mut().unwrap()[0].device = PAIR[index].device.into();
    object
}

async fn all_claims(handle: &mut kube_mock::MockKubeHandle, items: Vec<resourcev1::ResourceClaim>) {
    let list = respond(handle, 200, &k8s_openapi::List { items, ..default() }).await;
    assert_eq!(list.method(), http::Method::GET);
    assert_eq!(list.uri().path(), CLAIMS);
}

fn patch_status(
    claims: &mut [resourcev1::ResourceClaim],
    path: &str,
    mut value: json::Value,
) -> Vec<u8> {
    let claim = claims
        .iter_mut()
        .find(|claim| claim.uid().as_deref() == value["metadata"]["uid"].as_str())
        .unwrap();
    let ns = claim.namespace().unwrap();
    assert!([NAMESPACE, OTHER_NAMESPACE].contains(&ns.as_str()));
    assert_eq!(
        path,
        format!(
            "/apis/resource.k8s.io/v1/namespaces/{ns}/resourceclaims/{}/status",
            claim.name_any()
        )
    );
    assert_eq!(
        value["metadata"]["resourceVersion"],
        claim.resource_version().unwrap()
    );
    claim.status.as_mut().unwrap().devices =
        Some(json::from_value(value["status"]["devices"].take()).unwrap());
    claim
        .metadata_mut()
        .resource_version
        .as_mut()
        .unwrap()
        .push('x');
    json::to_vec(claim).unwrap()
}

// A new controller on each pass. Only writes observed on the wire persist.
struct Tenants {
    maps: [corev1::ConfigMap; 2],
    claims: Vec<resourcev1::ResourceClaim>,
}

impl Tenants {
    fn new() -> Self {
        Self {
            maps: [idle(0), idle(1)],
            claims: vec![shared(0, NAMESPACE, "a"), shared(1, OTHER_NAMESPACE, "b")],
        }
    }

    fn record(&self, index: usize) -> json::Value {
        json::from_str(&self.maps[index].data.as_ref().unwrap()["slot.json"]).unwrap()
    }

    async fn step(&mut self) -> io::Result<()> {
        let (client, mut handle) = mock_kube_client();
        let run = async move {
            Layout::new(Deployment::MultiNamespace, NodeOperations::Required)?
                .reconcile(&client)
                .await
        };
        let api = async {
            reads(&mut handle, &self.maps).await;
            all_claims(&mut handle, self.claims.clone()).await;
            while let Some((request, send)) = handle.next_request().await {
                let path = request.uri().path().to_owned();
                let method = request.method().clone();
                let value = body(request).await;
                let bytes = if method == http::Method::PUT {
                    let index = (0..2).find(|i| map_path(*i) == path).unwrap();
                    let map = &mut self.maps[index];
                    assert_eq!(
                        value["metadata"]["resourceVersion"],
                        map.resource_version().unwrap()
                    );
                    assert_eq!(value["metadata"]["uid"], map.uid().unwrap());
                    *map = json::from_value(value).unwrap();
                    map.metadata_mut()
                        .resource_version
                        .as_mut()
                        .unwrap()
                        .push('x');
                    json::to_vec(map).unwrap()
                } else {
                    assert_eq!(method, http::Method::PATCH);
                    patch_status(&mut self.claims, &path, value)
                };
                send.send_response(http::Response::new(client::Body::from(bytes)));
            }
        };
        tokio::time::timeout(Duration::from_secs(4), async { tokio::join!(run, api).0 })
            .await
            .unwrap()
    }

    async fn provision(&mut self) {
        for _ in 0..4 {
            self.step().await.unwrap();
        }
    }
}

#[tokio::test]
async fn same_names_separate_owners_and_release_only_the_selected_slot() {
    let mut tenants = Tenants::new();
    let mut waiting = shared(0, OTHER_NAMESPACE, "c");
    waiting.metadata_mut().name = Some("waiting".into());
    waiting.status = None;
    tenants.claims.push(waiting);
    tenants.provision().await;
    for (index, ns, uid) in [(0, NAMESPACE, "a"), (1, OTHER_NAMESPACE, "b")] {
        assert_eq!(
            tenants.record(index)["state"]["Active"],
            json::json!({
                "namespace": ns,
                "name": "shared",
                "uid": uid
            })
        );
        let status = &tenants.claims[index].device_statuses().unwrap()[0];
        assert_eq!(status.data.as_ref().unwrap().0["fabricID"], uid);
        assert_eq!(status.conditions.as_ref().unwrap()[0].status, "True");
    }
    assert!(tenants.claims[2].status.is_none());
    let peer = (tenants.maps[1].clone(), tenants.claims[1].clone());
    tenants.claims[0].status = None;
    tenants.step().await.unwrap();
    assert_eq!(tenants.record(0)["state"], "Idle");
    tenants.claims[2].status = shared(0, OTHER_NAMESPACE, "c").status;
    tenants.provision().await;
    assert_eq!(tenants.record(0)["state"]["Active"]["uid"], "c");
    assert_eq!(tenants.record(0)["counter"], 2);
    assert_eq!(tenants.maps[1], peer.0);
    assert_eq!(tenants.claims[1], peer.1);
}

#[tokio::test]
async fn foreign_occupancy_blocks_only_its_slot_and_never_evicts_an_owner() {
    let mut tenants = Tenants::new();
    tenants.maps[0] = owned(0, "old", false);
    tenants.claims[0].metadata_mut().namespace = Some("foreign".into());
    let original = tenants.maps[0].clone();
    for _ in 0..4 {
        assert!(
            tenants
                .step()
                .await
                .unwrap_err()
                .to_string()
                .contains("invalid fabric allocation")
        );
    }
    assert_eq!(tenants.maps[0], original);
    assert!(tenants.claims[0].device_statuses().is_none());
    assert_eq!(tenants.record(1)["state"]["Active"]["uid"], "b");
}

#[tokio::test]
async fn denied_cluster_list_never_falls_back_to_namespaced_reads() {
    let (client, mut handle) = mock_kube_client();
    let api = async move {
        reads(&mut handle, &[owned(0, "a", false), idle(1)]).await;
        let denied = kube::core::Status::failure("no cluster list", "Forbidden").with_code(403);
        let request = respond(&mut handle, 403, &denied).await;
        assert_eq!(request.uri().path(), CLAIMS);
        assert!(handle.next_request().await.is_none());
    };
    let result = tokio::join!(withdraw(client, Deployment::MultiNamespace), api).0;
    assert!(result.unwrap_err().to_string().contains("no cluster list"));
}

#[tokio::test]
async fn incomplete_cluster_list_prevents_release() {
    let (client, mut handle) = mock_kube_client();
    let run = async move {
        Layout::new(Deployment::MultiNamespace, NodeOperations::Required)?
            .reconcile(&client)
            .await
    };
    let api = async move {
        reads(&mut handle, &[owned(0, "a", false), idle(1)]).await;
        let mut page = k8s_openapi::List::<resourcev1::ResourceClaim>::default();
        page.metadata_mut().continue_ = Some("next".into());
        let request = respond(&mut handle, 200, &page).await;
        assert_eq!(request.uri().path(), CLAIMS);
        assert!(handle.next_request().await.is_none());
    };
    assert!(
        tokio::join!(run, api)
            .0
            .unwrap_err()
            .to_string()
            .contains("partial")
    );
}
