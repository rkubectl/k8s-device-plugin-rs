use k8s_device_plugin_dra_core::AllocatedDevice;
use k8s_device_plugin_dra_core::ClaimRef;
use k8s_device_plugin_dra_core::ResolvedClaim;
use k8s_device_plugin_dra_fabric::FabricAttachment;

use super::*;

mod namespaces;

const SECOND: &str = "slot-1";

#[tokio::test]
async fn matching_uid_and_name_do_not_authorize_another_namespace() {
    let (client, _) = mock_kube_client();
    let mut claim = marked(0, "a", true).await;
    let slot = required().with_namespace("second").unwrap();
    let backend = Backend::from_map(&client, PAIR[0], &slot, owned(0, "a", false)).unwrap();
    assert!(slot.ready(&claim, &backend).unwrap());
    claim.metadata_mut().namespace = Some("second".into());
    assert!(slot.allocated(&claim));
    assert!(!slot.ready(&claim, &backend).unwrap());
    assert!(!required().allocated(&claim));
    claim.metadata_mut().namespace = Some("outside".into());
    assert!(!slot.allocated(&claim));
    k8s_openapi::k8s_if_ge_1_37! {
        let central = fabric(NodeOperations::SkipAll).unwrap().with_namespace("second").unwrap();
        claim.allocation_results_mut().unwrap()[0].skip_node_operations = Some(vec!["*".into()]);
        assert!(!central.allocated(&claim));
        claim.metadata_mut().namespace = Some("second".into());
        assert!(central.allocated(&claim));
    }
}

fn pair(names: [&str; 2], operations: NodeOperations) -> FabricPool {
    FabricPool::new(
        DRIVER.parse().unwrap(),
        POOL.parse().unwrap(),
        names.map(|name| name.parse().unwrap()),
        NAMESPACE,
        "fabric",
        operations,
    )
    .unwrap()
}

#[tokio::test]
async fn one_pool_is_stable_across_reordered_publication() {
    let (client, mut handle) = mock_kube_client();
    let run = async {
        for names in [[SECOND, SLOT], [SLOT, SECOND]] {
            pair(names, NodeOperations::Required)
                .publisher(client.clone(), MULTI_WRITER, island())
                .unwrap()
                .publish_once()
                .await
                .unwrap();
        }
        drop(client);
    };
    let api = async {
        respond(
            &mut handle,
            200,
            &k8s_openapi::List::<resourcev1::ResourceSlice>::default(),
        )
        .await;
        let (request, send) = handle.next_request().await.unwrap();
        assert_eq!(request.method(), http::Method::POST);
        let mut slice = body(request).await;
        let spec = &slice["spec"];
        assert_eq!(spec["pool"]["name"], POOL);
        assert_eq!(spec["pool"]["resourceSliceCount"], 1);
        assert_eq!(
            spec["nodeSelector"]["nodeSelectorTerms"][0]["matchExpressions"][0]["values"],
            json::json!(["a"])
        );
        assert_eq!(
            spec["devices"],
            json::json!([{
                "name": SLOT,
                "bindingConditions": [READY],
                "bindingFailureConditions": [FAILED]
            }, {
                "name": SECOND,
                "bindingConditions": [READY],
                "bindingFailureConditions": [FAILED]
            }])
        );
        slice["metadata"]["uid"] = "slice".into();
        slice["metadata"]["resourceVersion"] = "42".into();
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&slice).unwrap(),
        )));
        let listed = respond(&mut handle, 200, &json::json!({"items": [slice]})).await;
        assert_eq!(listed.method(), http::Method::GET);
        assert!(handle.next_request().await.is_none());
    };
    tokio::join!(run, api);
}

#[tokio::test]
async fn skip_policy_must_survive_the_pool_probe() {
    let (client, mut handle) = mock_kube_client();
    let run = async {
        let pool = pair([SLOT, SECOND], NodeOperations::SkipAll);
        let publication = pool
            .publisher(client, MULTI_WRITER, island())
            .map_err(io::Error::other)?;
        publication.publish_once().await.map_err(io::Error::other)
    };
    let api = async {
        k8s_openapi::k8s_if_ge_1_37! {
            strip_skip_policy(&mut handle, 2).await;
        }
        assert!(handle.next_request().await.is_none());
    };
    let (result, _) = tokio::join!(run, api);
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("skipNodeOperations")
    );
}

fn record(index: usize, counter: u64, state: &json::Value) -> corev1::ConfigMap {
    slot_record(PAIR[index], format!("backend-{index}"), counter, state)
}

fn idle(index: usize) -> corev1::ConfigMap {
    record(index, 0, &json::json!("Idle"))
}

fn claim(index: usize, name: &str) -> resourcev1::ResourceClaim {
    let mut claim = allocation(name);
    claim.metadata_mut().name = Some(name.into());
    claim.allocation_results_mut().unwrap()[0].device = PAIR[index].device.into();
    claim
}

fn owned(index: usize, name: &str, pending: bool) -> corev1::ConfigMap {
    let owner = json::json!({
        "namespace": NAMESPACE,
        "name": name,
        "uid": name
    });
    let state = if pending {
        json::json!({"Pending": {"owner": owner, "revision": "23"}})
    } else {
        json::json!({"Active": owner})
    };
    record(index, 1, &state)
}

async fn marked(index: usize, name: &str, ready: bool) -> resourcev1::ResourceClaim {
    let mut object = provision(allocation(name)).await;
    object.metadata_mut().name = Some(name.into());
    object.allocation_results_mut().unwrap()[0].device = PAIR[index].device.into();
    let status = &mut object.status.as_mut().unwrap().devices.as_mut().unwrap()[0];
    status.device = PAIR[index].device.into();
    status.data.as_mut().unwrap().0["allocationEpoch"] = format!("backend-{index}:1").into();
    if !ready {
        status.conditions.as_mut().unwrap()[0].status = "False".into();
    }
    object
}

fn map_path(index: usize) -> String {
    format!("{BACKEND}-{index}")
}

async fn reads(handle: &mut kube_mock::MockKubeHandle, maps: &[corev1::ConfigMap; 2]) {
    for (i, map) in maps.iter().enumerate() {
        let get = respond(handle, 200, map).await;
        assert_eq!(get.method(), http::Method::GET);
        assert_eq!(get.uri().path(), map_path(i));
    }
}

// The script must see exactly these writes, in addition to both fresh reads
// followed by one complete claim list. Each pass starts a new controller.
async fn pass(
    maps: [corev1::ConfigMap; 2],
    claims: Vec<resourcev1::ResourceClaim>,
    writes: &[(usize, &str, u16)],
) -> io::Result<()> {
    let (client, mut handle) = mock_kube_client();
    let run = async move {
        Layout::new(Deployment::Multi, NodeOperations::Required)?
            .reconcile(&client)
            .await
    };
    let api = async move {
        reads(&mut handle, &maps).await;
        list(&mut handle, claims).await;
        for &(index, expected, code) in writes {
            let (request, send) = handle.next_request().await.unwrap();
            assert_eq!(request.uri().path(), map_path(index));
            assert_eq!(request.method(), http::Method::PUT);
            let value = body(request).await;
            assert_eq!(value["metadata"]["uid"], format!("backend-{index}"));
            assert_eq!(value["metadata"]["resourceVersion"], "store-rv");
            let data = json::from_str::<json::Value>(value["data"]["slot.json"].as_str().unwrap())
                .unwrap();
            assert_eq!(data["device"], PAIR[index].device);
            if expected == "Idle" {
                assert_eq!(data["state"], "Idle");
            } else {
                assert!(data["state"][expected].is_object());
            }
            let bytes = if code == 200 {
                json::to_vec(&value).unwrap()
            } else {
                json::to_vec(&kube::core::Status::failure("injected", "Conflict").with_code(code))
                    .unwrap()
            };
            send.send_response(
                http::Response::builder()
                    .status(code)
                    .body(client::Body::from(bytes))
                    .unwrap(),
            );
        }
        assert!(handle.next_request().await.is_none());
    };
    tokio::time::timeout(Duration::from_secs(4), async { tokio::join!(run, api).0 })
        .await
        .unwrap()
}

#[tokio::test]
async fn pool_pass_classifies_occupancy_before_changing_slots() {
    let mut unrelated = claim(0, "other");
    unrelated.allocation_results_mut().unwrap()[0].driver = "other.example".into();
    pass(
        [idle(0), idle(1)],
        vec![claim(0, "a"), claim(1, "b"), unrelated],
        &[(0, "Pending", 200), (1, "Pending", 200)],
    )
    .await
    .unwrap();

    let mut terminating = claim(0, "a");
    terminating.metadata_mut().deletion_timestamp = Some(metav1::Time::now());
    pass(
        [owned(0, "a", false), idle(1)],
        vec![terminating, claim(1, "b")],
        &[(1, "Pending", 200)],
    )
    .await
    .unwrap();

    let conflict = pass(
        [idle(0), idle(1)],
        vec![claim(0, "a"), claim(0, "other"), claim(1, "b")],
        &[(1, "Pending", 200)],
    )
    .await
    .unwrap_err();
    assert!(conflict.to_string().contains("conflicting"));
    let mut malformed = claim(0, "a");
    malformed.allocation_results_mut().unwrap()[0]
        .device
        .clear();
    assert!(
        pass(
            [owned(0, "a", false), owned(1, "b", false)],
            vec![malformed],
            &[]
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn no_slot_changes_on_incomplete_claim_list() {
    let (client, mut handle) = mock_kube_client();
    let api = async move {
        reads(&mut handle, &[owned(0, "a", false), owned(1, "b", false)]).await;
        let mut page = k8s_openapi::List::<resourcev1::ResourceClaim>::default();
        page.metadata_mut().continue_ = Some("next".into());
        respond(&mut handle, 200, &page).await;
        assert!(handle.next_request().await.is_none());
    };
    let run = async move {
        Layout::new(Deployment::Multi, NodeOperations::Required)?
            .reconcile(&client)
            .await
    };
    assert!(
        tokio::join!(run, api)
            .0
            .unwrap_err()
            .to_string()
            .contains("partial")
    );
}

#[tokio::test]
async fn failed_activation_and_lost_response_do_not_reset_a_peer() {
    let a = marked(0, "a", false).await;
    let b = marked(1, "b", false).await;
    pass(
        [owned(0, "a", true), owned(1, "b", true)],
        vec![a.clone(), b],
        &[(0, "Active", 409), (1, "Active", 200)],
    )
    .await
    .unwrap_err();
    let ready = marked(1, "b", true).await;
    // A's retry committed, but the response was lost. B receives no writes.
    pass(
        [owned(0, "a", true), owned(1, "b", false)],
        vec![a.clone(), ready.clone()],
        &[(0, "Active", 500)],
    )
    .await
    .unwrap_err();
    let (client, mut handle) = mock_kube_client();
    let run = async move {
        Layout::new(Deployment::Multi, NodeOperations::Required)?
            .reconcile(&client)
            .await
    };
    let api = async move {
        reads(&mut handle, &[owned(0, "a", false), owned(1, "b", false)]).await;
        list(&mut handle, vec![a.clone(), ready]).await;
        let patch = respond(&mut handle, 200, &a).await;
        assert_eq!(patch.method(), http::Method::PATCH);
        assert!(patch.uri().path().ends_with("/resourceclaims/a/status"));
        let value = body(patch).await;
        assert_eq!(
            value["metadata"]["resourceVersion"],
            a.resource_version().unwrap()
        );
        assert_eq!(
            value["status"]["devices"][0]["conditions"][0]["status"],
            "True"
        );
        assert!(handle.next_request().await.is_none());
    };
    tokio::join!(run, api).0.unwrap();
}

#[tokio::test]
async fn transfer_requires_a_fresh_observation_after_release_in_either_order() {
    for old in [0, 1] {
        let new = 1 - old;
        let current = marked(new, "a", false).await;
        let maps = || std::array::from_fn(|i| owned(i, "a", i == new));
        for code in [409, 200] {
            let error = pass(maps(), vec![current.clone()], &[(old, "Idle", code)])
                .await
                .unwrap_err();
            assert!(error.to_string().contains("exclusive fabric ownership"));
        }
        let mut records = maps();
        records[old] = idle(old);
        pass(records, vec![current], &[(new, "Active", 200)])
            .await
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn stalled_record_prevents_unsafe_activation_and_still_checks_the_peer() {
    let b = marked(1, "b", false).await;
    let (client, mut handle) = mock_kube_client();
    let api = async move {
        let (_, pending) = handle.next_request().await.unwrap();
        let get = respond(&mut handle, 200, &owned(1, "b", true)).await;
        assert_eq!(get.uri().path(), map_path(1));
        list(&mut handle, vec![b]).await;
        drop(pending);
        assert!(handle.next_request().await.is_none());
    };
    let run = async move {
        Layout::new(Deployment::Multi, NodeOperations::Required)?
            .reconcile(&client)
            .await
    };
    let err = tokio::join!(run, api).0.unwrap_err().to_string();
    assert!(err.contains(SLOT) && err.contains(SECOND), "{err}");
}

#[tokio::test]
async fn retirement_requires_the_exact_idle_backend_set() {
    let alias = Binding {
        name: PAIR[0].name,
        ..PAIR[1]
    };
    assert!(
        Layout::configured(
            &[PAIR[0], alias],
            WRITER,
            NodeOperations::Required,
            Deployment::Multi
        )
        .is_err()
    );
    let (client, mut handle) = mock_kube_client();
    let pool = pair([SLOT, SECOND], NodeOperations::Required);
    let first = pool.slot(SLOT).unwrap();
    let mut swapped = idle(1);
    assert!(Backend::from_map(&client, PAIR[0], first, swapped.clone()).is_err());
    swapped.metadata_mut().name = Some(PAIR[0].name.into());
    assert!(Backend::from_map(&client, PAIR[0], first, swapped).is_err());

    let mut records = BTreeMap::from([(
        SLOT.parse().unwrap(),
        Backend::from_map(&client, PAIR[0], first, idle(0)).unwrap(),
    )]);
    assert!(
        pool.withdraw(client.clone(), WRITER, &records)
            .await
            .is_err()
    );
    let busy = Backend::from_map(
        &client,
        PAIR[1],
        pool.slot(SECOND).unwrap(),
        owned(1, "b", false),
    )
    .unwrap();
    records.insert("unknown".parse().unwrap(), busy);
    assert!(
        pool.withdraw(client.clone(), WRITER, &records)
            .await
            .unwrap_err()
            .to_string()
            .contains("do not match")
    );
    let busy = records.remove("unknown").unwrap();
    records.insert(SECOND.parse().unwrap(), busy);
    assert!(
        pool.withdraw(client.clone(), WRITER, &records)
            .await
            .unwrap_err()
            .to_string()
            .contains("no longer idle")
    );
    drop(records);
    drop(client);
    assert!(handle.next_request().await.is_none());
}

#[tokio::test]
async fn incomplete_drain_stale_release_or_replacement_keeps_inventory() {
    for failure in ["claim", "conflict", "replacement", "late claim"] {
        let (client, mut handle) = mock_kube_client();
        let script = async move {
            let mut maps = [idle(0), owned(1, "b", false)];
            reads(&mut handle, &maps).await;
            if failure == "claim" {
                list(&mut handle, vec![claim(1, "b")]).await;
            } else {
                list(&mut handle, vec![]).await;
                if failure == "conflict" {
                    let conflict = kube::core::Status::failure("stale", "Conflict").with_code(409);
                    let put = respond(&mut handle, 409, &conflict).await;
                    assert_eq!(put.method(), http::Method::PUT);
                    assert_eq!(put.uri().path(), map_path(1));
                    assert_eq!(body(put).await["metadata"]["resourceVersion"], "store-rv");
                } else {
                    maps[1] = record(1, 1, &json::json!("Idle"));
                    let put = respond(&mut handle, 200, &maps[1]).await;
                    assert_eq!(put.method(), http::Method::PUT);
                    if failure == "replacement" {
                        maps[0].metadata_mut().uid = Some("replacement".into());
                    }
                    reads(&mut handle, &maps).await;
                    if failure == "late claim" {
                        list(&mut handle, vec![claim(0, "a")]).await;
                    }
                }
            }
            assert!(handle.next_request().await.is_none());
        };
        assert!(
            tokio::join!(withdraw(client, Deployment::Multi), script)
                .0
                .is_err()
        );
    }
}

#[tokio::test]
async fn idle_pool_withdrawal_preserves_foreign_inventory() {
    let (client, mut handle) = mock_kube_client();
    let script = async move {
        for _ in 0..2 {
            reads(&mut handle, &[idle(0), idle(1)]).await;
            list(&mut handle, vec![]).await;
        }
        let slice = |name: &str| {
            let mut slice = resourcev1::ResourceSlice::default();
            slice.spec.driver = DRIVER.into();
            slice.spec.pool.name = POOL.into();
            slice.metadata_mut().name = Some(name.into());
            slice.metadata_mut().uid = Some(name.into());
            slice.metadata_mut().resource_version = Some("8".into());
            slice
                .annotations_mut()
                .insert("k8s-device-plugin.rs/publisher-id".into(), name.into());
            slice
        };
        let slices = k8s_openapi::List {
            items: vec![slice("foreign"), slice("fabric-multi")],
            ..default()
        };
        let get = respond(&mut handle, 200, &slices).await;
        assert!(get.uri().path().ends_with("/resourceslices"));
        let delete = respond(&mut handle, 200, &slices.items[1]).await;
        assert_eq!(delete.method(), http::Method::DELETE);
        assert!(
            delete
                .uri()
                .path()
                .ends_with("/resourceslices/fabric-multi")
        );
        assert!(handle.next_request().await.is_none());
    };
    tokio::join!(withdraw(client, Deployment::Multi), script)
        .0
        .unwrap();
}

fn named(name: &str) -> dra::v1::Claim {
    dra::v1::Claim {
        name: name.into(),
        ..reference(name)
    }
}

#[tokio::test]
async fn attachment_requires_current_read_only_evidence_for_the_selected_slot() {
    use k8s_device_plugin_dra_fabric::Owner;

    let current = marked(1, "a", true).await;
    let resolved = ResolvedClaim {
        claim: ClaimRef {
            namespace: NAMESPACE.into(),
            name: "a".into(),
            uid: "a".into(),
        },
        devices: vec![
            AllocatedDevice::try_from(&current.allocation_results().unwrap()[0]).unwrap(),
        ],
    };
    let active = FabricAttachment {
        driver: DRIVER.parse().unwrap(),
        pool: POOL.parse().unwrap(),
        device: SECOND.parse().unwrap(),
        owner: Owner::try_from(&current).unwrap(),
        epoch: "backend-1:1".into(),
    };
    let pool = pair([SLOT, SECOND], NodeOperations::Required);
    let (client, mut handle) = mock_kube_client();
    let stale = [
        FabricAttachment {
            driver: "other.example.com".parse().unwrap(),
            ..active.clone()
        },
        FabricAttachment {
            pool: "other".parse().unwrap(),
            ..active.clone()
        },
        FabricAttachment {
            device: SLOT.parse().unwrap(),
            ..active.clone()
        },
        FabricAttachment {
            epoch: String::new(),
            ..active.clone()
        },
        FabricAttachment {
            epoch: "backend-1:2".into(),
            ..active.clone()
        },
        FabricAttachment {
            owner: Owner {
                uid: "changed".into(),
                ..active.owner.clone()
            },
            ..active.clone()
        },
    ];
    let reads = stale.len() + 1;
    let check = async {
        for invalid in stale {
            assert!(
                pool.validate_attachment(&client, &resolved, |_| async { Ok(invalid) })
                    .await
                    .is_err()
            );
        }
        let result = pool
            .validate_attachment(&client, &resolved, |slot| async {
                assert_eq!(slot.device().as_str(), SECOND);
                Ok(active.clone())
            })
            .await
            .unwrap();
        assert_eq!(result, active);
        drop(client);
    };
    let script = async {
        for _ in 0..reads {
            let request = respond(&mut handle, 200, &current).await;
            assert_eq!(request.method(), http::Method::GET);
            assert!(request.uri().path().ends_with("/resourceclaims/a"));
        }
        // Reservation churn may change the revision without changing the allocation.
        let mut latest = current.clone();
        latest.metadata_mut().resource_version = Some("later".into());
        respond(&mut handle, 200, &latest).await;
        assert!(handle.next_request().await.is_none());
    };
    tokio::join!(check, script);
}

#[tokio::test]
async fn controller_only_rejects_local_attachment_before_io() {
    let (client, mut handle) = mock_kube_client();
    let pool = pair([SLOT, SECOND], NodeOperations::SkipAll);
    let resolved = ResolvedClaim {
        claim: ClaimRef {
            namespace: NAMESPACE.into(),
            name: "a".into(),
            uid: "a".into(),
        },
        devices: vec![AllocatedDevice::new(
            POOL.parse().unwrap(),
            SLOT.parse().unwrap(),
            Some("fabric".into()),
        )],
    };
    let check = async move {
        assert!(
            pool.validate_attachment(&client, &resolved, |_| async {
                panic!("unexpected backend read")
            })
            .await
            .is_err()
        );
    };
    let script = async { assert!(handle.next_request().await.is_none()) };
    tokio::join!(check, script);
}

#[tokio::test]
async fn unknown_allocation_cannot_select_a_backend() {
    let root = Utf8TempDir::new().unwrap();
    let (service, mut handle) = worker_for(root.path(), Deployment::Multi);
    let mut unknown = claim(0, "a");
    unknown.allocation_results_mut().unwrap()[0].device = "slot-2".into();
    let script = async move {
        let get = respond(&mut handle, 200, &unknown).await;
        assert!(get.uri().path().ends_with("/resourceclaims/a"));
        assert!(handle.next_request().await.is_none());
    };
    let run = async move {
        let request = tonic::Request::new(dra::v1::NodePrepareResourcesRequest {
            claims: vec![named("a")],
        });
        service
            .node_prepare_resources(request)
            .await
            .unwrap()
            .into_inner()
    };
    let response = tokio::join!(run, script).0;
    assert!(!response.claims["a"].error.is_empty());
    assert!(response.claims["a"].devices.is_empty());
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn worker_batch_isolates_stale_epochs_and_cleanup() {
    let root = Utf8TempDir::new().unwrap();
    let root = root.path();
    let claims = [marked(0, "a", true).await, marked(1, "b", true).await];
    let mut stale = owned(0, "a", false);
    stale.metadata_mut().uid = Some("later".into());
    for invalid in [Some(stale), Some(owned(1, "b", false)), None] {
        let (service, mut handle) = worker_for(root, Deployment::Multi);
        let script = async {
            // Resolve the batch, then recheck each allocation around its backend read.
            for claim in &claims {
                let get = respond(&mut handle, 200, claim).await;
                assert!(
                    get.uri()
                        .path()
                        .ends_with(&format!("/resourceclaims/{}", claim.name_any()))
                );
            }
            for (i, claim) in claims.iter().enumerate() {
                respond(&mut handle, 200, claim).await;
                let map = owned(i, &claim.name_any(), false);
                let observed = if i == 0 {
                    invalid.as_ref().unwrap_or(&map)
                } else {
                    &map
                };
                let get = respond(&mut handle, 200, observed).await;
                assert_eq!(get.uri().path(), map_path(i));
                if invalid.is_none() || i == 1 {
                    respond(&mut handle, 200, claim).await;
                }
            }
            drop(handle);
        };
        let request = tonic::Request::new(dra::v1::NodePrepareResourcesRequest {
            claims: vec![named("a"), named("b")],
        });
        let results = tokio::join!(script, service.node_prepare_resources(request))
            .1
            .unwrap()
            .into_inner()
            .claims;
        for (index, uid) in ["a", "b"].into_iter().enumerate() {
            let response = &results[uid];
            if index == 0 && invalid.is_some() {
                assert!(!response.error.is_empty() && response.devices.is_empty());
                assert!(!root.join("dra-device-metadata/a").exists());
                assert!(
                    !root
                        .join("cdi/fabric.example.com_metadata_a_fabric.json")
                        .exists()
                );
                continue;
            }
            assert!(response.error.is_empty(), "{}", response.error);
            assert!(
                response
                    .devices
                    .iter()
                    .any(|d| d.cdi_device_ids == [format!("{DRIVER}/metadata={uid}_fabric")])
            );
            let metadata = assert_attached(root, uid);
            assert_eq!(metadata["metadata"]["name"], uid);
            assert_eq!(
                metadata["requests"][0]["devices"][0]["name"],
                PAIR[index].device
            );
        }
    }
    let (service, handle) = worker_for(root, Deployment::Multi);
    drop(handle);
    let request = tonic::Request::new(dra::v1::NodeUnprepareResourcesRequest {
        claims: vec![named("a")],
    });
    let result = service
        .node_unprepare_resources(request)
        .await
        .unwrap()
        .into_inner();
    assert!(result.claims["a"].error.is_empty());
    assert!(!root.join("dra-device-metadata/a").exists());
    assert!(
        !root
            .join("cdi/fabric.example.com_metadata_a_fabric.json")
            .exists()
    );
    assert_attached(root, "b");
}

k8s_openapi::k8s_if_ge_1_37! {
    #[tokio::test]
    async fn each_controller_only_result_needs_wildcard_skip() {
        for valid in [false, true] {
            let mut a = marked(0, "a", true).await;
            let mut b = marked(1, "b", true).await;
            a.allocation_results_mut().unwrap()[0].skip_node_operations =
                valid.then(|| vec!["*".into()]);
            b.allocation_results_mut().unwrap()[0].skip_node_operations = Some(vec!["*".into()]);
            let (client, mut handle) = mock_kube_client();
            let run = async move {
                Layout::new(Deployment::Multi, NodeOperations::SkipAll)?
                    .reconcile(&client)
                    .await
            };
            let api = async {
                reads(&mut handle, &[owned(0, "a", false), owned(1, "b", false)]).await;
                list(&mut handle, vec![a, b]).await;
                assert!(handle.next_request().await.is_none());
            };
            let result = tokio::join!(run, api).0;
            if valid {
                result.unwrap();
            } else {
                let error = result.unwrap_err();
                assert!(error.to_string().contains("invalid fabric allocation"));
            }
        }
    }
}
