use camino_tempfile::Utf8TempDir;
use k8s_openapi::apimachinery::pkg::runtime;
use kube::client;

use k8s_device_plugin_dra_controller::TimeExt as _;
use k8s_device_plugin_test::kube_mock;
use k8s_device_plugin_test::kube_mock::mock_kube_client;

use super::*;

fn claim() -> resourcev1::ResourceClaim {
    let mut status = kube_mock::allocated_claim_status(DRIVER, POOL, SLOT, "fabric");
    status.reserved_for = Some(vec![resourcev1::ResourceClaimConsumerReference {
        name: "fabric-a-left".into(),
        uid: "pod".into(),
        resource: "pods".into(),
        ..default()
    }]);
    let condition = |name: &str, value: &str| metav1::Condition {
        type_: format!("{DRIVER}/{name}"),
        status: value.into(),
        last_transition_time: metav1::Time::now(),
        observed_generation: None,
        message: String::new(),
        reason: "Provisioned".into(),
    };
    status.devices = Some(vec![resourcev1::AllocatedDeviceStatus {
        driver: DRIVER.into(),
        pool: POOL.into(),
        device: SLOT.into(),
        conditions: Some(vec![
            condition("Ready", "True"),
            condition("Failed", "False"),
        ]),
        data: Some(runtime::RawExtension(json::json!({
            "fabricID": "claim",
            "allocationEpoch": "slot:7"
        }))),
        ..default()
    }]);
    let mut claim = kube_mock::resource_claim("fabric-a", FIRST, "claim", Some(status));
    let result = &mut claim.allocation_results_mut().unwrap()[0];
    result.binding_conditions = Some(vec!["fabric.example.com/Ready".into()]);
    result.binding_failure_conditions = Some(vec!["fabric.example.com/Failed".into()]);
    claim
}

#[test]
fn init_checks_reservation_ready_epoch_device_and_policy() {
    let pair = PAIRS[0];
    let required = Installation::new(Workloads::Fixed, NodeOperations::Required)
        .unwrap()
        .pool;
    let skip = Installation::new(Workloads::Fixed, NodeOperations::SkipAll)
        .unwrap()
        .pool;
    let current = claim();
    let validate = |pool: &FabricPool, claim: &resourcev1::ResourceClaim| {
        pair.current(pool, claim, "fabric-a-left", "pod")
    };
    let (owner, device, epoch) = validate(&required, &current).unwrap();
    assert_eq!(epoch, "slot:7");
    assert!(validate(&skip, &current).is_err());
    assert!(
        pair.current(&required, &current, "fabric-a-left", "other")
            .is_err()
    );
    assert!(
        pair.current(&required, &current, "fabric-a-right", "pod")
            .is_err()
    );
    let mut other = current.clone();
    other.metadata_mut().namespace = Some(SECOND.into());
    assert!(validate(&required, &other).is_err());
    let mut stale = current.clone();
    stale.metadata_mut().uid = Some("different".into());
    assert!(validate(&required, &stale).is_err());
    let mut missing = current.clone();
    missing.status.as_mut().unwrap().devices.as_mut().unwrap()[0].data = None;
    assert!(validate(&required, &missing).is_err());
    k8s_openapi::k8s_if_ge_1_37! {
        let mut central = current;
        central.allocation_results_mut().unwrap()[0].skip_node_operations = Some(vec!["*".into()]);
        assert!(validate(&required, &central).is_err());
        assert!(validate(&skip, &central).is_ok());
    }
    let doc = json::json!({
        "apiVersion": "metadata.resource.k8s.io/v1beta1",
        "kind": "DeviceMetadata",
        "metadata": {"name": "fabric-a", "uid": "claim", "namespace": FIRST},
        "requests": [{
            "name": "fabric",
            "devices": [{"driver": DRIVER, "pool": POOL, "name": SLOT}]
        }]
    });
    let bytes = json::to_vec(&doc).unwrap();
    mount(&bytes, &owner, &device).unwrap();
    assert!(mount(&bytes, &owner, "slot-1").is_err());
}

#[test]
fn arrival_exposes_only_public_data_and_requires_current_init_success() {
    let dir = Utf8TempDir::new().unwrap();
    let path = dir.path().join("seed");
    let key = generate(&path).unwrap();
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let seed = fs::read_to_string(&path).unwrap();
    assert_eq!(KeyPair::from_seed(&seed).unwrap().public_key(), key);
    assert!(!valid_key(&seed));
    assert_eq!(fs::read_to_string(&path).unwrap(), seed);
    fs::write(&path, "incomplete").unwrap();
    let replacement = generate(&path).unwrap();
    assert_ne!(replacement, key);
    assert_eq!(
        KeyPair::from_seed(&fs::read_to_string(&path).unwrap())
            .unwrap()
            .public_key(),
        replacement
    );
    let pair = PAIRS[0];
    let owner = Owner::try_from(&claim()).unwrap();
    let arrival = Arrival {
        version: 1,
        pod_uid: "pod".into(),
        claim_uid: owner.uid.clone(),
        epoch: "slot:7".into(),
        key,
    };
    let message = json::to_string(&arrival).unwrap();
    assert!(!message.contains(&seed));
    assert_eq!(
        json::from_str::<json::Value>(&message)
            .unwrap()
            .as_object()
            .unwrap()
            .len(),
        5
    );
    let name = "fabric-a-left";
    let mut pod = corev1::Pod {
        metadata: metav1::ObjectMeta {
            namespace: Some(FIRST.into()),
            name: Some(name.into()),
            uid: Some("pod".into()),
            ..default()
        },
        spec: Some(corev1::PodSpec {
            node_name: Some("worker".into()),
            service_account_name: Some(pair.name.into()),
            resource_claims: Some(vec![corev1::PodResourceClaim {
                name: "fabric".into(),
                resource_claim_name: Some(pair.claim.into()),
                ..default()
            }]),
            ..default()
        }),
        status: Some(corev1::PodStatus {
            phase: Some("Running".into()),
            init_container_statuses: Some(vec![corev1::ContainerStatus {
                name: "arrive".into(),
                state: Some(corev1::ContainerState {
                    terminated: Some(corev1::ContainerStateTerminated {
                        message: Some(message),
                        ..default()
                    }),
                    ..default()
                }),
                ..default()
            }]),
            ..default()
        }),
    };
    let eligible =
        |pod: &corev1::Pod| Arrival::from_pod(pod, pair, name, &owner, "slot:7").is_some();
    assert!(eligible(&pod));
    assert!(Arrival::from_pod(&pod, pair, name, &owner, "slot:6").is_none());
    let mut failed = pod.clone();
    failed
        .status
        .as_mut()
        .unwrap()
        .init_container_statuses
        .as_mut()
        .unwrap()[0]
        .state
        .as_mut()
        .unwrap()
        .terminated
        .as_mut()
        .unwrap()
        .exit_code = 1;
    assert!(!eligible(&failed));
    let mut replaced = pod.clone();
    replaced.metadata_mut().uid = Some("replacement".into());
    assert!(!eligible(&replaced));
    let mut unauthorized = pod.clone();
    unauthorized.spec.as_mut().unwrap().service_account_name = Some("default".into());
    assert!(!eligible(&unauthorized));
    pod.metadata_mut().deletion_timestamp = Some(metav1::Time::now());
    assert!(!eligible(&pod));
}

#[test]
fn separate_workload_permissions_and_reservation_bounds() {
    let mut owner = Owner::try_from(&claim()).unwrap();
    let set = Workloads::Stateful.select(&owner).unwrap();
    assert_eq!(set.name, "fabric-set");
    assert_eq!(set.index("fabric-set-2"), Some(2));
    assert_eq!(set.index("fabric-set-3"), None);
    assert_eq!(Workloads::Fixed.select(&owner).unwrap().name, "fabric-a");
    owner.namespace = SECOND.into();
    assert!(Workloads::Stateful.select(&owner).is_none());
    let job = Workloads::WithJob.select(&owner).unwrap();
    for bad in [
        "fabric-job-0-../x",
        "fabric-job-0-",
        "fabric-job-2-xyz",
        "other-0-xyz",
    ] {
        assert!(job.index(bad).is_none());
    }
    owner.name = "fabric-c".into();
    assert!(Workloads::WithJob.select(&owner).is_none());
    let mut claim = claim();
    let good = reservation("fabric-set-0", "key");
    let wrong = reservation("fabric-set-1", "key");
    let mut check = |refs| {
        claim.status.as_mut().unwrap().reserved_for = Some(refs);
        set.reservations(&claim)
    };
    assert!(check(vec![good.clone(), wrong]).unwrap().is_empty());
    assert!(check(vec![good.clone(), good.clone()]).unwrap().is_empty());
    assert!(check(vec![good; 257]).is_err());
}

fn reservation(name: &str, uid: &str) -> resourcev1::ResourceClaimConsumerReference {
    resourcev1::ResourceClaimConsumerReference {
        name: name.into(),
        uid: uid.into(),
        resource: "pods".into(),
        ..default()
    }
}

fn consumer(
    workload: Workload,
    name: &str,
    uid: &str,
    parent: &metav1::OwnerReference,
) -> corev1::Pod {
    let arrival = Arrival {
        version: 1,
        pod_uid: uid.into(),
        claim_uid: "claim".into(),
        epoch: "slot:7".into(),
        key: KeyPair::new_user().public_key(),
    };
    corev1::Pod {
        metadata: metav1::ObjectMeta {
            namespace: Some(workload.namespace.into()),
            name: Some(name.into()),
            uid: Some(uid.into()),
            owner_references: Some(vec![parent.clone()]),
            annotations: Some(BTreeMap::from([(
                "batch.kubernetes.io/job-completion-index".into(),
                "0".into(),
            )])),
            ..default()
        },
        spec: Some(corev1::PodSpec {
            node_name: Some("worker".into()),
            service_account_name: Some(workload.name.into()),
            resource_claims: Some(vec![corev1::PodResourceClaim {
                name: "fabric".into(),
                resource_claim_name: Some(workload.claim.into()),
                ..default()
            }]),
            ..default()
        }),
        status: Some(corev1::PodStatus {
            phase: Some("Running".into()),
            init_container_statuses: Some(vec![corev1::ContainerStatus {
                name: "arrive".into(),
                state: Some(corev1::ContainerState {
                    terminated: Some(corev1::ContainerStateTerminated {
                        message: Some(json::to_string(&arrival).unwrap()),
                        ..default()
                    }),
                    ..default()
                }),
                ..default()
            }]),
            ..default()
        }),
    }
}

#[tokio::test]
async fn named_parent_and_reserved_only_with_fresh_identity() {
    let [set, job] = MANAGED;
    let parent = appsv1::StatefulSet {
        metadata: metav1::ObjectMeta {
            name: Some(set.name.into()),
            namespace: Some(FIRST.into()),
            uid: Some("set".into()),
            ..default()
        },
        ..default()
    };
    let mut claim = claim();
    let name = "fabric-set-0";
    claim.status.as_mut().unwrap().reserved_for = Some(vec![
        reservation(name, "pod"),
        reservation("fabric-set-3", "extra"),
        reservation("../bad", "bad"),
    ]);
    let owner = Owner::try_from(&claim).unwrap();
    for case in [
        "current",
        "replaced",
        "terminal",
        "stale",
        "forbidden",
        "account",
    ] {
        let mut pod = consumer(set, name, "pod", &parent.controller_owner_ref(&()).unwrap());
        match case {
            "replaced" => {
                pod.metadata_mut().owner_references.as_mut().unwrap()[0].uid = "old".into()
            }
            "terminal" => pod.status.as_mut().unwrap().phase = Some("Succeeded".into()),
            "stale" => pod.metadata_mut().uid = Some("other".into()),
            "account" => pod.spec.as_mut().unwrap().service_account_name = Some("default".into()),
            _ => {}
        }
        let (client, mut api) = mock_kube_client();
        let serve = async {
            for (path, body) in [
                (
                    "/apis/apps/v1/namespaces/fabric-example/statefulsets/fabric-set",
                    json::to_vec(&parent).unwrap(),
                ),
                (
                    "/api/v1/namespaces/fabric-example/pods/fabric-set-0",
                    json::to_vec(&pod).unwrap(),
                ),
            ] {
                let (req, send) = api.next_request().await.unwrap();
                assert_eq!(req.method(), http::Method::GET);
                assert_eq!(req.uri().path(), path);
                let response = if case == "forbidden" && path.contains("/pods/") {
                    let status = kube::core::Status::failure("denied", "Forbidden").with_code(403);
                    http::Response::builder()
                        .status(403)
                        .body(client::Body::from(json::to_vec(&status).unwrap()))
                        .unwrap()
                } else {
                    http::Response::new(client::Body::from(body))
                };
                send.send_response(response);
            }
        };
        let (result, ()) = tokio::join!(set.roster(&client, &claim, &owner, "slot:7"), serve);
        if case == "forbidden" {
            assert!(result.is_err());
        } else {
            assert_eq!(result.unwrap().keys.contains_key("pod"), case == "current");
        }
    }
    let parent = batchv1::Job {
        metadata: metav1::ObjectMeta {
            name: Some(job.name.into()),
            namespace: Some(SECOND.into()),
            uid: Some("job".into()),
            ..default()
        },
        ..default()
    };
    claim.metadata_mut().namespace = Some(SECOND.into());
    let owner = Owner::try_from(&claim).unwrap();
    let attempts = [("fabric-job-0-abc", "first"), ("fabric-job-0-def", "retry")];
    claim.status.as_mut().unwrap().reserved_for =
        Some(attempts.map(|(n, u)| reservation(n, u)).into());
    let (client, mut api) = mock_kube_client();
    let serve = async {
        let (req, send) = api.next_request().await.unwrap();
        assert_eq!(
            req.uri().path(),
            "/apis/batch/v1/namespaces/fabric-second/jobs/fabric-job"
        );
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&parent).unwrap(),
        )));
        for (n, u) in attempts {
            let (req, send) = api.next_request().await.unwrap();
            assert_eq!(
                req.uri().path(),
                format!("/api/v1/namespaces/fabric-second/pods/{n}")
            );
            let pod = consumer(job, n, u, &parent.controller_owner_ref(&()).unwrap());
            send.send_response(http::Response::new(client::Body::from(
                json::to_vec(&pod).unwrap(),
            )));
        }
    };
    let (result, ()) = tokio::join!(job.roster(&client, &claim, &owner, "slot:7"), serve);
    assert!(result.unwrap().keys.is_empty());
}
