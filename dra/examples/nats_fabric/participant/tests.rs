use camino_tempfile::Utf8TempDir;
use k8s_openapi::api::apps::v1 as appsv1;
use k8s_openapi::api::batch::v1 as batchv1;
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;
use k8s_openapi::apimachinery::pkg::runtime;
use kube::Resource as _;

use k8s_device_plugin_dra_controller::TimeExt as _;
use k8s_device_plugin_test::kube_mock;
use k8s_device_plugin_test::kube_mock::mock_kube_client;

use super::*;

mod candidates;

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
            "allocationEpoch": "store:1"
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
    assert_eq!(epoch, "store:1");
    assert!(validate(&skip, &current).is_err());
    assert!(
        pair.current(&required, &current, "fabric-a-left", "other")
            .is_err()
    );
    assert!(
        pair.current(&required, &current, "fabric-a-right", "pod")
            .is_err()
    );
    let mut ambiguous = current.clone();
    ambiguous.status.as_mut().unwrap().reserved_for = Some(vec![
        reservation("fabric-a-left", "pod"),
        reservation("fabric-a-right", "pod"),
    ]);
    assert!(validate(&required, &ambiguous).is_err());
    let mut other = current.clone();
    other.metadata_mut().namespace = Some(SECOND.into());
    assert!(validate(&required, &other).is_err());
    let mut stale = current.clone();
    stale.metadata_mut().uid = Some("different".into());
    assert!(validate(&required, &stale).is_err());
    k8s_openapi::k8s_if_ge_1_37! {
        let mut central = current.clone();
        central.allocation_results_mut().unwrap()[0].skip_node_operations = Some(vec!["*".into()]);
        assert!(validate(&required, &central).is_err());
        assert!(validate(&skip, &central).is_ok());
    }
    let mut missing = current;
    missing.status.as_mut().unwrap().devices.as_mut().unwrap()[0].data = None;
    assert!(validate(&required, &missing).is_err());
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
    let owner = Owner::try_from(&claim()).unwrap();
    let arrival = Arrival {
        version: 1,
        pod_uid: "pod".into(),
        claim_uid: owner.uid.clone(),
        epoch: "store:1".into(),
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
    let pod = corev1::Pod {
        metadata: metav1::ObjectMeta {
            uid: Some("pod".into()),
            ..default()
        },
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
        ..default()
    };
    let eligible = |pod: &corev1::Pod| Arrival::from_pod(pod, &owner, "store:1").is_some();
    assert!(eligible(&pod));
    assert!(Arrival::from_pod(&pod, &owner, "store:2").is_none());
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
    let mut replaced = pod;
    replaced.metadata_mut().uid = Some("replacement".into());
    assert!(!eligible(&replaced));
}

#[test]
fn separate_workload_permissions() {
    let mut owner = Owner::try_from(&claim()).unwrap();
    let set = Workloads::Stateful.select(&owner).unwrap();
    assert_eq!(set.name, "fabric-set");
    assert_eq!(set.pods.index("fabric-set-2"), Some(2));
    assert_eq!(set.pods.index("fabric-set-3"), None);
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
        assert!(job.pods.index(bad).is_none());
    }
    owner.name = "fabric-c".into();
    assert!(Workloads::WithJob.select(&owner).is_none());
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
    consumer_with_key(
        workload,
        name,
        uid,
        Some(parent.clone()),
        KeyPair::new_user().public_key(),
    )
}

pub(crate) fn consumer_with_key(
    workload: Workload,
    name: &str,
    uid: &str,
    parent: Option<metav1::OwnerReference>,
    key: String,
) -> corev1::Pod {
    let arrival = Arrival {
        version: 1,
        pod_uid: uid.into(),
        claim_uid: "claim".into(),
        epoch: "store:1".into(),
        key,
    };
    corev1::Pod {
        metadata: metav1::ObjectMeta {
            namespace: Some(workload.namespace.into()),
            name: Some(name.into()),
            uid: Some(uid.into()),
            owner_references: parent.map(|reference| vec![reference]),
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

async fn expect_get(
    api: &mut kube_mock::MockKubeHandle,
    path: &str,
    status: u16,
    body: &impl Serialize,
) {
    let request = kube_mock::respond(api, status, body).await;
    assert_eq!(request.method(), http::Method::GET);
    assert_eq!(request.uri().path(), path);
}

#[tokio::test]
async fn stale_claim_stops_before_parent_or_pod_reads() {
    let installation = Installation::new(Workloads::Stateful, NodeOperations::Required).unwrap();
    for case in ["missing", "replaced", "pending", "wrong-epoch"] {
        let mut claim = claim();
        let owner = Owner::try_from(&claim).unwrap();
        claim.status.as_mut().unwrap().reserved_for =
            Some(vec![reservation("fabric-set-0", "pod")]);
        let status = &mut claim.status.as_mut().unwrap().devices.as_mut().unwrap()[0];
        match case {
            "replaced" => claim.metadata_mut().uid = Some("replacement".into()),
            "pending" => status.conditions.as_mut().unwrap()[0].status = "False".into(),
            "wrong-epoch" => status.data.as_mut().unwrap().0["allocationEpoch"] = "old".into(),
            _ => {}
        }
        let (client, mut api) = mock_kube_client();
        let record = protocol::active_record(&client, &installation, &owner);
        let serve = async {
            let path = "/apis/resource.k8s.io/v1/namespaces/fabric-example/resourceclaims/fabric-a";
            if case == "missing" {
                expect_get(&mut api, path, 404, &kube_mock::not_found()).await;
            } else {
                expect_get(&mut api, path, 200, &claim).await;
            }
            drop(api);
        };
        let (result, ()) = tokio::join!(members(&client, &record, &owner), serve);
        if case == "wrong-epoch" {
            assert_eq!(
                result.unwrap_err().to_string(),
                "inconsistent fabric status"
            );
        } else {
            assert!(result.unwrap().members().is_empty());
        }
    }
}

#[tokio::test]
async fn named_parent_and_reserved_only_with_fresh_identity() {
    let installation = Installation::new(Workloads::WithJob, NodeOperations::Required).unwrap();
    let set = MANAGED[0];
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
        "deleting",
        "template",
        "unbound",
        "wrong-name",
        "wrong-namespace",
    ] {
        let mut pod = consumer(set, name, "pod", &parent.controller_owner_ref(&()).unwrap());
        match case {
            "replaced" => {
                pod.metadata_mut().owner_references.as_mut().unwrap()[0].uid = "old".into()
            }
            "terminal" => pod.status.as_mut().unwrap().phase = Some("Succeeded".into()),
            "stale" => pod.metadata_mut().uid = Some("other".into()),
            "deleting" => pod.metadata_mut().deletion_timestamp = Some(metav1::Time::now()),
            "template" => {
                pod.spec.as_mut().unwrap().resource_claims.as_mut().unwrap()[0]
                    .resource_claim_template_name = Some("other".into())
            }
            "unbound" => pod.spec.as_mut().unwrap().node_name = None,
            "wrong-name" => pod.metadata_mut().name = Some("fabric-set-1".into()),
            "wrong-namespace" => pod.metadata_mut().namespace = Some(SECOND.into()),
            "account" => pod.spec.as_mut().unwrap().service_account_name = Some("default".into()),
            _ => {}
        }
        let (client, mut api) = mock_kube_client();
        let serve = async {
            expect_get(
                &mut api,
                "/apis/resource.k8s.io/v1/namespaces/fabric-example/resourceclaims/fabric-a",
                200,
                &claim,
            )
            .await;
            expect_get(
                &mut api,
                "/apis/apps/v1/namespaces/fabric-example/statefulsets/fabric-set",
                200,
                &parent,
            )
            .await;
            let path = "/api/v1/namespaces/fabric-example/pods/fabric-set-0";
            if case == "forbidden" {
                let status = kube::core::Status::failure("denied", "Forbidden").with_code(403);
                expect_get(&mut api, path, 403, &status).await;
            } else {
                expect_get(&mut api, path, 200, &pod).await;
            }
            drop(api);
        };
        let record = protocol::active_record(&client, &installation, &owner);
        let (result, ()) = tokio::join!(members(&client, &record, &owner), serve);
        if case == "forbidden" {
            assert!(result.is_err());
        } else {
            assert_eq!(
                result.unwrap().members().contains_key("pod"),
                case == "current"
            );
        }
    }
}

#[tokio::test]
async fn job_requires_a_live_parent_and_one_accepted_attempt_per_index() {
    let installation = Installation::new(Workloads::WithJob, NodeOperations::Required).unwrap();
    let job = MANAGED[1];
    let mut claim = claim();
    claim.metadata_mut().namespace = Some(SECOND.into());
    let owner = Owner::try_from(&claim).unwrap();
    let attempts = [("fabric-job-0-abc", "first"), ("fabric-job-0-def", "retry")];
    claim.status.as_mut().unwrap().reserved_for =
        Some(attempts.map(|(n, u)| reservation(n, u)).into());
    for case in ["concurrent", "retry", "wrong-index", "completed"] {
        let mut parent = batchv1::Job {
            metadata: metav1::ObjectMeta {
                name: Some(job.name.into()),
                namespace: Some(SECOND.into()),
                uid: Some("job".into()),
                ..default()
            },
            ..default()
        };
        if case == "completed" {
            parent.status = Some(batchv1::JobStatus {
                completion_time: Some(metav1::Time::now()),
                ..default()
            });
        }
        let (client, mut api) = mock_kube_client();
        let record = protocol::active_record(&client, &installation, &owner);
        let serve = async {
            expect_get(
                &mut api,
                "/apis/resource.k8s.io/v1/namespaces/fabric-second/resourceclaims/fabric-a",
                200,
                &claim,
            )
            .await;
            expect_get(
                &mut api,
                "/apis/batch/v1/namespaces/fabric-second/jobs/fabric-job",
                200,
                &parent,
            )
            .await;
            if case != "completed" {
                for (name, uid) in attempts {
                    let mut pod =
                        consumer(job, name, uid, &parent.controller_owner_ref(&()).unwrap());
                    if uid == "first" && case != "concurrent" {
                        pod.status.as_mut().unwrap().phase = Some("Failed".into());
                    }
                    if case == "wrong-index" {
                        pod.metadata_mut().annotations = None;
                    }
                    expect_get(
                        &mut api,
                        &format!("/api/v1/namespaces/fabric-second/pods/{name}"),
                        200,
                        &pod,
                    )
                    .await;
                }
            }
            drop(api);
        };
        let (result, ()) = tokio::join!(members(&client, &record, &owner), serve);
        let observation = result.unwrap();
        if case == "retry" {
            assert_eq!(observation.members().len(), 1);
            assert!(observation.members().contains_key("retry"));
        } else {
            assert!(observation.members().is_empty());
        }
    }
}
