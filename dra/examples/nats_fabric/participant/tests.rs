use std::os::unix::fs::PermissionsExt as _;

use camino_tempfile::Utf8TempDir;
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;
use k8s_openapi::apimachinery::pkg::runtime;

use k8s_device_plugin_dra_controller::TimeExt as _;
use k8s_device_plugin_test::kube_mock;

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
    let required = pool(NodeOperations::Required).unwrap();
    let skip = pool(NodeOperations::SkipAll).unwrap();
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
    assert!(generate(&path).is_err());
    let seed = fs::read_to_string(&path).unwrap();
    assert_eq!(KeyPair::from_seed(&seed).unwrap().public_key(), key);
    assert!(!valid_key(&seed));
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
