use k8s_openapi::apimachinery::pkg::runtime;

use k8s_device_plugin_dra::ClaimResolver;
use k8s_device_plugin_test::kube_mock;

use super::*;

fn local() -> resourcev1::ResourceClaim {
    let mut claim = kube_mock::resource_claim(
        "generated",
        NAMESPACE,
        "local-uid",
        Some(kube_mock::allocated_claim_status(
            DRIVER,
            "endpoint/worker-a",
            "nic",
            "nic",
        )),
    );
    claim.metadata_mut().resource_version = Some("42".into());
    claim.metadata_mut().owner_references = Some(vec![metav1::OwnerReference {
        api_version: "v1".into(),
        kind: "Pod".into(),
        name: "member-a".into(),
        uid: "pod-a".into(),
        controller: Some(true),
        ..default()
    }]);
    claim.status.as_mut().unwrap().reserved_for =
        Some(vec![resourcev1::ResourceClaimConsumerReference {
            resource: "pods".into(),
            name: "member-a".into(),
            uid: "pod-a".into(),
            api_group: None,
        }]);
    let allocation = claim.allocation_mut().unwrap();
    allocation.allocation_timestamp = Some(metav1::Time::from_second(1).unwrap());
    allocation.node_selector = Some(corev1::NodeSelector {
        node_selector_terms: vec![corev1::NodeSelectorTerm {
            match_fields: Some(vec![corev1::NodeSelectorRequirement {
                key: "metadata.name".into(),
                operator: "In".into(),
                values: Some(vec!["worker-a".into()]),
            }]),
            ..default()
        }],
    });
    let results = allocation
        .devices
        .as_mut()
        .unwrap()
        .results
        .as_mut()
        .unwrap();
    results[0].binding_conditions = Some(vec![PROGRAMMED.into()]);
    results[0].binding_failure_conditions = Some(vec![FAILED.into()]);
    results.push(resourcev1::DeviceRequestAllocationResult {
        driver: DRIVER.into(),
        pool: "endpoint/worker-a".into(),
        request: "accelerator".into(),
        device: "accelerator".into(),
        ..default()
    });
    claim
}

fn resolve(claim: &resourcev1::ResourceClaim) -> Option<Observation> {
    Observation::resolve(
        "member-a",
        "pod-a",
        &PodBinding::Unbound,
        "generated",
        claim,
    )
}

#[tokio::test]
async fn planning_matches_the_resolvers_driver_and_request_scopes() {
    let mut claim = local();
    let config = |driver: &str, requests, source: &str| resourcev1::DeviceAllocationConfiguration {
        opaque: Some(resourcev1::OpaqueDeviceConfiguration {
            driver: driver.into(),
            parameters: runtime::RawExtension(json::json!({"profile": "local"})),
        }),
        requests,
        source: source.into(),
    };
    let devices = claim.allocation_mut().unwrap().devices.as_mut().unwrap();
    devices.config = Some(vec![
        config(DRIVER, Some(vec!["nic".into()]), "FromClass"),
        config("other.example.com", None, "FromClass"),
        config(DRIVER, None, "FromClaim"),
    ]);
    let planned = resolve(&claim).unwrap();
    let (client, mut handle) = kube_mock::mock_kube_client();
    let resolver = ClaimResolver::new(client, DRIVER.parse().unwrap());
    let identity = ClaimRef {
        namespace: NAMESPACE.into(),
        name: "generated".into(),
        uid: "local-uid".into(),
    };
    let (resolved, _) = tokio::join!(
        resolver.resolve(&identity),
        kube_mock::respond(&mut handle, 200, &claim)
    );
    assert_eq!(planned.devices, resolved.unwrap().devices);
    let [nic, accelerator] = planned.devices.as_slice() else {
        panic!("expected both local devices");
    };
    assert!(
        nic.opaque_configs()
            .map(|entry| entry.source.as_str())
            .eq(["FromClass", "FromClaim"])
    );
    assert!(
        accelerator
            .opaque_configs()
            .map(|entry| entry.source.as_str())
            .eq(["FromClaim"])
    );
}

#[test]
fn allocation_and_pod_evidence_are_both_required() {
    let claim = local();
    let original = resolve(&claim).unwrap();
    assert_eq!(original.endpoint.node, "worker-a");
    assert!(
        Observation::resolve(
            "member-a",
            "pod-a",
            &PodBinding::Bound {
                node_name: "worker-b".into()
            },
            "generated",
            &claim
        )
        .is_none()
    );
    let changes: &[fn(&mut resourcev1::ResourceClaim)] = &[
        |c| c.metadata_mut().uid = None,
        |c| c.metadata_mut().name = Some("other".into()),
        |c| c.metadata_mut().namespace = Some("other".into()),
        |c| c.metadata_mut().resource_version = None,
        |c| c.metadata_mut().deletion_timestamp = Some(metav1::Time::now()),
        |c| c.owner_references_mut()[0].uid = "other".into(),
        |c| c.owner_references_mut()[0].controller = None,
        |c| {
            let parent = c.owner_references()[0].clone();
            c.owner_references_mut().push(parent);
        },
        |c| c.status.as_mut().unwrap().reserved_for = None,
        |c| c.status.as_mut().unwrap().reserved_for.as_mut().unwrap()[0].uid = "other".into(),
        |c| c.allocation_mut().unwrap().node_selector = None,
        |c| {
            c.allocation_mut()
                .unwrap()
                .node_selector
                .as_mut()
                .unwrap()
                .node_selector_terms
                .push(default())
        },
        |c| c.allocation_mut().unwrap().allocation_timestamp = None,
        |c| c.allocation_results_mut().unwrap()[0].driver = "other".into(),
        |c| c.allocation_results_mut().unwrap()[1].pool = POOL.into(),
        |c| c.allocation_results_mut().unwrap()[0].request = "accelerator".into(),
        |c| c.allocation_results_mut().unwrap()[1].device = "nic".into(),
        |c| c.allocation_results_mut().unwrap()[0].binding_conditions = None,
        |c| c.allocation_results_mut().unwrap()[0].binding_failure_conditions = None,
        |c| c.allocation_results_mut().unwrap()[1].admin_access = Some(true),
        |c| c.allocation_results_mut().unwrap()[0].share_id = Some("share".into()),
        |c| {
            c.allocation_mut()
                .unwrap()
                .devices
                .as_mut()
                .unwrap()
                .results
                .as_mut()
                .unwrap()
                .pop();
        },
    ];
    for mutate in changes {
        let mut invalid = claim.clone();
        mutate(&mut invalid);
        assert!(resolve(&invalid).is_none(), "{invalid:?}");
    }
    let mut replacement = claim;
    replacement.metadata_mut().uid = Some("replacement".into());
    assert_ne!(resolve(&replacement).unwrap(), original);
}

#[test]
fn generated_claim_requires_exact_template_and_resolved_alias() {
    let mut claims = BTreeMap::from([("fabric".into(), PodClaim::Direct("shared".into()))]);
    for local in [
        PodClaim::Direct("untrusted".into()),
        PodClaim::Template {
            template: "other".into(),
            claim: Some("local".into()),
        },
        PodClaim::Template {
            template: "local".into(),
            claim: None,
        },
    ] {
        claims.insert("local".into(), local);
        assert_eq!(generated(&claims), None);
    }
    claims.insert(
        "local".into(),
        PodClaim::Template {
            template: "local".into(),
            claim: Some("generated".into()),
        },
    );
    assert_eq!(generated(&claims), Some("generated"));
}

#[tokio::test]
async fn lost_programming_reply_recovers_only_the_exact_pair_and_epoch() {
    use http_body_util::BodyExt as _;
    use kube::client;

    let (client, mut handle) = kube_mock::mock_kube_client();
    let slot = fabric(NodeOperations::Required).unwrap();
    let snapshot = |counter| {
        Backend::from_map(
            &client,
            SINGLE,
            &slot,
            crate::tests::active("shared", counter),
        )
        .unwrap()
    };
    let mut backend = snapshot(1);
    let a = resolve(&local()).unwrap();
    let mut b = resolve(&local()).unwrap();
    b.endpoint.node = "worker-b".into();
    b.endpoint.uid = "pod-b".into();
    b.endpoint.pod = "member-b".into();
    b.endpoint.claim.uid = "local-b".into();
    b.endpoint.claim.name = "generated-b".into();
    let plan = Routes::new(&backend, [&a, &b]).unwrap();
    backend
        .map
        .data
        .as_mut()
        .unwrap()
        .insert(ROUTES.into(), json::to_string(&plan).unwrap());
    let state = backend.state().clone();
    let switch = async {
        let (put, send) = handle.next_request().await.unwrap();
        assert_eq!(put.method(), http::Method::PUT);
        let bytes = put.into_body().collect().await.unwrap().to_bytes();
        let mut stored = json::from_slice::<corev1::ConfigMap>(&bytes).unwrap();
        assert_eq!(stored.resource_version().unwrap(), "store-rv");
        stored.metadata_mut().resource_version = Some("committed".into());
        send.send_response(
            http::Response::builder()
                .status(504)
                .body(client::Body::empty())
                .unwrap(),
        );
        kube_mock::respond(&mut handle, 200, &stored).await;
    };
    let restart = async {
        assert!(backend.commit(state).await.is_err());
        Backend::read(&client, SINGLE, &slot).await.unwrap()
    };
    let ((), confirmed) = tokio::join!(switch, restart);
    let recovered = routes(&confirmed).unwrap().unwrap();
    assert_eq!(recovered, plan);
    assert!(recovered.current(&confirmed, [&a, &b]));
    assert!(!recovered.current(&snapshot(2), [&a, &b]));
    // Same Pod, claim UID, device, node and even second-resolution timestamp.
    b.version = "43".into();
    assert!(!recovered.current(&confirmed, [&a, &b]));
}
