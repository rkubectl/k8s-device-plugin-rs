//! Exercise the library opt-ins with the same ready slot as the strict NATS path.
use k8s_device_plugin_dra_fabric::PodBinding;
use k8s_device_plugin_dra_fabric::PodCandidates;
use k8s_device_plugin_dra_fabric::PodClaimPolicy;

use super::*;

const CLAIM: &str = "/apis/resource.k8s.io/v1/namespaces/fabric-example/resourceclaims/fabric-a";
const POD: &str = "/api/v1/namespaces/fabric-example/pods/fabric-a-left";

fn participant() -> corev1::Pod {
    let mut pod = consumer_with_key(
        PAIRS[0],
        "fabric-a-left",
        "pod",
        None,
        KeyPair::new_user().public_key(),
    );
    pod.spec
        .as_mut()
        .unwrap()
        .resource_claims
        .as_mut()
        .unwrap()
        .push(corev1::PodResourceClaim {
            name: "local".into(),
            resource_claim_template_name: Some("endpoints".into()),
            ..default()
        });
    pod.status.as_mut().unwrap().resource_claim_statuses =
        Some(vec![corev1::PodResourceClaimStatus {
            name: "local".into(),
            resource_claim_name: Some("local-abc".into()),
        }]);
    pod
}

fn add_device(claim: &mut resourcev1::ResourceClaim) {
    let mut second = claim.allocation_results().unwrap()[0].clone();
    second.device = "another-slot".into();
    claim
        .allocation_mut()
        .unwrap()
        .devices
        .as_mut()
        .unwrap()
        .results
        .as_mut()
        .unwrap()
        .push(second);
}

#[tokio::test]
async fn additional_claims_require_opt_in_and_an_exclusive_fabric_slot() {
    let installation = Installation::new(Workloads::Fixed, NodeOperations::Required).unwrap();
    let mut claim = claim();
    let owner = Owner::try_from(&claim).unwrap();
    let (client, mut api) = mock_kube_client();
    let record = protocol::active_record(&client, &installation, &owner);
    let backend = &record.backend;
    let serve = async {
        for _ in 0..2 {
            expect_get(&mut api, CLAIM, 200, &claim).await;
            expect_get(&mut api, POD, 200, &participant()).await;
        }
        add_device(&mut claim);
        expect_get(&mut api, CLAIM, 200, &claim).await;
        drop(api);
    };
    let observe = async {
        assert!(
            members(&client, &record, &owner)
                .await
                .unwrap()
                .members()
                .is_empty()
        );
        for expected in [Some("local-abc"), None] {
            let observation = PAIRS[0]
                .policy()
                .observe_with_claims(&client, backend.slot, backend, |_, claims| Some(claims))
                .await
                .unwrap();
            assert_eq!(
                observation
                    .members()
                    .get("pod")
                    .and_then(|claims| claims["local"].name()),
                expected
            );
        }
    };
    tokio::join!(serve, observe);
}

async fn candidates(
    claim: &resourcev1::ResourceClaim,
    pod: Option<&corev1::Pod>,
    policy: PodClaimPolicy,
) -> io::Result<PodCandidates> {
    let installation = Installation::new(Workloads::Fixed, NodeOperations::Required).unwrap();
    let owner = Owner::try_from(claim).unwrap();
    let (client, mut api) = mock_kube_client();
    let record = protocol::active_record(&client, &installation, &owner);
    let backend = &record.backend;
    let serve = async {
        expect_get(&mut api, CLAIM, 200, claim).await;
        if let Some(pod) = pod {
            expect_get(&mut api, POD, 200, pod).await;
        }
        drop(api);
    };
    let observe = PAIRS[0]
        .policy()
        .observe_candidates(&client, backend.slot, backend, policy);
    tokio::join!(serve, observe).1
}

#[tokio::test]
async fn unresolved_and_unbound_candidates_are_never_projected_for_access() {
    let installation = Installation::new(Workloads::Fixed, NodeOperations::Required).unwrap();
    let claim = claim();
    let owner = Owner::try_from(&claim).unwrap();
    let mut pod = participant();
    pod.status.as_mut().unwrap().phase = Some("Pending".into());
    let mut previous = None;
    for (node, generated) in [
        (None, None),
        (Some(""), Some("local-abc")),
        (Some("worker"), Some("local-abc")),
        (Some("worker"), None),
        (Some("worker"), Some("local-abc")),
    ] {
        pod.spec.as_mut().unwrap().node_name = node.map(str::to_owned);
        pod.status.as_mut().unwrap().resource_claim_statuses = generated.map(|name| {
            vec![corev1::PodResourceClaimStatus {
                name: "local".into(),
                resource_claim_name: Some(name.into()),
            }]
        });
        let current = candidates(&claim, Some(&pod), PodClaimPolicy::AllowAdditional)
            .await
            .unwrap();
        let candidate = &current.pods()["pod"];
        assert_eq!(candidate.name, "fabric-a-left");
        assert_eq!(candidate.claims["fabric"].name(), Some("fabric-a"));
        assert_eq!(candidate.claims["local"].name(), generated);
        let bound = node.filter(|n| !n.is_empty());
        assert_eq!(
            candidate.binding,
            match bound {
                None => PodBinding::Unbound,
                Some(node) => PodBinding::Bound {
                    node_name: node.into()
                },
            }
        );
        assert_ne!(previous.as_ref(), Some(&current));
        previous = Some(current);
        let (client, mut api) = mock_kube_client();
        let record = protocol::active_record(&client, &installation, &owner);
        let backend = &record.backend;
        let serve = async {
            expect_get(&mut api, CLAIM, 200, &claim).await;
            expect_get(&mut api, POD, 200, &pod).await;
            drop(api);
        };
        let eligible = bound.is_some() && generated.is_some();
        let observe =
            PAIRS[0]
                .policy()
                .observe_with_claims(&client, backend.slot, backend, |_, _| {
                    assert!(eligible, "access projection ran prematurely");
                    Some(())
                });
        let (_, result) = tokio::join!(serve, observe);
        assert_eq!(result.unwrap().members().contains_key("pod"), eligible);
    }
}

#[tokio::test]
async fn planning_keeps_identity_and_allocation_checks_and_bounds_reads() {
    let mut claim = claim();
    let policy = PodClaimPolicy::AllowAdditional;
    let mut pod = participant();
    pod.spec.as_mut().unwrap().node_name = None;
    pod.status.as_mut().unwrap().phase = Some("Pending".into());
    assert!(
        candidates(&claim, Some(&pod), PodClaimPolicy::FabricOnly)
            .await
            .unwrap()
            .pods()
            .is_empty()
    );
    for case in [
        "uid",
        "account",
        "deleting",
        "terminal",
        "running-without-node",
    ] {
        let mut invalid = pod.clone();
        match case {
            "uid" => invalid.metadata_mut().uid = Some("replacement".into()),
            "account" => invalid.spec.as_mut().unwrap().service_account_name = Some("other".into()),
            "deleting" => invalid.metadata_mut().deletion_timestamp = Some(metav1::Time::now()),
            "terminal" => invalid.status.as_mut().unwrap().phase = Some("Failed".into()),
            _ => invalid.status.as_mut().unwrap().phase = Some("Running".into()),
        }
        assert!(
            candidates(&claim, Some(&invalid), policy)
                .await
                .unwrap()
                .pods()
                .is_empty(),
            "{case}"
        );
    }
    let spec = pod.spec.as_mut().unwrap();
    spec.resource_claims.as_mut().unwrap().truncate(1);
    pod.status.as_mut().unwrap().resource_claim_statuses = None;
    let first = candidates(&claim, Some(&pod), PodClaimPolicy::FabricOnly)
        .await
        .unwrap();
    assert_eq!(first.pods()["pod"].binding, PodBinding::Unbound);
    claim.status.as_mut().unwrap().reserved_for = Some(vec![
        reservation("fabric-a-left", "pod"),
        reservation("outside", "ignored"),
    ]);
    assert_eq!(
        first,
        candidates(&claim, Some(&pod), PodClaimPolicy::FabricOnly)
            .await
            .unwrap()
    );
    claim.status.as_mut().unwrap().reserved_for =
        Some(vec![reservation("outside", "ignored"); 257]);
    assert_eq!(
        candidates(&claim, None, policy)
            .await
            .unwrap_err()
            .to_string(),
        "too many fabric claim reservations"
    );
    claim.status.as_mut().unwrap().reserved_for = Some(vec![reservation("fabric-a-left", "pod")]);
    add_device(&mut claim);
    assert!(
        candidates(&claim, None, policy)
            .await
            .unwrap()
            .pods()
            .is_empty()
    );
}

#[tokio::test]
async fn planning_rechecks_job_identity_reservations_and_competing_attempts() {
    let installation = Installation::new(Workloads::WithJob, NodeOperations::Required).unwrap();
    let job = MANAGED[1];
    let mut claim = claim();
    claim.metadata_mut().namespace = Some(SECOND.into());
    let owner = Owner::try_from(&claim).unwrap();
    let parent = batchv1::Job {
        metadata: metav1::ObjectMeta {
            name: Some(job.name.into()),
            namespace: Some(SECOND.into()),
            uid: Some("current".into()),
            ..default()
        },
        ..default()
    };
    let mut first = None;
    for case in [
        "current",
        "missing",
        "concurrent",
        "stale-parent",
        "forbidden",
    ] {
        let mut attempts = vec![("fabric-job-0-abc", "first")];
        if matches!(case, "missing" | "concurrent") {
            attempts.push(("fabric-job-0-def", "retry"));
        }
        claim.status.as_mut().unwrap().reserved_for = Some(
            attempts
                .iter()
                .map(|(n, uid)| reservation(n, uid))
                .collect(),
        );
        let (client, mut api) = mock_kube_client();
        let record = protocol::active_record(&client, &installation, &owner);
        let backend = &record.backend;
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
            for (name, uid) in attempts {
                let path = format!("/api/v1/namespaces/fabric-second/pods/{name}");
                if case == "missing" && uid == "retry" {
                    expect_get(&mut api, &path, 404, &kube_mock::not_found()).await;
                } else if case == "forbidden" {
                    let error = kube::core::Status::failure("denied", "Forbidden").with_code(403);
                    expect_get(&mut api, &path, 403, &error).await;
                } else {
                    let mut reference = parent.controller_owner_ref(&()).unwrap();
                    if case == "stale-parent" {
                        reference.uid = "old".into();
                    }
                    let mut pod = consumer(job, name, uid, &reference);
                    if uid == "first" {
                        pod.status.as_mut().unwrap().phase = Some("Pending".into());
                        pod.spec.as_mut().unwrap().node_name = None;
                    }
                    expect_get(&mut api, &path, 200, &pod).await;
                }
            }
            drop(api);
        };
        let observe = job.policy().observe_candidates(
            &client,
            backend.slot,
            backend,
            PodClaimPolicy::FabricOnly,
        );
        let (_, result) = tokio::join!(serve, observe);
        match case {
            "current" => {
                let current = result.unwrap();
                assert_eq!(current.pods()["first"].binding, PodBinding::Unbound);
                first = Some(current);
            }
            "missing" => {
                let current = result.unwrap();
                let previous = first.as_ref().unwrap();
                assert_eq!(previous.pods(), current.pods());
                assert_ne!(previous, &current);
            }
            "forbidden" => assert!(result.is_err()),
            _ => assert!(result.unwrap().pods().is_empty(), "{case}"),
        }
    }
}
