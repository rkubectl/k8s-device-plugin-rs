use super::*;

const POLICY: MembershipPolicy<'_> = MembershipPolicy {
    namespace: "workers",
    claim: "shared",
    alias: "bus",
    service_account: "participant",
    pods: PodSelection::StatefulSet {
        name: "worker",
        max_replicas: 12,
    },
};

fn direct(alias: &str, name: &str) -> corev1::PodResourceClaim {
    corev1::PodResourceClaim {
        name: alias.into(),
        resource_claim_name: Some(name.into()),
        ..default()
    }
}

fn local() -> corev1::PodResourceClaim {
    corev1::PodResourceClaim {
        name: "local".into(),
        resource_claim_template_name: Some("endpoints".into()),
        ..default()
    }
}

fn pod_with_claims(
    references: Vec<corev1::PodResourceClaim>,
    generated: &[(&str, &str)],
) -> corev1::Pod {
    corev1::Pod {
        spec: Some(corev1::PodSpec {
            resource_claims: Some(references),
            ..default()
        }),
        status: Some(corev1::PodStatus {
            resource_claim_statuses: Some(
                generated
                    .iter()
                    .map(|&(alias, name)| corev1::PodResourceClaimStatus {
                        name: alias.into(),
                        resource_claim_name: Some(name.into()),
                    })
                    .collect(),
            ),
            ..default()
        }),
        ..default()
    }
}

#[test]
fn extra_claims_are_explicit_and_resolved_by_alias() {
    let pod = pod_with_claims(
        vec![local(), direct("bus", "shared"), direct("other", "cache")],
        &[("local", "worker-0-nic")],
    );
    assert!(POLICY.claims(&pod, PodClaimPolicy::default()).is_none());
    let claims = POLICY
        .claims(&pod, PodClaimPolicy::AllowAdditional)
        .unwrap();
    assert_eq!(claims["bus"], PodClaim::Direct("shared".into()));
    assert_eq!(claims["other"].name(), Some("cache"));
    assert_eq!(
        claims["local"],
        PodClaim::Template {
            template: "endpoints".into(),
            claim: Some("worker-0-nic".into()),
        }
    );
}

#[test]
fn extra_claims_cannot_disguise_or_duplicate_the_fabric_reference() {
    let fabric = || direct("bus", "shared");
    for pod in [
        pod_with_claims(vec![direct("other", "shared")], &[]),
        pod_with_claims(vec![fabric(), direct("bus", "other")], &[]),
        pod_with_claims(vec![fabric(), direct("other", "shared")], &[]),
        pod_with_claims(vec![fabric(), local(), local()], &[]),
        pod_with_claims(vec![fabric(), local()], &[("local", "shared")]),
        pod_with_claims(vec![fabric(), local()], &[("local", "a"), ("local", "b")]),
        pod_with_claims(vec![fabric(), local()], &[("bus", "other")]),
        pod_with_claims(vec![fabric(), local()], &[("local", "")]),
        pod_with_claims(vec![fabric(), direct("", "other")], &[]),
        pod_with_claims(vec![fabric(), direct("other", "")], &[]),
        pod_with_claims(
            vec![corev1::PodResourceClaim {
                name: "bus".into(),
                ..local()
            }],
            &[("bus", "shared")],
        ),
        pod_with_claims(
            vec![
                fabric(),
                corev1::PodResourceClaim {
                    resource_claim_name: Some("other".into()),
                    ..local()
                },
            ],
            &[],
        ),
    ] {
        assert!(
            POLICY
                .claims(&pod, PodClaimPolicy::AllowAdditional)
                .is_none(),
            "{pod:?}"
        );
    }
}

#[test]
fn reads_only_exact_names_or_canonical_indexes() {
    let named = PodSelection::Named(&["one", "two"]);
    assert_eq!(named.index("two"), Some(1));
    assert_eq!(named.index("two-0"), None);
    assert_eq!(POLICY.pods.index("worker-11"), Some(11));
    for name in [
        "worker-12",
        "worker-01",
        "worker-+1",
        "other-1",
        "worker-../x",
    ] {
        assert_eq!(POLICY.pods.index(name), None);
    }
    let job = PodSelection::IndexedJob {
        name: "test",
        completions: 2,
    };
    assert_eq!(job.index("test-1-ab12"), Some(1));
    for name in [
        "test-0-",
        "test-00-a",
        "test-0-/x",
        "test-0-a-b",
        "test-2-a",
    ] {
        assert_eq!(job.index(name), None);
    }
    assert_eq!(job.index(&format!("test-0-{}", "x".repeat(57))), None);
}

fn reservation(name: &str, uid: &str) -> resourcev1::ResourceClaimConsumerReference {
    resourcev1::ResourceClaimConsumerReference {
        name: name.into(),
        uid: uid.into(),
        resource: "pods".into(),
        ..default()
    }
}

#[test]
fn candidate_identity_is_scoped_unique_and_bounded() {
    let check = |refs| {
        let claim = resourcev1::ResourceClaim {
            metadata: metav1::ObjectMeta {
                namespace: Some(POLICY.namespace.into()),
                name: Some(POLICY.claim.into()),
                ..default()
            },
            status: Some(resourcev1::ResourceClaimStatus {
                reserved_for: Some(refs),
                ..default()
            }),
            ..default()
        };
        POLICY.reserves(&claim, "worker-0", "pod")
    };
    let good = reservation("worker-0", "pod");
    assert!(check(vec![good.clone()]).unwrap());
    for conflict in [
        good.clone(),
        reservation("worker-0", "other"),
        reservation("worker-1", "pod"),
    ] {
        assert!(!check(vec![good.clone(), conflict]).unwrap());
    }
    let mut other = good.clone();
    other.api_group = Some("example.com".into());
    assert!(!check(vec![other]).unwrap());
    let mut other = good.clone();
    other.resource = "jobs".into();
    assert!(!check(vec![other]).unwrap());
    let mut refs = vec![reservation("other", "ignored"); 255];
    refs.push(good.clone());
    assert!(check(refs).unwrap());
    assert!(check(vec![good; 257]).is_err());
}

#[test]
fn observation_equality_includes_parent_and_reservations_without_grants() {
    let mut a = Membership::<()>::default();
    let mut b = Membership::<()>::default();
    a.parent = Some(metav1::OwnerReference {
        uid: "first".into(),
        ..default()
    });
    b.parent = Some(metav1::OwnerReference {
        uid: "second".into(),
        ..default()
    });
    assert_ne!(a, b);
    b.parent.clone_from(&a.parent);
    assert_eq!(a, b);
    b.reserved.insert(
        "worker-0".into(),
        Reservation {
            uid: "pod".into(),
            index: 0,
        },
    );
    assert_ne!(a, b);
    assert_eq!(a.members(), b.members());
}
