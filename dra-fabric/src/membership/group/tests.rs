use k8s_device_plugin_test::kube_mock;

use super::*;

const POLICY: PodGroupPolicy<'_> = PodGroupPolicy {
    namespace: "tenant",
    group: "replica",
    uid: "current",
    alias: "bus",
    service_account: "participant",
    pods: PodSelection::Named(&["one", "two"]),
};

fn group() -> schedulingv1beta1::PodGroup {
    let mut group = schedulingv1beta1::PodGroup::default();
    let meta = group.metadata_mut();
    meta.namespace = Some(POLICY.namespace.into());
    meta.name = Some(POLICY.group.into());
    meta.uid = Some(POLICY.uid.into());
    group.spec.resource_claims = Some(vec![schedulingv1beta1::PodGroupResourceClaim {
        name: POLICY.alias.into(),
        resource_claim_template_name: Some("network".into()),
        ..default()
    }]);
    group.status = Some(schedulingv1beta1::PodGroupStatus {
        resource_claim_statuses: Some(vec![schedulingv1beta1::PodGroupResourceClaimStatus {
            name: POLICY.alias.into(),
            resource_claim_name: Some("shared".into()),
        }]),
        ..default()
    });
    group
}

#[tokio::test]
async fn require_namespaced_group_discovery() {
    let (client, mut handle) = kube_mock::mock_kube_client();
    let read = async {
        let error = POLICY.read_group(&client).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
        drop(client);
    };
    let api = async {
        let discovery = metav1::APIResourceList {
            group_version: "scheduling.k8s.io/v1beta1".into(),
            ..default()
        };
        let request = kube_mock::respond(&mut handle, 200, &discovery).await;
        assert_eq!(request.uri().path(), "/apis/scheduling.k8s.io/v1beta1");
        assert!(handle.next_request().await.is_none());
    };
    tokio::join!(read, api);
}

#[test]
fn template_requires_one_live_group_and_an_unambiguous_generated_name() {
    let mut replica = group();
    assert_eq!(POLICY.template(&replica, "shared"), Some("network"));
    assert_eq!(POLICY.template(&replica, "another"), None);
    let stale = PodGroupPolicy {
        uid: "old",
        ..POLICY
    };
    assert_eq!(stale.template(&replica, "shared"), None);
    replica.metadata_mut().deletion_timestamp = Some(metav1::Time::now());
    assert_eq!(POLICY.template(&replica, "shared"), None);
    let mut replica = group();
    let refs = replica.spec.resource_claims.as_mut().unwrap();
    refs.push(refs[0].clone());
    assert_eq!(POLICY.template(&replica, "shared"), None);
    for (alias, name) in [("bus", "another"), ("other", "shared")] {
        let mut replica = group();
        replica
            .status
            .as_mut()
            .unwrap()
            .resource_claim_statuses
            .as_mut()
            .unwrap()
            .push(schedulingv1beta1::PodGroupResourceClaimStatus {
                name: alias.into(),
                resource_claim_name: Some(name.into()),
            });
        assert_eq!(POLICY.template(&replica, "shared"), None);
    }
}

#[test]
fn exact_group_controller_and_sole_reservation_are_independent_requirements() {
    let controller = group().controller_owner_ref(&()).unwrap();
    let mut claim = resourcev1::ResourceClaim::default();
    claim.owner_references_mut().push(controller.clone());
    claim
        .annotations_mut()
        .insert("resource.kubernetes.io/pod-claim-name".into(), "bus".into());
    let reservation = resourcev1::ResourceClaimConsumerReference {
        api_group: Some("scheduling.k8s.io".into()),
        resource: "podgroups".into(),
        name: "replica".into(),
        uid: "current".into(),
    };
    for refs in [
        vec![],
        vec![reservation.clone(); 2],
        vec![reservation.clone(); 257],
        vec![resourcev1::ResourceClaimConsumerReference {
            uid: "old".into(),
            ..reservation.clone()
        }],
        vec![resourcev1::ResourceClaimConsumerReference {
            resource: "pods".into(),
            ..reservation.clone()
        }],
    ] {
        claim.status.get_or_insert_default().reserved_for = Some(refs);
        assert!(!POLICY.reserved(&claim, &controller));
    }
    claim.status.as_mut().unwrap().reserved_for = Some(vec![reservation]);
    assert!(POLICY.reserved(&claim, &controller));
    claim.owner_references_mut()[0].uid = "old".into();
    assert!(!POLICY.reserved(&claim, &controller));
    claim.owner_references_mut()[0] = controller.clone();
    claim.annotations_mut().clear();
    assert!(!POLICY.reserved(&claim, &controller));
}

fn pod(name: &str) -> corev1::Pod {
    corev1::Pod {
        metadata: metav1::ObjectMeta {
            name: Some(name.into()),
            namespace: Some(POLICY.namespace.into()),
            uid: Some(format!("uid-{name}")),
            ..default()
        },
        spec: Some(corev1::PodSpec {
            scheduling_group: Some(corev1::PodSchedulingGroup {
                pod_group_name: Some(POLICY.group.into()),
            }),
            service_account_name: Some(POLICY.service_account.into()),
            node_name: Some("worker".into()),
            resource_claims: Some(vec![corev1::PodResourceClaim {
                name: POLICY.alias.into(),
                resource_claim_template_name: Some("network".into()),
                ..default()
            }]),
            ..default()
        }),
        status: Some(corev1::PodStatus {
            phase: Some("Pending".into()),
            conditions: Some(vec![corev1::PodCondition {
                type_: "PodScheduled".into(),
                status: "True".into(),
                ..default()
            }]),
            resource_claim_statuses: Some(vec![corev1::PodResourceClaimStatus {
                name: POLICY.alias.into(),
                resource_claim_name: Some("shared".into()),
            }]),
            ..default()
        }),
    }
}

fn observe(
    items: Vec<corev1::Pod>,
    partial: bool,
    policy: PodClaimPolicy,
) -> io::Result<PodGroupMembership<()>> {
    observe_selected(items, partial, policy, POLICY.pods, None)
}

fn observe_selected(
    items: Vec<corev1::Pod>,
    partial: bool,
    policy: PodClaimPolicy,
    pods: PodSelection<'_>,
    parent: Option<metav1::OwnerReference>,
) -> io::Result<PodGroupMembership<()>> {
    let listed = api::ObjectList {
        types: default(),
        metadata: metav1::ListMeta {
            continue_: partial.then(|| "next".into()),
            ..default()
        },
        items,
    };
    let mut observation = PodGroupMembership {
        group: group().controller_owner_ref(&()).unwrap(),
        claim: Owner {
            namespace: POLICY.namespace.into(),
            name: "shared".into(),
            uid: "claim".into(),
        },
        epoch: "epoch".into(),
        parent,
        candidates: default(),
        members: default(),
    };
    let selection = MembershipPolicy {
        namespace: POLICY.namespace,
        claim: "shared",
        alias: POLICY.alias,
        service_account: POLICY.service_account,
        pods,
    };
    observation.collect_pods(listed, selection, "network", policy, |pod, _| {
        assert_ne!(pod.name_any(), "two");
        Some(())
    })?;
    Ok(observation)
}

#[test]
fn candidate_is_not_a_grant_without_scheduling_and_complete_claims() {
    let mut waiting = pod("two");
    waiting.spec.as_mut().unwrap().node_name = None;
    let mut unscheduled = pod("two");
    unscheduled.status.as_mut().unwrap().conditions = None;
    let mut unresolved = pod("two");
    unresolved
        .spec
        .as_mut()
        .unwrap()
        .resource_claims
        .as_mut()
        .unwrap()
        .push(corev1::PodResourceClaim {
            name: "endpoint".into(),
            resource_claim_template_name: Some("nic".into()),
            ..default()
        });
    let strict = observe(vec![unresolved.clone()], false, PodClaimPolicy::FabricOnly).unwrap();
    assert!(strict.candidates().is_empty());
    for candidate in [waiting, unscheduled, unresolved] {
        let observed = observe(
            vec![pod("one"), candidate],
            false,
            PodClaimPolicy::AllowAdditional,
        )
        .unwrap();
        assert_eq!(observed.candidates().len(), 2);
        assert_eq!(observed.members().len(), 1);
    }
}

#[test]
fn reject_partial_duplicate_and_mismatched_evidence() {
    let check = |pods| observe(pods, false, PodClaimPolicy::FabricOnly);
    assert!(observe(vec![pod("two")], true, PodClaimPolicy::FabricOnly).is_err());
    assert!(check(vec![pod("two"), pod("two")]).is_err());
    let mut wrong_group = pod("two");
    wrong_group
        .spec
        .as_mut()
        .unwrap()
        .scheduling_group
        .as_mut()
        .unwrap()
        .pod_group_name = Some("other".into());
    let mut stale = pod("two");
    stale
        .status
        .as_mut()
        .unwrap()
        .resource_claim_statuses
        .as_mut()
        .unwrap()[0]
        .resource_claim_name = Some("old".into());
    let mut wrong_template = pod("two");
    wrong_template
        .spec
        .as_mut()
        .unwrap()
        .resource_claims
        .as_mut()
        .unwrap()[0]
        .resource_claim_template_name = Some("other".into());
    let mut wrong_account = pod("two");
    wrong_account.spec.as_mut().unwrap().service_account_name = Some("other".into());
    let mut unresolved = pod("two");
    unresolved.status.as_mut().unwrap().resource_claim_statuses = None;
    for pod in [
        wrong_group,
        stale,
        wrong_template,
        wrong_account,
        unresolved,
    ] {
        assert!(check(vec![pod]).unwrap().candidates().is_empty());
    }
}

#[test]
fn competing_attempts_exclude_each_other_only_under_the_live_job() {
    let job = metav1::OwnerReference {
        api_version: "batch/v1".into(),
        controller: Some(true),
        kind: "Job".into(),
        name: "worker".into(),
        uid: "current-job".into(),
        ..default()
    };
    let mut bound = pod("worker-0-a");
    bound.owner_references_mut().push(job.clone());
    bound.annotations_mut().insert(
        "batch.kubernetes.io/job-completion-index".into(),
        "0".into(),
    );
    let mut waiting = bound.clone();
    waiting.metadata_mut().uid = Some("retry".into());
    waiting.metadata_mut().name = Some("worker-0-b".into());
    waiting.spec.as_mut().unwrap().node_name = None;
    let read = |retry| {
        observe_selected(
            vec![bound.clone(), retry],
            false,
            PodClaimPolicy::FabricOnly,
            PodSelection::IndexedJob {
                name: "worker",
                completions: 1,
            },
            Some(job.clone()),
        )
        .unwrap()
    };
    let conflict = read(waiting.clone());
    assert!(conflict.candidates().is_empty());
    assert!(conflict.members().is_empty());
    waiting.owner_references_mut()[0].uid = "old-job".into();
    let current = read(waiting);
    assert_eq!(current.members().len(), 1);
    assert!(current.members().contains_key("uid-worker-0-a"));
    assert_ne!(conflict, current);
}
