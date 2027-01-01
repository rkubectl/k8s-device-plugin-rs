//! Gated counterpart of the workload claim fixture, with two fabric replicas.
use k8s_openapi::api::scheduling::v1beta1 as schedulingv1beta1;

use k8s_device_plugin_dra_fabric::MembershipPolicy;
use k8s_device_plugin_dra_fabric::PodBinding;
use k8s_device_plugin_dra_fabric::PodClaimPolicy;
use k8s_device_plugin_dra_fabric::PodGroupPolicy;
use k8s_device_plugin_dra_fabric::PodSelection;

use super::*;

const TEMPLATE: &str = "shared-template";

#[tokio::test]
#[ignore = "requires an isolated control plane, run dra/hack/check-kubernetes-1.38.sh"]
async fn workload_claims() -> Result<()> {
    run_plane(true, exercise).await
}

async fn group(
    client: &kube::Client,
    name: &str,
) -> Result<resourcev1::ResourceClaimConsumerReference> {
    let mut group = schedulingv1beta1::PodGroup::default();
    group.metadata_mut().name = Some(name.into());
    group.spec.scheduling_policy.basic = Some(json::json!({}).into());
    group.spec.resource_claims = Some(vec![schedulingv1beta1::PodGroupResourceClaim {
        name: "fabric".into(),
        resource_claim_template_name: Some(TEMPLATE.into()),
        ..default()
    }]);
    let created = client
        .namespaced_k::<schedulingv1beta1::PodGroup>(NAMESPACE)
        .create(&default(), &group)
        .await?;
    Ok(resourcev1::ResourceClaimConsumerReference {
        name: created.name_any(),
        uid: created.uid().unwrap(),
        resource: "podgroups".into(),
        api_group: Some("scheduling.k8s.io".into()),
    })
}

async fn member(
    client: &kube::Client,
    group: &str,
    name: &str,
    wait: bool,
) -> Result<resourcev1::ResourceClaimConsumerReference> {
    let mut pod = participant(group, name);
    let spec = pod.spec.as_mut().unwrap();
    spec.scheduling_group = Some(corev1::PodSchedulingGroup {
        pod_group_name: Some(group.into()),
    });
    let reference = &mut spec.resource_claims.as_mut().unwrap()[0];
    reference.resource_claim_name = None;
    reference.resource_claim_template_name = Some(TEMPLATE.into());
    if wait {
        spec.scheduling_gates = Some(vec![corev1::PodSchedulingGate {
            name: "fabric.example.com/wait".into(),
        }]);
    }
    create_pod(client, pod).await
}

async fn generated(
    client: &kube::Client,
    group: &resourcev1::ResourceClaimConsumerReference,
) -> Result<String> {
    let groups = client.namespaced_k::<schedulingv1beta1::PodGroup>(NAMESPACE);
    time::timeout(Duration::from_secs(25), async {
        loop {
            let current = groups.get(&group.name).await?;
            assert_eq!(current.metadata().uid.as_ref(), Some(&group.uid));
            if let Some(name) = current
                .status
                .and_then(|s| s.resource_claim_statuses)
                .and_then(|entries| entries.into_iter().find(|entry| entry.name == "fabric"))
                .and_then(|entry| entry.resource_claim_name)
            {
                return Result::Ok(name);
            }
            time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await?
}

async fn exercise(client: &kube::Client, _: &Utf8Path) -> Result<()> {
    let layout = Layout::new(Deployment::Multi, NodeOperations::Required)?;
    layout
        .pool
        .publisher(client.clone(), layout.writer, island())?
        .publish_once()
        .await?;
    let mut claim = resourcev1::ResourceClaim::default();
    set_fabric_request(&mut claim);
    let template = resourcev1::ResourceClaimTemplate {
        metadata: metav1::ObjectMeta {
            name: Some(TEMPLATE.into()),
            ..default()
        },
        spec: Some(resourcev1::ResourceClaimTemplateSpec {
            spec: claim.spec,
            ..default()
        }),
    };
    client
        .namespaced_k::<resourcev1::ResourceClaimTemplate>(NAMESPACE)
        .create(&default(), &template)
        .await?;
    // A binding cycle can wait for Ready before the scheduler considers
    // another replica. Provision each group before submitting the next.
    let start = async |name: &str, pod: &str| -> Result<_> {
        let group = group(client, name).await?;
        let pod = member(client, &group.name, pod, false).await?;
        let claim = generated(client, &group).await?;
        reservations(client, &claim, &[&group]).await?;
        multi::provision(client, &layout).await?;
        bound_node(client, &pod).await?;
        Ok((group, pod, claim))
    };
    let (a, pod_a, first) = start("replica-a", "a-0").await?;
    let waiting = member(client, &a.name, "a-1", true).await?;
    let (b, pod_b, second) = start("replica-b", "b-0").await?;
    assert_ne!(first, second);
    let claims = client.resource_claims(NAMESPACE);
    let backend = multi::active(client, &layout, &claims.get(&first).await?).await?;
    let peer = multi::active(client, &layout, &claims.get(&second).await?).await?;
    let policy = PodGroupPolicy {
        namespace: NAMESPACE,
        group: &a.name,
        uid: &a.uid,
        alias: "fabric",
        service_account: "default",
        pods: PodSelection::Named(&["a-0", "a-1", "b-0"]),
    };
    let direct = MembershipPolicy {
        namespace: NAMESPACE,
        claim: &first,
        alias: policy.alias,
        service_account: policy.service_account,
        pods: policy.pods,
    };
    assert!(
        direct
            .observe_candidates(client, backend.slot, &backend, PodClaimPolicy::FabricOnly)
            .await?
            .pods()
            .is_empty()
    );
    let other = PodGroupPolicy {
        group: &b.name,
        uid: &b.uid,
        ..policy
    };
    let observe = async |policy: PodGroupPolicy<'_>, record: &Backend<'_>| {
        policy
            .observe(
                client,
                record.slot,
                record,
                PodClaimPolicy::FabricOnly,
                |pod, _| pod.spec.as_ref()?.node_name.clone(),
            )
            .await
    };
    // Group claim projection into Pod status is asynchronous, including for
    // a Pod held by a scheduling gate.
    let initial = time::timeout(Duration::from_secs(25), async {
        loop {
            let current = observe(policy, &backend).await?.unwrap();
            if current.candidates().contains_key(&waiting.uid) {
                return Result::Ok(current);
            }
            time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;
    assert_eq!(initial.claim().name, first);
    assert_eq!(initial.candidates().len(), 2);
    assert_eq!(
        initial.candidates()[&waiting.uid].binding,
        PodBinding::Unbound
    );
    assert_eq!(initial.members().keys().collect::<Vec<_>>(), [&pod_a.uid]);
    assert!(observe(policy, &peer).await?.is_none());
    let survivor = observe(other, &peer).await?.unwrap();
    assert_eq!(survivor.members().keys().collect::<Vec<_>>(), [&pod_b.uid]);
    let pods = client.pods(NAMESPACE);
    let patch = json::json!({
        "metadata": { "uid": waiting.uid },
        "spec": { "schedulingGates": [] }
    });
    pods.patch(&waiting.name, &default(), &api::Patch::Merge(&patch))
        .await?;
    bound_node(client, &waiting).await?;
    let both = observe(policy, &backend).await?.unwrap();
    assert_ne!(both, initial);
    assert_eq!(both.members().len(), 2);

    // Let group protection drain normally before recreating the same name.
    let groups = client.namespaced_k::<schedulingv1beta1::PodGroup>(NAMESPACE);
    groups.delete(&a.name, &default()).await?;
    assert!(observe(policy, &backend).await?.is_none());
    for pod in [&pod_a, &waiting] {
        pods.delete(&pod.name, &api::DeleteParams::default().grace_period(0))
            .await?;
    }
    time::timeout(Duration::from_secs(30), async {
        while groups.get_opt(&a.name).await?.is_some() {
            time::sleep(Duration::from_millis(100)).await;
        }
        Result::Ok(())
    })
    .await??;
    let replacement = group(client, &a.name).await?;
    assert_ne!(replacement.uid, a.uid);
    assert_ne!(generated(client, &replacement).await?, first);
    assert!(observe(policy, &backend).await?.is_none());
    assert!(
        observe(
            PodGroupPolicy {
                uid: &replacement.uid,
                ..policy
            },
            &backend
        )
        .await?
        .is_none()
    );
    assert_eq!(observe(other, &peer).await?.unwrap(), survivor);
    Ok(())
}
