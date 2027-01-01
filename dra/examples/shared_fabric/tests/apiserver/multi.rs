//! Two independent allocations and a third claim competing for the same pool.
use super::*;

const A: &str = "fabric-a";
const B: &str = "fabric-b";
const C: &str = "fabric-c";

fn selected<'a>(layout: &'a Layout, claim: &resourcev1::ResourceClaim) -> &'a FabricSlot {
    let [result] = claim.allocation_results().unwrap() else {
        panic!("expected a single scheduler-selected device");
    };
    let slot = layout.pool.slot(&result.device).unwrap();
    assert!(slot.allocated(claim));
    slot
}

pub(super) async fn active<'a>(
    client: &'a kube::Client,
    layout: &'a Layout,
    claim: &resourcev1::ResourceClaim,
) -> Result<Backend<'a>> {
    let slot = selected(layout, claim);
    let backend = Backend::read(client, layout.bindings[slot.device()], slot).await?;
    assert!(slot.ready(claim, &backend)?);
    Ok(backend)
}

async fn assert_unchanged(
    client: &kube::Client,
    layout: &Layout,
    claim: &resourcev1::ResourceClaim,
    backend: &Backend<'_>,
) -> Result<()> {
    let current = client
        .resource_claims(NAMESPACE)
        .get(&claim.name_any())
        .await?;
    assert_eq!(current.resource_version(), claim.resource_version());
    let fresh = active(client, layout, &current).await?;
    assert_eq!(fresh.map.resource_version(), backend.map.resource_version());
    Ok(())
}

pub(super) async fn provision(client: &kube::Client, layout: &Layout) -> Result<()> {
    // Each pass observes the whole pool before advancing any slot.
    for _ in 0..4 {
        layout.reconcile(client).await?;
    }
    Ok(())
}

pub(super) async fn exercise(client: &kube::Client, mode: NodeOperations) -> Result<()> {
    let layout = Layout::new(Deployment::Multi, mode)?;
    let publisher = layout
        .pool
        .publisher(client.clone(), layout.writer, island())?;
    publisher.publish_once().await?;
    let slices = client.resource_slices();
    let listed = slices.list(&default()).await?;
    let [slice] = listed.items.as_slice() else {
        panic!("expected one pool slice");
    };
    assert_eq!(slice.spec.devices.as_ref().unwrap().len(), 2);

    let claims = client.resource_claims(NAMESPACE);
    let pods = client.pods(NAMESPACE);
    let delete = api::DeleteParams::default().grace_period(0);
    create_claim(client, A).await?;
    create_claim(client, B).await?;
    let (a1, b1) = tokio::try_join!(submit(client, A, "a-1"), submit(client, B, "b-1"))?;
    let first = reservations(client, A, &[&a1]).await?;
    let second = reservations(client, B, &[&b1]).await?;
    assert_ne!(first.uid(), second.uid());
    assert_ne!(
        selected(&layout, &first).device(),
        selected(&layout, &second).device()
    );
    assert_unbound(client, &a1).await?;
    assert_unbound(client, &b1).await?;
    provision(client, &layout).await?;
    let node_a = bound_node(client, &a1).await?;
    let node_b = bound_node(client, &b1).await?;
    let (a2, b2) = tokio::try_join!(submit(client, A, "a-2"), submit(client, B, "b-2"))?;
    assert_ne!(node_a, bound_node(client, &a2).await?);
    assert_ne!(node_b, bound_node(client, &b2).await?);
    let a = reservations(client, A, &[&a1, &a2]).await?;
    let b = reservations(client, B, &[&b1, &b2]).await?;
    assert_eq!(a.allocation(), first.allocation());
    assert_eq!(b.allocation(), second.allocation());
    let old = active(client, &layout, &a).await?;
    let peer = active(client, &layout, &b).await?;

    let waiting = create_claim(client, C).await?;
    let c1 = submit(client, C, "c-1").await?;
    assert_unbound_event(
        client,
        &c1,
        "FailedScheduling",
        "2 cannot allocate all claims",
    )
    .await?;
    assert_eq!(
        withdraw(client.clone(), Deployment::Multi)
            .await
            .unwrap_err()
            .to_string(),
        "remove all fixture claims before withdrawal"
    );
    pods.delete(&a1.name, &delete).await?;
    let survivor = reservations(client, A, &[&a2]).await?;
    layout.reconcile(client).await?;
    assert_eq!(survivor.allocation(), a.allocation());
    assert_eq!(survivor.device_statuses(), a.device_statuses());
    assert_unchanged(client, &layout, &survivor, &old).await?;
    // An unchanged revision excludes even a transient grant to C.
    assert_eq!(
        claims.get(C).await?.resource_version(),
        waiting.resource_version()
    );
    assert_unbound(client, &c1).await?;

    // Miss the gap between Kubernetes releasing A and assigning its slot to
    // C. The first pass must revoke A before any new reservation or marker.
    pods.delete(&a2.name, &delete).await?;
    let released = reservations(client, A, &[]).await?;
    assert_eq!(released.uid(), a.uid());
    assert!(released.device_statuses().is_none_or(<[_]>::is_empty));
    let next = reservations(client, C, &[&c1]).await?;
    assert_eq!(next.uid(), waiting.uid());
    assert!(next.device_statuses().is_none_or(<[_]>::is_empty));
    let slot = selected(&layout, &next);
    assert_eq!(slot.device(), old.slot.device());
    assert!(!slot.ready(&next, &old)?);
    layout.reconcile(client).await?;
    assert_eq!(
        Backend::read(client, old.binding, slot).await?.state(),
        &State::Idle
    );
    assert_eq!(
        claims.get(C).await?.resource_version(),
        next.resource_version()
    );
    assert_unbound(client, &c1).await?;
    provision(client, &layout).await?;
    let node_c = bound_node(client, &c1).await?;
    let c2 = submit(client, C, "c-2").await?;
    assert_ne!(node_c, bound_node(client, &c2).await?);
    let c = reservations(client, C, &[&c1, &c2]).await?;
    assert_eq!(c.allocation(), next.allocation());
    let replacement = active(client, &layout, &c).await?;
    assert_ne!(replacement.epoch(), old.epoch());
    assert_conflict(old.release().await.unwrap_err());
    assert_unchanged(client, &layout, &c, &replacement).await?;

    // Unchanged revisions also protect the peer's epoch and Ready timestamp.
    assert_unchanged(client, &layout, &b, &peer).await?;
    publisher.publish_once().await?;
    assert_eq!(
        slices.get(&slice.name_any()).await?.resource_version(),
        slice.resource_version()
    );
    for pod in [b1, b2, c1, c2] {
        pods.delete(&pod.name, &delete).await?;
    }
    for name in [A, B, C] {
        let drained = reservations(client, name, &[]).await?;
        assert!(drained.device_statuses().is_none_or(<[_]>::is_empty));
        claims.delete(name, &default()).await?;
    }
    withdraw(client.clone(), Deployment::Multi).await?;
    assert!(slices.list(&default()).await?.items.is_empty());
    Ok(())
}
