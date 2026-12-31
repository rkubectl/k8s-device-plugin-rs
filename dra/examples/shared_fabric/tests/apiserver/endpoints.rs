use k8s_device_plugin_dra::ClaimResolver;
use k8s_device_plugin_dra_core::ClaimRef;

use super::*;
use crate::endpoints::Local;

pub(super) async fn exercise(client: &kube::Client) -> Result<()> {
    let slices = client.resource_slices();
    let slot = required();
    let cluster = slot.publisher(client.clone(), WRITER, island())?;
    cluster.publish_once().await?;
    for node in ["worker-a", "worker-b"] {
        Local::new(node)?
            .publisher(client.clone(), node)?
            .publish_once()
            .await?;
    }
    let inventory = async || -> Result<_> {
        let items = slices.list(&default()).await?.items;
        let count = items.len();
        let versions = items
            .into_iter()
            .map(|slice| {
                assert_eq!(slice.spec.driver, DRIVER);
                let version = slice.resource_version().unwrap();
                (slice.spec.pool.name, version)
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(count, versions.len());
        Ok(versions)
    };
    Box::pin(scheduled_pair(client, &slot)).await?;
    let mut expected = inventory().await?;
    assert_eq!(expected.len(), 3);
    Local::default()
        .publisher(client.clone(), "worker-a")?
        .publish_once()
        .await?;
    expected.remove("endpoint/worker-a").unwrap();
    assert_eq!(inventory().await?, expected);
    withdraw(client.clone(), Deployment::Single).await?;
    expected.remove(POOL).unwrap();
    assert_eq!(inventory().await?, expected);
    Local::default()
        .publisher(client.clone(), "worker-b")?
        .publish_once()
        .await?;
    assert!(inventory().await?.is_empty());
    Ok(())
}

async fn submit_member(
    client: &kube::Client,
    manifest: &str,
) -> Result<(resourcev1::ResourceClaimConsumerReference, String)> {
    let pods = client.pods(NAMESPACE);
    let pod = pods.create(&default(), &json::from_str(manifest)?).await?;
    let reference = resourcev1::ResourceClaimConsumerReference {
        name: pod.name_any(),
        uid: pod.uid().unwrap(),
        resource: "pods".into(),
        api_group: None,
    };
    assert_unbound_event(
        client,
        &reference,
        "BindingConditionsPending",
        "waiting for binding conditions",
    )
    .await?;
    let current = pods.get(&reference.name).await?;
    let name = current
        .status
        .unwrap()
        .resource_claim_statuses
        .unwrap()
        .into_iter()
        .find(|s| s.name == "local")
        .unwrap()
        .resource_claim_name
        .unwrap();
    reservations(client, &name, &[&reference]).await?;
    Ok((reference, name))
}

fn programmed(claim: &resourcev1::ResourceClaim) -> Option<&str> {
    claim
        .device_statuses()?
        .iter()
        .find(|s| s.device == "nic")?
        .conditions
        .as_ref()?
        .iter()
        .find(|c| c.type_ == "fabric.example.com/Programmed" && c.status == "True")
        .map(|c| c.message.as_str())
}

async fn scheduled_pair(client: &kube::Client, slot: &FabricSlot) -> Result<()> {
    let classes = json::from_str::<k8s_openapi::List<resourcev1::DeviceClass>>(include_str!(
        "../../endpoints/classes.json"
    ))?;
    for class in classes.items {
        client
            .cluster_k::<resourcev1::DeviceClass>()
            .create(&default(), &class)
            .await?;
    }
    client
        .namespaced_k::<resourcev1::ResourceClaimTemplate>(NAMESPACE)
        .create(
            &default(),
            &json::from_str(include_str!("../../endpoints/local.json"))?,
        )
        .await?;
    let claims = client.resource_claims(NAMESPACE);
    let shared = claims
        .create(
            &default(),
            &json::from_str(include_str!("../../endpoints/shared.json"))?,
        )
        .await?;
    let (a, first) = submit_member(client, include_str!("../../endpoints/member-a.json")).await?;
    let attempt = claims.get(&first).await?;
    let activate = async || -> Result<_> {
        let allocated = reservations(client, "shared", &[&a]).await?;
        assert_eq!(allocated.uid(), shared.uid());
        for _ in 0..4 {
            reconcile(client, slot).await?;
        }
        let backend = Backend::read(client, SINGLE, slot).await?;
        assert!(slot.ready(&claims.get("shared").await?, &backend)?);
        assert_unbound(client, &a).await?;
        assert!(programmed(&claims.get(&first).await?).is_none());
        Ok(())
    };
    activate().await?;
    crate::endpoints::reconcile(client, slot).await?;
    assert_eq!(
        claims.get(&first).await?.resource_version(),
        attempt.resource_version()
    );
    time::sleep(Duration::from_secs(21)).await;
    crate::endpoints::reconcile(client, slot).await?;
    assert_unbound_event(client, &a, "FailedScheduling", "PeerTimeout").await?;
    await_deallocation(client, &attempt).await?;
    reconcile(client, slot).await?;
    let retry = reservations(client, &first, &[&a]).await?;
    assert_eq!(attempt.uid(), retry.uid());
    assert_ne!(attempt.resource_version(), retry.resource_version());
    assert!(retry.device_statuses().is_none_or(<[_]>::is_empty));
    activate().await?;
    let (b, second) = submit_member(client, include_str!("../../endpoints/member-b.json")).await?;
    reservations(client, "shared", &[&a, &b]).await?;
    // Model a switch reporting only one programmed port. Neither NIC can
    // succeed. The controller must observe removal before trying again.
    crate::endpoints::reconcile(client, slot).await?;
    let mut partial = Backend::read(client, SINGLE, slot).await?.map;
    let raw = partial
        .data
        .as_mut()
        .unwrap()
        .get_mut(backend::ROUTES)
        .unwrap();
    let mut plan = json::from_str::<json::Value>(raw)?;
    plan["pair"].as_array_mut().unwrap().pop();
    *raw = plan.to_string();
    client
        .config_maps(backend::SYSTEM)
        .replace(SINGLE.name, &default(), &partial)
        .await?;
    crate::endpoints::reconcile(client, slot).await?;
    let cleared = Backend::read(client, SINGLE, slot).await?;
    assert!(!cleared.map.data.unwrap().contains_key(backend::ROUTES));

    // A fresh pass must reconstruct everything from the committed switch.
    crate::endpoints::reconcile(client, slot).await?;
    let active = Backend::read(client, SINGLE, slot).await?;
    assert!(
        active
            .map
            .data
            .as_ref()
            .unwrap()
            .contains_key("endpoints.json")
    );
    for (pod, name) in [(&a, &first), (&b, &second)] {
        assert_unbound(client, pod).await?;
        assert!(programmed(&claims.get(name).await?).is_none());
    }
    crate::endpoints::reconcile(client, slot).await?;
    let one = claims.get(&first).await?;
    let two = claims.get(&second).await?;
    assert_ne!(programmed(&one).is_some(), programmed(&two).is_some());
    // Losing the controller between writes cannot authorize local access.
    let local = ClaimResolver::new(client.clone(), DRIVER.parse()?)
        .resolve(&ClaimRef {
            namespace: NAMESPACE.into(),
            name: first.clone(),
            uid: one.uid().unwrap(),
        })
        .await?;
    for node in ["worker-a", "worker-b"] {
        assert!(
            crate::endpoints::authorize(client, slot, node, &local)
                .await
                .is_err()
        );
    }
    // Resume between writes with no in-memory state.
    crate::endpoints::reconcile(client, slot).await?;
    let one = claims.get(&first).await?;
    let two = claims.get(&second).await?;
    assert!(programmed(&one).is_some());
    assert_eq!(programmed(&one), programmed(&two));
    let node = bound_node(client, &a).await?;
    let other = bound_node(client, &b).await?;
    assert_ne!(node, other);
    let nic = local
        .devices
        .iter()
        .find(|device| device.device_name.as_str() == "nic")
        .unwrap();
    assert_eq!(nic.opaque_configs().len(), 1);
    assert_eq!(nic.opaque_configs().next().unwrap().source, "FromClass");
    crate::endpoints::authorize(client, slot, &node, &local).await?;
    let mut stale = local.clone();
    stale.devices = stale
        .devices
        .into_iter()
        .map(|device| device.with_opaque_configs(&[]))
        .collect();
    assert_eq!(
        crate::endpoints::authorize(client, slot, &node, &stale)
            .await
            .unwrap_err()
            .to_string(),
        "no confirmed local endpoint"
    );
    assert!(
        crate::endpoints::authorize(client, slot, &other, &local)
            .await
            .is_err()
    );
    let blocked = withdraw(client.clone(), Deployment::Single)
        .await
        .unwrap_err();
    assert_eq!(
        blocked.to_string(),
        "remove all fixture claims before withdrawal"
    );
    for (pod, name) in [(&a, &first), (&b, &second)] {
        client
            .pods(NAMESPACE)
            .delete(&pod.name, &api::DeleteParams::default().grace_period(0))
            .await?;
        reservations(client, name, &[]).await?;
        claims.delete(name, &default()).await?;
    }
    reservations(client, "shared", &[]).await?;
    reconcile(client, slot).await?;
    let idle = Backend::read(client, SINGLE, slot).await?;
    assert_eq!(idle.state(), &State::Idle);
    assert!(
        !idle
            .map
            .data
            .as_ref()
            .unwrap()
            .contains_key("endpoints.json")
    );
    // Reacquire with the same shared UID and new generated endpoints while
    // the previous worker is offline. Its old claim must stay unusable.
    let (next, generated) =
        submit_member(client, include_str!("../../endpoints/member-a.json")).await?;
    let again = reservations(client, "shared", &[&next]).await?;
    assert_eq!(again.uid(), shared.uid());
    for _ in 0..4 {
        reconcile(client, slot).await?;
    }
    let fresh = Backend::read(client, SINGLE, slot).await?;
    assert_ne!(active.epoch(), fresh.epoch());
    assert!(slot.ready(&claims.get("shared").await?, &fresh)?);
    assert_conflict(active.release().await.unwrap_err());
    assert!(
        crate::endpoints::authorize(client, slot, &node, &local)
            .await
            .is_err()
    );
    client
        .pods(NAMESPACE)
        .delete(&next.name, &api::DeleteParams::default().grace_period(0))
        .await?;
    reservations(client, &generated, &[]).await?;
    claims.delete(&generated, &default()).await?;
    reservations(client, "shared", &[]).await?;
    reconcile(client, slot).await?;
    claims.delete("shared", &default()).await?;
    Ok(())
}
