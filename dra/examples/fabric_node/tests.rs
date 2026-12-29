use std::pin::pin;
use std::slice;

use k8s_openapi::api::resource::v1 as resourcev1;
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;
use k8s_openapi::apimachinery::pkg::runtime;
use kube::client;
use serde_json as json;

use k8s_device_plugin_dra_controller::NodeOperations;
use k8s_device_plugin_dra_controller::ResourceClaimExt as _;
use k8s_device_plugin_dra_controller::TimeExt as _;
use k8s_device_plugin_dra_core::AllocatedDevice;
use k8s_device_plugin_test::kube_mock;
use k8s_device_plugin_test::kube_mock::mock_kube_client;

use super::*;
use device::Phase;
use device::Record;

mod recovery;
mod service;

fn default<T: Default>() -> T {
    T::default()
}

fn pool(mode: NodeOperations) -> FabricPool {
    FabricPool::new(
        DRIVER.parse().unwrap(),
        POOL.parse().unwrap(),
        ["slot-0".parse().unwrap(), "slot-1".parse().unwrap()],
        NAMESPACE,
        "fabric",
        mode,
    )
    .unwrap()
}

fn bus() -> FabricAttachment {
    allocation("bus", "slot-0").unwrap()
}

k8s_openapi::k8s_if_ge_1_37! {
    #[test]
    fn skip_all_transfer_needs_no_worker() {
        controller_only().unwrap();
    }
}

#[test]
fn transfer_requires_exact_device_confirmation_across_controller_restarts() {
    let sim = Simulation::new([]);
    let old = bus();
    let mut next = bus();
    next.epoch = "store:2".into();
    let peer = allocation("peer", "slot-1").unwrap();
    sim.activate(None, old.clone()).unwrap();
    sim.activate(None, peer.clone()).unwrap();
    let open = sim.read(&old).unwrap();
    assert!(sim.disable(&open).is_err());
    assert!(sim.activate(None, next.clone()).is_err());
    assert!(sim.activate(Some(&open), next.clone()).is_err());
    assert!(revoke_once(&sim, &old).unwrap().is_none());

    // A new controller pass has only the observed state after a lost reply.
    assert!(revoke_once(&sim, &old).unwrap().is_none());
    let request = sim.read(&old).unwrap();
    assert!(sim.activate(Some(&request), next.clone()).is_err());
    assert!(sim.revoke(&open).is_err());
    assert!(sim.forwards(&old).unwrap());
    assert!(!sim.forwards(&next).unwrap());
    assert!(sim.forwards(&peer).unwrap());

    sim.disable(&request).unwrap();
    assert!(!sim.forwards(&old).unwrap());
    assert!(!sim.forwards(&next).unwrap());
    let confirmed = revoke_once(&sim, &old).unwrap().unwrap();
    assert!(sim.activate(Some(&request), next.clone()).is_err());
    assert!(sim.activate(Some(&confirmed), old.clone()).is_err());
    assert!(sim.activate(Some(&confirmed), peer.clone()).is_err());
    sim.activate(Some(&confirmed), next.clone()).unwrap();

    assert!(revoke_once(&sim, &old).is_err());
    assert_eq!(sim.read(&next).unwrap().access, Access::Open);
    assert!(sim.revoke(&open).is_err());
    assert!(sim.disable(&request).is_err());
    assert!(sim.activate(Some(&confirmed), next.clone()).is_err());
    assert!(sim.forwards(&next).unwrap());
    assert!(sim.forwards(&peer).unwrap());
    assert!(!sim.forwards(&old).unwrap());

    sim.revoke(&sim.read(&next).unwrap()).unwrap();
    sim.disable(&sim.read(&next).unwrap()).unwrap();
    let latest = sim.read(&next).unwrap();
    let mut third = bus();
    third.epoch = "store:3".into();
    assert!(sim.activate(Some(&latest), old).is_err());
    assert!(sim.activate(Some(&confirmed), third.clone()).is_err());
    sim.activate(Some(&latest), third.clone()).unwrap();
    assert!(sim.forwards(&third).unwrap());
    assert!(sim.forwards(&peer).unwrap());
}

fn resolved(binding: &FabricAttachment) -> ResolvedClaim {
    ResolvedClaim {
        claim: claim_ref(&binding.owner),
        devices: vec![AllocatedDevice::new(
            binding.pool.clone(),
            binding.device.clone(),
            Some("fabric".into()),
        )],
    }
}

fn ready(binding: &FabricAttachment) -> resourcev1::ResourceClaim {
    let mut status = kube_mock::allocated_claim_status(DRIVER, POOL, &binding.device, "fabric");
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
        device: binding.device.to_string(),
        conditions: Some(vec![
            condition("Ready", "True"),
            condition("Failed", "False"),
        ]),
        data: Some(runtime::RawExtension(json::json!({
            "fabricID": binding.owner.uid,
            "allocationEpoch": binding.epoch
        }))),
        ..default()
    }]);
    let mut claim = kube_mock::resource_claim(
        &binding.owner.name,
        NAMESPACE,
        &binding.owner.uid,
        Some(status),
    );
    claim.metadata.resource_version = Some("23".into());
    let result = &mut claim.allocation_results_mut().unwrap()[0];
    result.binding_conditions = Some(vec!["fabric.example.com/Ready".into()]);
    result.binding_failure_conditions = Some(vec!["fabric.example.com/Failed".into()]);
    let spec = resourcev1::ResourceClaimSpec {
        devices: Some(resourcev1::DeviceClaim {
            requests: Some(vec![resourcev1::DeviceRequest {
                name: "fabric".into(),
                exactly: Some(resourcev1::ExactDeviceRequest {
                    device_class_name: "fabric".into(),
                    ..default()
                }),
                ..default()
            }]),
            ..default()
        }),
    };
    k8s_openapi::k8s_if_ge_1_37! {
        let spec = Some(spec);
    }
    claim.spec = spec;
    claim
}

// Permit only named claim reads. A batch can resolve in either order.
async fn serve<T>(
    mut api: kube_mock::MockKubeHandle,
    claims: &[resourcev1::ResourceClaim],
    operation: impl Future<Output = T>,
) -> T {
    let mut operation = pin!(operation);
    loop {
        tokio::select! {
            result = &mut operation => return result,
            Some((request, send)) = api.next_request() => {
                assert_eq!(request.method(), http::Method::GET);
                let name = request.uri().path().strip_prefix(
                    "/apis/resource.k8s.io/v1/namespaces/workload/resourceclaims/"
                ).unwrap();
                let claim = claims.iter().find(|claim| claim.metadata.name.as_deref() == Some(name)).unwrap();
                let body = client::Body::from(json::to_vec(claim).unwrap());
                send.send_response(http::Response::new(body));
            }
        }
    }
}

async fn prepare(
    local: Local,
    binding: &FabricAttachment,
) -> Result<Vec<PreparedDevice>, PrepareError> {
    let (client, api) = mock_kube_client();
    let worker = worker(client, pool(NodeOperations::Required), local);
    let claim = resolved(binding);
    serve(
        api,
        &[ready(binding)],
        worker.prepare(slice::from_ref(&claim)),
    )
    .await
    .remove(&claim.claim)
    .unwrap()
}

// Poll one step at a time through the simulated device's submission and
// response boundaries. Dropping the future here models a cancelled RPC.
async fn pause_at(
    mut operation: std::pin::Pin<&mut impl Future>,
    local: &Local,
    claim: &ClaimRef,
    phase: Phase,
) -> Record {
    loop {
        assert!(futures::poll!(&mut operation).is_pending());
        if let Some(record) = local.observe(claim).unwrap()
            && record.phase == phase
        {
            return record;
        }
        tokio::task::yield_now().await;
    }
}

async fn interrupt(sim: &Simulation, phase: Phase) -> Record {
    let (client, api) = mock_kube_client();
    let worker = worker(client, pool(NodeOperations::Required), sim.node("left"));
    let claim = resolved(&bus());
    let local = sim.node("left");
    let mut prepare = pin!(worker.prepare(slice::from_ref(&claim)));
    serve(
        api,
        &[ready(&bus())],
        pause_at(prepare.as_mut(), &local, &claim.claim, phase),
    )
    .await
}

#[tokio::test]
async fn conditional_commands_cannot_cross_retirement_or_reuse() {
    let sim = Simulation::new(["left"]);
    sim.activate(None, bus()).unwrap();
    let local = sim.node("left");
    let claim = claim_ref(&bus().owner);
    let pending = interrupt(&sim, Phase::Attaching).await;
    let retiring = pause_at(pin!(local.detach(&claim)), &local, &claim, Phase::Detaching).await;
    assert!(local.commit(&pending).is_err());
    assert!(prepare(sim.node("left"), &bus()).await.is_err());
    sim.node("left").detach(&claim).await.unwrap();
    assert!(local.commit(&pending).is_err());
    assert_eq!(local.effects(), 0);

    prepare(sim.node("left"), &bus()).await.unwrap();
    let current = local.observe(&claim).unwrap().unwrap();
    assert!(local.commit(&retiring).is_err());
    assert!(local.commit(&pending).is_err());
    assert!(sim.drain(&pending).is_err());
    assert!(local.detach(&claim).await.is_err());
    assert_eq!(local.observe(&claim).unwrap().unwrap(), current);
    assert!(sim.connected(&current).unwrap());
    sim.drain(&current).unwrap();
    local.detach(&claim).await.unwrap();
    prepare(sim.node("left"), &bus()).await.unwrap();
    assert!(sim.drain(&current).is_err());
    assert!(local.detach(&claim).await.is_err());
    let replacement = local.observe(&claim).unwrap().unwrap();
    assert_ne!(replacement, current);
    assert!(!sim.connected(&current).unwrap());
    assert!(sim.connected(&replacement).unwrap());
    assert_eq!(local.effects(), 2);
}

#[tokio::test]
async fn missing_and_conflicting_evidence_fails_closed() {
    let sim = Simulation::new(["left"]);
    let local = sim.node("left");
    let mut claim = claim_ref(&bus().owner);
    assert!(prepare(sim.node("left"), &bus()).await.is_err());
    sim.activate(None, bus()).unwrap();
    assert!(prepare(sim.node("unknown"), &bus()).await.is_err());
    assert!(sim.node("unknown").detach(&claim).await.is_err());
    prepare(sim.node("left"), &bus()).await.unwrap();
    let before = local.observe(&claim).unwrap();
    let mut new = bus();
    new.epoch = "store:2".into();
    transfer(&sim, &bus(), &new).unwrap();
    assert!(prepare(sim.node("left"), &new).await.is_err());
    assert_eq!(local.observe(&claim).unwrap(), before);
    claim.name = "other".into();
    assert!(local.detach(&claim).await.is_err());
    assert_eq!(local.effects(), 1);
}

#[tokio::test]
async fn policy_identity_and_deletion_are_checked_before_local_work() {
    let sim = Simulation::new(["left"]);
    let local = sim.node("left");
    sim.activate(None, bus()).unwrap();
    let (client, api) = mock_kube_client();
    let skip = worker(client, pool(NodeOperations::SkipAll), sim.node("left"));
    let claim = resolved(&bus());
    let result = serve(api, &[], skip.prepare(slice::from_ref(&claim))).await;
    assert!(result[&claim.claim].is_err());

    let (client, api) = mock_kube_client();
    let required = worker(client, pool(NodeOperations::Required), sim.node("left"));
    let mut deleted = ready(&bus());
    deleted.metadata.deletion_timestamp = Some(metav1::Time::now());
    let mut wrong = resolved(&allocation("peer", "slot-1").unwrap());
    wrong.devices[0].request_name = Some("wrong".into());
    let result = serve(
        api,
        &[deleted],
        required.prepare(&[claim.clone(), wrong.clone()]),
    )
    .await;
    assert_eq!(result.len(), 2);
    assert!(result[&claim.claim].is_err());
    assert!(result[&wrong.claim].is_err());

    let mut expected = bus();
    expected.epoch = "store:2".into();
    let mut mismatch = expected.clone();
    mismatch.owner.uid = "unrelated".into();
    transfer(&sim, &bus(), &mismatch).unwrap();
    assert!(prepare(sim.node("left"), &expected).await.is_err());
    assert!(local.observe(&claim.claim).unwrap().is_none());
    assert_eq!(local.effects(), 0);
}

#[tokio::test]
async fn revocation_stops_inflight_attach_before_the_device_disables_traffic() {
    let sim = Simulation::new(["left", "right"]);
    sim.activate(None, bus()).unwrap();
    prepare(sim.node("right"), &bus()).await.unwrap();
    let claim = claim_ref(&bus().owner);
    let peer = sim.node("right").observe(&claim).unwrap().unwrap();
    let late = interrupt(&sim, Phase::Attaching).await;
    let local = sim.node("left");
    assert!(revoke_once(&sim, &bus()).unwrap().is_none());
    assert!(sim.connected(&peer).unwrap());
    assert!(local.commit(&late).is_err());
    assert!(prepare(sim.node("left"), &bus()).await.is_err());
    assert_eq!(local.effects(), 0);
    sim.disable(&sim.read(&bus()).unwrap()).unwrap();
    assert!(!sim.connected(&peer).unwrap());
    assert!(local.commit(&late).is_err());
    assert_eq!(local.observe(&claim).unwrap().unwrap(), late);
}

#[tokio::test]
async fn ownership_checked_at_commit_and_again_before_reply() {
    for phase in [Phase::Attaching, Phase::Attached] {
        let sim = Simulation::new(["left"]);
        sim.activate(None, bus()).unwrap();
        let local = sim.node("left");
        let (client, api) = mock_kube_client();
        let worker = worker(client, pool(NodeOperations::Required), sim.node("left"));
        let claim = resolved(&bus());
        let mut prepare = pin!(worker.prepare(slice::from_ref(&claim)));
        let target = serve(
            api,
            &[ready(&bus())],
            pause_at(prepare.as_mut(), &local, &claim.claim, phase),
        )
        .await;
        let mut replacement = bus();
        replacement.epoch = "store:2".into();
        transfer(&sim, &bus(), &replacement).unwrap();
        assert!(prepare.await[&claim.claim].is_err());
        assert_eq!(local.observe(&claim.claim).unwrap().unwrap(), target);
        assert_eq!(local.effects(), u64::from(phase == Phase::Attached));
    }
}

#[tokio::test]
async fn cancelled_and_concurrent_prepares_converge_after_revalidation() {
    for phase in [Phase::Attaching, Phase::Attached] {
        let sim = Simulation::new(["left"]);
        sim.activate(None, bus()).unwrap();
        let local = sim.node("left");
        interrupt(&sim, phase).await;
        assert_eq!(local.effects(), u64::from(phase == Phase::Attached));
        let binding = bus();
        let (a, b) = tokio::join!(
            prepare(sim.node("left"), &binding),
            prepare(sim.node("left"), &binding)
        );
        let first = a.unwrap();
        assert_eq!(first, b.unwrap());
        assert_eq!(first, vec![PreparedDevice::new(bus().pool, bus().device)]);
        assert_eq!(prepare(sim.node("left"), &bus()).await.unwrap(), first);
        let mut stale = bus();
        stale.epoch = "store:0".into();
        assert!(prepare(sim.node("left"), &stale).await.is_err());
        assert_eq!(local.effects(), 1);
    }
}

#[tokio::test]
async fn interrupted_detach_is_repeatable_and_local() {
    for phase in [Phase::Detaching, Phase::Empty] {
        let sim = Simulation::new(["left", "right"]);
        sim.activate(None, bus()).unwrap();
        let claim = claim_ref(&bus().owner);
        let left = sim.node("left");
        let right = sim.node("right");
        for name in ["left", "right"] {
            prepare(sim.node(name), &bus()).await.unwrap();
        }
        let peer = right.observe(&claim).unwrap().unwrap();
        let rebuild = || {
            worker(
                mock_kube_client().0,
                pool(NodeOperations::Required),
                sim.node("left"),
            )
        };
        pause_at(pin!(rebuild().unprepare(&claim)), &left, &claim, phase).await;
        for _ in 0..2 {
            rebuild().unprepare(&claim).await.unwrap();
            assert_eq!(left.observe(&claim).unwrap().unwrap().phase, Phase::Empty);
            assert_eq!(right.observe(&claim).unwrap().unwrap(), peer);
            assert_eq!(left.active(&bus().device).unwrap(), bus());
        }
    }
}
