//! Re-run this test binary as a worker. The parent owns the private directory
//! and checks actual device state after exit, before any retry can repair it.
use std::env;
use std::fs;
use std::process::Command;

use camino::Utf8Path;
use camino_tempfile::Utf8TempDir;
use sha2::Digest as _;
use sha2::Sha256;

use super::*;

const CHILD: &str = "FABRIC_NODE_TEST_EXIT_AFTER";

pub(super) fn crash(root: &Utf8Path, writes: usize, operation: &str) {
    let status = Command::new(env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::recovery::process_loss_at_each_command_boundary",
        ])
        .current_dir(root)
        .env(CHILD, format!("{operation}:{writes}"))
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(86), "{operation} write {writes}");
}

#[tokio::test]
async fn independent_handles_preserve_concurrent_prepares() {
    let dir = Utf8TempDir::new().unwrap();
    let root = dir.path();
    let sim = Simulation::create(&root.join("state"), ["left", "right"]).unwrap();
    let binding = bus();
    sim.activate(None, binding.clone()).unwrap();
    let (first, retry, peer) = tokio::join!(
        prepare(device(root).node("left"), &binding),
        prepare(device(root).node("left"), &binding),
        prepare(device(root).node("right"), &binding),
    );
    let expected = first.unwrap();
    assert_eq!(retry.unwrap(), expected);
    assert_eq!(peer.unwrap(), expected);
    for node in ["left", "right"] {
        let local = sim.node(node);
        let current = local.observe(&claim_ref(&binding.owner)).unwrap().unwrap();
        assert!(sim.connected(&current).unwrap());
        assert_eq!(local.effects(), 1);
    }
}

fn device(root: &Utf8Path) -> Simulation {
    Simulation::open(&root.join("state")).unwrap()
}

#[tokio::test]
async fn process_loss_at_each_command_boundary() {
    if let Ok(step) = env::var(CHILD) {
        let (operation, writes) = step.split_once(':').unwrap();
        let local = device(Utf8Path::new(".")).node("left");
        store::EXIT_AFTER_WRITES
            .set(writes.parse::<usize>().unwrap().into())
            .unwrap();
        match operation {
            "attach" => {
                prepare(local, &bus()).await.unwrap();
            }
            "detach" => local.detach(&claim_ref(&bus().owner)).await.unwrap(),
            _ => panic!("unknown operation"),
        }
        panic!("worker returned before simulated process loss");
    }

    let claim = claim_ref(&bus().owner);
    for writes in 1..=3 {
        let dir = Utf8TempDir::new().unwrap();
        let root = dir.path();
        let sim = Simulation::create(&root.join("state"), ["left", "right"]).unwrap();
        sim.activate(None, bus()).unwrap();
        let right = sim.node("right");
        prepare(sim.node("right"), &bus()).await.unwrap();
        let peer = right.observe(&claim).unwrap().unwrap();

        crash(root, writes, "attach");
        let local = device(root).node("left");
        let entry = local.observe(&claim).unwrap().unwrap();
        assert_eq!(
            entry.phase,
            if writes == 3 {
                Phase::Attached
            } else {
                Phase::Attaching
            }
        );
        assert_eq!(sim.connected(&entry).unwrap(), writes >= 2);
        assert_eq!(local.effects(), u64::from(writes >= 2));
        prepare(device(root).node("left"), &bus()).await.unwrap();
        let attached = local.observe(&claim).unwrap().unwrap();
        assert_eq!(attached.phase, Phase::Attached);
        assert!(sim.connected(&entry).unwrap());
        assert_eq!(local.effects(), 1);

        crash(root, writes, "detach");
        let retiring = local.observe(&claim).unwrap().unwrap();
        assert_eq!(
            retiring.phase,
            if writes == 3 {
                Phase::Empty
            } else {
                Phase::Detaching
            }
        );
        assert_eq!(sim.connected(&attached).unwrap(), writes == 1);
        device(root).node("left").detach(&claim).await.unwrap();
        assert_eq!(local.observe(&claim).unwrap().unwrap().phase, Phase::Empty);
        assert!(!sim.connected(&attached).unwrap());

        // Even in the same epoch, reuse requires a fresh generation and drain.
        prepare(device(root).node("left"), &bus()).await.unwrap();
        let replacement = local.observe(&claim).unwrap().unwrap();
        assert_ne!(attached, replacement);
        assert!(local.commit(&retiring).is_err());
        assert!(sim.drain(&attached).is_err());
        assert!(device(root).node("left").detach(&claim).await.is_err());
        assert!(sim.connected(&replacement).unwrap());
        assert!(!sim.connected(&attached).unwrap());
        sim.drain(&replacement).unwrap();
        device(root).node("left").detach(&claim).await.unwrap();
        assert!(sim.connected(&peer).unwrap());
        assert_eq!(right.observe(&claim).unwrap().unwrap(), peer);
        assert_eq!(local.effects(), 2);
    }
}

#[tokio::test]
async fn revocation_fences_an_unconfirmed_effect_after_exit() {
    let dir = Utf8TempDir::new().unwrap();
    let root = dir.path();
    let sim = Simulation::create(&root.join("state"), ["left"]).unwrap();
    sim.activate(None, bus()).unwrap();
    crash(root, 2, "attach");
    let local = device(root).node("left");
    let claim = claim_ref(&bus().owner);
    let intent = local.observe(&claim).unwrap().unwrap();
    assert!(sim.connected(&intent).unwrap());
    let open = sim.read(&bus()).unwrap();
    sim.revoke(&open).unwrap();
    assert!(local.commit(&intent).is_err());
    assert!(prepare(device(root).node("left"), &bus()).await.is_err());
    assert!(sim.connected(&intent).unwrap());
    let pending = device(root).read(&bus()).unwrap();
    device(root).disable(&pending).unwrap();
    assert!(!sim.connected(&intent).unwrap());
    let disabled = sim.read(&bus()).unwrap();
    let mut next = bus();
    next.epoch = "store:2".into();
    device(root)
        .activate(Some(&disabled), next.clone())
        .unwrap();
    assert!(sim.disable(&pending).is_err());
    assert!(local.commit(&intent).is_err());
    assert!(prepare(sim.node("left"), &next).await.is_err());
    local.detach(&claim).await.unwrap();
    prepare(sim.node("left"), &next).await.unwrap();
    assert!(local.detach(&claim).await.is_err());
    assert!(local.commit(&intent).is_err());
    assert!(!sim.connected(&intent).unwrap());
    assert!(
        sim.connected(&local.observe(&claim).unwrap().unwrap())
            .unwrap()
    );
    sim.revoke(&sim.read(&next).unwrap()).unwrap();
    sim.disable(&sim.read(&next).unwrap()).unwrap();
    assert!(
        device(root)
            .activate(Some(&sim.read(&next).unwrap()), bus())
            .is_err()
    );
}

#[tokio::test]
async fn damaged_or_missing_device_history_never_authorizes_cleanup() {
    let dir = Utf8TempDir::new().unwrap();
    let root = dir.path().join("state");
    let sim = Simulation::create(&root, ["left"]).unwrap();
    sim.activate(None, bus()).unwrap();
    prepare(sim.node("left"), &bus()).await.unwrap();
    let path = root.join("device");
    let mut damaged = fs::read(&path).unwrap();
    let header = b"fabric-node-v1\n";
    let payload = &damaged[header.len() + 32..];
    // Even with a correct checksum an Attached intent cannot substitute for
    // the matching programmed generation.
    let mut state = json::from_slice::<json::Value>(payload).unwrap();
    state["nodes"]["left"]["programmed"]["bus-uid"] = json::json!(2);
    let encoded = json::to_vec(&state).unwrap();
    let mut inconsistent = header.to_vec();
    inconsistent.extend_from_slice(&Sha256::digest(&encoded));
    inconsistent.extend_from_slice(&encoded);
    damaged[header.len()] ^= 1;
    for bytes in [Some(inconsistent), Some(damaged), Some(vec![]), None] {
        if let Some(data) = &bytes {
            fs::write(&path, data).unwrap();
        } else {
            fs::remove_file(&path).unwrap();
        }
        assert!(Simulation::open(&root).is_err());
        assert!(Simulation::create(&root, ["left"]).is_err());
        assert!(sim.read(&bus()).is_err());
        assert!(prepare(sim.node("left"), &bus()).await.is_err());
        assert!(
            sim.node("left")
                .detach(&claim_ref(&bus().owner))
                .await
                .is_err()
        );
        assert_eq!(fs::read(&path).ok(), bytes);
    }
}
