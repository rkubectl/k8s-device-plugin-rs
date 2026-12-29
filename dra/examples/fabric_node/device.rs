//! One simulated device owns both the allocation fence and endpoint history.
//! The lock models atomic device commands, never a lock held by the worker
//! across I/O. A real device must retain this state independently of the RPC.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;

use camino::Utf8Path;
#[cfg(test)]
use parking_lot::Mutex;
use serde::Deserialize;
use serde::Serialize;
use tokio::task;

use k8s_device_plugin_dra_core::ClaimRef;
use k8s_device_plugin_dra_core::DeviceName;
use k8s_device_plugin_dra_core::DriverName;
use k8s_device_plugin_dra_core::PoolName;
use k8s_device_plugin_dra_fabric::FabricAttachment;
use k8s_device_plugin_dra_fabric::Owner;

use super::claim_ref;
use super::store::Store;

// Keep the snapshot format private to the simulator.
#[derive(Deserialize, Serialize)]
#[serde(remote = "FabricAttachment", deny_unknown_fields)]
struct Binding {
    driver: DriverName,
    pool: PoolName,
    device: DeviceName,
    owner: Owner,
    epoch: String,
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct State {
    grants: BTreeMap<DeviceName, Grant>,
    used_epochs: BTreeSet<(DeviceName, String)>,
    nodes: BTreeMap<String, History>,
}

// Admission closes on request. The device can still forward traffic until
// it completes the operation, even if every worker has disconnected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) enum Access {
    Open,
    Revoking,
    Disabled,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Grant {
    #[serde(with = "Binding")]
    binding: FabricAttachment,
    pub(super) access: Access,
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct History {
    // Index by UID like the metadata directory. Check the complete identity
    // even on cleanup, so a different name cannot report a false absence.
    records: BTreeMap<String, Record>,
    // Observable device state. An effect can precede its confirmation.
    programmed: BTreeMap<String, u64>,
    effects: u64,
}

// Within a generation each transition goes forward. Together, generation
// and phase are the conditional revision. Empty retains the last handle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) enum Phase {
    Attaching,
    Attached,
    Drained,
    Detaching,
    Empty,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    node: String,
    #[serde(with = "Binding")]
    binding: FabricAttachment,
    generation: u64,
    pub(super) phase: Phase,
}

impl State {
    fn new(nodes: impl IntoIterator<Item = &'static str>) -> Self {
        Self {
            nodes: nodes
                .into_iter()
                .map(|node| (node.to_owned(), History::default()))
                .collect(),
            ..Self::default()
        }
    }

    pub(super) fn validate(&self) -> io::Result<()> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "inconsistent device history");
        let valid = |binding: &FabricAttachment| {
            !binding.owner.name.is_empty()
                && !binding.owner.namespace.is_empty()
                && !binding.owner.uid.is_empty()
                && !binding.epoch.is_empty()
                && self
                    .used_epochs
                    .contains(&(binding.device.clone(), binding.epoch.clone()))
        };
        if self
            .used_epochs
            .iter()
            .any(|(device, epoch)| epoch.is_empty() || !self.grants.contains_key(device))
        {
            return Err(invalid());
        }
        for (device, grant) in &self.grants {
            if grant.binding.device != *device || !valid(&grant.binding) {
                return Err(invalid());
            }
        }
        for (node, history) in &self.nodes {
            if node.is_empty()
                || history
                    .programmed
                    .keys()
                    .any(|uid| !history.records.contains_key(uid))
            {
                return Err(invalid());
            }
            for (uid, record) in &history.records {
                let binding = &record.binding;
                let grant = self.grants.get(&binding.device).ok_or_else(invalid)?;
                let effect = history.programmed.get(uid);
                if record.node != *node
                    || binding.owner.uid != *uid
                    || record.generation == 0
                    || !valid(binding)
                    || binding.driver != grant.binding.driver
                    || binding.pool != grant.binding.pool
                    || (binding.epoch == grant.binding.epoch && binding != &grant.binding)
                    || effect.is_some_and(|generation| *generation != record.generation)
                    || (record.phase == Phase::Attached && effect.is_none())
                    || (matches!(record.phase, Phase::Drained | Phase::Empty) && effect.is_some())
                {
                    return Err(invalid());
                }
            }
        }
        Ok(())
    }

    fn active(&self, device: &DeviceName) -> io::Result<&FabricAttachment> {
        self.grants
            .get(device)
            .filter(|grant| grant.access == Access::Open)
            .map(|grant| &grant.binding)
            .ok_or_else(|| io::Error::other("inactive device"))
    }

    fn forwards(&self, binding: &FabricAttachment) -> bool {
        self.grants
            .get(&binding.device)
            .is_some_and(|grant| grant.binding == *binding && grant.access != Access::Disabled)
    }

    fn authorize(&self, binding: &FabricAttachment) -> io::Result<()> {
        if self.active(&binding.device)? != binding {
            return Err(io::Error::other("allocation is no longer active"));
        }
        Ok(())
    }

    fn history(&mut self, node: &str) -> io::Result<&mut History> {
        self.nodes
            .get_mut(node)
            .ok_or_else(|| io::Error::other("endpoint history unavailable"))
    }

    fn current(&mut self, target: &Record) -> io::Result<&mut Record> {
        self.history(&target.node)?
            .records
            .get_mut(&target.binding.owner.uid)
            .filter(|record| **record == *target)
            .ok_or_else(|| io::Error::other("stale endpoint revision"))
    }

    fn lookup(&self, node: &str, claim: &ClaimRef) -> io::Result<Option<&Record>> {
        let history = self
            .nodes
            .get(node)
            .ok_or_else(|| io::Error::other("endpoint history unavailable"))?;
        let record = history.records.get(&claim.uid);
        if let Some(entry) = record {
            entry.check_identity(node, claim)?;
        }
        Ok(record)
    }
}

impl Record {
    fn check_identity(&self, node: &str, claim: &ClaimRef) -> io::Result<()> {
        if self.node != node
            || self.generation == 0
            || self.binding.epoch.is_empty()
            || !matches_claim(&self.binding.owner, claim)
        {
            return Err(io::Error::other(
                "invalid endpoint history or claim identity",
            ));
        }
        Ok(())
    }
}

fn matches_claim(owner: &Owner, claim: &ClaimRef) -> bool {
    owner.uid == claim.uid && owner.namespace == claim.namespace && owner.name == claim.name
}

/// Only the independent controller and endpoint owner have this capability.
pub(super) struct Simulation(Arc<Store>);

impl Simulation {
    #[cfg(test)]
    pub(super) fn new(nodes: impl IntoIterator<Item = &'static str>) -> Self {
        Self(Arc::new(Store::Memory(Mutex::new(State::new(nodes)))))
    }

    pub(super) fn create(
        root: &Utf8Path,
        nodes: impl IntoIterator<Item = &'static str>,
    ) -> io::Result<Self> {
        Ok(Self(Arc::new(Store::create(root, &State::new(nodes))?)))
    }

    pub(super) fn open(root: &Utf8Path) -> io::Result<Self> {
        Ok(Self(Arc::new(Store::open(root)?)))
    }

    pub(super) fn node(&self, node: &'static str) -> Local {
        Local {
            node,
            state: Arc::clone(&self.0),
        }
    }

    pub(super) fn read(&self, expected: &FabricAttachment) -> io::Result<Grant> {
        self.0.read(|state| {
            state
                .grants
                .get(&expected.device)
                .filter(|grant| grant.binding == *expected)
                .cloned()
                .ok_or_else(|| io::Error::other("missing or changed allocation"))
        })
    }

    // None is valid only for initial provisioning. Replacements must carry
    // the observed confirmation for this exact slot and previous allocation.
    pub(super) fn activate(
        &self,
        previous: Option<&Grant>,
        binding: FabricAttachment,
    ) -> io::Result<()> {
        self.0.update(|state| {
            if state.grants.get(&binding.device) != previous
                || previous.is_some_and(|old| {
                    old.access != Access::Disabled
                        || old.binding.driver != binding.driver
                        || old.binding.pool != binding.pool
                })
            {
                return Err(io::Error::other("previous revocation is not confirmed"));
            }
            if binding.epoch.is_empty()
                || !state
                    .used_epochs
                    .insert((binding.device.clone(), binding.epoch.clone()))
            {
                return Err(io::Error::other("missing or reused allocation epoch"));
            }
            state.grants.insert(
                binding.device.clone(),
                Grant {
                    binding,
                    access: Access::Open,
                },
            );
            Ok(())
        })
    }

    fn transition(&self, observed: &Grant, from: Access, to: Access) -> io::Result<()> {
        self.0.update(|state| {
            let grant = state
                .grants
                .get_mut(&observed.binding.device)
                .filter(|current| **current == *observed && current.access == from)
                .ok_or_else(|| io::Error::other("stale revocation command"))?;
            grant.access = to;
            Ok(())
        })
    }

    pub(super) fn revoke(&self, observed: &Grant) -> io::Result<()> {
        self.transition(observed, Access::Open, Access::Revoking)
    }

    // Only the simulated device can declare that traffic has stopped.
    pub(super) fn disable(&self, request: &Grant) -> io::Result<()> {
        self.transition(request, Access::Revoking, Access::Disabled)
    }

    pub(super) fn forwards(&self, binding: &FabricAttachment) -> io::Result<bool> {
        self.0.read(|state| Ok(state.forwards(binding)))
    }

    pub(super) fn connected(&self, endpoint: &Record) -> io::Result<bool> {
        self.0.read(|state| {
            let history = state
                .nodes
                .get(&endpoint.node)
                .ok_or_else(|| io::Error::other("endpoint history unavailable"))?;
            let uid = &endpoint.binding.owner.uid;
            Ok(state.forwards(&endpoint.binding)
                && history.programmed.get(uid) == Some(&endpoint.generation)
                && history
                    .records
                    .get(uid)
                    .is_some_and(|current| current.binding == endpoint.binding))
        })
    }

    pub(super) fn drain(&self, target: &Record) -> io::Result<()> {
        self.0.update(|state| {
            let record = state.current(target)?;
            if !matches!(record.phase, Phase::Attaching | Phase::Attached) {
                return Err(io::Error::other("endpoint is already retiring"));
            }
            record.phase = Phase::Drained;
            // A trusted drain ends access even before local cleanup.
            state
                .history(&target.node)?
                .programmed
                .remove(&target.binding.owner.uid);
            Ok(())
        })
    }
}

/// Worker capability. No shared mutations or authority to declare a drain.
#[derive(Clone, Debug)]
pub struct Local {
    node: &'static str,
    state: Arc<Store>,
}

impl Local {
    pub(super) fn active(&self, device: &DeviceName) -> io::Result<FabricAttachment> {
        self.state.read(|state| state.active(device).cloned())
    }

    pub(super) fn observe(&self, claim: &ClaimRef) -> io::Result<Option<Record>> {
        self.state
            .read(|state| Ok(state.lookup(self.node, claim)?.cloned()))
    }

    fn begin_attach(&self, claim: &ClaimRef, binding: &FabricAttachment) -> io::Result<Record> {
        if !matches_claim(&binding.owner, claim) {
            return Err(io::Error::other("wrong endpoint owner"));
        }
        self.state.update(|state| {
            state.authorize(binding)?;
            let generation = match state.lookup(self.node, claim)? {
                None => 1,
                Some(old) if old.phase == Phase::Empty => old
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| io::Error::other("endpoint generation exhausted"))?,
                Some(old)
                    if old.binding == *binding
                        && matches!(old.phase, Phase::Attaching | Phase::Attached) =>
                {
                    return Ok(old.clone());
                }
                Some(_) => {
                    return Err(io::Error::other(
                        "resolve previous endpoint before attaching",
                    ));
                }
            };
            let record = Record {
                node: self.node.to_owned(),
                binding: binding.clone(),
                generation,
                phase: Phase::Attaching,
            };
            state
                .history(self.node)?
                .records
                .insert(claim.uid.clone(), record.clone());
            Ok(record)
        })
    }

    // Both transactions compare the original revision. A successful effect
    // with a lost acknowledgement leaves the intent and the device result.
    fn program(&self, target: &Record) -> io::Result<Record> {
        if target.node != self.node {
            return Err(io::Error::other("wrong worker"));
        }
        self.state.update(|state| {
            let mut confirmed = target.clone();
            confirmed.phase = match target.phase {
                Phase::Attaching => {
                    state.authorize(&target.binding)?;
                    Phase::Attached
                }
                Phase::Detaching => Phase::Empty,
                _ => return Err(io::Error::other("no pending command")),
            };
            let uid = &target.binding.owner.uid;
            let history = state.history(self.node)?;
            let current = history.records.get(uid);
            if current != Some(target) && current != Some(&confirmed) {
                return Err(io::Error::other("stale endpoint command"));
            }
            if confirmed.phase == Phase::Attached {
                if !history.programmed.contains_key(uid) {
                    history.programmed.insert(uid.clone(), target.generation);
                    history.effects = history
                        .effects
                        .checked_add(1)
                        .ok_or_else(|| io::Error::other("device effect counter exhausted"))?;
                }
            } else {
                history.programmed.remove(uid);
            }
            Ok(confirmed)
        })
    }

    pub(super) fn commit(&self, target: &Record) -> io::Result<Record> {
        let confirmed = self.program(target)?;
        self.state.update(|state| {
            if confirmed.phase == Phase::Attached {
                state.authorize(&target.binding)?;
            }
            let history = state.history(self.node)?;
            let uid = &target.binding.owner.uid;
            let effect = history.programmed.get(uid);
            let expected = (confirmed.phase == Phase::Attached).then_some(&target.generation);
            if effect != expected {
                return Err(io::Error::other("unconfirmed device effect"));
            }
            if history.records.get(uid) != Some(&confirmed) {
                state.current(target)?.phase = confirmed.phase;
            }
            Ok(confirmed)
        })
    }

    async fn command<T: Send + 'static>(
        &self,
        execute: impl FnOnce(&Self) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        #[cfg(test)]
        if matches!(*self.state, Store::Memory(_)) {
            return execute(self);
        }
        let local = self.clone();
        task::spawn_blocking(move || execute(&local))
            .await
            .map_err(io::Error::other)?
    }

    pub(super) async fn read_active(&self, device: DeviceName) -> io::Result<FabricAttachment> {
        self.command(move |local| local.active(&device)).await
    }

    pub(super) async fn attach(
        &self,
        claim: &ClaimRef,
        binding: &FabricAttachment,
    ) -> io::Result<()> {
        let claim = claim.clone();
        let binding = binding.clone();
        let mut target = self
            .command(move |local| local.begin_attach(&claim, &binding))
            .await?;
        if target.phase == Phase::Attaching {
            // Model an interrupted submission or a lost reply after effect.
            task::yield_now().await;
            target = self.command(move |local| local.commit(&target)).await?;
            task::yield_now().await;
        }
        self.command(move |local| {
            local.state.read(|state| {
                state.authorize(&target.binding)?;
                if state.lookup(local.node, &claim_ref(&target.binding.owner))? != Some(&target) {
                    return Err(io::Error::other("stale endpoint revision"));
                }
                Ok(())
            })
        })
        .await
    }

    fn begin_detach(&self, claim: &ClaimRef) -> io::Result<Option<Record>> {
        self.state.update(|state| {
            let Some(record) = state.history(self.node)?.records.get_mut(&claim.uid) else {
                return Ok(None);
            };
            record.check_identity(self.node, claim)?;
            match record.phase {
                Phase::Empty => return Ok(None),
                Phase::Attaching | Phase::Attached if record.generation > 1 => {
                    return Err(io::Error::other(
                        "confirm drain of the current endpoint before retrying",
                    ));
                }
                // Changing phase fences even a pending attach before removal.
                _ => record.phase = Phase::Detaching,
            }
            Ok(Some(record.clone()))
        })
    }

    pub(super) async fn detach(&self, claim: &ClaimRef) -> io::Result<()> {
        let claim = claim.clone();
        let Some(target) = self
            .command(move |local| local.begin_detach(&claim))
            .await?
        else {
            return Ok(());
        };
        task::yield_now().await;
        let confirmed = self.command(move |local| local.commit(&target)).await?;
        task::yield_now().await;
        self.command(move |local| {
            if local.observe(&claim_ref(&confirmed.binding.owner))? != Some(confirmed) {
                return Err(io::Error::other("stale endpoint revision"));
            }
            Ok(())
        })
        .await
    }

    #[cfg(test)]
    pub(super) fn effects(&self) -> u64 {
        self.state
            .read(|state| Ok(state.nodes[self.node].effects))
            .unwrap()
    }
}

#[cfg(test)]
#[tokio::test]
async fn invalid_generation_blocks_both_operations_without_resetting_history() {
    let sim = Simulation::new(["left"]);
    let binding = super::allocation("bus", "slot-0").unwrap();
    let claim = claim_ref(&binding.owner);
    sim.activate(None, binding.clone()).unwrap();
    let local = sim.node("left");
    local.attach(&claim, &binding).await.unwrap();
    let mut corrupt = local.observe(&claim).unwrap().unwrap();
    corrupt.generation = 0;
    sim.0
        .update(|state| {
            state
                .history("left")?
                .records
                .insert(claim.uid.clone(), corrupt.clone());
            Ok(())
        })
        .unwrap();
    assert!(local.attach(&claim, &binding).await.is_err());
    assert!(local.detach(&claim).await.is_err());
    assert_eq!(
        sim.0
            .read(|state| Ok(state.nodes["left"].records[&claim.uid].clone()))
            .unwrap(),
        corrupt
    );
    assert_eq!(local.effects(), 1);
}
