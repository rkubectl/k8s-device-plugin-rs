//! One simulated device owns both the allocation fence and endpoint history.
//! The lock models atomic device commands, never a lock held by the worker
//! across I/O. A real device must retain this state independently of the RPC.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;

use parking_lot::Mutex;

use k8s_device_plugin_dra_core::ClaimRef;
use k8s_device_plugin_dra_core::DeviceName;
use k8s_device_plugin_dra_fabric::FabricAttachment;

#[derive(Debug, Default)]
struct State {
    grants: BTreeMap<DeviceName, Grant>,
    used_epochs: BTreeSet<(DeviceName, String)>,
    nodes: BTreeMap<&'static str, History>,
}

// Admission closes on request. The device can still forward traffic until
// it completes the operation, even if every worker has disconnected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Access {
    Open,
    Revoking,
    Disabled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Grant {
    binding: FabricAttachment,
    pub(super) access: Access,
}

#[derive(Debug, Default)]
struct History {
    // Index by UID like the metadata directory. Check the complete identity
    // even on cleanup, so a different name cannot report a false absence.
    records: BTreeMap<String, Record>,
    #[cfg(test)]
    effects: usize,
}

// Within a generation each transition goes forward. Together, generation
// and phase are the conditional revision. Empty retains the last handle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Phase {
    Attaching,
    Attached,
    Drained,
    Detaching,
    Empty,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Record {
    node: &'static str,
    binding: FabricAttachment,
    generation: u64,
    pub(super) phase: Phase,
}

impl State {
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
        self.history(target.node)?
            .records
            .get_mut(&target.binding.owner.uid)
            .filter(|record| **record == *target)
            .ok_or_else(|| io::Error::other("stale endpoint revision"))
    }

    fn lookup(&mut self, node: &str, claim: &ClaimRef) -> io::Result<Option<&mut Record>> {
        let record = self.history(node)?.records.get_mut(&claim.uid);
        if let Some(entry) = &record {
            let owner = &entry.binding.owner;
            if entry.node != node
                || entry.generation == 0
                || entry.binding.epoch.is_empty()
                || !matches_claim(owner, claim)
            {
                return Err(io::Error::other(
                    "invalid endpoint history or claim identity",
                ));
            }
        }
        Ok(record)
    }
}

fn matches_claim(owner: &super::Owner, claim: &ClaimRef) -> bool {
    owner.uid == claim.uid && owner.namespace == claim.namespace && owner.name == claim.name
}

/// Only the independent controller and endpoint owner have this capability.
pub(super) struct Simulation(Arc<Mutex<State>>);

impl Simulation {
    pub(super) fn new(nodes: impl IntoIterator<Item = &'static str>) -> Self {
        let mut state = State::default();
        for node in nodes {
            state.nodes.insert(node, History::default());
        }
        Self(Arc::new(Mutex::new(state)))
    }

    pub(super) fn node(&self, node: &'static str) -> Local {
        Local {
            node,
            state: Arc::clone(&self.0),
        }
    }

    pub(super) fn read(&self, expected: &FabricAttachment) -> io::Result<Grant> {
        self.0
            .lock()
            .grants
            .get(&expected.device)
            .filter(|grant| grant.binding == *expected)
            .cloned()
            .ok_or_else(|| io::Error::other("missing or changed allocation"))
    }

    // None is valid only for initial provisioning. Replacements must carry
    // the observed confirmation for this exact slot and previous allocation.
    pub(super) fn activate(
        &self,
        previous: Option<&Grant>,
        binding: FabricAttachment,
    ) -> io::Result<()> {
        let mut state = self.0.lock();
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
    }

    fn transition(&self, observed: &Grant, from: Access, to: Access) -> io::Result<()> {
        let mut state = self.0.lock();
        let grant = state
            .grants
            .get_mut(&observed.binding.device)
            .filter(|current| **current == *observed && current.access == from)
            .ok_or_else(|| io::Error::other("stale revocation command"))?;
        grant.access = to;
        Ok(())
    }

    pub(super) fn revoke(&self, observed: &Grant) -> io::Result<()> {
        self.transition(observed, Access::Open, Access::Revoking)
    }

    // Only the simulated device can declare that traffic has stopped.
    pub(super) fn disable(&self, request: &Grant) -> io::Result<()> {
        self.transition(request, Access::Revoking, Access::Disabled)
    }

    pub(super) fn forwards(&self, binding: &FabricAttachment) -> bool {
        self.0.lock().forwards(binding)
    }

    pub(super) fn connected(&self, endpoint: &Record) -> bool {
        let mut state = self.0.lock();
        endpoint.phase == Phase::Attached
            && state.forwards(&endpoint.binding)
            && state.current(endpoint).is_ok()
    }

    pub(super) fn drain(&self, target: &Record) -> io::Result<()> {
        let mut state = self.0.lock();
        let record = state.current(target)?;
        if !matches!(record.phase, Phase::Attaching | Phase::Attached) {
            return Err(io::Error::other("endpoint is already retiring"));
        }
        record.phase = Phase::Drained;
        Ok(())
    }
}

/// Worker capability. No shared mutations or authority to declare a drain.
#[derive(Debug)]
pub struct Local {
    node: &'static str,
    state: Arc<Mutex<State>>,
}

impl Local {
    pub(super) fn active(&self, device: &DeviceName) -> io::Result<FabricAttachment> {
        self.state.lock().active(device).cloned()
    }

    pub(super) fn observe(&self, claim: &ClaimRef) -> io::Result<Option<Record>> {
        Ok(self.state.lock().lookup(self.node, claim)?.cloned())
    }

    fn begin_attach(&self, claim: &ClaimRef, binding: &FabricAttachment) -> io::Result<Record> {
        if !matches_claim(&binding.owner, claim) {
            return Err(io::Error::other("wrong endpoint owner"));
        }
        let mut state = self.state.lock();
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
            node: self.node,
            binding: binding.clone(),
            generation,
            phase: Phase::Attaching,
        };
        state
            .history(self.node)?
            .records
            .insert(claim.uid.clone(), record.clone());
        Ok(record)
    }

    pub(super) fn commit(&self, target: &Record) -> io::Result<Record> {
        if target.node != self.node {
            return Err(io::Error::other("wrong worker"));
        }
        let mut state = self.state.lock();
        let mut confirmed = target.clone();
        confirmed.phase = match target.phase {
            Phase::Attaching => {
                state.authorize(&target.binding)?;
                Phase::Attached
            }
            Phase::Detaching => Phase::Empty,
            _ => return Err(io::Error::other("no pending command")),
        };
        let history = state.history(self.node)?;
        let current = history
            .records
            .get_mut(&target.binding.owner.uid)
            .ok_or_else(|| io::Error::other("missing endpoint intent"))?;
        if *current == *target {
            current.phase = confirmed.phase;
            #[cfg(test)]
            if confirmed.phase == Phase::Attached {
                history.effects += 1;
            }
        } else if *current != confirmed {
            // A concurrent retry is safe only if it completed this exact command.
            return Err(io::Error::other("stale endpoint command"));
        }
        Ok(confirmed)
    }

    pub(super) async fn attach(
        &self,
        claim: &ClaimRef,
        binding: &FabricAttachment,
    ) -> io::Result<()> {
        let mut target = self.begin_attach(claim, binding)?;
        if target.phase == Phase::Attaching {
            // Model an interrupted submission or a lost reply after effect.
            tokio::task::yield_now().await;
            target = self.commit(&target)?;
            tokio::task::yield_now().await;
        }
        let mut state = self.state.lock();
        state.authorize(binding)?;
        state.current(&target)?;
        Ok(())
    }

    fn begin_detach(&self, claim: &ClaimRef) -> io::Result<Option<Record>> {
        let mut state = self.state.lock();
        let Some(record) = state.lookup(self.node, claim)? else {
            return Ok(None);
        };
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
    }

    pub(super) async fn detach(&self, claim: &ClaimRef) -> io::Result<()> {
        let Some(target) = self.begin_detach(claim)? else {
            return Ok(());
        };
        tokio::task::yield_now().await;
        let confirmed = self.commit(&target)?;
        tokio::task::yield_now().await;
        self.state.lock().current(&confirmed)?;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn effects(&self) -> usize {
        self.state.lock().nodes[self.node].effects
    }
}

#[cfg(test)]
#[tokio::test]
async fn invalid_generation_blocks_both_operations_without_resetting_history() {
    let sim = Simulation::new(["left"]);
    let binding = super::allocation("bus", "slot-0").unwrap();
    let claim = super::claim_ref(&binding.owner);
    sim.activate(None, binding.clone()).unwrap();
    let local = sim.node("left");
    local.attach(&claim, &binding).await.unwrap();
    let mut corrupt = local.observe(&claim).unwrap().unwrap();
    corrupt.generation = 0;
    sim.0
        .lock()
        .history("left")
        .unwrap()
        .records
        .insert(claim.uid.clone(), corrupt.clone());
    assert!(local.attach(&claim, &binding).await.is_err());
    assert!(local.detach(&claim).await.is_err());
    assert_eq!(sim.0.lock().nodes["left"].records[&claim.uid], corrupt);
    assert_eq!(local.effects(), 1);
}
