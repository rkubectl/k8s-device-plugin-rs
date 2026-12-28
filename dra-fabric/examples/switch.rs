//! Simulate access to an already provisioned switch. No Kubernetes or hardware I/O.
//! The switch retains records across controller restarts. A real adapter must
//! authenticate its reads, persist its writes and prove effective revocation.
use std::collections::BTreeMap;
use std::io;

use k8s_device_plugin_dra_controller::NodeOperations;
use k8s_device_plugin_dra_core::DeviceName;
use k8s_device_plugin_dra_fabric::Admission;
use k8s_device_plugin_dra_fabric::FabricPool;
use k8s_device_plugin_dra_fabric::MemberAccess;
use k8s_device_plugin_dra_fabric::Owner;

// Ports are exclusive on this switch. Two Pods on one worker can own distinct ports.
type Ports = BTreeMap<String, u16>;
type Candidates = BTreeMap<DeviceName, Ports>;
type Switch = BTreeMap<DeviceName, Record>;

#[derive(Clone, Debug, Eq, PartialEq)]
struct Record {
    owner: Owner,
    epoch: u64,
    revision: u64,
    effective: Ports,
    requested: Option<Ports>,
}

impl Record {
    fn active(claim: &str, epoch: u64, effective: Ports) -> Self {
        Self {
            owner: Owner {
                namespace: "work".into(),
                name: claim.into(),
                uid: format!("uid-{claim}"),
            },
            epoch,
            revision: 1,
            effective,
            requested: None,
        }
    }

    fn access<'a>(&'a self, eligible: &'a Ports) -> MemberAccess<'a, u16> {
        if self.requested.is_some() {
            MemberAccess::Awaiting { eligible }
        } else {
            MemberAccess::Confirmed {
                eligible,
                current: &self.effective,
            }
        }
    }

    // A real switch must enforce this comparison atomically at write time.
    fn request(&mut self, expected: &Self, target: Ports) -> io::Result<()> {
        if self != expected || self.requested.is_some() {
            return Err(io::Error::other("stale switch write"));
        }
        self.revision += 1;
        self.requested = Some(target);
        Ok(())
    }

    // The device applies a pending operation only against its exact version.
    fn complete(&mut self, request: &Self) -> io::Result<()> {
        if self != request {
            return Err(io::Error::other("stale switch operation"));
        }
        self.effective = self
            .requested
            .take()
            .ok_or_else(|| io::Error::other("no pending operation"))?;
        self.revision += 1;
        Ok(())
    }
}

struct Pass {
    records: Switch,
    eligible: Candidates,
}

impl Pass {
    // The maps simulate authenticated reads of the switch and discovery.
    // In Kubernetes retain and compare whole Membership observations as well.
    fn read(switch: &Switch, eligible: &Candidates) -> Self {
        Self {
            records: switch.clone(),
            eligible: eligible.clone(),
        }
    }

    fn plan(&self, pool: &FabricPool) -> io::Result<Candidates> {
        if !self.records.keys().eq(self.eligible.keys()) {
            return Err(io::Error::other("incomplete switch observation"));
        }
        let slots = self
            .records
            .iter()
            .map(|(device, record)| (device.clone(), record.access(&self.eligible[device])))
            .collect();
        // The simulation starts after successful allocation reconciliation.
        pool.plan_access(&slots, Admission::AllowAdditions)
    }

    fn submit(self, pool: &FabricPool, switch: &mut Switch, latest: &Candidates) -> io::Result<()> {
        let changes = self.plan(pool)?;
        if *switch != self.records || latest != &self.eligible {
            return Err(io::Error::other("switch or membership changed"));
        }
        for (device, target) in changes {
            switch
                .get_mut(&device)
                .ok_or_else(|| io::Error::other("missing switch record"))?
                .request(&self.records[&device], target)?;
        }
        Ok(())
    }
}

fn exercise(mode: NodeOperations) -> Result<(), Box<dyn std::error::Error>> {
    let a = "a".parse::<DeviceName>()?;
    let b = "b".parse::<DeviceName>()?;
    let pool = FabricPool::new(
        "fabric.example.com".parse()?,
        "island".parse()?,
        [a.clone(), b.clone()],
        "work",
        "fabric",
        mode,
    )?;
    let mut switch = Switch::from([
        (
            a.clone(),
            Record::active(
                "first",
                1,
                Ports::from([("old".into(), 7), ("stay".into(), 8)]),
            ),
        ),
        (b.clone(), Record::active("second", 2, Ports::new())),
    ]);
    // The replacement and survivor both run on worker-1. The switch identifies
    // their separate endpoints by port, independently of the worker name.
    let mut eligible = Candidates::from([
        (
            a.clone(),
            Ports::from([("new".into(), 7), ("stay".into(), 8)]),
        ),
        (b.clone(), Ports::from([("peer".into(), 9)])),
    ]);
    Pass::read(&switch, &eligible).submit(&pool, &mut switch, &eligible)?;
    let removal = switch[&a].clone();
    assert_eq!(removal.effective["old"], 7);
    assert_eq!(removal.requested, Some(Ports::from([("stay".into(), 8)])));
    assert!(switch[&b].requested.is_none());

    // A restarted controller sees the request, but the old path is still open.
    assert!(Pass::read(&switch, &eligible).plan(&pool)?.is_empty());
    switch
        .get_mut(&a)
        .ok_or_else(|| io::Error::other("missing switch record"))?
        .complete(&removal)?;
    assert!(!switch[&a].effective.contains_key("old"));
    Pass::read(&switch, &eligible).submit(&pool, &mut switch, &eligible)?;
    for (device, record) in &mut switch {
        let request = record.clone();
        record.complete(&request)?;
        assert_eq!(record.effective, eligible[device]);
    }
    assert!(Pass::read(&switch, &eligible).plan(&pool)?.is_empty());
    println!("{mode:?}: replacement and peer admitted after port removal");

    // Last departure removes the peer's path without releasing its allocation.
    eligible.insert(b.clone(), Ports::new());
    Pass::read(&switch, &eligible).submit(&pool, &mut switch, &eligible)?;
    let peer = switch
        .get_mut(&b)
        .ok_or_else(|| io::Error::other("missing switch record"))?;
    let request = peer.clone();
    assert_eq!(request.effective["peer"], 9);
    peer.complete(&request)?;
    assert!(peer.effective.is_empty());
    assert_eq!(peer.owner, request.owner);
    assert_eq!(peer.epoch, request.epoch);
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    exercise(NodeOperations::Required)?;
    k8s_openapi::k8s_if_ge_1_37! {
        exercise(NodeOperations::SkipAll)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replacement_waits_for_effective_departure() {
        main().unwrap();
    }

    #[test]
    fn interrupted_removals_resume_without_overwriting_pending_work() {
        let a = "a".parse::<DeviceName>().unwrap();
        let b = "b".parse::<DeviceName>().unwrap();
        let pool = FabricPool::new(
            "fabric.example.com".parse().unwrap(),
            "island".parse().unwrap(),
            [a.clone(), b.clone()],
            "work",
            "fabric",
            NodeOperations::Required,
        )
        .unwrap();
        let mut switch = Switch::from([
            (
                a.clone(),
                Record::active("first", 1, Ports::from([("left".into(), 7)])),
            ),
            (
                b.clone(),
                Record::active("second", 2, Ports::from([("right".into(), 8)])),
            ),
        ]);
        // Both candidates present port 7. Neither may keep or acquire it.
        let eligible = Candidates::from([
            (a.clone(), Ports::from([("left".into(), 7)])),
            (b.clone(), Ports::from([("right".into(), 7)])),
        ]);
        let pass = Pass::read(&switch, &eligible);
        let mut changes = pass.plan(&pool).unwrap();
        assert_eq!(changes.len(), 2);
        assert!(changes.values().all(Ports::is_empty));
        let stale = Pass::read(&switch, &eligible);
        let mut changed = switch.clone();
        changed.get_mut(&b).unwrap().revision += 1;
        assert!(stale.submit(&pool, &mut changed, &eligible).is_err());
        assert_eq!(changed[&a], switch[&a]);
        switch
            .get_mut(&a)
            .unwrap()
            .request(&pass.records[&a], changes.remove(&a).unwrap())
            .unwrap();
        let pending = switch[&a].clone();
        // Lost reply on the first write. Read again from the retained switch.
        Pass::read(&switch, &eligible)
            .submit(&pool, &mut switch, &eligible)
            .unwrap();
        assert_eq!(switch[&a], pending);
        assert_eq!(switch[&b].requested, Some(Ports::new()));
        for (device, record) in &mut switch {
            record.complete(&record.clone()).unwrap();
            assert!(record.effective.is_empty());
            assert_eq!(record.owner, pass.records[device].owner);
            assert_eq!(record.epoch, pass.records[device].epoch);
        }
        assert!(
            Pass::read(&switch, &eligible)
                .plan(&pool)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn same_uid_reacquisition_rejects_old_write_and_completion() {
        let old = Record::active("first", 1, Ports::new());
        let mut next = Record::active("first", 2, Ports::new());
        let ports = Ports::from([("pod".into(), 7)]);
        let mut pending = old.clone();
        pending.request(&old, ports.clone()).unwrap();
        assert!(next.request(&old, ports.clone()).is_err());
        next.request(&next.clone(), ports).unwrap();
        let fresh = next.clone();
        assert!(next.complete(&pending).is_err());
        assert_eq!(next, fresh);
        next.complete(&fresh).unwrap();
        assert_eq!(next.effective["pod"], 7);
    }
}
