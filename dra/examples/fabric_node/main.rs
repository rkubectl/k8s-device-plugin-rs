//! A Required-mode worker and cluster-free exercises for both deployment modes.
use std::collections::BTreeMap;
use std::io;

use async_trait::async_trait;

use k8s_device_plugin_dra_core::ClaimPreparer;
use k8s_device_plugin_dra_core::ClaimRef;
use k8s_device_plugin_dra_core::PrepareError;
use k8s_device_plugin_dra_core::PreparedDevice;
use k8s_device_plugin_dra_core::ResolvedClaim;
use k8s_device_plugin_dra_fabric::FabricAttachment;
use k8s_device_plugin_dra_fabric::FabricPool;
use k8s_device_plugin_dra_fabric::Owner;

use device::Access;
use device::Grant;
use device::Local;
use device::Simulation;

mod device;
mod store;
#[cfg(test)]
mod tests;

pub fn worker(client: kube::Client, pool: FabricPool, local: Local) -> impl ClaimPreparer {
    Worker {
        client,
        pool,
        local,
    }
}

struct Worker {
    client: kube::Client,
    pool: FabricPool,
    local: Local,
}

impl Worker {
    async fn prepare_one(
        &self,
        resolved: &ResolvedClaim,
    ) -> Result<Vec<PreparedDevice>, PrepareError> {
        let binding = self
            .pool
            .validate_attachment(&self.client, resolved, |slot| async move {
                self.local.read_active(slot.device().clone()).await
            })
            .await?;
        self.local
            .attach(&resolved.claim, &binding)
            .await
            .map_err(|error| PrepareError::HookFailed(error.to_string()))?;
        Ok(vec![PreparedDevice::new(binding.pool, binding.device)])
    }
}

#[async_trait]
impl ClaimPreparer for Worker {
    async fn prepare(
        &self,
        claims: &[ResolvedClaim],
    ) -> BTreeMap<ClaimRef, Result<Vec<PreparedDevice>, PrepareError>> {
        let mut results = BTreeMap::new();
        for resolved in claims {
            results.insert(resolved.claim.clone(), self.prepare_one(resolved).await);
        }
        results
    }

    async fn unprepare(&self, claim: &ClaimRef) -> Result<(), PrepareError> {
        self.local
            .detach(claim)
            .await
            .map_err(|error| PrepareError::HookFailed(error.to_string()))
    }
}

const DRIVER: &str = "fabric.example.com";
const POOL: &str = "island-a";
const NAMESPACE: &str = "workload";

fn allocation(name: &str, device: &str) -> io::Result<FabricAttachment> {
    Ok(FabricAttachment {
        driver: DRIVER.parse().map_err(io::Error::other)?,
        pool: POOL.parse().map_err(io::Error::other)?,
        device: device.parse().map_err(io::Error::other)?,
        owner: Owner {
            namespace: NAMESPACE.into(),
            name: name.into(),
            uid: format!("{name}-uid"),
        },
        epoch: "store:1".into(),
    })
}

fn claim_ref(owner: &Owner) -> ClaimRef {
    ClaimRef {
        namespace: owner.namespace.clone(),
        name: owner.name.clone(),
        uid: owner.uid.clone(),
    }
}

// One controller pass. After a restart or lost reply the device alone
// determines whether to submit, wait or return evidence for replacement.
fn revoke_once(sim: &Simulation, old: &FabricAttachment) -> io::Result<Option<Grant>> {
    let observed = sim.read(old)?;
    match observed.access {
        Access::Open => sim.revoke(&observed)?,
        Access::Revoking => {}
        Access::Disabled => return Ok(Some(observed)),
    }
    Ok(None)
}

fn transfer(sim: &Simulation, old: &FabricAttachment, next: &FabricAttachment) -> io::Result<()> {
    assert!(sim.forwards(old)?);
    assert!(revoke_once(sim, old)?.is_none());
    let pending = sim.read(old)?;
    assert!(sim.forwards(old)?);
    assert!(revoke_once(sim, old)?.is_none());
    assert!(!sim.forwards(next)?);

    sim.disable(&pending)?;
    let confirmed =
        revoke_once(sim, old)?.ok_or_else(|| io::Error::other("revocation still pending"))?;
    assert!(!sim.forwards(old)?);
    assert!(!sim.forwards(next)?);
    sim.activate(Some(&confirmed), next.clone())?;
    assert!(!sim.forwards(old)?);
    assert!(sim.forwards(next)?);
    Ok(())
}

k8s_openapi::k8s_if_ge_1_37! {
    fn controller_only() -> io::Result<()> {
        let dir = camino_tempfile::Utf8TempDir::new()?;
        let sim = Simulation::create(&dir.path().join("device"), [])?;
        let old = allocation("bus", "slot-0")?;
        sim.activate(None, old.clone())?;
        let mut next = old.clone();
        next.epoch = "store:2".into();
        transfer(&sim, &old, &next)?;
        println!("SkipAll: transferred access without a worker");
        Ok(())
    }
}

fn main() -> io::Result<()> {
    // The tests also drive worker() through validation and metadata publication.
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    let dir = camino_tempfile::Utf8TempDir::new()?;
    let root = dir.path().join("device");
    let simulation = Simulation::create(&root, ["left"])?;
    let local = simulation.node("left");
    let binding = allocation("bus", "slot-0")?;
    let claim = claim_ref(&binding.owner);
    simulation.activate(None, binding.clone())?;
    runtime.block_on(local.attach(&claim, &binding))?;
    drop(local);
    drop(simulation);
    let simulation = Simulation::open(&root)?;
    let local = simulation.node("left");
    runtime.block_on(local.detach(&claim))?;
    runtime.block_on(local.attach(&claim, &binding))?;
    assert!(runtime.block_on(local.detach(&claim)).is_err());
    let current = local
        .observe(&claim)?
        .ok_or_else(|| io::Error::other("missing endpoint"))?;
    assert!(simulation.connected(&current)?);
    let mut next = allocation("replacement", "slot-0")?;
    next.epoch = "store:2".into();
    transfer(&simulation, &binding, &next)?;
    assert!(!simulation.connected(&current)?);
    assert!(runtime.block_on(local.detach(&claim)).is_err());
    simulation.drain(&current)?;
    runtime.block_on(simulation.node("left").detach(&claim))?;
    println!("Reused endpoint survived ambiguous cleanup and retired after drain");
    k8s_openapi::k8s_if_ge_1_37! {
        controller_only()?;
    }
    Ok(())
}
