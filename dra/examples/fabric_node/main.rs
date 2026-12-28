//! A Required-mode worker and a cluster-free device recovery exercise.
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

use device::Local;
use device::Simulation;

mod device;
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
                self.local.active(slot.device())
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

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    // The executable exercises the device protocol alone. The tests also
    // drive worker() through the actual validation and metadata paths.
    let simulation = Simulation::new(["left"]);
    let local = simulation.node("left");
    let binding = allocation("bus", "slot-0")?;
    let claim = claim_ref(&binding.owner);
    simulation.activate(binding.clone());
    local.attach(&claim, &binding).await?;
    local.detach(&claim).await?;
    local.attach(&claim, &binding).await?;
    assert!(local.detach(&claim).await.is_err());
    let current = local
        .observe(&claim)?
        .ok_or_else(|| io::Error::other("missing endpoint"))?;
    simulation.drain(&current)?;
    simulation.node("left").detach(&claim).await?;
    println!("Reused endpoint survived ambiguous cleanup and retired after drain");
    Ok(())
}
