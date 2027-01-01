//! Single-process backend exercise. Run with `cargo run --example consumer`.
//! Production drivers need durable records, authenticated access and a new
//! incarnation identifier if the store is ever replaced.
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;

use k8s_device_plugin_dra_controller::ClusterAccess;
use k8s_device_plugin_dra_controller::NodeOperations;
use k8s_device_plugin_dra_core::ClaimPreparer;
use k8s_device_plugin_dra_core::ClaimRef;
use k8s_device_plugin_dra_core::DeviceName;
use k8s_device_plugin_dra_core::PrepareError;
use k8s_device_plugin_dra_core::PreparedDevice;
use k8s_device_plugin_dra_core::ResolvedClaim;
use k8s_device_plugin_dra_fabric::FabricAttachment;
use k8s_device_plugin_dra_fabric::FabricPool;
use k8s_device_plugin_dra_fabric::FabricSlot;
use k8s_device_plugin_dra_fabric::FabricSnapshot;
use k8s_device_plugin_dra_fabric::Membership;
use k8s_device_plugin_dra_fabric::MembershipPolicy;
use k8s_device_plugin_dra_fabric::Owner;
use k8s_device_plugin_dra_fabric::PodCandidates;
use k8s_device_plugin_dra_fabric::PodClaim;
use k8s_device_plugin_dra_fabric::PodClaimPolicy;
use k8s_device_plugin_dra_fabric::PodSelection;
use k8s_device_plugin_dra_fabric::State;

const DRIVER: &str = "fabric.example.com";
const POOL: &str = "island-a";
const DEVICE: &str = "slot-0";

pub fn slot(mode: NodeOperations) -> io::Result<FabricSlot> {
    FabricSlot::new(
        DRIVER.parse().map_err(io::Error::other)?,
        POOL.parse().map_err(io::Error::other)?,
        DEVICE.parse().map_err(io::Error::other)?,
        "workload",
        "fabric",
        mode,
    )
}

/// Separate installation with a dedicated writer for the complete two-slot pool.
/// Keep the external allocation barrier in force until inventory removal is verified.
pub async fn retire_cluster_pool(
    client: &kube::Client,
    devices: &BTreeMap<DeviceName, Device>,
    verify_exclusion: impl AsyncFnMut() -> io::Result<()>,
) -> io::Result<()> {
    // Derive the expected inventory from configuration, never from a backend list.
    let pool = FabricPool::for_all_namespaces(
        DRIVER.parse().map_err(io::Error::other)?,
        POOL.parse().map_err(io::Error::other)?,
        [
            DEVICE.parse().map_err(io::Error::other)?,
            "slot-1".parse().map_err(io::Error::other)?,
        ],
        "fabric",
        NodeOperations::Required,
    )?;
    // The borrowed map pins the simulated devices for both reads.
    pool.retire_all_namespaces(client, "island-a-writer", verify_exclusion, async || {
        Ok(devices
            .iter()
            .map(|(name, device)| (name.clone(), device.read()))
            .collect())
    })
    .await
}

// This record is the entire simulated device. Its version advances on every
// mutation, including release. The epoch stays fixed from reserve to release.
#[derive(Clone, Debug)]
struct Record {
    version: u64,
    epoch: String,
    state: State,
}

#[derive(Debug)]
pub struct Device(Mutex<Record>);

impl Device {
    fn read(&self) -> Snapshot<'_> {
        Snapshot {
            device: self,
            observed: self.0.lock().clone(),
        }
    }

    // Workers only need the equivalent of this read operation.
    fn active(&self) -> io::Result<FabricAttachment> {
        let record = self.0.lock();
        let State::Active(owner) = &record.state else {
            return Err(io::Error::other("inactive device"));
        };
        Ok(FabricAttachment {
            driver: DRIVER.parse().map_err(io::Error::other)?,
            pool: POOL.parse().map_err(io::Error::other)?,
            device: DEVICE.parse().map_err(io::Error::other)?,
            owner: owner.clone(),
            epoch: record.epoch.clone(),
        })
    }
}

struct Snapshot<'a> {
    device: &'a Device,
    observed: Record,
}

impl Snapshot<'_> {
    fn commit(self, state: State) -> io::Result<()> {
        let mut current = self.device.0.lock();
        if current.version != self.observed.version {
            return Err(io::Error::other("stale operation"));
        }
        current.version = current
            .version
            .checked_add(1)
            .ok_or_else(|| io::Error::other("version exhausted"))?;
        if matches!(state, State::Pending { .. }) {
            current.epoch = current.version.to_string();
        }
        current.state = state;
        Ok(())
    }
}

#[async_trait]
impl FabricSnapshot for Snapshot<'_> {
    fn state(&self) -> &State {
        &self.observed.state
    }

    fn epoch(&self) -> &str {
        &self.observed.epoch
    }

    async fn reserve(self, owner: Owner, revision: String) -> io::Result<()> {
        if self.state() != &State::Idle {
            return Err(io::Error::other("occupied device"));
        }
        self.commit(State::Pending { owner, revision })
    }

    async fn activate(self) -> io::Result<()> {
        let State::Pending { owner, .. } = self.state() else {
            return Err(io::Error::other("no reservation"));
        };
        // Real provisioning must be confirmed before committing Active.
        let active = State::Active(owner.clone());
        self.commit(active)
    }

    async fn release(self) -> io::Result<()> {
        // Real revocation must be confirmed even for a partial activation.
        if self.state() == &State::Idle {
            return Ok(());
        }
        self.commit(State::Idle)
    }
}

/// One controller iteration in either mode. Serialize iterations and retain
/// the same slot across polls. Retry with fresh observations on any error.
pub async fn reconcile(
    client: &kube::Client,
    slot: &FabricSlot,
    device: &Device,
) -> io::Result<()> {
    slot.publisher(client.clone(), "island-a-writer", ClusterAccess::AllNodes)
        .map_err(io::Error::other)?
        .publish_once()
        .await
        .map_err(io::Error::other)?;
    slot.reconcile(client, device.read()).await
}

fn policy() -> MembershipPolicy<'static> {
    MembershipPolicy {
        namespace: "workload",
        claim: "bus",
        alias: "fabric",
        service_account: "trainer",
        pods: PodSelection::Named(&["left", "right"]),
    }
}

/// Before binding, retain the whole observation and verify each local
/// endpoint allocation separately. A reservation alone grants no access.
pub async fn endpoint_candidates(
    client: &kube::Client,
    slot: &FabricSlot,
    device: &Device,
) -> io::Result<PodCandidates> {
    policy()
        .observe_candidates(
            client,
            slot,
            &device.read(),
            PodClaimPolicy::AllowAdditional,
        )
        .await
}

/// After binding, retain both the assigned node and the local claim reference
/// for revalidation. The driver still authenticates each participant.
pub async fn bound_endpoints(
    client: &kube::Client,
    slot: &FabricSlot,
    device: &Device,
) -> io::Result<Membership<(String, PodClaim)>> {
    policy()
        .observe_with_claims(client, slot, &device.read(), |pod, mut claims| {
            Some((
                pod.spec.as_ref()?.node_name.clone()?,
                claims.remove("local")?,
            ))
        })
        .await
}

k8s_openapi::k8s_if_ge_1_37! {
    use k8s_device_plugin_dra_fabric::PodGroupMembership;
    use k8s_device_plugin_dra_fabric::PodGroupPolicy;

    /// Opt in for one replica. Pin the UID from the workload controller.
    /// Compare the full observation before acting on its members.
    pub async fn replica_workers(
        client: &kube::Client,
        slot: &FabricSlot,
        device: &Device,
        group: &str,
        uid: &str,
    ) -> io::Result<Option<PodGroupMembership<String>>> {
        let replica = PodGroupPolicy {
            namespace: "workload",
            group,
            uid,
            alias: "fabric",
            service_account: "trainer",
            pods: PodSelection::Named(&["left", "right"]),
        };
        replica
            .observe(client, slot, &device.read(), PodClaimPolicy::FabricOnly, |pod, _| {
                pod.spec.as_ref()?.node_name.clone()
            })
            .await
    }
}

/// Use with DraPluginService and the metadata adapter in Required mode only.
pub fn worker(client: kube::Client, device: Arc<Device>) -> io::Result<impl ClaimPreparer> {
    Ok(Worker {
        client,
        pool: slot(NodeOperations::Required)?.into(),
        device,
    })
}

struct Worker {
    client: kube::Client,
    pool: FabricPool,
    device: Arc<Device>,
}

#[async_trait]
impl ClaimPreparer for Worker {
    async fn prepare(
        &self,
        claims: &[ResolvedClaim],
    ) -> BTreeMap<ClaimRef, Result<Vec<PreparedDevice>, PrepareError>> {
        let mut results = BTreeMap::new();
        for claim in claims {
            let checked = self
                .pool
                .validate_attachment(&self.client, claim, |_| async { self.device.active() })
                .await;
            results.insert(
                claim.claim.clone(),
                checked.map(|active| {
                    // This simulator only exposes metadata. A hardware attach must
                    // conditionally check active.owner and active.epoch again.
                    vec![PreparedDevice::new(active.pool, active.device)]
                }),
            );
        }
        results
    }

    async fn unprepare(&self, _claim: &ClaimRef) -> Result<(), PrepareError> {
        // The adapter cleans local metadata. Never release shared state here.
        Ok(())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    exercise(slot(NodeOperations::Required)?).await?;
    let standalone = FabricSlot::for_all_namespaces(
        DRIVER.parse().map_err(io::Error::other)?,
        POOL.parse().map_err(io::Error::other)?,
        DEVICE.parse().map_err(io::Error::other)?,
        "fabric",
        NodeOperations::Required,
    )?;
    let pool = FabricPool::from(standalone);
    assert!(
        pool.slot(DEVICE)
            .is_some_and(|slot| slot.permits("new-tenant"))
    );
    // Constructing a slot is local. Publication checks cluster support.
    k8s_openapi::k8s_if_ge_1_37! {
        exercise(slot(NodeOperations::SkipAll)?).await?;
    }
    Ok(())
}

async fn exercise(slot: FabricSlot) -> io::Result<()> {
    // Exercise the backend in isolation. With Kubernetes, reconcile owns
    // these transitions and writes the Pending marker before activation.
    let device = Device(Mutex::new(Record {
        version: 0,
        epoch: String::new(),
        state: State::Idle,
    }));
    let owner = Owner {
        namespace: "workload".into(),
        name: "bus".into(),
        uid: "claim-uid".into(),
    };
    device.read().reserve(owner.clone(), "first".into()).await?;
    device.read().activate().await?;
    let old = device.read();
    device.read().release().await?;
    device.read().reserve(owner, "second".into()).await?;
    device.read().activate().await?;
    assert_ne!(old.epoch(), device.active()?.epoch);
    assert!(old.release().await.is_err());
    slot.validate_state(device.read().state())?;
    println!(
        "Replacement epoch {} survived a stale release",
        device.active()?.epoch
    );
    device.read().release().await?;
    Ok(())
}
