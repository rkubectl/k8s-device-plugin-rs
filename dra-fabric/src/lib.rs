#![doc = include_str!("../README.md")]

use std::collections::BTreeMap;
use std::io;

use async_trait::async_trait;
use k8s_openapi::Metadata as _;
use k8s_openapi::api::resource::v1 as resourcev1;
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;
use k8s_openapi::apimachinery::pkg::runtime;
use kube::ResourceExt as _;
use kube::api;
use serde::Deserialize;
use serde::Serialize;
use serde_json as json;

use k8s_device_plugin_dra_controller::ClusterAccess;
use k8s_device_plugin_dra_controller::KubeClientExt as _;
pub use k8s_device_plugin_dra_controller::NodeOperations;
use k8s_device_plugin_dra_controller::ResourceClaimExt as _;
use k8s_device_plugin_dra_controller::ResourceSlicePublisher;
use k8s_device_plugin_dra_controller::TimeExt as _;
use k8s_device_plugin_dra_core::DeviceBinding;
use k8s_device_plugin_dra_core::DeviceName;
use k8s_device_plugin_dra_core::DriverName;
use k8s_device_plugin_dra_core::InventoryDevice;
use k8s_device_plugin_dra_core::PoolDevice;
use k8s_device_plugin_dra_core::PoolName;
use k8s_device_plugin_dra_core::ResourcePool;

mod pool;
pub use pool::FabricPool;

fn default<T: Default>() -> T {
    T::default()
}

/// Identity persisted with a reservation. A UID can span multiple epochs.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Owner {
    pub namespace: String,
    pub name: String,
    pub uid: String,
}

impl TryFrom<&resourcev1::ResourceClaim> for Owner {
    type Error = io::Error;

    fn try_from(claim: &resourcev1::ResourceClaim) -> io::Result<Self> {
        let owner = Self {
            namespace: claim.namespace().unwrap_or_default(),
            name: claim.name_any(),
            uid: claim.uid().unwrap_or_default(),
        };
        owner.validate()?;
        Ok(owner)
    }
}

impl Owner {
    fn validate(&self) -> io::Result<()> {
        if self.namespace.is_empty() || self.name.is_empty() || self.uid.is_empty() {
            return Err(io::Error::other("invalid fabric claim identity"));
        }
        Ok(())
    }

    #[must_use]
    pub fn matches(&self, claim: &resourcev1::ResourceClaim) -> bool {
        let metadata = claim.metadata();
        metadata.namespace.as_ref() == Some(&self.namespace)
            && metadata.name.as_ref() == Some(&self.name)
            && metadata.uid.as_ref() == Some(&self.uid)
    }
}

/// Durable backend state. Pending records the revision used to reserve the slot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum State {
    Idle,
    Pending { owner: Owner, revision: String },
    Active(Owner),
}

impl State {
    /// Verify a backend record before using it to release or activate a slot.
    ///
    /// # Errors
    /// Rejects incomplete reservations or owners outside the watched namespace.
    pub fn validate(&self, namespace: &str) -> io::Result<()> {
        let owner = match self {
            Self::Idle => return Ok(()),
            Self::Pending { revision, .. } if revision.is_empty() => {
                return Err(io::Error::other("missing fabric reservation revision"));
            }
            Self::Active(owner) | Self::Pending { owner, .. } => owner,
        };
        owner.validate()?;
        if owner.namespace != namespace {
            return Err(io::Error::other("fabric owner outside watched namespace"));
        }
        Ok(())
    }
}

/// One fresh, revision-bound observation of an exclusive slot.
///
/// Mutations must compare the observed backend identity and revision atomically.
/// Never retry a stale operation with a refreshed revision. A failed operation
/// can have committed. Read a fresh snapshot before the next pass.
#[async_trait]
pub trait FabricSnapshot: Send + Sync {
    fn state(&self) -> &State;

    /// Nonempty during a reservation and never reused, even after release.
    /// Idle has no current reservation and may return an empty string.
    fn epoch(&self) -> &str;

    /// Persist Pending with the supplied owner and claim revision and a fresh epoch.
    async fn reserve(self, owner: Owner, revision: String) -> io::Result<()>;

    /// Provision the domain and persist Active before reporting success.
    async fn activate(self) -> io::Result<()>;

    /// Revoke access for the observed epoch and persist Idle. Idempotent for Idle.
    async fn release(self) -> io::Result<()>;
}

/// One exclusive slot, shared by the consumers of one named claim.
/// Restrict use of the driver to this namespace through admission policy.
#[derive(Clone, Debug)]
pub struct FabricSlot {
    driver: DriverName,
    pool: PoolName,
    device: DeviceName,
    namespace: String,
    request: String,
    ready: String,
    failed: String,
    operations: NodeOperations,
}

fn instance(uid: &str, epoch: &str) -> json::Value {
    json::json!({ "fabricID": uid, "allocationEpoch": epoch })
}

#[derive(PartialEq)]
enum Marker {
    Absent,
    Pending,
    Ready,
}

// A publisher retains only the inventory projection. Claim and backend
// settings stay with the reconciler. An empty map withdraws the whole pool.
#[derive(Default)]
struct Inventory(BTreeMap<PoolName, Vec<InventoryDevice>>);

#[async_trait]
impl ResourcePool for Inventory {
    async fn devices(&self) -> BTreeMap<PoolName, Vec<PoolDevice>> {
        self.0
            .iter()
            .map(|(pool, devices)| {
                let devices = devices.iter().map(|item| item.device.clone()).collect();
                (pool.clone(), devices)
            })
            .collect()
    }

    async fn inventory(&self) -> BTreeMap<PoolName, Vec<InventoryDevice>> {
        self.0.clone()
    }
}

impl FabricSlot {
    /// Creates the sole publisher for this slot. Use a dedicated writer ID
    /// and a distinct pool per slot. Keep the same ID across restarts.
    ///
    /// # Errors
    /// Rejects unsupported node policies and invalid publication settings.
    pub fn publisher(
        &self,
        client: kube::Client,
        writer: impl Into<String>,
        access: ClusterAccess,
    ) -> kube::Result<ResourceSlicePublisher> {
        self.publish_devices(client, writer, access, [self.device.clone()])
    }

    fn publish_devices(
        &self,
        client: kube::Client,
        writer: impl Into<String>,
        access: ClusterAccess,
        devices: impl IntoIterator<Item = DeviceName>,
    ) -> kube::Result<ResourceSlicePublisher> {
        let devices = devices
            .into_iter()
            .map(|name| InventoryDevice::new(PoolDevice::new(name)).with_binding(self.binding()))
            .collect();
        ResourceSlicePublisher::for_cluster(
            client,
            self.driver.clone(),
            writer,
            access,
            Inventory(BTreeMap::from([(self.pool.clone(), devices)])),
        )?
        .with_node_operations(self.operations)
    }

    /// Withdraw this writer's entire inventory after stopping publication,
    /// blocking new submissions and releasing the backend.
    ///
    /// # Errors
    /// Fails unless the namespace is drained and the backend is idle.
    pub async fn withdraw(
        &self,
        client: kube::Client,
        writer: impl Into<String>,
        backend: &impl FabricSnapshot,
    ) -> io::Result<()> {
        if backend.state() != &State::Idle {
            return Err(io::Error::other("fabric is no longer idle"));
        }
        self.withdraw_inventory(client, writer).await
    }

    async fn withdraw_inventory(
        &self,
        client: kube::Client,
        writer: impl Into<String>,
    ) -> io::Result<()> {
        self.ensure_drained(&client).await?;
        ResourceSlicePublisher::for_cluster(
            client,
            self.driver.clone(),
            writer,
            ClusterAccess::AllNodes,
            Inventory::default(),
        )
        .map_err(io::Error::other)?
        .publish_once()
        .await
        .map_err(io::Error::other)
    }

    /// Configure the exact allocation and the policy to verify on every result.
    ///
    /// # Errors
    /// Returns an error for an empty namespace or request.
    pub fn new(
        driver: DriverName,
        pool: PoolName,
        device: DeviceName,
        namespace: impl Into<String>,
        request: impl Into<String>,
        operations: NodeOperations,
    ) -> io::Result<Self> {
        let namespace = namespace.into();
        let request = request.into();
        if namespace.is_empty() || request.is_empty() {
            return Err(io::Error::other("missing fabric namespace or request"));
        }
        Ok(Self {
            ready: format!("{driver}/Ready"),
            failed: format!("{driver}/Failed"),
            driver,
            pool,
            device,
            namespace,
            request,
            operations,
        })
    }

    fn binding(&self) -> DeviceBinding {
        DeviceBinding::new()
            .with_condition(&self.ready)
            .with_failure_condition(&self.failed)
    }

    /// Checks the active epoch and the claim marker at one observation.
    /// A node must also verify the requested claim UID and recheck for changes.
    ///
    /// # Errors
    /// Fails closed on incomplete, conflicting or stale markers.
    pub fn ready(
        &self,
        claim: &resourcev1::ResourceClaim,
        snapshot: &impl FabricSnapshot,
    ) -> io::Result<bool> {
        snapshot.state().validate(&self.namespace)?;
        Ok(!snapshot.epoch().is_empty()
            && claim.metadata().deletion_timestamp.is_none()
            && self.allocated(claim)
            && matches!(snapshot.state(), State::Active(owner) if owner.matches(claim))
            && self.marker(claim, snapshot.epoch())? == Marker::Ready)
    }

    /// True only for a single exclusive result with the configured node policy.
    #[must_use]
    pub fn allocated(&self, claim: &resourcev1::ResourceClaim) -> bool {
        let Some([device]) = claim.allocation_results() else {
            return false;
        };
        claim.metadata().namespace.as_deref() == Some(self.namespace.as_str())
            && device.driver == self.driver.as_str()
            && device.pool == self.pool.as_str()
            && device.device == self.device.as_str()
            && device.share_id.is_none()
            && device.admin_access != Some(true)
            && device.request == self.request
            && self.operations.matches(device)
            && matches!(device.binding_conditions.as_deref(), Some([condition]) if condition == self.ready.as_str())
            && matches!(device.binding_failure_conditions.as_deref(), Some([condition]) if condition == self.failed.as_str())
    }

    // An allocation is evidence of occupancy even if it cannot be prepared.
    // Never turn an unsupported or terminating allocation into a free slot.
    fn holder<'a>(
        &self,
        items: &'a [resourcev1::ResourceClaim],
    ) -> io::Result<Option<&'a resourcev1::ResourceClaim>> {
        let mut owner = None;
        for claim in items {
            let Some(results) = claim.allocation_results() else {
                if claim.allocation().is_some() {
                    return Err(io::Error::other("incomplete device allocation"));
                }
                continue;
            };
            if results.is_empty()
                || results
                    .iter()
                    .any(|r| r.driver.is_empty() || r.pool.is_empty() || r.device.is_empty())
            {
                return Err(io::Error::other("malformed device allocation"));
            }
            if !results.iter().any(|r| {
                r.driver == self.driver.as_str()
                    && r.pool == self.pool.as_str()
                    && r.device == self.device.as_str()
            }) {
                continue;
            }
            let metadata = claim.metadata();
            if !self.allocated(claim)
                || metadata.name.as_deref().is_none_or(str::is_empty)
                || metadata.uid.as_deref().is_none_or(str::is_empty)
                || metadata
                    .resource_version
                    .as_deref()
                    .is_none_or(str::is_empty)
            {
                return Err(io::Error::other("invalid fabric allocation"));
            }
            if owner.replace(claim).is_some() {
                return Err(io::Error::other("conflicting exclusive fabric allocations"));
            }
        }
        Ok(owner)
    }

    fn is_slot(&self, status: &resourcev1::AllocatedDeviceStatus) -> bool {
        status.driver == self.driver.as_str()
            && status.pool == self.pool.as_str()
            && status.device == self.device.as_str()
    }

    fn marker(&self, claim: &resourcev1::ResourceClaim, epoch: &str) -> io::Result<Marker> {
        let mut entries = claim
            .device_statuses()
            .unwrap_or_default()
            .iter()
            .filter(|d| self.is_slot(d));
        let Some(entry) = entries.next() else {
            return Ok(Marker::Absent);
        };
        let invalid = || io::Error::other("inconsistent fabric status");
        if entries.next().is_some() || entry.share_id.is_some() {
            return Err(invalid());
        }
        let conditions = entry.conditions.as_deref().unwrap_or_default();
        if entry.data.is_none()
            && !conditions
                .iter()
                .any(|c| c.type_ == self.ready || c.type_ == self.failed)
        {
            return Ok(Marker::Absent);
        }
        let uid = claim.metadata().uid.as_deref().ok_or_else(invalid)?;
        if entry
            .data
            .as_ref()
            .is_none_or(|d| d.0 != instance(uid, epoch))
        {
            return Err(invalid());
        }
        let flag = |name| {
            let mut matches = conditions.iter().filter(|c| c.type_ == name);
            let first = matches.next()?;
            matches.next().is_none().then_some(first.status.as_str())
        };
        match (flag(self.ready.as_str()), flag(self.failed.as_str())) {
            (Some("False"), Some("False")) => Ok(Marker::Pending),
            (Some("True"), Some("False")) => Ok(Marker::Ready),
            _ => Err(invalid()),
        }
    }

    // Bind this single attempt to the revision that informed our decision.
    // A conflict must restart reconciliation, even if the UID and slot match.
    async fn report(
        &self,
        client: &kube::Client,
        claim: &resourcev1::ResourceClaim,
        epoch: &str,
        ready: bool,
    ) -> io::Result<()> {
        let mut devices = claim.device_statuses().unwrap_or_default().to_vec();
        let index = devices
            .iter()
            .position(|entry| self.is_slot(entry))
            .unwrap_or_else(|| {
                devices.push(resourcev1::AllocatedDeviceStatus {
                    driver: self.driver.as_str().into(),
                    pool: self.pool.as_str().into(),
                    device: self.device.as_str().into(),
                    ..default()
                });
                devices.len() - 1
            });
        let entry = &mut devices[index];
        let metadata = claim.metadata();
        let uid = metadata
            .uid
            .as_deref()
            .ok_or_else(|| io::Error::other("missing claim UID"))?;
        entry.data = Some(runtime::RawExtension(instance(uid, epoch)));
        let conditions = entry.conditions.get_or_insert_default();
        let now = metav1::Time::now();
        for (name, status) in [
            (self.ready.as_str(), if ready { "True" } else { "False" }),
            (self.failed.as_str(), "False"),
        ] {
            let previous = conditions.iter().position(|c| c.type_ == name);
            let condition = metav1::Condition {
                type_: name.into(),
                status: status.into(),
                reason: if ready {
                    "FabricCreated"
                } else {
                    "Provisioning"
                }
                .into(),
                message: if ready {
                    "Fabric domain is ready"
                } else {
                    "Waiting for activation"
                }
                .into(),
                observed_generation: metadata.generation,
                last_transition_time: previous
                    .map(|i| &conditions[i])
                    .filter(|c| c.status == status)
                    .map_or(&now, |c| &c.last_transition_time)
                    .clone(),
            };
            if let Some(index) = previous {
                conditions[index] = condition;
            } else {
                conditions.push(condition);
            }
        }
        let patch = json::json!({
            "metadata": {
                "uid": uid,
                "resourceVersion": metadata.resource_version
            },
            "status": { "devices": devices }
        });
        client
            .resource_claims(self.namespace.as_str())
            .patch_status(
                &claim.name_any(),
                &api::PatchParams::apply(self.driver.as_str()),
                &api::Patch::Merge(&patch),
            )
            .await
            .map_err(io::Error::other)?;
        Ok(())
    }

    async fn claims(&self, client: &kube::Client) -> io::Result<Vec<resourcev1::ResourceClaim>> {
        let listed = client
            .resource_claims(self.namespace.as_str())
            .list(&default())
            .await
            .map_err(io::Error::other)?;
        if listed
            .metadata
            .continue_
            .is_some_and(|token| !token.is_empty())
        {
            return Err(io::Error::other("partial claim list"));
        }
        Ok(listed.items)
    }

    /// Verify that the dedicated namespace is empty before retiring inventory.
    /// Stop new submissions first. Recheck after releasing any residual owner.
    ///
    /// # Errors
    /// Fails on any remaining claim, partial list or API error.
    pub async fn ensure_drained(&self, client: &kube::Client) -> io::Result<()> {
        if !self.claims(client).await?.is_empty() {
            return Err(io::Error::other(
                "remove all fixture claims before withdrawal",
            ));
        }
        Ok(())
    }

    /// Make at most one conditional change. Supply a freshly read backend
    /// snapshot on each pass, before the claim list is read.
    ///
    /// # Errors
    /// Rejects ambiguous allocations, inconsistent ownership and failed writes.
    /// Restart from fresh reads after any error, including a conflict.
    pub async fn reconcile(
        &self,
        client: &kube::Client,
        backend: impl FabricSnapshot,
    ) -> io::Result<()> {
        self.validate_snapshot(&backend)?;
        let items = self.claims(client).await?;
        self.transition(client, backend, &items, true).await
    }

    fn validate_snapshot(&self, backend: &impl FabricSnapshot) -> io::Result<()> {
        backend.state().validate(&self.namespace)?;
        if backend.state() != &State::Idle && backend.epoch().is_empty() {
            return Err(io::Error::other("missing fabric epoch"));
        }
        Ok(())
    }

    async fn transition(
        &self,
        client: &kube::Client,
        backend: impl FabricSnapshot,
        items: &[resourcev1::ResourceClaim],
        can_activate: bool,
    ) -> io::Result<()> {
        let Some(claim) = self.holder(items)? else {
            return backend.release().await;
        };
        if claim.metadata().deletion_timestamp.is_some() {
            return Ok(());
        }
        let marker = self.marker(claim, backend.epoch())?;
        match backend.state() {
            State::Idle if marker == Marker::Absent => {
                let revision = claim
                    .resource_version()
                    .ok_or_else(|| io::Error::other("missing claim revision"))?;
                backend.reserve(Owner::try_from(claim)?, revision).await
            }
            State::Pending { owner, revision } if owner.matches(claim) => match marker {
                Marker::Absent if claim.metadata().resource_version.as_ref() == Some(revision) => {
                    self.report(client, claim, backend.epoch(), false).await
                }
                Marker::Absent => backend.release().await,
                Marker::Pending if can_activate => backend.activate().await,
                Marker::Pending => Err(io::Error::other(
                    "cannot confirm exclusive fabric ownership",
                )),
                Marker::Ready => Err(io::Error::other("ready before activation")),
            },
            State::Active(owner) if owner.matches(claim) => match marker {
                // Deallocation clears the marker even if the UID is reused.
                Marker::Absent => backend.release().await,
                Marker::Pending => self.report(client, claim, backend.epoch(), true).await,
                Marker::Ready => Ok(()),
            },
            _ if marker == Marker::Absent => backend.release().await,
            _ => Err(io::Error::other("fabric marker has no matching owner")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ownership_must_be_complete_and_in_the_watched_namespace() {
        let owner = Owner {
            namespace: "workers".into(),
            name: "shared".into(),
            uid: "claim-a".into(),
        };
        let active = State::Active(owner.clone());
        active.validate("workers").unwrap();
        assert!(active.validate("other").is_err());
        let pending = State::Pending {
            owner,
            revision: String::new(),
        };
        assert!(pending.validate("workers").is_err());
    }
}
