//! A single simulated fabric for an isolated validation namespace.
//! See README.md for controller, node and workload setup.

use std::collections::BTreeMap;
use std::env;
use std::io;
use std::time::Duration;

use async_trait::async_trait;
use k8s_openapi::api::core::v1 as corev1;
use k8s_openapi::api::resource::v1 as resourcev1;
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;
use k8s_openapi::apimachinery::pkg::runtime;
use kube::ResourceExt as _;
use kube::api;
use serde_json as json;

use k8s_device_plugin_dra::ClusterAccess;
use k8s_device_plugin_dra::KubeClientExt as _;
use k8s_device_plugin_dra::ResourceClaimExt as _;
use k8s_device_plugin_dra::ResourceSlicePublisher;
use k8s_device_plugin_dra::TimeExt as _;
use k8s_device_plugin_dra_core::DeviceBinding;
use k8s_device_plugin_dra_core::InventoryDevice;
use k8s_device_plugin_dra_core::PoolDevice;
use k8s_device_plugin_dra_core::PoolName;
use k8s_device_plugin_dra_core::ResourcePool;

use backend::Backend;
use backend::State;

mod backend;
mod node;

const DRIVER: &str = "fabric.example.com";
const NAMESPACE: &str = "fabric-example";
const POOL: &str = "island-a";
const SLOT: &str = "slot-0";
const FAILED: &str = "fabric.example.com/Failed";
const READY: &str = "fabric.example.com/Ready";

fn default<T: Default>() -> T {
    T::default()
}

enum Island {
    Active { pool: PoolName, slot: PoolDevice },
    Retired,
}

impl Island {
    fn active() -> io::Result<Self> {
        Ok(Self::Active {
            pool: POOL.parse().map_err(io::Error::other)?,
            slot: PoolDevice::new(SLOT.parse().map_err(io::Error::other)?),
        })
    }
}

#[async_trait]
impl ResourcePool for Island {
    async fn devices(&self) -> BTreeMap<PoolName, Vec<PoolDevice>> {
        let Self::Active { pool, slot } = self else {
            return BTreeMap::new();
        };
        BTreeMap::from([(pool.clone(), vec![slot.clone()])])
    }

    async fn inventory(&self) -> BTreeMap<PoolName, Vec<InventoryDevice>> {
        let Self::Active { pool, slot } = self else {
            return BTreeMap::new();
        };
        let slot = InventoryDevice::new(slot.clone()).with_binding(
            DeviceBinding::new()
                .with_condition(READY)
                .with_failure_condition(FAILED),
        );
        BTreeMap::from([(pool.clone(), vec![slot])])
    }
}

fn publisher(client: kube::Client, island: Island) -> io::Result<ResourceSlicePublisher> {
    let selector = corev1::NodeSelector {
        node_selector_terms: vec![corev1::NodeSelectorTerm {
            match_expressions: Some(vec![corev1::NodeSelectorRequirement {
                key: "fabric.example.com/island".into(),
                operator: "In".into(),
                values: Some(vec!["a".into()]),
            }]),
            ..default()
        }],
    };
    ResourceSlicePublisher::for_cluster(
        client,
        DRIVER.parse().map_err(io::Error::other)?,
        "fabric-example",
        ClusterAccess::NodeSelector(selector),
        island,
    )
    .map_err(io::Error::other)
}

// Both roles accept only the dedicated, single-request, exclusive allocation.
fn allocated(claim: &resourcev1::ResourceClaim) -> bool {
    let Some([device]) = claim.allocation_results() else {
        return false;
    };
    claim.metadata.namespace.as_deref() == Some(NAMESPACE)
        && device.driver == DRIVER
        && device.pool == POOL
        && device.device == SLOT
        && device.share_id.is_none()
        && device.admin_access != Some(true)
        && device.request == "fabric"
        && matches!(device.binding_conditions.as_deref(), Some([condition]) if condition == READY)
        && matches!(device.binding_failure_conditions.as_deref(), Some([condition]) if condition == FAILED)
}

// An allocation is evidence of occupancy even if it cannot be prepared.
// Never turn an unsupported or terminating allocation into a free slot.
fn holder(items: &[resourcev1::ResourceClaim]) -> io::Result<Option<&resourcev1::ResourceClaim>> {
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
        if !results
            .iter()
            .any(|r| r.driver == DRIVER && r.pool == POOL && r.device == SLOT)
        {
            continue;
        }
        if !allocated(claim)
            || claim.metadata.name.as_deref().is_none_or(str::is_empty)
            || claim.metadata.uid.as_deref().is_none_or(str::is_empty)
            || claim
                .metadata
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

fn is_slot(status: &resourcev1::AllocatedDeviceStatus) -> bool {
    status.driver == DRIVER && status.pool == POOL && status.device == SLOT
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

fn marker(claim: &resourcev1::ResourceClaim, backend: &Backend) -> io::Result<Marker> {
    let mut entries = claim
        .device_statuses()
        .unwrap_or_default()
        .iter()
        .filter(|d| is_slot(d));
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
            .any(|c| matches!(c.type_.as_str(), READY | FAILED))
    {
        return Ok(Marker::Absent);
    }
    let uid = claim.metadata.uid.as_deref().ok_or_else(invalid)?;
    if entry
        .data
        .as_ref()
        .is_none_or(|d| d.0 != instance(uid, backend.epoch()))
    {
        return Err(invalid());
    }
    let flag = |name| {
        let mut matches = conditions.iter().filter(|c| c.type_ == name);
        let first = matches.next()?;
        matches.next().is_none().then_some(first.status.as_str())
    };
    match (flag(READY), flag(FAILED)) {
        (Some("False"), Some("False")) => Ok(Marker::Pending),
        (Some("True"), Some("False")) => Ok(Marker::Ready),
        _ => Err(invalid()),
    }
}

// Bind this single attempt to the revision that informed our decision.
// A conflict must restart reconciliation, even if the UID and slot match.
async fn report(
    client: &kube::Client,
    claim: &resourcev1::ResourceClaim,
    backend: &Backend,
    ready: bool,
) -> io::Result<()> {
    let mut devices = claim.device_statuses().unwrap_or_default().to_vec();
    let index = devices.iter().position(is_slot).unwrap_or_else(|| {
        devices.push(resourcev1::AllocatedDeviceStatus {
            driver: DRIVER.into(),
            pool: POOL.into(),
            device: SLOT.into(),
            ..default()
        });
        devices.len() - 1
    });
    let entry = &mut devices[index];
    let uid = claim
        .metadata
        .uid
        .as_deref()
        .ok_or_else(|| io::Error::other("missing claim UID"))?;
    entry.data = Some(runtime::RawExtension(instance(uid, backend.epoch())));
    let conditions = entry.conditions.get_or_insert_default();
    let now = metav1::Time::now();
    for (name, status) in [
        (READY, if ready { "True" } else { "False" }),
        (FAILED, "False"),
    ] {
        let previous = conditions.iter().position(|c| c.type_ == name);
        let condition = metav1::Condition {
            type_: name.into(),
            status: status.into(),
            reason: if ready {
                "SimulatedFabricCreated"
            } else {
                "Provisioning"
            }
            .into(),
            message: if ready {
                "Simulated fabric is ready for node attachment"
            } else {
                "Waiting for activation"
            }
            .into(),
            observed_generation: claim.metadata.generation,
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
            "resourceVersion": claim.metadata.resource_version
        },
        "status": { "devices": devices }
    });
    client
        .resource_claims(NAMESPACE)
        .patch_status(
            &claim.name_any(),
            &api::PatchParams::apply(DRIVER),
            &api::Patch::Merge(&patch),
        )
        .await
        .map_err(io::Error::other)?;
    Ok(())
}

async fn claims(client: &kube::Client) -> io::Result<Vec<resourcev1::ResourceClaim>> {
    let listed = client
        .resource_claims(NAMESPACE)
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

async fn withdraw(client: kube::Client) -> io::Result<()> {
    let backend = Backend::read(&client).await?;
    if !claims(&client).await?.is_empty() {
        return Err(io::Error::other(
            "remove all fixture claims before withdrawal",
        ));
    }
    backend.release(&client).await?;
    if Backend::read(&client).await?.state() != &State::Idle || !claims(&client).await?.is_empty() {
        return Err(io::Error::other("fabric is no longer idle"));
    }
    publisher(client, Island::Retired)?
        .publish_once()
        .await
        .map_err(io::Error::other)
}

// Each pass performs at most one mutation. Reading the backend first ensures
// a stale list can never release a reservation made after that observation.
async fn reconcile(client: &kube::Client) -> io::Result<()> {
    let backend = Backend::read(client).await?;
    let items = claims(client).await?;
    let Some(claim) = holder(&items)? else {
        return backend.release(client).await;
    };
    if claim.metadata.deletion_timestamp.is_some() {
        return Ok(());
    }
    let marker = marker(claim, &backend)?;
    match backend.state() {
        State::Idle if marker == Marker::Absent => backend.reserve(client, claim).await,
        State::Pending { owner, revision } if owner.matches(claim) => match marker {
            Marker::Absent if claim.metadata.resource_version.as_ref() == Some(revision) => {
                report(client, claim, &backend, false).await
            }
            Marker::Absent => backend.release(client).await,
            Marker::Pending => backend.activate(client).await,
            Marker::Ready => Err(io::Error::other("ready before activation")),
        },
        State::Active(owner) if owner.matches(claim) => match marker {
            // Deallocation clears the marker even if the UID is reused.
            Marker::Absent => backend.release(client).await,
            Marker::Pending => report(client, claim, &backend, true).await,
            Marker::Ready => Ok(()),
        },
        _ if marker == Marker::Absent => backend.release(client).await,
        _ => Err(io::Error::other("fabric marker has no matching owner")),
    }
}

async fn controller(client: kube::Client) -> io::Result<()> {
    Backend::read(&client).await?;
    let publication = publisher(client.clone(), Island::active()?)?.spawn();
    tokio::select! {
        result = publication => Err(io::Error::other(format!("fabric publisher exited: {result:?}"))),
        result = async {
            loop {
                if let Err(error) = reconcile(&client).await {
                    tracing::warn!(%error, "fabric reconciliation failed");
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        } => result,
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    tracing_subscriber::fmt().init();
    let client = kube::Client::try_default()
        .await
        .map_err(io::Error::other)?;
    match env::args().nth(1).as_deref() {
        Some("controller") => controller(client).await,
        Some("node") => node::run(client).await,
        Some("withdraw") => withdraw(client).await,
        _ => Err(io::Error::other("expected controller, node or withdraw")),
    }
}

#[cfg(test)]
mod tests;
