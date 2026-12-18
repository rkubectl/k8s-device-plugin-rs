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
use kube::ResourceExt as _;
use serde_json as json;

use k8s_device_plugin_dra::ClaimDeviceStatus;
use k8s_device_plugin_dra::ClaimDeviceStatusPublisher;
use k8s_device_plugin_dra::ClusterAccess;
use k8s_device_plugin_dra::KubeClientExt as _;
use k8s_device_plugin_dra::ResourceClaimExt as _;
use k8s_device_plugin_dra::ResourceSlicePublisher;
use k8s_device_plugin_dra::TimeExt as _;
use k8s_device_plugin_dra_core::ClaimRef;
use k8s_device_plugin_dra_core::DeviceBinding;
use k8s_device_plugin_dra_core::InventoryDevice;
use k8s_device_plugin_dra_core::PoolDevice;
use k8s_device_plugin_dra_core::PoolName;
use k8s_device_plugin_dra_core::ResourcePool;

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
        && claim.metadata.deletion_timestamp.is_none()
        && device.driver == DRIVER
        && device.pool == POOL
        && device.device == SLOT
        && device.share_id.is_none()
        && device.admin_access != Some(true)
        && device.request == "fabric"
        && matches!(device.binding_conditions.as_deref(), Some([condition]) if condition == READY)
        && matches!(device.binding_failure_conditions.as_deref(), Some([condition]) if condition == FAILED)
}

fn slot_status(claim: &resourcev1::ResourceClaim) -> Option<&resourcev1::AllocatedDeviceStatus> {
    claim.device_statuses()?.iter().find(|status| {
        status.driver == DRIVER
            && status.pool == POOL
            && status.device == SLOT
            && status.share_id.is_none()
    })
}

fn ready(claim: &resourcev1::ResourceClaim, uid: &str) -> bool {
    let Some(status) = slot_status(claim) else {
        return false;
    };
    let conditions = status.conditions.as_deref().unwrap_or_default();
    status
        .data
        .as_ref()
        .is_some_and(|data| data.0 == instance(uid))
        && conditions
            .iter()
            .any(|c| c.type_ == READY && c.status == "True")
        && conditions
            .iter()
            .any(|c| c.type_ == FAILED && c.status == "False")
}

fn instance(uid: &str) -> json::Value {
    json::json!({ "fabricID": uid })
}

async fn claims(client: &kube::Client) -> io::Result<Vec<resourcev1::ResourceClaim>> {
    let listed = client
        .resource_claims_in(NAMESPACE)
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
    if !claims(&client).await?.is_empty() {
        return Err(io::Error::other(
            "remove all fixture claims before withdrawal",
        ));
    }
    publisher(client, Island::Retired)?
        .publish_once()
        .await
        .map_err(io::Error::other)
}

async fn reconcile(client: &kube::Client) -> io::Result<()> {
    let claims = claims(client).await?;
    let mut owners = claims.iter().filter(|claim| allocated(claim));
    let Some(owner) = owners.next() else {
        // Deallocation removes device status in the API server. Never issue a
        // slot-wide delete based on a previous poll or an empty list.
        return Ok(());
    };
    if owners.next().is_some() {
        return Err(io::Error::other("conflicting exclusive fabric allocations"));
    }
    let claim = ClaimRef {
        name: owner.name_any(),
        namespace: NAMESPACE.into(),
        uid: owner.uid().unwrap_or_default(),
    };
    if claim.name.is_empty() || claim.uid.is_empty() {
        return Err(io::Error::other("missing fabric claim identity"));
    }
    if ready(owner, &claim.uid) {
        return Ok(());
    }
    let mut report = ClaimDeviceStatus::new(
        POOL.parse().map_err(io::Error::other)?,
        SLOT.parse().map_err(io::Error::other)?,
    );
    report.data = Some(instance(&claim.uid));
    let now = metav1::Time::now();
    report.conditions = Some(
        [(READY, "True"), (FAILED, "False")]
            .into_iter()
            .map(|(name, status)| {
                let previous = slot_status(owner)
                    .and_then(|d| d.conditions.as_ref())
                    .and_then(|conditions| {
                        conditions
                            .iter()
                            .find(|c| c.type_ == name && c.status == status)
                    });
                metav1::Condition {
                    type_: name.into(),
                    status: status.into(),
                    reason: "SimulatedFabricCreated".into(),
                    message: "Simulated fabric is ready for node attachment".into(),
                    observed_generation: owner.metadata.generation,
                    last_transition_time: previous
                        .map_or(&now, |c| &c.last_transition_time)
                        .clone(),
                }
            })
            .collect(),
    );
    ClaimDeviceStatusPublisher::new(client.clone(), DRIVER.parse().map_err(io::Error::other)?)
        .publish_fields(&claim, [report])
        .await
        .map_err(io::Error::other)?;
    Ok(())
}

async fn controller(client: kube::Client) -> io::Result<()> {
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
