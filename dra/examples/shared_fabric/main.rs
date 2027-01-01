//! Simulated fabrics for isolated validation clusters.
//! See README.md for controller, node and workload setup.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::env;
use std::io;
use std::time::Duration;

use async_trait::async_trait;
use k8s_openapi::Metadata as _;
use k8s_openapi::api::core::v1 as corev1;
use serde_json as json;

use k8s_device_plugin_dra_controller::ClusterAccess;
use k8s_device_plugin_dra_controller::KubeClientExt as _;
use k8s_device_plugin_dra_controller::NodeOperations;
use k8s_device_plugin_dra_core::DeviceName;
use k8s_device_plugin_dra_fabric::FabricPool;
use k8s_device_plugin_dra_fabric::FabricSlot;
use k8s_device_plugin_dra_fabric::FabricSnapshot;
use k8s_device_plugin_dra_fabric::State;

use backend::Backend;
use backend::Binding;
use backend::PAIR;
use backend::SINGLE;
use backend::island;

mod backend;
mod collective;
mod endpoints;
mod node;
mod retirement;

const DRIVER: &str = "fabric.example.com";
const NAMESPACE: &str = "fabric-example";
const OTHER_NAMESPACE: &str = "fabric-second";
const POOL: &str = "island-a";
const SLOT: &str = "slot-0";
const WRITER: &str = "fabric-example";
const MULTI_WRITER: &str = "fabric-multi";

fn default<T: Default>() -> T {
    T::default()
}

fn fabric(operations: NodeOperations) -> io::Result<FabricSlot> {
    FabricSlot::new(
        DRIVER.parse().map_err(io::Error::other)?,
        POOL.parse().map_err(io::Error::other)?,
        SLOT.parse().map_err(io::Error::other)?,
        NAMESPACE,
        "fabric",
        operations,
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Deployment {
    Single,
    Endpoints(NodeOperations),
    Multi,
    MultiNamespace,
    AllNamespaces,
}

struct Layout {
    pool: FabricPool,
    bindings: BTreeMap<DeviceName, Binding>,
    writer: &'static str,
}

impl Layout {
    fn new(deployment: Deployment, operations: NodeOperations) -> io::Result<Self> {
        let (records, writer) = match deployment {
            Deployment::Single | Deployment::Endpoints(_) => (&[SINGLE][..], WRITER),
            Deployment::Multi | Deployment::MultiNamespace | Deployment::AllNamespaces => {
                (&PAIR[..], MULTI_WRITER)
            }
        };
        Self::configured(records, writer, operations, deployment)
    }

    fn configured(
        records: &[Binding],
        writer: &'static str,
        operations: NodeOperations,
        deployment: Deployment,
    ) -> io::Result<Self> {
        let mut bindings = BTreeMap::new();
        let mut names = BTreeSet::new();
        for &record in records {
            let device = record.device.parse().map_err(io::Error::other)?;
            if record.name.is_empty()
                || !names.insert(record.name)
                || bindings.insert(device, record).is_some()
            {
                return Err(io::Error::other("invalid or aliased fabric binding"));
            }
        }
        let driver = DRIVER.parse().map_err(io::Error::other)?;
        let pool = POOL.parse().map_err(io::Error::other)?;
        let devices = bindings.keys().cloned();
        let pool = if deployment == Deployment::AllNamespaces {
            FabricPool::for_all_namespaces(driver, pool, devices, "fabric", operations)?
        } else {
            let pool = FabricPool::new(driver, pool, devices, NAMESPACE, "fabric", operations)?;
            if deployment == Deployment::MultiNamespace {
                pool.with_namespace(OTHER_NAMESPACE)?
            } else {
                pool
            }
        };
        Ok(Self {
            pool,
            bindings,
            writer,
        })
    }

    async fn observe<'a>(
        &'a self,
        client: &'a kube::Client,
    ) -> BTreeMap<DeviceName, io::Result<Backend<'a>>> {
        let mut records = BTreeMap::new();
        for (device, &binding) in &self.bindings {
            let observed = match self.pool.slot(device) {
                Some(slot) => Backend::read(client, binding, slot).await,
                None => Err(io::Error::other("unknown fabric binding")),
            };
            records.insert(device.clone(), observed);
        }
        records
    }

    async fn verified<'a>(
        &'a self,
        client: &'a kube::Client,
    ) -> io::Result<BTreeMap<DeviceName, Backend<'a>>> {
        self.observe(client)
            .await
            .into_iter()
            .map(|(device, result)| Ok((device, result?)))
            .collect()
    }

    async fn reconcile(&self, client: &kube::Client) -> io::Result<()> {
        self.pool
            .reconcile(client, self.observe(client).await)
            .await
    }
}

async fn withdraw(client: kube::Client, deployment: Deployment) -> io::Result<()> {
    let layout = Layout::new(deployment, NodeOperations::Required)?;
    if deployment == Deployment::AllNamespaces {
        return retirement::retire(&client, &layout).await;
    }
    let records = layout.verified(&client).await?;
    layout.pool.ensure_drained(&client).await?;
    let mut original = BTreeMap::new();
    for (device, backend) in records {
        original.insert(device, backend.uid().map(str::to_owned));
        backend.release().await?;
    }
    let idle = layout.verified(&client).await?;
    if idle
        .iter()
        .any(|(device, backend)| backend.uid() != original[device].as_deref())
    {
        return Err(io::Error::other("backend replaced during withdrawal"));
    }
    layout
        .pool
        .withdraw(client.clone(), layout.writer, &idle)
        .await
}

async fn controller(
    client: kube::Client,
    operations: NodeOperations,
    deployment: Deployment,
) -> io::Result<()> {
    let layout = Layout::new(deployment, operations)?;
    layout.verified(&client).await?;
    let publication = layout
        .pool
        .publisher(client.clone(), layout.writer, island())
        .map_err(io::Error::other)?;
    // Fail startup on an unsupported skip policy before reconciling claims.
    if operations == NodeOperations::SkipAll {
        publication.publish_once().await.map_err(io::Error::other)?;
    }
    tokio::select! {
        () = publication.run(None) => Err(io::Error::other("fabric publisher exited")),
        result = async {
            loop {
                if let Err(error) = layout.reconcile(&client).await {
                    tracing::warn!(%error, "fabric reconciliation failed");
                } else if let Deployment::Endpoints(_) = deployment {
                    let slot = layout.pool.slot(SLOT).ok_or_else(|| io::Error::other("missing slot"))?;
                    if let Err(error) = endpoints::reconcile(&client, slot).await {
                        tracing::warn!(%error, "endpoint reconciliation failed");
                    }
                }
                let interval = match deployment {
                    Deployment::Endpoints(_) => Duration::from_millis(250),
                    _ => Duration::from_secs(2),
                };
                tokio::time::sleep(interval).await;
            }
        } => result,
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    tracing_subscriber::fmt().init();
    let mut args = env::args().skip(1);
    let role = args.next();
    if let Some(command @ ("arrive" | "wait")) = role.as_deref() {
        let operations = match args.next().as_deref() {
            Some("required") => NodeOperations::Required,
            Some("controller-only") => NodeOperations::SkipAll,
            _ => return Err(io::Error::other("expected required or controller-only")),
        };
        return collective::run(command, operations).await;
    }
    let deployment = match (args.next().as_deref(), args.next()) {
        (None, None) => Deployment::Single,
        (Some("--endpoints"), None) => {
            Deployment::Endpoints(if role.as_deref() == Some("controller-only") {
                NodeOperations::SkipAll
            } else {
                NodeOperations::Required
            })
        }
        (Some("--endpoints-skip-slot"), None) if role.as_deref() == Some("node") => {
            Deployment::Endpoints(NodeOperations::SkipAll)
        }
        (Some("--all-namespaces"), None) => Deployment::AllNamespaces,
        (Some("--multi"), None) => Deployment::Multi,
        (Some("--multi-namespace"), None) => Deployment::MultiNamespace,
        _ => return Err(io::Error::other("unknown deployment mode")),
    };
    let client = kube::Client::try_default()
        .await
        .map_err(io::Error::other)?;
    match role.as_deref() {
        Some("controller") => controller(client, NodeOperations::Required, deployment).await,
        Some("controller-only") => controller(client, NodeOperations::SkipAll, deployment).await,
        Some("node") => node::run(client, deployment).await,
        Some("withdraw") => withdraw(client, deployment).await,
        _ => Err(io::Error::other(
            "expected controller, controller-only, node, arrive, wait or withdraw",
        )),
    }
}

#[cfg(test)]
mod tests;
