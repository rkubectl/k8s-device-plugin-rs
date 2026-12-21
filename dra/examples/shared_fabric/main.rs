//! Simulated fabrics for an isolated validation namespace.
//! See README.md for controller, node and workload setup.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::env;
use std::io;
use std::time::Duration;

use async_trait::async_trait;
use k8s_openapi::api::core::v1 as corev1;
use serde_json as json;

use k8s_device_plugin_dra_controller::ClusterAccess;
use k8s_device_plugin_dra_controller::KubeClientExt as _;
use k8s_device_plugin_dra_controller::ResourceSlicePublisher;
use k8s_device_plugin_dra_core::DeviceName;
use k8s_device_plugin_dra_fabric::FabricPool;
use k8s_device_plugin_dra_fabric::FabricSlot;
use k8s_device_plugin_dra_fabric::FabricSnapshot;
use k8s_device_plugin_dra_fabric::NodeOperations;
use k8s_device_plugin_dra_fabric::State;

use backend::Backend;
use backend::Binding;
use backend::PAIR;
use backend::SINGLE;

mod backend;
mod collective;
mod node;

const DRIVER: &str = "fabric.example.com";
const NAMESPACE: &str = "fabric-example";
const POOL: &str = "island-a";
const SLOT: &str = "slot-0";
const WRITER: &str = "fabric-example";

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

struct Layout {
    pool: FabricPool,
    bindings: BTreeMap<DeviceName, Binding>,
    writer: &'static str,
}

impl Layout {
    fn new(multi: bool, operations: NodeOperations) -> io::Result<Self> {
        if multi {
            Self::configured(&PAIR, "fabric-multi", operations)
        } else {
            Self::configured(&[SINGLE], WRITER, operations)
        }
    }

    fn configured(
        records: &[Binding],
        writer: &'static str,
        operations: NodeOperations,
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
        let pool = FabricPool::new(
            DRIVER.parse().map_err(io::Error::other)?,
            POOL.parse().map_err(io::Error::other)?,
            bindings.keys().cloned(),
            NAMESPACE,
            "fabric",
            operations,
        )?;
        Ok(Self {
            pool,
            bindings,
            writer,
        })
    }

    async fn observe<'a>(
        &self,
        client: &'a kube::Client,
    ) -> BTreeMap<DeviceName, io::Result<Backend<'a>>> {
        let mut records = BTreeMap::new();
        for (device, &binding) in &self.bindings {
            records.insert(device.clone(), Backend::read(client, binding).await);
        }
        records
    }

    async fn verified<'a>(
        &self,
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

fn publisher(
    client: kube::Client,
    pool: &FabricPool,
    writer: &str,
) -> io::Result<ResourceSlicePublisher> {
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
    pool.publisher(client, writer, ClusterAccess::NodeSelector(selector))
        .map_err(io::Error::other)
}

async fn withdraw(client: kube::Client, multi: bool) -> io::Result<()> {
    let layout = Layout::new(multi, NodeOperations::Required)?;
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
    multi: bool,
) -> io::Result<()> {
    let layout = Layout::new(multi, operations)?;
    layout.verified(&client).await?;
    let publication = publisher(client.clone(), &layout.pool, layout.writer)?;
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
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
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
    let multi = match args.next().as_deref() {
        None => false,
        Some("--multi") if args.next().is_none() => true,
        _ => return Err(io::Error::other("expected an optional --multi flag")),
    };
    let client = kube::Client::try_default()
        .await
        .map_err(io::Error::other)?;
    match role.as_deref() {
        Some("controller") => controller(client, NodeOperations::Required, multi).await,
        Some("controller-only") => controller(client, NodeOperations::SkipAll, multi).await,
        Some("node") => node::run(client, multi).await,
        Some("withdraw") => withdraw(client, multi).await,
        _ => Err(io::Error::other(
            "expected controller, controller-only, node, arrive, wait or withdraw",
        )),
    }
}

#[cfg(test)]
mod tests;
