//! A single simulated fabric for an isolated validation namespace.
//! See README.md for controller, node and workload setup.

use std::env;
use std::io;
use std::time::Duration;

use async_trait::async_trait;
use k8s_openapi::api::core::v1 as corev1;
use serde_json as json;

use k8s_device_plugin_dra_controller::ClusterAccess;
use k8s_device_plugin_dra_controller::KubeClientExt as _;
use k8s_device_plugin_dra_controller::ResourceSlicePublisher;
use k8s_device_plugin_dra_fabric::FabricSlot;
use k8s_device_plugin_dra_fabric::FabricSnapshot;
use k8s_device_plugin_dra_fabric::NodeOperations;
use k8s_device_plugin_dra_fabric::State;

use backend::Backend;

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

fn publisher(client: kube::Client, slot: &FabricSlot) -> io::Result<ResourceSlicePublisher> {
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
    slot.publisher(client, WRITER, ClusterAccess::NodeSelector(selector))
        .map_err(io::Error::other)
}

async fn withdraw(client: kube::Client) -> io::Result<()> {
    let slot = fabric(NodeOperations::Required)?;
    let backend = Backend::read(&client).await?;
    slot.ensure_drained(&client).await?;
    backend.release().await?;
    let idle = Backend::read(&client).await?;
    slot.withdraw(client.clone(), WRITER, &idle).await
}

async fn reconcile(client: &kube::Client, slot: &FabricSlot) -> io::Result<()> {
    slot.reconcile(client, Backend::read(client).await?).await
}

async fn controller(client: kube::Client, operations: NodeOperations) -> io::Result<()> {
    let slot = fabric(operations)?;
    Backend::read(&client).await?;
    let publication = publisher(client.clone(), &slot)?;
    // Fail startup on an unsupported skip policy before reconciling claims.
    if operations == NodeOperations::SkipAll {
        publication.publish_once().await.map_err(io::Error::other)?;
    }
    tokio::select! {
        () = publication.run(None) => Err(io::Error::other("fabric publisher exited")),
        result = async {
            loop {
                if let Err(error) = reconcile(&client, &slot).await {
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
    let client = kube::Client::try_default()
        .await
        .map_err(io::Error::other)?;
    match role.as_deref() {
        Some("controller") => controller(client, NodeOperations::Required).await,
        Some("controller-only") => controller(client, NodeOperations::SkipAll).await,
        Some("node") => node::run(client).await,
        Some("withdraw") => withdraw(client).await,
        _ => Err(io::Error::other(
            "expected controller, controller-only, node, arrive, wait or withdraw",
        )),
    }
}

#[cfg(test)]
mod tests;
