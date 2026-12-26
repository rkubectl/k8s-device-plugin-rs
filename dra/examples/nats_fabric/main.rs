//! Opt-in DRA fabric with a separately supervised Core NATS broker.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::env;
use std::io;
use std::time::Duration;

use async_trait::async_trait;
use camino::Utf8Path;
use k8s_openapi::Metadata as _;
use k8s_openapi::api::core::v1 as corev1;
use k8s_openapi::api::resource::v1 as resourcev1;
use kube::ResourceExt as _;
use serde::Deserialize;
use serde::Serialize;
use serde_json as json;
use tokio::signal::unix;

use k8s_device_plugin_dra_controller::ClusterAccess;
use k8s_device_plugin_dra_controller::KubeClientExt as _;
use k8s_device_plugin_dra_controller::NodeOperations;
use k8s_device_plugin_dra_controller::ResourceClaimExt as _;
use k8s_device_plugin_dra_core::DeviceName;
use k8s_device_plugin_dra_fabric::FabricPool;
use k8s_device_plugin_dra_fabric::FabricSlot;
use k8s_device_plugin_dra_fabric::FabricSnapshot;
use k8s_device_plugin_dra_fabric::State;

use backend::Backend;
use backend::PAIR;
use backend::SYSTEM;
use participant::Workloads;
use protocol::Observation;
use protocol::Policy;
use protocol::Record;

#[path = "../shared_fabric/backend.rs"]
mod backend;
mod controller;
mod participant;
mod protocol;
mod server;

const DRIVER: &str = "fabric.example.com";
const POOL: &str = "island-a";
const SLOT: &str = "slot-0";
const WRITER: &str = "fabric-multi";
const BROKER: &str = "broker";
const OBSERVATION: &str = "fabric-observation";
const FIRST: &str = "fabric-example";
const SECOND: &str = "fabric-second";
const TICK: Duration = Duration::from_millis(500);
type Members = BTreeMap<String, String>;

fn default<T: Default>() -> T {
    T::default()
}

fn invalid() -> io::Error {
    io::Error::other("inconsistent fabric evidence")
}

fn nonce() -> io::Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|_| invalid())?;
    Ok(format!("{:032x}", u128::from_be_bytes(bytes)))
}

fn options(seed: String, ca: &Utf8Path) -> async_nats::ConnectOptions {
    async_nats::ConnectOptions::with_nkey(seed)
        .require_tls(true)
        .add_root_certificates(ca.into())
        .connection_timeout(Duration::from_secs(2))
        .request_timeout(Some(Duration::from_secs(3)))
        .max_reconnects(1)
}

struct Installation {
    workloads: Workloads,
    pool: FabricPool,
}

impl Installation {
    fn new(workloads: Workloads, mode: NodeOperations) -> io::Result<Self> {
        let devices = PAIR
            .into_iter()
            .map(|binding| binding.device.parse())
            .collect::<Result<Vec<_>, _>>()
            .map_err(io::Error::other)?;
        let mut pool = FabricPool::new(
            DRIVER.parse().map_err(io::Error::other)?,
            POOL.parse().map_err(io::Error::other)?,
            devices,
            FIRST,
            "fabric",
            mode,
        )?;
        if workloads != Workloads::Stateful {
            pool = pool.with_namespace(SECOND)?;
        }
        Ok(Self { workloads, pool })
    }
}

fn identity(key: &str) -> io::Result<String> {
    env::var(key)
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or_else(invalid)
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let mut stop = unix::signal(unix::SignalKind::terminate())?;
    tokio::select! {
        _ = stop.recv() => Ok(()),
        result = command() => result,
    }
}

async fn command() -> io::Result<()> {
    let mut args = env::args().skip(1);
    let role = args.next().ok_or_else(invalid)?;
    match role.as_str() {
        "run" => return participant::run().await,
        "ready" => return participant::ready(),
        "drain" => return participant::drain().await,
        _ => {}
    }
    let client = kube::Client::try_default().await.map_err(|_| invalid())?;
    if role == "arrive" {
        let mode = match args.next().as_deref() {
            Some("required") => NodeOperations::Required,
            Some("controller-only") => NodeOperations::SkipAll,
            _ => return Err(invalid()),
        };
        return tokio::time::timeout(Duration::from_secs(60), participant::arrive(&client, mode))
            .await
            .map_err(|_| invalid())?;
    }
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .init();
    match role.as_str() {
        "broker" => protocol::supervise(&client).await,
        "controller" => controller::run(client, NodeOperations::Required).await,
        "controller-only" => controller::run(client, NodeOperations::SkipAll).await,
        "withdraw" => controller::withdraw(client).await,
        _ => Err(invalid()),
    }
}

#[cfg(test)]
mod live;
