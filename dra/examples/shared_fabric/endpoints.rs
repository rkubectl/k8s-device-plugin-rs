//! Fixed two-worker fixture. Only the NIC has a collective binding dependency.
use k8s_device_plugin_dra_controller::ResourceSlicePublisher;
use k8s_device_plugin_dra_core::DeviceBinding;
use k8s_device_plugin_dra_core::InventoryDevice;
use k8s_device_plugin_dra_core::PoolDevice;
use k8s_device_plugin_dra_core::PoolName;
use k8s_device_plugin_dra_core::ResourcePool;

use super::*;

const PROGRAMMED: &str = "fabric.example.com/Programmed";
const FAILED: &str = "fabric.example.com/SetupFailed";

fn local_pool(node: &str) -> String {
    format!("endpoint/{node}")
}

#[derive(Default)]
pub(super) struct Local(BTreeMap<PoolName, Vec<InventoryDevice>>);

impl Local {
    pub(super) fn new(node: &str) -> io::Result<Self> {
        let device = |name: &str| -> io::Result<_> {
            Ok(InventoryDevice::new(
                PoolDevice::new(name.parse().map_err(io::Error::other)?)
                    .attribute("kind", name)
                    .attribute("locality", "rack-a"),
            ))
        };
        let nic = device("nic")?.with_binding(
            DeviceBinding::new()
                .with_condition(PROGRAMMED)
                .with_failure_condition(FAILED),
        );
        let pool = local_pool(node).parse().map_err(io::Error::other)?;
        Ok(Self(BTreeMap::from([(
            pool,
            vec![nic, device("accelerator")?],
        )])))
    }

    pub(super) fn publisher(
        self,
        client: kube::Client,
        node: &str,
    ) -> io::Result<ResourceSlicePublisher> {
        if self
            .0
            .keys()
            .any(|pool| pool.as_str() != local_pool(node) || pool.as_str() == POOL)
        {
            return Err(io::Error::other("foreign or colliding endpoint pool"));
        }
        Ok(ResourceSlicePublisher::new(
            client,
            DRIVER.parse().map_err(io::Error::other)?,
            node.parse().map_err(io::Error::other)?,
            self,
        ))
    }
}

#[async_trait]
impl ResourcePool for Local {
    async fn devices(&self) -> BTreeMap<PoolName, Vec<PoolDevice>> {
        self.0
            .iter()
            .map(|(pool, devices)| {
                (
                    pool.clone(),
                    devices.iter().map(|item| item.device.clone()).collect(),
                )
            })
            .collect()
    }

    async fn inventory(&self) -> BTreeMap<PoolName, Vec<InventoryDevice>> {
        self.0.clone()
    }
}

#[cfg(test)]
mod tests;

mod plan;
pub(super) use plan::authorize;
pub(super) use plan::reconcile;
