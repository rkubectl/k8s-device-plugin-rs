use camino::Utf8Path;

use k8s_device_plugin_dra::ClaimResolver;
use k8s_device_plugin_dra::DeviceMetadataOptions;
use k8s_device_plugin_dra::DraPluginService;
use k8s_device_plugin_dra::DraRegistrationServer;
use k8s_device_plugin_dra_core::ClaimPreparer;
use k8s_device_plugin_dra_core::ClaimRef;
use k8s_device_plugin_dra_core::DriverName;
use k8s_device_plugin_dra_core::PrepareError;
use k8s_device_plugin_dra_core::PreparedDevice;
use k8s_device_plugin_dra_core::ResolvedClaim;
use k8s_device_plugin_proto::dra;

use super::*;

struct Endpoint {
    layout: Layout,
    worker: Option<String>,
    client: kube::Client,
}

impl Endpoint {
    async fn attach(&self, resolved: &ResolvedClaim) -> Result<Vec<PreparedDevice>, PrepareError> {
        if let Some(worker) = &self.worker
            && resolved.claim.name != "shared"
        {
            let slot = self
                .layout
                .pool
                .slot(SLOT)
                .ok_or_else(|| PrepareError::DeviceUnavailable("missing slot".into()))?;
            endpoints::authorize(&self.client, slot, worker, resolved)
                .await
                .map_err(|e| PrepareError::DeviceUnavailable(e.to_string()))?;
            return Ok(resolved
                .devices
                .iter()
                .map(|d| PreparedDevice::new(d.pool_name.clone(), d.device_name.clone()))
                .collect());
        }
        let active = self
            .layout
            .pool
            .validate_attachment(&self.client, resolved, |slot| async move {
                let binding = self.layout.bindings[slot.device()];
                Backend::read(&self.client, binding, slot).await?.try_into()
            })
            .await?;
        // The metadata adapter adds the actual read-only CDI mount containing
        // the claim UID. The mock has no further device edits.
        Ok(vec![PreparedDevice::new(active.pool, active.device)])
    }
}

#[async_trait]
impl ClaimPreparer for Endpoint {
    async fn prepare(
        &self,
        claims: &[ResolvedClaim],
    ) -> BTreeMap<ClaimRef, Result<Vec<PreparedDevice>, PrepareError>> {
        let mut results = BTreeMap::new();
        for resolved in claims {
            results.insert(resolved.claim.clone(), self.attach(resolved).await);
        }
        results
    }

    async fn unprepare(&self, _claim: &ClaimRef) -> Result<(), PrepareError> {
        // The runtime removes the UID's local journal, metadata and CDI spec.
        // No shared slot or claim mutation belongs on this path.
        Ok(())
    }
}

pub(super) fn service(
    client: kube::Client,
    driver: DriverName,
    options: DeviceMetadataOptions,
    deployment: Deployment,
) -> io::Result<DraPluginService> {
    let (worker, operations) = match deployment {
        Deployment::Endpoints(operations) => (
            Some(env::var("NODE_NAME").map_err(io::Error::other)?),
            operations,
        ),
        _ => (None, NodeOperations::Required),
    };
    let resolver = ClaimResolver::new(client.clone(), driver.clone());
    DraPluginService::new(
        resolver,
        Endpoint {
            client,
            worker,
            layout: Layout::new(deployment, operations)?,
        },
    )
    .with_device_metadata(driver, options)
}

pub(super) async fn run(client: kube::Client, deployment: Deployment) -> io::Result<()> {
    let driver = DRIVER.parse::<DriverName>().map_err(io::Error::other)?;
    let directory = Utf8Path::new(dra::KUBELET_PLUGINS_PATH).join(DRIVER);
    let registration = DraRegistrationServer::new(&driver, directory.join("plugin.sock"));
    let publication = if matches!(deployment, Deployment::Endpoints(_)) {
        let node = env::var("NODE_NAME").map_err(io::Error::other)?;
        Some(endpoints::Local::new(&node)?.publisher(client.clone(), &node)?)
    } else {
        None
    };
    let plugin = service(
        client,
        driver.clone(),
        DeviceMetadataOptions::v1beta1(),
        deployment,
    )?
    .spawn(&driver)
    .await?;
    let registrar = registration.spawn().await?;
    let result = tokio::select! {
        () = async {
            if let Some(publisher) = publication {
                publisher.run(None).await;
            } else {
                std::future::pending().await
            }
        } => return Err(io::Error::other("node publication stopped")),
        result = plugin => result,
        result = registrar => result,
    };
    Err(io::Error::other(format!(
        "fabric node server exited: {result:?}"
    )))
}
