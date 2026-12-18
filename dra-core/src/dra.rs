use k8s_openapi::api::resource::v1 as resourcev1;
use tokio::sync::mpsc;

use super::*;

pub use k8s_quantity::Quantity;
pub use k8s_quantity::QuantityParseError;

pub use attribute::AttributeValue;
pub use inventory::CounterSet;
pub use inventory::DeviceBinding;
pub use inventory::DeviceCounterConsumption;
pub use inventory::DeviceTaint;
pub use inventory::DeviceTaintEffect;
pub use inventory::InventoryDevice;
pub use inventory::PoolInventory;

mod attribute;
mod inventory;

/// A device this driver can offer, with the attributes and capacity DRA's
/// device selectors match against — richer than the classic plugin's
/// [`k8s_device_plugin_core::Device`], which is just an id, health, and host paths.
#[derive(Clone, Debug, PartialEq)]
pub struct PoolDevice {
    pub name: DeviceName,
    pub attributes: BTreeMap<String, AttributeValue>,
    pub capacity: BTreeMap<String, Quantity>,
    /// Informational backend state. The DRA publisher does not read this field
    /// or exclude unhealthy devices. Remove unavailable devices from inventory
    /// or publish explicit device taints to control scheduling. Use
    /// `ResourceHealthReporter` for health of already-allocated devices.
    pub health: Health,
}

impl PoolDevice {
    pub fn new(name: DeviceName) -> Self {
        Self {
            name,
            attributes: BTreeMap::new(),
            capacity: BTreeMap::new(),
            health: Health::Healthy,
        }
    }

    pub fn health(self, health: Health) -> Self {
        Self { health, ..self }
    }

    pub fn attribute(mut self, key: impl Into<String>, value: impl Into<AttributeValue>) -> Self {
        self.attributes.insert(key.into(), value.into());
        self
    }

    pub fn capacity(mut self, key: impl Into<String>, quantity: Quantity) -> Self {
        self.capacity.insert(key.into(), quantity);
        self
    }
}

/// Enumerates the devices a DRA driver backend currently offers, grouped by
/// pool name. The DRA analog of [`k8s_device_plugin_core::DeviceDiscovery`].
///
/// A pool present in [`Self::snapshot`] with no devices or shared counters
/// advertises one empty ResourceSlice. Omit the pool key to remove its slices.
/// The default snapshot preserves all keys returned by [`Self::devices`].
#[async_trait]
pub trait ResourcePool: Send + Sync {
    /// Devices this driver currently offers, keyed by pool name.
    async fn devices(&self) -> BTreeMap<PoolName, Vec<PoolDevice>>;

    /// All devices in one snapshot, including optional device policies.
    ///
    /// The default preserves existing backends. Override this method when
    /// publishing taints so devices and their policies come from the same
    /// backend snapshot. The default [`Self::snapshot`] calls this once per
    /// reconciliation.
    async fn inventory(&self) -> BTreeMap<PoolName, Vec<InventoryDevice>> {
        self.devices()
            .await
            .into_iter()
            .map(|(pool, devices)| {
                (
                    pool,
                    devices.into_iter().map(InventoryDevice::from).collect(),
                )
            })
            .collect()
    }

    /// Complete pools, including shared counters and the devices consuming them.
    ///
    /// Override this for partitionable devices, reading counters and devices
    /// from the same backend state. The runtime calls this once per reconciliation.
    /// The default preserves existing `devices` and `inventory` implementations.
    async fn snapshot(&self) -> BTreeMap<PoolName, PoolInventory> {
        self.inventory()
            .await
            .into_iter()
            .map(|(name, devices)| (name, devices.into()))
            .collect()
    }
}

/// Identifies a `ResourceClaim` API object, matching the wire-level
/// `dra.v1.Claim` message fields exactly.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClaimRef {
    pub namespace: String,
    pub uid: String,
    pub name: String,
}

/// Borrow the claim's namespace for a scoped API handle. A claim reference
/// always selects one namespace, never the all-namespaces scope.
impl<'a> From<&'a ClaimRef> for Option<&'a str> {
    fn from(claim: &'a ClaimRef) -> Self {
        Some(&claim.namespace)
    }
}

/// One device the scheduler allocated to a claim, as recorded in
/// `ResourceClaim.status.allocation.devices`.
#[derive(Clone, PartialEq)]
pub struct AllocatedDevice {
    pub pool_name: PoolName,
    pub device_name: DeviceName,
    /// The allocation request reference, including any `/subrequest` suffix.
    /// `None` if the device is
    /// associated with every request in the claim.
    pub request_name: Option<String>,
    tolerations: Vec<resourcev1::DeviceToleration>,
    admin_access: bool,
    opaque_configs: Vec<Arc<resourcev1::DeviceAllocationConfiguration>>,
}

impl fmt::Debug for AllocatedDevice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AllocatedDevice")
            .field("pool_name", &self.pool_name)
            .field("device_name", &self.device_name)
            .field("request_name", &self.request_name)
            .field("tolerations", &self.tolerations)
            .field("admin_access", &self.admin_access)
            .field("opaque_config_count", &self.opaque_configs.len())
            .finish()
    }
}

impl AllocatedDevice {
    /// Creates an ordinary allocation with no recorded tolerations.
    #[must_use]
    pub fn new(pool_name: PoolName, device_name: DeviceName, request_name: Option<String>) -> Self {
        Self {
            pool_name,
            device_name,
            request_name,
            tolerations: Vec::new(),
            admin_access: false,
            opaque_configs: Vec::new(),
        }
    }

    /// Sets the tolerations recorded for this device at allocation time.
    #[must_use]
    pub fn with_tolerations(mut self, tolerations: Vec<resourcev1::DeviceToleration>) -> Self {
        self.tolerations = tolerations;
        self
    }

    /// Returns the allocation-time tolerations in the order Kubernetes recorded them.
    /// The slice is empty when the allocation result carries no tolerations.
    pub fn tolerations(&self) -> &[resourcev1::DeviceToleration] {
        &self.tolerations
    }

    /// Whether Kubernetes allocated this device for administrative access.
    pub fn admin_access(&self) -> bool {
        self.admin_access
    }

    /// Attaches applicable allocation-time opaque configuration in input order.
    /// Callers first select entries for their own driver. An empty request list
    /// applies to every device. A main request name also covers its subrequests.
    /// A device without a recorded request receives only unscoped entries.
    #[must_use]
    pub fn with_opaque_configs(
        mut self,
        configs: &[Arc<resourcev1::DeviceAllocationConfiguration>],
    ) -> Self {
        let request = self.request_name.as_deref();
        let parent = request.and_then(|name| name.split_once('/').map(|(parent, _)| parent));
        self.opaque_configs = configs
            .iter()
            .filter(|config| {
                let requests = config.requests.as_deref().unwrap_or_default();
                config.opaque.is_some()
                    && (requests.is_empty()
                        || requests.iter().any(|selector| {
                            request == Some(selector.as_str()) || parent == Some(selector.as_str())
                        }))
            })
            .cloned()
            .collect();
        self
    }

    /// Returns applicable opaque configuration in the order Kubernetes recorded
    /// it, including each entry's class or claim source and request selectors.
    /// Backends own decoding, validation and precedence for their parameters.
    pub fn opaque_configs(
        &self,
    ) -> impl DoubleEndedIterator<Item = &resourcev1::DeviceAllocationConfiguration> + ExactSizeIterator
    {
        self.opaque_configs.iter().map(Arc::as_ref)
    }

    fn try_from_allocation(
        pool: String,
        device: String,
        request: String,
        tolerations: Option<Vec<resourcev1::DeviceToleration>>,
        admin_access: Option<bool>,
        shared: bool,
    ) -> Result<Self, AllocatedDeviceError> {
        if shared {
            return Err(AllocatedDeviceError::UnsupportedShare);
        }
        Ok(Self {
            pool_name: pool.try_into()?,
            device_name: device.try_into()?,
            request_name: (!request.is_empty()).then_some(request),
            tolerations: tolerations.unwrap_or_default(),
            admin_access: admin_access.unwrap_or_default(),
            opaque_configs: Vec::new(),
        })
    }
}

/// A Kubernetes allocation result could not be represented as an [`AllocatedDevice`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AllocatedDeviceError {
    #[error("invalid allocated pool: {0}")]
    InvalidPool(#[from] PoolNameError),
    #[error("invalid allocated device: {0}")]
    InvalidDevice(#[from] DeviceNameError),
    #[error("claim preparation does not yet support device share IDs")]
    UnsupportedShare,
}

/// Copies the fields describing an allocation. Callers select results for
/// their own driver before converting.
impl TryFrom<&resourcev1::DeviceRequestAllocationResult> for AllocatedDevice {
    type Error = AllocatedDeviceError;

    fn try_from(result: &resourcev1::DeviceRequestAllocationResult) -> Result<Self, Self::Error> {
        Self::try_from_allocation(
            result.pool.clone(),
            result.device.clone(),
            result.request.clone(),
            result.tolerations.clone(),
            result.admin_access,
            result.share_id.is_some(),
        )
    }
}

/// Moves the fields describing an allocation. Callers select results for
/// their own driver before converting.
impl TryFrom<resourcev1::DeviceRequestAllocationResult> for AllocatedDevice {
    type Error = AllocatedDeviceError;

    fn try_from(result: resourcev1::DeviceRequestAllocationResult) -> Result<Self, Self::Error> {
        Self::try_from_allocation(
            result.pool,
            result.device,
            result.request,
            result.tolerations,
            result.admin_access,
            result.share_id.is_some(),
        )
    }
}

/// A claim resolved from a bare [`ClaimRef`] to what the scheduler actually
/// allocated to it, ready for [`ClaimPreparer::prepare`].
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedClaim {
    pub claim: ClaimRef,
    pub devices: Vec<AllocatedDevice>,
}

/// Artifacts to attach to a container as a result of preparing one device
/// for a claim. The DRA analog of [`k8s_device_plugin_core::ContainerAllocation`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedDevice {
    /// Request references satisfied by this device. The runtime strips
    /// `/subrequest` suffixes and deduplicates them for kubelet. An empty list
    /// associates the device with every request in the claim. With container
    /// metadata enabled, the runtime limits this wildcard to the requests
    /// that allocated this device.
    pub request_names: Vec<String>,
    /// The pool and device this was prepared from, required by the
    /// wire-level `dra.v1.Device` message -- not necessarily inferable
    /// from the input `AllocatedDevice`s a backend was given, since
    /// `prepare` doesn't guarantee a positional 1:1 correspondence between
    /// its input and output devices.
    pub pool_name: PoolName,
    pub device_name: DeviceName,
    /// Fully qualified CDI device names, e.g. `"vendor.com/gpu=gpudevice1"`.
    pub cdi_device_ids: Vec<String>,
}

impl PreparedDevice {
    #[must_use]
    pub fn new(pool_name: PoolName, device_name: DeviceName) -> Self {
        Self {
            request_names: Vec::new(),
            pool_name,
            device_name,
            cdi_device_ids: Vec::new(),
        }
    }
}

/// One preparation result with explicitly selected public container metadata.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct PreparedDeviceWithMetadata {
    pub device: PreparedDevice,
    pub attributes: BTreeMap<String, AttributeValue>,
}

impl PreparedDeviceWithMetadata {
    #[must_use]
    pub fn new(device: PreparedDevice) -> Self {
        Self {
            device,
            attributes: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn with_attribute(
        mut self,
        name: impl Into<String>,
        value: impl Into<AttributeValue>,
    ) -> Self {
        self.attributes.insert(name.into(), value.into());
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PrepareError {
    #[error("invalid allocated pool: {0}")]
    InvalidAllocatedPool(#[source] PoolNameError),
    #[error("invalid allocated device: {0}")]
    InvalidAllocatedDevice(#[source] DeviceNameError),
    #[error("claim is not allocated: {0:?}")]
    ClaimNotAllocated(ClaimRef),
    #[error("device unavailable: {0}")]
    DeviceUnavailable(String),
    #[error("hook failed: {0}")]
    HookFailed(String),
    /// The claim reference couldn't be resolved at all -- e.g. the API
    /// server request failed, or the fetched object's UID didn't match the
    /// reference's (a stale/reused name+namespace pointing at a different
    /// object than kubelet meant).
    #[error("failed to resolve claim: {0}")]
    ResolutionFailed(String),
}

impl From<AllocatedDeviceError> for PrepareError {
    fn from(error: AllocatedDeviceError) -> Self {
        match error {
            AllocatedDeviceError::InvalidPool(error) => Self::InvalidAllocatedPool(error),
            AllocatedDeviceError::InvalidDevice(error) => Self::InvalidAllocatedDevice(error),
            AllocatedDeviceError::UnsupportedShare => Self::ResolutionFailed(error.to_string()),
        }
    }
}

/// Prepares and unprepares the devices a scheduler has allocated to
/// `ResourceClaim`s. The DRA analog of [`k8s_device_plugin_core::DeviceAllocator`].
#[async_trait]
pub trait ClaimPreparer: Send + Sync {
    /// Prepares every claim needed by a pod in one batch, matching the
    /// batch shape of the wire-level `NodePrepareResourcesRequest` — do not
    /// call this once per claim.
    ///
    /// Must be idempotent: kubelet may call this again for an
    /// already-prepared claim, e.g. after the driver restarts, and must
    /// get back the same result rather than an error or a
    /// double-provisioned device.
    ///
    /// The returned map must have exactly one entry per claim in `claims`,
    /// keyed by [`ClaimRef`].
    async fn prepare(
        &self,
        claims: &[ResolvedClaim],
    ) -> BTreeMap<ClaimRef, Result<Vec<PreparedDevice>, PrepareError>>;

    /// Opt-in metadata preparation. The default calls the ordinary preparation
    /// method once for the batch and exposes device identity only. Override
    /// this to select attributes from the same coherent preparation result.
    async fn prepare_with_metadata(
        &self,
        claims: &[ResolvedClaim],
    ) -> BTreeMap<ClaimRef, Result<Vec<PreparedDeviceWithMetadata>, PrepareError>> {
        self.prepare(claims)
            .await
            .into_iter()
            .map(|(claim, result)| {
                (
                    claim,
                    result.map(|devices| {
                        devices
                            .into_iter()
                            .map(PreparedDeviceWithMetadata::new)
                            .collect()
                    }),
                )
            })
            .collect()
    }

    async fn unprepare(&self, claim: &ClaimRef) -> Result<(), PrepareError>;
}

// Delegating impls so a single `Arc<D>` (one driver, shared) can be handed
// to two consumers each expecting their own owned `impl ResourcePool`/
// `impl ClaimPreparer` -- without these, `Arc<D>` wouldn't itself satisfy
// either bound just because `D` does.
#[async_trait]
impl<T: ResourcePool + ?Sized> ResourcePool for Arc<T> {
    async fn devices(&self) -> BTreeMap<PoolName, Vec<PoolDevice>> {
        (**self).devices().await
    }

    async fn inventory(&self) -> BTreeMap<PoolName, Vec<InventoryDevice>> {
        (**self).inventory().await
    }

    async fn snapshot(&self) -> BTreeMap<PoolName, PoolInventory> {
        (**self).snapshot().await
    }
}

#[async_trait]
impl<T: ClaimPreparer + ?Sized> ClaimPreparer for Arc<T> {
    async fn prepare(
        &self,
        claims: &[ResolvedClaim],
    ) -> BTreeMap<ClaimRef, Result<Vec<PreparedDevice>, PrepareError>> {
        (**self).prepare(claims).await
    }

    async fn prepare_with_metadata(
        &self,
        claims: &[ResolvedClaim],
    ) -> BTreeMap<ClaimRef, Result<Vec<PreparedDeviceWithMetadata>, PrepareError>> {
        (**self).prepare_with_metadata(claims).await
    }

    async fn unprepare(&self, claim: &ClaimRef) -> Result<(), PrepareError> {
        (**self).unprepare(claim).await
    }
}

/// Full framework abstraction a DRA driver backend implements. The DRA
/// analog of [`k8s_device_plugin_core::K8sDevicePlugin`].
pub trait DraDriver: ResourcePool + ClaimPreparer {
    fn driver_name(&self) -> &DriverName;
}

/// A health state reported independently from [`PoolDevice::health`].
///
/// Resource health describes already-allocated devices to kubelet. It must
/// therefore be driven by the backend's health monitor, rather than inferred
/// from the inventory snapshot used to publish `ResourceSlice`s.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ResourceHealthStatus {
    /// The backend cannot determine the device's health.
    #[default]
    Unknown,
    /// The device is operating normally.
    Healthy,
    /// The device has reported a problem.
    Unhealthy,
}

/// The health status of one DRA device.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DraDeviceHealth {
    pub pool_name: PoolName,
    pub device_name: DeviceName,
    pub health: ResourceHealthStatus,
    /// Unix time in seconds when the backend determined this status.
    pub last_updated_time: i64,
    /// Lease for this report. Zero asks kubelet to use its default timeout.
    pub health_check_timeout_seconds: i64,
    /// Optional human-readable diagnostic detail.
    pub message: String,
}

/// A snapshot from one DRA health source.
///
/// Reports may cover a subset of the driver's devices. A source must resend
/// reports before its device leases expire; otherwise kubelet treats those
/// devices as having unknown health.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResourceHealthReport {
    pub devices: Vec<DraDeviceHealth>,
}

/// A backend failure while producing resource-health reports.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ResourceHealthError {
    #[error("resource health monitor failed: {0}")]
    MonitorFailed(String),
}

/// Streams health snapshots for DRA devices that this backend manages.
///
/// `DraPlugin` calls this once for each kubelet `NodeWatchResources` stream.
/// Send reports through `reports` until it closes, then return. Returning
/// `Ok(())` or an error ends that RPC with `Unavailable`, allowing kubelet to
/// reconnect and start a new watch. Health reporting starts only with
/// explicit health-enabled runtime construction.
/// The runtime cancels this future when kubelet disconnects, including while
/// idle. Implement cancellation-safe cleanup with owned guards; do not leave
/// detached work running after this future is dropped.
#[async_trait]
pub trait ResourceHealthReporter: Send + Sync {
    async fn watch_resource_health(
        &self,
        reports: mpsc::Sender<ResourceHealthReport>,
    ) -> Result<(), ResourceHealthError>;
}

#[async_trait]
impl<T: ResourceHealthReporter + ?Sized> ResourceHealthReporter for Arc<T> {
    async fn watch_resource_health(
        &self,
        reports: mpsc::Sender<ResourceHealthReport>,
    ) -> Result<(), ResourceHealthError> {
        (**self).watch_resource_health(reports).await
    }
}

/// Projects a device for inventory publication. Informational `health` has no
/// representation here; it does not control publication or allocated health.
impl From<PoolDevice> for resourcev1::Device {
    fn from(device: PoolDevice) -> Self {
        let attributes = (!device.attributes.is_empty()).then(|| {
            device
                .attributes
                .into_iter()
                .map(|(name, value)| (name, value.into()))
                .collect()
        });
        let capacity = (!device.capacity.is_empty()).then(|| {
            device
                .capacity
                .into_iter()
                .map(|(name, value)| {
                    (
                        name,
                        resourcev1::DeviceCapacity {
                            request_policy: None,
                            value: value.into(),
                        },
                    )
                })
                .collect()
        });
        Self {
            name: device.name.into_string(),
            attributes,
            capacity,
            ..default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct StaticDriver {
        name: DriverName,
        pool: PoolName,
        devices: Vec<PoolDevice>,
    }

    #[async_trait]
    impl ResourcePool for StaticDriver {
        async fn devices(&self) -> BTreeMap<PoolName, Vec<PoolDevice>> {
            BTreeMap::from([(self.pool.clone(), self.devices.clone())])
        }
    }

    #[async_trait]
    impl ClaimPreparer for StaticDriver {
        async fn prepare(
            &self,
            claims: &[ResolvedClaim],
        ) -> BTreeMap<ClaimRef, Result<Vec<PreparedDevice>, PrepareError>> {
            claims
                .iter()
                .map(|resolved| {
                    let prepared = resolved
                        .devices
                        .iter()
                        .map(|device| PreparedDevice {
                            request_names: device.request_name.clone().into_iter().collect(),
                            pool_name: self.pool.clone(),
                            device_name: device.device_name.clone(),
                            cdi_device_ids: vec![format!(
                                "example.com/{}={}",
                                self.pool, device.device_name
                            )],
                        })
                        .collect();
                    (resolved.claim.clone(), Ok(prepared))
                })
                .collect()
        }

        async fn unprepare(&self, _claim: &ClaimRef) -> Result<(), PrepareError> {
            Ok(())
        }
    }

    impl DraDriver for StaticDriver {
        fn driver_name(&self) -> &DriverName {
            &self.name
        }
    }

    fn make_driver() -> StaticDriver {
        StaticDriver {
            name: "example.com".parse().unwrap(),
            pool: "node-0".parse().unwrap(),
            devices: vec![PoolDevice::new("widget-0".parse().unwrap()).attribute("model", "x1")],
        }
    }

    fn make_claim(name: &str, device_name: &str) -> ResolvedClaim {
        ResolvedClaim {
            claim: ClaimRef {
                namespace: "default".to_string(),
                uid: format!("uid-{name}"),
                name: name.to_string(),
            },
            devices: vec![AllocatedDevice::new(
                "node-0".parse().unwrap(),
                device_name.parse().unwrap(),
                Some("req-0".to_string()),
            )],
        }
    }

    #[test]
    fn owned_and_borrowed_allocation_conversions_agree() {
        let result = resourcev1::DeviceRequestAllocationResult {
            pool: "node-0/pool".into(),
            device: "widget-0".into(),
            admin_access: Some(true),
            tolerations: Some(vec![resourcev1::DeviceToleration {
                key: Some("example.com/diagnostics".into()),
                operator: Some("Exists".into()),
                ..default()
            }]),
            ..default()
        };
        let borrowed = AllocatedDevice::try_from(&result).unwrap();
        assert_eq!(borrowed.request_name, None);
        assert!(borrowed.admin_access());
        assert_eq!(
            borrowed.tolerations(),
            result.tolerations.as_deref().unwrap()
        );
        assert_eq!(AllocatedDevice::try_from(result), Ok(borrowed));
    }

    #[test]
    fn both_allocation_conversions_reject_unrepresentable_shares() {
        let shared = resourcev1::DeviceRequestAllocationResult {
            share_id: Some("share".into()),
            ..default()
        };
        assert_eq!(
            AllocatedDevice::try_from(&shared),
            Err(AllocatedDeviceError::UnsupportedShare)
        );
        assert_eq!(
            AllocatedDevice::try_from(shared),
            Err(AllocatedDeviceError::UnsupportedShare)
        );
    }

    #[tokio::test]
    async fn devices_reports_pool_map() {
        let driver = make_driver();
        let devices = driver.devices().await;
        assert_eq!(devices.len(), 1);
        assert_eq!(devices["node-0"].len(), 1);
        assert_eq!(devices["node-0"][0].name.as_str(), "widget-0");
    }

    #[tokio::test]
    async fn prepare_returns_per_claim_results_for_a_batch() {
        let driver = make_driver();
        let claims = vec![
            make_claim("claim-a", "widget-0"),
            make_claim("claim-b", "widget-1"),
        ];

        let results = driver.prepare(&claims).await;

        assert_eq!(results.len(), 2);
        let prepared_a = results[&claims[0].claim].as_ref().unwrap();
        assert_eq!(
            prepared_a[0].cdi_device_ids,
            vec!["example.com/node-0=widget-0"]
        );
        let prepared_b = results[&claims[1].claim].as_ref().unwrap();
        assert_eq!(
            prepared_b[0].cdi_device_ids,
            vec!["example.com/node-0=widget-1"]
        );
    }

    #[tokio::test]
    async fn unprepare_unknown_claim_does_not_panic() {
        let driver = make_driver();
        let claim = ClaimRef {
            namespace: "default".to_string(),
            uid: "missing".to_string(),
            name: "missing".to_string(),
        };
        driver.unprepare(&claim).await.expect("no-op unprepare");
    }

    #[test]
    fn driver_name_is_exposed() {
        let driver = make_driver();
        assert_eq!(driver.driver_name().as_str(), "example.com");
    }

    #[test]
    fn prepare_error_display() {
        let err = PrepareError::DeviceUnavailable("widget-0".to_string());
        assert_eq!(err.to_string(), "device unavailable: widget-0");
    }
}
