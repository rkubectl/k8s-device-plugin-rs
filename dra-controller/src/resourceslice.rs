//! Authoritative `ResourceSlice` publisher.

use std::sync::atomic::Ordering;

use kube::Resource as _;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::*;
use counters::MAX_COUNTER_SETS_PER_SLICE;
use counters::consumptions_to_wire;
use counters::counter_sets_to_wire;
use counters::validate_counter_references;
pub use scope::ClusterAccess;
pub use scope::NodeOperations;
use scope::PublicationScope;
use stored::DroppedFields;

mod counters;
mod scope;
mod stored;

/// Devices change far less often than a device's health status, so this
/// defaults meaningfully longer than `DevicePluginService`'s 5s health-poll
/// interval (`lib/src/lib.rs`).
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(30);
const DEFAULT_RETRY_BASE_DELAY: Duration = Duration::from_secs(1);
const DEFAULT_RETRY_MAX_DELAY: Duration = Duration::from_secs(30);

/// Kubernetes limits a `ResourceSlice` to 128 ordinary devices.
const MAX_DEVICES_PER_SLICE: usize = 128;
const MAX_DEVICES_PER_ADVANCED_SLICE: usize = 64;
const MAX_TAINTS_PER_DEVICE: usize = 16;
const MAX_BINDING_CONDITIONS_PER_DEVICE: usize = 4;

/// Per-attempt state shared across pools, including writes made before an error.
#[derive(Default)]
struct Reconciliation {
    failed_pools: BTreeSet<PoolName>,
    conflicting_names: BTreeSet<String>,
    foreign_pools: BTreeSet<String>,
    created: usize,
    updated: usize,
    deleted: usize,
}

// Callers of publish_once see the first error, but a retryable failure in
// any pool (including stale cleanup) must drive the background schedule.
struct PublicationFailure {
    first: kube::Error,
    retry: bool,
    count: usize,
}

impl From<kube::Error> for PublicationFailure {
    fn from(first: kube::Error) -> Self {
        let retry = !matches!(&first, kube::Error::Api(status) if status.is_invalid());
        Self {
            first,
            retry,
            count: 1,
        }
    }
}

impl PublicationFailure {
    fn record(failure: &mut Option<Self>, error: kube::Error) {
        let next = Self::from(error);
        if let Some(previous) = failure {
            previous.retry |= next.retry;
            previous.count += 1;
        } else {
            *failure = Some(next);
        }
    }
}

fn inventory_device_to_wire(
    inventory: InventoryDevice,
    pool_name: &str,
) -> kube::Result<resourcev1::Device> {
    if inventory.taints.len() > MAX_TAINTS_PER_DEVICE {
        return Err(invalid_pool_error(
            pool_name,
            "has a device with more than 16 taints",
        ));
    }
    let mut identities = BTreeSet::new();
    let taints = inventory
        .taints
        .into_iter()
        .map(|taint| {
            if !identities.insert((taint.key.clone(), taint.effect.as_str())) {
                return Err(invalid_pool_error(
                    pool_name,
                    "has duplicate device taint keys/effects",
                ));
            }
            let time_added = taint
                .time_added
                .map(metav1::Time::from_second)
                .transpose()
                .map_err(|_| invalid_pool_error(pool_name, "has an invalid taint timestamp"))?;
            Ok(resourcev1::DeviceTaint {
                key: taint.key,
                value: (!taint.value.is_empty()).then_some(taint.value),
                effect: taint.effect.to_string(),
                time_added,
            })
        })
        .collect::<kube::Result<Vec<_>>>()?;
    let mut wire = resourcev1::Device {
        taints: (!taints.is_empty()).then_some(taints),
        consumes_counters: consumptions_to_wire(inventory.consumes_counters, pool_name)?,
        ..resourcev1::Device::from(inventory.device)
    };
    if let Some(binding) = inventory.binding {
        for conditions in [&binding.conditions, &binding.failure_conditions] {
            if conditions.len() > MAX_BINDING_CONDITIONS_PER_DEVICE {
                return Err(invalid_pool_error(
                    pool_name,
                    "has more than four device binding conditions",
                ));
            }
            if conditions.iter().collect::<BTreeSet<_>>().len() != conditions.len() {
                return Err(invalid_pool_error(
                    pool_name,
                    "has duplicate device binding conditions",
                ));
            }
        }
        wire.binding_conditions = (!binding.conditions.is_empty()).then_some(binding.conditions);
        wire.binding_failure_conditions =
            (!binding.failure_conditions.is_empty()).then_some(binding.failure_conditions);
        wire.binds_to_node = binding.binds_to_node.then_some(true);
    }
    Ok(wire)
}

/// Returns devices in the stable order used for comparison and publication.
fn canonicalize_devices(mut devices: Vec<resourcev1::Device>) -> Vec<resourcev1::Device> {
    for device in &mut devices {
        device.attributes = device.attributes.take().filter(|values| !values.is_empty());
        device.capacity = device.capacity.take().filter(|values| !values.is_empty());
        k8s_openapi::k8s_if_ge_1_37! {
            device.node_allocatable_resources = device
                .node_allocatable_resources
                .take()
                .filter(|values| !values.is_empty());
        }
        k8s_openapi::k8s_if_le_1_36! {
            device.node_allocatable_resource_mappings = device
                .node_allocatable_resource_mappings
                .take()
                .filter(|values| !values.is_empty());
        }
        if let Some(consumptions) = &mut device.consumes_counters {
            k8s_openapi::k8s_if_ge_1_37! {
                for consumption in consumptions.iter_mut() {
                    consumption.compatibility_groups = consumption
                        .compatibility_groups
                        .take()
                        .filter(|values| !values.is_empty());
                }
            }
            consumptions.sort_by(|left, right| left.counter_set.cmp(&right.counter_set));
            if consumptions.is_empty() {
                device.consumes_counters = None;
            }
        }
        for conditions in [
            &mut device.binding_conditions,
            &mut device.binding_failure_conditions,
        ] {
            if let Some(values) = conditions {
                values.sort();
                if values.is_empty() {
                    *conditions = None;
                }
            }
        }
        if device.binds_to_node == Some(false) {
            device.binds_to_node = None;
        }
        if let Some(taints) = &mut device.taints {
            for taint in taints.iter_mut() {
                if taint.value.as_deref() == Some("") {
                    taint.value = None;
                }
            }
            taints.sort_by(|left, right| {
                (&left.key, &left.effect, &left.value).cmp(&(
                    &right.key,
                    &right.effect,
                    &right.value,
                ))
            });
            if taints.is_empty() {
                device.taints = None;
            }
        }
    }
    devices.sort_by(|left, right| left.name.cmp(&right.name));
    devices
}

/// Keep the API server's defaulted timestamp for an unchanged taint. Replacing
/// it on each poll would reset toleration deadlines and continuously republish.
fn preserve_taint_times<'a>(
    mut desired: Vec<resourcev1::Device>,
    existing: impl IntoIterator<Item = &'a resourcev1::ResourceSlice>,
) -> Vec<resourcev1::Device> {
    let mut current_devices = BTreeMap::new();
    for slice in existing {
        for device in slice.spec.devices.iter().flatten() {
            let current = current_devices
                .entry(&device.name)
                .or_insert((slice.spec.pool.generation, device));
            if slice.spec.pool.generation > current.0 {
                *current = (slice.spec.pool.generation, device);
            }
        }
    }
    for device in &mut desired {
        let Some((_, current)) = current_devices.get(&device.name) else {
            continue;
        };
        for taint in device.taints.iter_mut().flatten() {
            if taint.time_added.is_none()
                && let Some(previous) = current.taints.iter().flatten().find(|previous| {
                    previous.key == taint.key
                        && previous.effect == taint.effect
                        && previous.value.as_deref().unwrap_or_default()
                            == taint.value.as_deref().unwrap_or_default()
                })
            {
                taint.time_added = previous.time_added.clone();
            }
        }
    }
    desired
}

/// A cloneable handle for requesting an on-demand ResourceSlice reconciliation.
#[derive(Clone, Debug)]
pub struct ResourceSlicePublishTrigger(mpsc::Sender<()>);

impl ResourceSlicePublishTrigger {
    /// Requests a reconciliation after the backend has updated its inventory.
    ///
    /// At most one request can be pending. A request received during a
    /// reconciliation is picked up for the next attempt. After an invalid
    /// snapshot, a request wakes the publisher immediately. Transient failures
    /// still require backoff. This call returns without waiting for publication.
    pub fn request_reconcile(&self) {
        let _ = self.0.try_send(());
    }
}

/// Reconciles a [`ResourcePool`]'s complete snapshot against the API server.
///
/// Use [`Self::new`] for a node or [`Self::for_cluster`] for inventory shared
/// across nodes. Each publisher is authoritative within its scope. One publication
/// takes one full snapshot, publishes every desired slice before deleting
/// stale ones, and keeps generation/count coherent across split slices.
pub struct ResourceSlicePublisher {
    client: kube::Client,
    driver_name: DriverName,
    scope: PublicationScope,
    resource_pool: Arc<dyn ResourcePool>,
    poll_interval: Duration,
    retry_base_delay: Duration,
    retry_max_delay: Duration,
    publish_trigger: ResourceSlicePublishTrigger,
    publish_requests: mpsc::Receiver<()>,
    dropped_fields: Mutex<BTreeMap<PoolName, DroppedFields>>,
}

impl fmt::Debug for ResourceSlicePublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResourceSlicePublisher")
            .finish_non_exhaustive()
    }
}

impl ResourceSlicePublisher {
    /// Creates a publisher for one driver's inventory on a named node.
    pub fn new<P: ResourcePool + 'static>(
        client: kube::Client,
        driver_name: DriverName,
        node_name: NodeName,
        resource_pool: P,
    ) -> Self {
        Self::with_scope(
            client,
            driver_name,
            PublicationScope::Node(node_name),
            resource_pool,
        )
    }

    /// Publishes all pools in a snapshot with the same access, independently
    /// of node registration. Keep one active writer per stable ID and use
    /// distinct pool names across all publishers of a driver.
    ///
    /// Only submit complete snapshots. An empty snapshot withdraws this
    /// writer's inventory. Stopping publication leaves the slices in place.
    ///
    /// # Errors
    ///
    /// Returns an invalid configuration error for a blank writer ID or
    /// a node selector with anything other than one term.
    pub fn for_cluster<P: ResourcePool + 'static>(
        client: kube::Client,
        driver_name: DriverName,
        writer_id: impl Into<String>,
        access: ClusterAccess,
        resource_pool: P,
    ) -> kube::Result<Self> {
        let writer = writer_id.into();
        if writer.trim().is_empty() {
            return Err(invalid_publication(
                "cluster publisher requires a nonempty writer ID",
            ));
        }
        if let ClusterAccess::NodeSelector(selector) = &access
            && selector.node_selector_terms.len() != 1
        {
            return Err(invalid_publication(
                "ResourceSlice node selector requires exactly one term",
            ));
        }
        Ok(Self::with_scope(
            client,
            driver_name,
            PublicationScope::Cluster {
                writer,
                access,
                operations: NodeOperations::Required,
            },
            resource_pool,
        ))
    }

    /// Sets the node policy of a cluster publisher. Drain existing allocations
    /// before changing policy. SkipAll probes each write with a server dry run.
    ///
    /// # Errors
    ///
    /// Rejects node-local publishers and schemas that cannot express the policy.
    pub fn with_node_operations(mut self, policy: NodeOperations) -> kube::Result<Self> {
        let PublicationScope::Cluster { operations, .. } = &mut self.scope else {
            return Err(invalid_publication(
                "node policy requires a cluster publisher",
            ));
        };
        k8s_openapi::k8s_if_le_1_36! {
            if policy == NodeOperations::SkipAll {
                return Err(invalid_publication("skipNodeOperations requires schema 1.37 or later"));
            }
        }
        *operations = policy;
        Ok(self)
    }

    fn with_scope(
        client: kube::Client,
        driver_name: DriverName,
        scope: PublicationScope,
        resource_pool: impl ResourcePool + 'static,
    ) -> Self {
        let (sender, publish_requests) = mpsc::channel(1);
        Self {
            client,
            driver_name,
            scope,
            resource_pool: Arc::new(resource_pool),
            poll_interval: DEFAULT_POLL_INTERVAL,
            retry_base_delay: DEFAULT_RETRY_BASE_DELAY,
            retry_max_delay: DEFAULT_RETRY_MAX_DELAY,
            publish_trigger: ResourceSlicePublishTrigger(sender),
            publish_requests,
            dropped_fields: default(),
        }
    }

    /// Returns a handle to the background reconciler started by [`Self::spawn`].
    #[must_use]
    pub fn publish_trigger(&self) -> ResourceSlicePublishTrigger {
        self.publish_trigger.clone()
    }

    /// Overrides the poll interval after success or invalid inventory.
    #[must_use]
    pub fn with_poll_interval(mut self, poll_interval: Duration) -> Self {
        self.poll_interval = poll_interval.max(Duration::from_millis(1));
        self
    }

    /// Configures the bounded exponential delay after retryable failures.
    #[must_use]
    pub fn with_retry_backoff(mut self, base_delay: Duration, max_delay: Duration) -> Self {
        self.retry_base_delay = base_delay.max(Duration::from_millis(1));
        self.retry_max_delay = max_delay.max(self.retry_base_delay);
        self
    }

    /// Reconciles the complete snapshot once.
    ///
    /// A pool with no devices or counters keeps one empty slice. Omitting the
    /// pool from [`ResourcePool::snapshot`] removes all of its slices.
    /// A failed pool retains its remaining slices while other pools reconcile.
    /// Attribute and capacity keys must omit this driver's own domain. An
    /// explicit prefix rejects the pool before any of its slices are written.
    pub async fn publish_once(&self) -> kube::Result<()> {
        self.reconcile().await.map_err(|failure| failure.first)
    }

    async fn reconcile(&self) -> Result<(), PublicationFailure> {
        let mut pass = Reconciliation::default();
        let result = self.reconcile_slices(&mut pass).await;
        tracing::debug!(
            driver = self.driver_name.as_str(),
            node = self.scope.node_name(),
            writer = self.scope.writer(),
            created = pass.created,
            updated = pass.updated,
            deleted = pass.deleted,
            failures = result.as_ref().err().map_or(0, |failure| failure.count),
            unchanged =
                result.is_ok() && pass.created == 0 && pass.updated == 0 && pass.deleted == 0,
            "ResourceSlice publication"
        );
        result
    }

    async fn reconcile_slices(&self, pass: &mut Reconciliation) -> Result<(), PublicationFailure> {
        let template = self.scope.template(&self.client).await?;
        let resource_slices = self.client.resource_slices();
        let lp = self.scope.list_params(&self.driver_name);
        let listed = resource_slices.list(&lp).await?;
        let mut existing = BTreeMap::new();
        for slice in listed.items {
            let Some(name) = slice.metadata().name.clone() else {
                continue;
            };
            // A proxy can ignore field selectors. Foreign objects can block
            // publication but must never enter the set eligible for cleanup.
            let same_driver = slice.spec.driver == self.driver_name.as_str();
            if same_driver && self.scope.owns(&slice) {
                existing.insert(name, slice);
            } else if matches!(self.scope, PublicationScope::Cluster { .. }) {
                pass.conflicting_names.insert(name);
                if same_driver {
                    pass.foreign_pools.insert(slice.spec.pool.name);
                }
            }
        }

        let mut failure = None;
        let snapshot = self.resource_pool.snapshot().await;
        self.dropped_fields
            .lock()
            .retain(|pool, _| snapshot.contains_key(pool));
        for (pool_name, inventory) in snapshot {
            if let Err(error) = self
                .reconcile_pool(
                    &resource_slices,
                    &template,
                    &mut existing,
                    &pool_name,
                    inventory,
                    pass,
                )
                .await
            {
                tracing::warn!(%pool_name, %error, "failed to reconcile DRA pool");
                pass.failed_pools.insert(pool_name);
                PublicationFailure::record(&mut failure, error);
            }
        }

        // Only clean up pools whose desired slices were all published.
        for (name, slice) in existing {
            if pass.failed_pools.contains(slice.spec.pool.name.as_str())
                || pass.conflicting_names.contains(&name)
            {
                continue;
            }
            match delete_stale_slice(&resource_slices, &name, slice).await {
                Ok(()) => pass.deleted += 1,
                Err(kube::Error::Api(status)) if status.code == 404 => {}
                Err(error) => {
                    tracing::warn!(slice = name, %error, "failed to delete stale ResourceSlice");
                    PublicationFailure::record(&mut failure, error);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    fn validate_device_keys(&self, pool_name: &PoolName, device: &PoolDevice) -> kube::Result<()> {
        let attributes = device.attributes.keys().map(|key| ("attribute", key));
        let capacities = device.capacity.keys().map(|key| ("capacity", key));
        for (kind, key) in attributes.chain(capacities) {
            if let Some((domain, name)) = key.split_once('/')
                && domain == self.driver_name.as_str()
            {
                return Err(invalid_pool_error(
                    pool_name,
                    &format!(
                        "device {} has {kind} key {key:?}. \
                         Use {name:?} because the driver domain is implicit",
                        device.name
                    ),
                ));
            }
        }
        Ok(())
    }

    async fn reconcile_pool(
        &self,
        api: &api::Api<resourcev1::ResourceSlice>,
        template: &resourcev1::ResourceSlice,
        existing: &mut BTreeMap<String, resourcev1::ResourceSlice>,
        pool_name: &PoolName,
        inventory: PoolInventory,
        pass: &mut Reconciliation,
    ) -> kube::Result<()> {
        if pass.foreign_pools.contains(pool_name.as_str()) {
            return Err(invalid_pool_error(
                pool_name,
                "belongs to another publisher",
            ));
        }
        let counters = counter_sets_to_wire(inventory.shared_counters, pool_name)?;
        let wire_devices = inventory
            .devices
            .into_iter()
            .map(|entry| {
                self.validate_device_keys(pool_name, &entry.device)?;
                inventory_device_to_wire(entry, pool_name)
            })
            .collect::<kube::Result<Vec<_>>>()
            .map(canonicalize_devices)?;
        validate_counter_references(&wire_devices, &counters, pool_name)?;
        if wire_devices
            .windows(2)
            .any(|pair| pair[0].name == pair[1].name)
        {
            return Err(invalid_pool_error(
                pool_name,
                "contains duplicate device names",
            ));
        }

        let pool_existing = existing
            .iter()
            .filter(|(_, slice)| slice.spec.pool.name == pool_name.as_str())
            .collect::<Vec<_>>();
        let wire_devices =
            preserve_taint_times(wire_devices, pool_existing.iter().map(|(_, slice)| *slice));
        let chunk_size = if wire_devices
            .iter()
            .any(|device| device.taints.is_some() || device.consumes_counters.is_some())
        {
            MAX_DEVICES_PER_ADVANCED_SLICE
        } else {
            MAX_DEVICES_PER_SLICE
        };
        let mut wire_devices = wire_devices.into_iter();
        let mut chunks = Vec::new();
        while wire_devices.len() > 0 {
            chunks.push((Some(wire_devices.by_ref().take(chunk_size).collect()), None));
        }
        let mut counters = counters.into_iter();
        while counters.len() > 0 {
            chunks.push((
                None,
                Some(counters.by_ref().take(MAX_COUNTER_SETS_PER_SLICE).collect()),
            ));
        }
        if chunks.is_empty() {
            // The snapshot still declares this pool even when it has no inventory.
            chunks.push((None, None));
        }
        let slice_count = i64::try_from(chunks.len())
            .map_err(|_| invalid_pool_error(pool_name, "requires too many ResourceSlices"))?;
        let mut desired = Vec::with_capacity(chunks.len());
        let names = self
            .scope
            .slice_names(&self.driver_name, pool_name, chunks.len());
        for (name, (devices, shared_counters)) in names.zip(chunks) {
            let pool = resourcev1::ResourcePool {
                generation: 0,
                name: pool_name.to_string(),
                resource_slice_count: slice_count,
            };
            let slice = resourcev1::ResourceSlice {
                metadata: metav1::ObjectMeta {
                    name: Some(name.clone()),
                    ..template.metadata().clone()
                },
                spec: resourcev1::ResourceSliceSpec {
                    driver: self.driver_name.to_string(),
                    pool,
                    devices,
                    shared_counters,
                    ..template.spec.clone()
                },
            };
            desired.push((name, slice));
        }
        let mut has_conflict = false;
        for (name, _) in &desired {
            if pass.conflicting_names.contains(name)
                || existing
                    .get(name)
                    .is_some_and(|slice| slice.spec.pool.name != pool_name.as_str())
            {
                has_conflict = true;
                pass.conflicting_names.insert(name.clone());
            }
        }
        if has_conflict {
            return Err(invalid_pool_error(
                pool_name,
                "slice name is owned by another pool",
            ));
        }

        let generation = pool_generation(&pool_existing, pool_name, &desired)?;
        // A later slice may have lost fields. Check it before writing the first.
        self.check_previous_write(api, pool_name, &desired, existing, generation)
            .await?;
        for (name, mut desired) in desired {
            desired.spec.pool.generation = generation;
            let replace = if let Some(current) = existing.remove(&name) {
                // Keeping the generation means every normalized spec already matches.
                if current.spec.pool.generation == generation
                    && current.owner_references() == desired.owner_references()
                {
                    continue;
                }
                self.scope
                    .prepare_replacement(&mut desired, current.metadata)?;
                true
            } else {
                false
            };
            let write = async |dry_run| {
                let params = api::PostParams {
                    dry_run,
                    ..default()
                };
                if replace {
                    api.replace(&name, &params, &desired).await
                } else {
                    api.create(&params, &desired).await
                }
            };
            if matches!(
                self.scope,
                PublicationScope::Cluster {
                    operations: NodeOperations::SkipAll,
                    ..
                }
            ) {
                let probe = write(true).await?;
                self.scope.verify_stored_owner(pool_name, &name, &probe)?;
                if let Some(dropped) =
                    DroppedFields::detect(name.clone(), desired.spec.clone(), probe)
                {
                    return Err(dropped.error(pool_name));
                }
            }
            let stored = write(false).await?;
            if replace {
                pass.updated += 1;
            } else {
                pass.created += 1;
            }
            self.scope.verify_stored_owner(pool_name, &name, &stored)?;
            if let Some(dropped) = DroppedFields::detect(name, desired.spec, stored) {
                let error = dropped.error(pool_name);
                self.dropped_fields
                    .lock()
                    .insert(pool_name.clone(), dropped);
                return Err(error);
            }
        }
        Ok(())
    }

    /// Publishes once immediately, then waits for the poll interval or a
    /// request from [`Self::publish_trigger`] after success or invalid inventory.
    /// Any retryable failure uses a bounded exponential delay.
    pub fn spawn(self) -> task::JoinHandle<()> {
        tokio::spawn(self.run(None))
    }

    /// Drives publication until cancelled. Drop this future to stop polling.
    /// Existing slices remain advertised until explicitly withdrawn.
    /// An optional, initially false readiness flag is set on first success
    /// and stays set across later errors.
    pub async fn run(mut self, mut initial_publication: Option<Arc<AtomicBool>>) {
        let mut failed_attempts = 0_u32;
        loop {
            match self.reconcile().await {
                Ok(()) => {
                    if let Some(published) = initial_publication.take() {
                        published.store(true, Ordering::Relaxed);
                    }
                }
                Err(failure) if failure.retry => {
                    failed_attempts = failed_attempts.saturating_add(1);
                    let delay =
                        retry_delay(self.retry_base_delay, self.retry_max_delay, failed_attempts);
                    tracing::warn!(first_error = %failure.first, ?delay, "retrying ResourceSlice reconciliation");
                    tokio::time::sleep(delay).await;
                    // The scheduled retry covers any pending request.
                    let _ = self.publish_requests.try_recv();
                    continue;
                }
                Err(failure) => {
                    tracing::warn!(err = %failure.first, "invalid ResourceSlices, waiting for inventory change or poll");
                }
            }
            failed_attempts = 0;
            tokio::select! {
                _ = self.publish_requests.recv() => {}
                () = tokio::time::sleep(self.poll_interval) => {}
            }
        }
    }
}

async fn delete_stale_slice(
    api: &api::Api<resourcev1::ResourceSlice>,
    name: &str,
    mut slice: resourcev1::ResourceSlice,
) -> kube::Result<()> {
    let metadata = std::mem::take(slice.metadata_mut());
    let pool_name = &slice.spec.pool.name;
    let uid = metadata
        .uid
        .filter(|uid| !uid.is_empty())
        .ok_or_else(|| invalid_pool_error(pool_name, "stale slice is missing a UID"))?;
    let resource_version = metadata
        .resource_version
        .filter(|version| !version.is_empty())
        .ok_or_else(|| invalid_pool_error(pool_name, "stale slice is missing a resourceVersion"))?;
    let params = api::DeleteParams::default().preconditions(api::Preconditions {
        uid: Some(uid),
        resource_version: Some(resource_version),
    });
    api.delete(name, &params).await?;
    Ok(())
}

fn invalid_pool_error(pool_name: &str, reason: &str) -> kube::Error {
    invalid_publication(&format!("ResourcePool {pool_name} {reason}"))
}

fn invalid_publication(message: &str) -> kube::Error {
    kube::Error::Api(
        kube::core::Status::failure(message, "Invalid")
            .with_code(422)
            .boxed(),
    )
}

fn canonicalize_slice_spec(
    mut spec: resourcev1::ResourceSliceSpec,
) -> resourcev1::ResourceSliceSpec {
    spec.devices = spec
        .devices
        .filter(|values| !values.is_empty())
        .map(canonicalize_devices);
    spec.shared_counters = spec.shared_counters.filter(|values| !values.is_empty());
    k8s_openapi::k8s_if_ge_1_37! {
        spec.skip_node_operations = spec
            .skip_node_operations
            .filter(|values| !values.is_empty());
    }
    for device in spec.devices.iter_mut().flatten() {
        for capacity in device
            .capacity
            .iter_mut()
            .flat_map(|values| values.values_mut())
        {
            canonicalize_quantity(&mut capacity.value);
            if let Some(policy) = &mut capacity.request_policy {
                policy.valid_values = policy
                    .valid_values
                    .take()
                    .filter(|values| !values.is_empty());
            }
        }
        for consumption in device.consumes_counters.iter_mut().flatten() {
            consumption
                .counters
                .values_mut()
                .for_each(|counter| canonicalize_quantity(&mut counter.value));
        }
    }
    if let Some(counters) = &mut spec.shared_counters {
        counters.sort_by(|left, right| left.name.cmp(&right.name));
        counters
            .iter_mut()
            .flat_map(|set| set.counters.values_mut())
            .for_each(|counter| canonicalize_quantity(&mut counter.value));
    }
    spec
}

fn pool_generation(
    existing: &[(&String, &resourcev1::ResourceSlice)],
    pool_name: &str,
    desired: &[(String, resourcev1::ResourceSlice)],
) -> kube::Result<i64> {
    let expected = desired
        .iter()
        .map(|(name, slice)| (name, &slice.spec))
        .collect::<BTreeMap<_, _>>();
    let generation = existing
        .iter()
        .map(|(_, slice)| slice.spec.pool.generation)
        .max()
        .unwrap_or(0);
    // Older slices can remain after a failed delete. Only the highest
    // generation can satisfy the desired inventory on the next attempt.
    let mut latest = existing
        .iter()
        .filter(|(_, slice)| slice.spec.pool.generation == generation);
    let unchanged = !expected.is_empty()
        && latest.clone().count() == expected.len()
        && latest.all(|(name, slice)| {
            expected.get(*name).is_some_and(|&desired| {
                let mut current = slice.spec.clone();
                current.pool.generation = desired.pool.generation;
                current == *desired
                    || canonicalize_slice_spec(current) == canonicalize_slice_spec(desired.clone())
            })
        });
    if unchanged {
        return Ok(generation);
    }

    generation
        .checked_add(1)
        .ok_or_else(|| invalid_pool_error(pool_name, "generation cannot be incremented"))
}

fn retry_delay(base: Duration, max: Duration, failed_attempts: u32) -> Duration {
    let shift = failed_attempts.saturating_sub(1).min(31);
    let multiplier = 1_u32.checked_shl(shift).unwrap_or(u32::MAX);
    base.saturating_mul(multiplier).min(max)
}

fn canonicalize_quantity(value: &mut apiresource::Quantity) {
    if let Ok(quantity) = k8s_quantity::Quantity::try_from(&*value) {
        value.0 = quantity.canonical_decimal();
    }
}

#[cfg(test)]
mod tests;
