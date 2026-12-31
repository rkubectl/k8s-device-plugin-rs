//! Driver-owned `ResourceClaim.status.devices` publication.

use std::collections::btree_map;

use k8s_openapi::Resource as _;
use k8s_openapi::apimachinery::pkg::runtime;

use k8s_device_plugin_dra_core::DeviceNameError;
use k8s_device_plugin_dra_core::PoolNameError;

use super::*;

const FIELD_MANAGER: &str = "k8s-device-plugin-rs";
const MAX_PATCH_ATTEMPTS: usize = 3;
const MAX_DATA_BYTES: usize = 10 * 1024;
const MAX_CONDITIONS: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClaimDeviceStatusKey {
    pub pool_name: PoolName,
    pub device_name: DeviceName,
    pub share_id: Option<String>,
}

impl ClaimDeviceStatusKey {
    fn matches(&self, status: &resourcev1::AllocatedDeviceStatus) -> bool {
        self.pool_name.as_str() == status.pool
            && self.device_name.as_str() == status.device
            && self.share_id == status.share_id
    }
}

impl fmt::Display for ClaimDeviceStatusKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}/{}/{}",
            self.pool_name,
            self.device_name,
            self.share_id.as_deref().unwrap_or("-")
        )
    }
}

/// Driver-specific status for one device allocated to a claim.
///
/// The driver name is intentionally not caller-controlled: a
/// [`ClaimDeviceStatusPublisher`] adds its own driver name before sending the
/// status update. `data` is an owned JSON value; it is serialized at publish
/// time into Kubernetes' raw `data` field and therefore must not exceed 10 KiB.
#[derive(Clone, Debug, PartialEq)]
pub struct ClaimDeviceStatus {
    pub pool_name: PoolName,
    pub device_name: DeviceName,
    pub share_id: Option<String>,
    pub conditions: Option<Vec<metav1::Condition>>,
    pub data: Option<json::Value>,
    pub network_data: Option<resourcev1::NetworkDeviceData>,
}

impl ClaimDeviceStatus {
    #[must_use]
    pub fn new(pool_name: PoolName, device_name: DeviceName) -> Self {
        Self {
            pool_name,
            device_name,
            share_id: None,
            conditions: None,
            data: None,
            network_data: None,
        }
    }

    fn key(&self) -> ClaimDeviceStatusKey {
        ClaimDeviceStatusKey {
            pool_name: self.pool_name.clone(),
            device_name: self.device_name.clone(),
            share_id: self.share_id.clone(),
        }
    }

    fn into_kubernetes(
        self,
        driver_name: &str,
    ) -> Result<(ClaimDeviceStatusKey, resourcev1::AllocatedDeviceStatus), ClaimDeviceStatusError>
    {
        let key = self.key();
        if self
            .conditions
            .as_ref()
            .is_some_and(|conditions| conditions.len() > MAX_CONDITIONS)
        {
            return Err(ClaimDeviceStatusError::TooManyConditions(key));
        }

        let data = if let Some(data) = self.data {
            let bytes = json::to_vec(&data)
                .map_err(ClaimDeviceStatusError::SerializeData)?
                .len();
            if bytes > MAX_DATA_BYTES {
                return Err(ClaimDeviceStatusError::DataTooLarge { device: key, bytes });
            }
            Some(runtime::RawExtension(data))
        } else {
            None
        };

        let status = resourcev1::AllocatedDeviceStatus {
            conditions: self.conditions,
            data,
            device: self.device_name.into_string(),
            driver: driver_name.to_string(),
            network_data: self.network_data,
            pool: self.pool_name.into_string(),
            share_id: self.share_id,
        };
        Ok((key, status))
    }
}

/// Whether publishing changed the `ResourceClaim`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimDeviceStatusPublishOutcome {
    Updated,
    Unchanged,
}

/// A safe failure while validating or publishing a device-status report.
#[derive(Debug, thiserror::Error)]
pub enum ClaimDeviceStatusError {
    #[error("invalid allocated pool name: {0}")]
    InvalidPool(#[source] PoolNameError),
    #[error("invalid allocated device name: {0}")]
    InvalidDevice(#[source] DeviceNameError),
    #[error("ResourceClaim {namespace}/{name} has no resourceVersion for a conditional update")]
    MissingResourceVersion { namespace: String, name: String },
    #[error(
        "ResourceClaim {namespace}/{name} uid mismatch: expected {expected_uid}, found {found_uid}"
    )]
    ClaimIdentityMismatch {
        namespace: String,
        name: String,
        expected_uid: String,
        found_uid: String,
    },
    #[error("device status {0} was reported more than once")]
    DuplicateDeviceStatus(ClaimDeviceStatusKey),
    #[error("device status {0} has more than eight conditions")]
    TooManyConditions(ClaimDeviceStatusKey),
    #[error(
        "device status {device} has {bytes} bytes of raw data; Kubernetes permits at most {MAX_DATA_BYTES}"
    )]
    DataTooLarge {
        device: ClaimDeviceStatusKey,
        bytes: usize,
    },
    #[error("failed to serialize device status data: {0}")]
    SerializeData(json::Error),
    #[error("ResourceClaim {namespace}/{name} has no allocation for driver {driver_name}")]
    DriverNotAllocated {
        namespace: String,
        name: String,
        driver_name: DriverName,
    },
    #[error(
        "device status {device} is not allocated to driver {driver_name} in ResourceClaim {namespace}/{name}"
    )]
    DeviceNotAllocated {
        namespace: String,
        name: String,
        driver_name: DriverName,
        device: Box<ClaimDeviceStatusKey>,
    },
    #[error("Kubernetes API error while publishing ResourceClaim device status: {0}")]
    Kubernetes(#[source] kube::Error),
}

/// Failure to edit individual conditions on an allocated device.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClaimDeviceConditionError {
    #[error("claim revision changed since endpoint observation")]
    RevisionChanged,
    #[error("condition type {0:?} occurs more than once in the edit or stored conditions")]
    DuplicateType(String),
    #[error(transparent)]
    Status(#[from] ClaimDeviceStatusError),
}

fn check_condition_types<'a>(
    types: impl IntoIterator<Item = &'a str>,
) -> Result<(), ClaimDeviceConditionError> {
    let mut seen = BTreeSet::new();
    for name in types {
        if !seen.insert(name) {
            return Err(ClaimDeviceConditionError::DuplicateType(name.into()));
        }
    }
    Ok(())
}

/// Publishes the local driver's status for devices already allocated to a
/// `ResourceClaim`.
///
/// This type is independent of inventory publication and resource-health
/// streaming. A backend may keep it in its preparation path or in a separate
/// monitor and call [`Self::publish`] whenever its durable device information
/// changes. Publication is an upsert: entries omitted from one call are left
/// untouched. The publisher verifies the claim UID and every allocation key
/// before merging a status update. A resource-version precondition prevents
/// concurrent updates from being lost, including other drivers' entries.
/// Conflicts are reread and revalidated, with at most three patch attempts.
/// Use [`Self::remove`] to explicitly withdraw this driver's entries, including
/// after their allocation has been cleared.
///
/// # Kubernetes permissions
///
/// A node-local publisher needs all three rules in the `resource.k8s.io` API
/// group. Reads and conflict rereads use the claim resource, not its status
/// subresource:
///
/// ```yaml
/// rules:
///   - apiGroups: ["resource.k8s.io"]
///     resources: ["resourceclaims"]
///     verbs: ["get"]
///   - apiGroups: ["resource.k8s.io"]
///     resources: ["resourceclaims/status"]
///     verbs: ["patch"]
///   - apiGroups: ["resource.k8s.io"]
///     resources: ["resourceclaims/driver"]
///     verbs: ["associated-node:patch"]
///     resourceNames: ["your.driver.example.com"]
/// ```
///
/// Replace `your.driver.example.com` with the publisher's driver name and bind
/// the role to the driver's service account. The associated-node check needs
/// a node-local, pod-bound service-account token so Kubernetes can identify
/// its node and constrain claim updates accordingly. The broader
/// `arbitrary-node:patch` permission is not needed for a node-local driver.
/// Authorization failures are returned without retrying; correct the role or
/// token before trying again. These permissions apply to publication and
/// explicit removal alike.
#[derive(Clone)]
pub struct ClaimDeviceStatusPublisher {
    client: kube::Client,
    driver_name: DriverName,
    field_manager: String,
}

impl fmt::Debug for ClaimDeviceStatusPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaimDeviceStatusPublisher")
            .field("driver_name", &self.driver_name)
            .field("field_manager", &self.field_manager)
            .finish_non_exhaustive()
    }
}

impl ClaimDeviceStatusPublisher {
    /// Creates a status publisher scoped to a validated DRA driver.
    pub fn new(client: kube::Client, driver_name: DriverName) -> Self {
        Self {
            client,
            driver_name,
            field_manager: FIELD_MANAGER.to_string(),
        }
    }

    /// Changes the field manager recorded for status updates.
    ///
    /// This is attribution, not server-side apply ownership: publication uses
    /// a conditional merge patch and preserves entries omitted from the call.
    #[must_use]
    pub fn with_field_manager(mut self, field_manager: impl Into<String>) -> Self {
        self.field_manager = field_manager.into();
        self
    }

    /// Validates and applies the supplied status entries for `claim`.
    ///
    /// `Ok(Unchanged)` means that every supplied entry already exactly matches
    /// the API object, avoiding an unnecessary API write. API authorization
    /// failures are returned as [`ClaimDeviceStatusError::Kubernetes`] and are
    /// intentionally not retried: the caller must correct its RBAC or token.
    /// Each supplied entry is a complete replacement: `None` clears its
    /// conditions, data or network data. Use [`Self::publish_fields`] to retain
    /// unspecified fields, or [`Self::remove`] to withdraw the entire entry.
    pub async fn publish(
        &self,
        claim: &ClaimRef,
        statuses: impl IntoIterator<Item = ClaimDeviceStatus>,
    ) -> Result<ClaimDeviceStatusPublishOutcome, ClaimDeviceStatusError> {
        self.publish_inner(claim, statuses, false).await
    }

    /// Updates only fields explicitly supplied as `Some` in each status.
    ///
    /// Omitted conditions/data/network data retain their current values. Use
    /// this when a pre-binding controller owns conditions and a node preparer
    /// owns data. An explicit empty condition list clears the conditions.
    /// This method cannot clear data or network data independently; use
    /// [`Self::publish`] with a complete entry and `None` for those fields.
    /// JSON null is not a separate field-deletion operation.
    /// Updates retain the same UID, allocation and resourceVersion checks as
    /// [`Self::publish`], including remerging current fields after a conflict.
    pub async fn publish_fields(
        &self,
        claim: &ClaimRef,
        statuses: impl IntoIterator<Item = ClaimDeviceStatus>,
    ) -> Result<ClaimDeviceStatusPublishOutcome, ClaimDeviceStatusError> {
        self.publish_inner(claim, statuses, true).await
    }

    /// Updates conditions by type on one currently allocated device.
    ///
    /// Each upsert replaces the entire condition of that type in place. New
    /// types are appended in input order. Removing a missing type is harmless.
    /// Other conditions, data and network data survive every conflict retry.
    /// Coordinate writers so that each type has a single owner.
    ///
    /// # Errors
    /// Rejects duplicate types in the stored list or across both input lists,
    /// and more than eight conditions after merging. The same claim UID,
    /// allocation and conditional patch checks as [`Self::publish`] apply,
    /// including when removing conditions. Empty input skips the API call.
    pub async fn publish_conditions(
        &self,
        claim: &ClaimRef,
        key: &ClaimDeviceStatusKey,
        upsert: &[metav1::Condition],
        remove: &[&str],
    ) -> Result<ClaimDeviceStatusPublishOutcome, ClaimDeviceConditionError> {
        self.edit_conditions(claim, key, upsert, remove, None).await
    }

    /// Edit conditions only on the exact claim revision used to compute a plan.
    /// Reobserve the whole plan on conflict. Like [`Self::publish_conditions`],
    /// an empty edit is a no-op.
    ///
    /// # Errors
    /// Returns [`ClaimDeviceConditionError::RevisionChanged`] if any read,
    /// including a conflict retry, no longer matches. Other errors are as for
    /// [`Self::publish_conditions`].
    pub async fn publish_conditions_at_version(
        &self,
        claim: &ClaimRef,
        version: &str,
        key: &ClaimDeviceStatusKey,
        upsert: &[metav1::Condition],
        remove: &[&str],
    ) -> Result<ClaimDeviceStatusPublishOutcome, ClaimDeviceConditionError> {
        self.edit_conditions(claim, key, upsert, remove, Some(version))
            .await
    }

    async fn edit_conditions(
        &self,
        claim: &ClaimRef,
        key: &ClaimDeviceStatusKey,
        upsert: &[metav1::Condition],
        remove: &[&str],
        version: Option<&str>,
    ) -> Result<ClaimDeviceStatusPublishOutcome, ClaimDeviceConditionError> {
        if upsert.is_empty() && remove.is_empty() {
            return Ok(ClaimDeviceStatusPublishOutcome::Unchanged);
        }
        if upsert.len() > MAX_CONDITIONS {
            return Err(ClaimDeviceStatusError::TooManyConditions(key.clone()).into());
        }
        check_condition_types(
            upsert
                .iter()
                .map(|c| c.type_.as_str())
                .chain(remove.iter().copied()),
        )?;
        self.update_claim(claim, |resource_claim| {
            if let Some(expected) = version
                && (expected.is_empty()
                    || resource_claim.metadata().resource_version.as_deref() != Some(expected))
            {
                return Err(ClaimDeviceConditionError::RevisionChanged);
            }
            self.validate_allocations(claim, resource_claim, [key])?;
            let devices = resource_claim.device_statuses().unwrap_or_default();
            let mut targets = devices.iter().enumerate().filter(|(_, status)| {
                status.driver == self.driver_name.as_str() && key.matches(status)
            });
            let target = targets.next();
            if targets.next().is_some() {
                return Err(ClaimDeviceStatusError::DuplicateDeviceStatus(key.clone()).into());
            }
            let current = target
                .and_then(|(_, status)| status.conditions.as_deref())
                .unwrap_or_default();
            check_condition_types(current.iter().map(|c| c.type_.as_str()))?;
            let mut merged = current.to_vec();
            merged.retain(|c| !remove.contains(&c.type_.as_str()));
            for condition in upsert {
                if let Some(old) = merged.iter_mut().find(|c| c.type_ == condition.type_) {
                    old.clone_from(condition);
                } else {
                    merged.push(condition.clone());
                }
            }
            if merged.len() > MAX_CONDITIONS {
                return Err(ClaimDeviceStatusError::TooManyConditions(key.clone()).into());
            }
            if merged == current {
                return Ok(None);
            }
            let mut updated = devices.to_vec();
            if let Some((index, _)) = target {
                updated[index].conditions = Some(merged);
            } else {
                updated.push(resourcev1::AllocatedDeviceStatus {
                    driver: self.driver_name.to_string(),
                    pool: key.pool_name.to_string(),
                    device: key.device_name.to_string(),
                    share_id: key.share_id.clone(),
                    conditions: Some(merged),
                    ..default()
                });
            }
            Ok(Some(updated))
        })
        .await
    }

    /// Removes this driver's entries for the exact pool/device/share keys.
    ///
    /// Other drivers and unnamed entries are preserved. Duplicate and absent
    /// keys are harmless; empty input makes no API request. Removal checks the
    /// claim UID even when keys are absent, but does not require a current
    /// allocation, so a backend can withdraw stale status after deallocation.
    /// Like publication, removal uses resourceVersion preconditions and at
    /// most three patch attempts, rereading after each conflict. Authorization
    /// failures are returned without retrying.
    pub async fn remove(
        &self,
        claim: &ClaimRef,
        keys: impl IntoIterator<Item = ClaimDeviceStatusKey>,
    ) -> Result<ClaimDeviceStatusPublishOutcome, ClaimDeviceStatusError> {
        let keys = keys.into_iter().collect::<BTreeSet<_>>();
        if keys.is_empty() {
            return Ok(ClaimDeviceStatusPublishOutcome::Unchanged);
        }
        self.update_claim(claim, |resource_claim| {
            let mut devices = resource_claim
                .device_statuses()
                .unwrap_or_default()
                .to_vec();
            let previous_len = devices.len();
            devices.retain(|status| {
                status.driver != self.driver_name.as_str()
                    || !keys.iter().any(|key| key.matches(status))
            });
            Ok((devices.len() != previous_len).then_some(devices))
        })
        .await
    }

    async fn publish_inner(
        &self,
        claim: &ClaimRef,
        statuses: impl IntoIterator<Item = ClaimDeviceStatus>,
        preserve_unspecified_fields: bool,
    ) -> Result<ClaimDeviceStatusPublishOutcome, ClaimDeviceStatusError> {
        let mut desired = self.desired_statuses(statuses)?;
        if preserve_unspecified_fields {
            desired.retain(|_, status| {
                status.conditions.is_some()
                    || status.data.is_some()
                    || status.network_data.is_some()
            });
        }
        if desired.is_empty() {
            return Ok(ClaimDeviceStatusPublishOutcome::Unchanged);
        }

        self.update_claim(claim, |resource_claim| {
            self.validate_allocations(claim, resource_claim, desired.keys())?;
            let desired = if preserve_unspecified_fields {
                std::borrow::Cow::Owned(self.merge_existing_fields(resource_claim, &desired))
            } else {
                std::borrow::Cow::Borrowed(&desired)
            };
            if self.statuses_are_current(resource_claim, &desired) {
                return Ok(None);
            }

            let mut devices = resource_claim
                .device_statuses()
                .unwrap_or_default()
                .to_vec();
            for desired_status in desired.values() {
                if let Some(current) = devices.iter_mut().find(|current| {
                    current.driver == desired_status.driver
                        && current.pool == desired_status.pool
                        && current.device == desired_status.device
                        && current.share_id == desired_status.share_id
                }) {
                    current.clone_from(desired_status);
                } else {
                    devices.push(desired_status.clone());
                }
            }
            Ok(Some(devices))
        })
        .await
    }

    async fn update_claim<E: From<ClaimDeviceStatusError>>(
        &self,
        claim: &ClaimRef,
        update: impl Fn(
            &resourcev1::ResourceClaim,
        ) -> Result<Option<Vec<resourcev1::AllocatedDeviceStatus>>, E>,
    ) -> Result<ClaimDeviceStatusPublishOutcome, E> {
        let api = self.client.resource_claims(claim);
        let mut attempt = 0;
        loop {
            attempt += 1;
            let resource_claim = api
                .get(&claim.name)
                .await
                .map_err(ClaimDeviceStatusError::Kubernetes)?;
            let metadata = resource_claim.metadata();
            let found_uid = metadata.uid.as_deref().unwrap_or_default();
            if found_uid != claim.uid {
                return Err(ClaimDeviceStatusError::ClaimIdentityMismatch {
                    namespace: claim.namespace.clone(),
                    name: claim.name.clone(),
                    expected_uid: claim.uid.clone(),
                    found_uid: found_uid.to_string(),
                }
                .into());
            }
            let Some(devices) = update(&resource_claim)? else {
                return Ok(ClaimDeviceStatusPublishOutcome::Unchanged);
            };
            let resource_version = metadata
                .resource_version
                .as_deref()
                .filter(|version| !version.is_empty())
                .ok_or_else(|| ClaimDeviceStatusError::MissingResourceVersion {
                    namespace: claim.namespace.clone(),
                    name: claim.name.clone(),
                })?;

            // SSA omits previously owned entries when given only a partial upsert.
            // Use an optimistic-concurrency merge patch instead; the version check
            // protects the complete devices array from concurrent writers.
            // https://kubernetes.io/docs/reference/using-api/api-concepts/#updates-to-existing-resources
            // The v1.36 ResourceClaim serializer always emits spec.
            let patch = json::json!({
                "apiVersion": resourcev1::ResourceClaim::API_VERSION,
                "kind": resourcev1::ResourceClaim::KIND,
                "metadata": {
                    "name": claim.name,
                    "uid": claim.uid,
                    "resourceVersion": resource_version,
                },
                "status": {
                    "devices": devices,
                },
            });
            let patch_params = api::PatchParams::apply(&self.field_manager);
            match api
                .patch_status(&claim.name, &patch_params, &api::Patch::Merge(&patch))
                .await
            {
                Ok(_) => return Ok(ClaimDeviceStatusPublishOutcome::Updated),
                Err(kube::Error::Api(error))
                    if error.code == 409 && attempt < MAX_PATCH_ATTEMPTS => {}
                Err(error) => return Err(ClaimDeviceStatusError::Kubernetes(error).into()),
            }
        }
    }

    fn merge_existing_fields(
        &self,
        resource_claim: &resourcev1::ResourceClaim,
        desired: &BTreeMap<ClaimDeviceStatusKey, resourcev1::AllocatedDeviceStatus>,
    ) -> BTreeMap<ClaimDeviceStatusKey, resourcev1::AllocatedDeviceStatus> {
        let mut merged = desired.clone();
        for status in resource_claim.device_statuses().unwrap_or_default() {
            if status.driver != self.driver_name.as_str() {
                continue;
            }
            let Ok(pool_name) = status.pool.parse() else {
                continue;
            };
            let Ok(device_name) = status.device.parse() else {
                continue;
            };
            let key = ClaimDeviceStatusKey {
                pool_name,
                device_name,
                share_id: status.share_id.clone(),
            };
            if let Some(update) = merged.get_mut(&key) {
                if update.conditions.is_none() {
                    update.conditions.clone_from(&status.conditions);
                }
                if update.data.is_none() {
                    update.data.clone_from(&status.data);
                }
                if update.network_data.is_none() {
                    update.network_data.clone_from(&status.network_data);
                }
            }
        }
        merged
    }

    fn desired_statuses(
        &self,
        statuses: impl IntoIterator<Item = ClaimDeviceStatus>,
    ) -> Result<
        BTreeMap<ClaimDeviceStatusKey, resourcev1::AllocatedDeviceStatus>,
        ClaimDeviceStatusError,
    > {
        let mut desired = BTreeMap::new();
        for status in statuses {
            let (key, status) = status.into_kubernetes(&self.driver_name)?;
            match desired.entry(key) {
                btree_map::Entry::Vacant(entry) => {
                    entry.insert(status);
                }
                btree_map::Entry::Occupied(entry) => {
                    let (key, _) = entry.remove_entry();
                    return Err(ClaimDeviceStatusError::DuplicateDeviceStatus(key));
                }
            }
        }
        Ok(desired)
    }

    fn validate_allocations<'a>(
        &self,
        claim_ref: &ClaimRef,
        resource_claim: &resourcev1::ResourceClaim,
        desired: impl IntoIterator<Item = &'a ClaimDeviceStatusKey>,
    ) -> Result<(), ClaimDeviceStatusError> {
        let allocated = resource_claim
            .allocation_results()
            .unwrap_or_default()
            .iter()
            .filter(|device| device.driver == self.driver_name.as_str())
            .map(|device| {
                Ok(ClaimDeviceStatusKey {
                    pool_name: device
                        .pool
                        .parse()
                        .map_err(ClaimDeviceStatusError::InvalidPool)?,
                    device_name: device
                        .device
                        .parse()
                        .map_err(ClaimDeviceStatusError::InvalidDevice)?,
                    share_id: device.share_id.clone(),
                })
            })
            .collect::<Result<BTreeSet<_>, ClaimDeviceStatusError>>()?;

        if allocated.is_empty() {
            return Err(ClaimDeviceStatusError::DriverNotAllocated {
                namespace: claim_ref.namespace.clone(),
                name: claim_ref.name.clone(),
                driver_name: self.driver_name.clone(),
            });
        }

        for key in desired {
            if !allocated.contains(key) {
                return Err(ClaimDeviceStatusError::DeviceNotAllocated {
                    namespace: claim_ref.namespace.clone(),
                    name: claim_ref.name.clone(),
                    driver_name: self.driver_name.clone(),
                    device: Box::new(key.clone()),
                });
            }
        }
        Ok(())
    }

    fn statuses_are_current(
        &self,
        resource_claim: &resourcev1::ResourceClaim,
        desired: &BTreeMap<ClaimDeviceStatusKey, resourcev1::AllocatedDeviceStatus>,
    ) -> bool {
        let current = resource_claim
            .device_statuses()
            .unwrap_or_default()
            .iter()
            .filter(|status| status.driver == self.driver_name.as_str())
            .filter_map(|status| {
                Some((
                    ClaimDeviceStatusKey {
                        pool_name: status.pool.parse().ok()?,
                        device_name: status.device.parse().ok()?,
                        share_id: status.share_id.clone(),
                    },
                    status,
                ))
            })
            .collect::<BTreeMap<_, _>>();

        desired.iter().all(|(key, desired_status)| {
            current.get(key).is_some_and(|current_status| {
                current_status.driver == desired_status.driver
                    && current_status.pool == desired_status.pool
                    && current_status.device == desired_status.device
                    && current_status.share_id == desired_status.share_id
                    && current_status.data == desired_status.data
                    && current_status.network_data == desired_status.network_data
                    && current_status.conditions.as_deref().unwrap_or_default()
                        == desired_status.conditions.as_deref().unwrap_or_default()
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;
    use kube::client;

    use k8s_device_plugin_test::kube_mock::allocated_claim_status;
    use k8s_device_plugin_test::kube_mock::mock_kube_client;
    use k8s_device_plugin_test::kube_mock::resource_claim;

    use super::*;

    mod conditions;

    const DRIVER: &str = "dra.example.com";

    fn claim_ref() -> ClaimRef {
        ClaimRef {
            namespace: "default".to_string(),
            uid: "claim-uid".to_string(),
            name: "claim".to_string(),
        }
    }

    fn allocated_claim(status_devices: json::Value) -> json::Value {
        // The complete object is typed; these tests deliberately vary the raw
        // devices field to exercise null/default and merge-patch wire semantics.
        let mut claim = resource_claim(
            "claim",
            "default",
            "claim-uid",
            Some(allocated_claim_status(
                DRIVER,
                "widget-pool",
                "widget-0",
                "widget",
            )),
        );
        claim.metadata_mut().resource_version = Some("1".into());
        let mut claim = json::to_value(claim).unwrap();
        claim["status"]["devices"] = status_devices;
        claim
    }

    fn status() -> ClaimDeviceStatus {
        ClaimDeviceStatus {
            pool_name: "widget-pool".parse().unwrap(),
            device_name: "widget-0".parse().unwrap(),
            share_id: None,
            conditions: None,
            data: Some(json::json!({"phase": "prepared"})),
            network_data: None,
        }
    }

    fn response(status: u16, body: impl serde::Serialize) -> http::Response<client::Body> {
        http::Response::builder()
            .status(status)
            .body(client::Body::from(
                json::to_vec(&body).expect("serialize mock body"),
            ))
            .expect("build mock response")
    }

    #[tokio::test]
    async fn publish_applies_only_the_local_drivers_allocated_device_status() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let expected_claim = allocated_claim(json::Value::Null);
        let responder = tokio::spawn(async move {
            let (get, send) = handle.next_request().await.expect("claim get request");
            assert_eq!(get.method(), http::Method::GET);
            assert_eq!(
                get.uri().path(),
                "/apis/resource.k8s.io/v1/namespaces/default/resourceclaims/claim"
            );
            send.send_response(response(200, expected_claim.clone()));

            let (patch, send) = handle
                .next_request()
                .await
                .expect("claim status patch request");
            assert_eq!(patch.method(), http::Method::PATCH);
            assert_eq!(
                patch.uri().path(),
                "/apis/resource.k8s.io/v1/namespaces/default/resourceclaims/claim/status"
            );
            assert!(
                patch
                    .headers()
                    .get(http::header::CONTENT_TYPE)
                    .expect("patch content type")
                    .to_str()
                    .expect("content type text")
                    .starts_with("application/merge-patch+json")
            );
            let body = patch
                .into_body()
                .collect()
                .await
                .expect("collect patch body")
                .to_bytes();
            let patch = json::from_slice::<json::Value>(&body).expect("decode patch");
            assert_eq!(patch["apiVersion"], "resource.k8s.io/v1");
            assert_eq!(patch["kind"], "ResourceClaim");
            // A merge patch must omit unrelated fields, rather than serialize
            // a full ResourceClaim with defaults or null values.
            assert!(patch.get("spec").is_none());
            assert!(patch["status"].get("allocation").is_none());
            assert!(patch["status"].get("reservedFor").is_none());
            assert_eq!(patch["metadata"]["name"], "claim");
            assert_eq!(patch["metadata"]["uid"], "claim-uid");
            assert_eq!(patch["metadata"]["resourceVersion"], "1");
            assert_eq!(
                patch["status"]["devices"]
                    .as_array()
                    .expect("status devices")
                    .len(),
                1
            );
            assert_eq!(patch["status"]["devices"][0]["driver"], DRIVER);
            assert_eq!(patch["status"]["devices"][0]["pool"], "widget-pool");
            assert_eq!(patch["status"]["devices"][0]["device"], "widget-0");
            assert_eq!(patch["status"]["devices"][0]["data"]["phase"], "prepared");
            send.send_response(response(200, expected_claim));
        });

        assert_eq!(
            publisher
                .publish(&claim_ref(), [status()])
                .await
                .expect("publish status"),
            ClaimDeviceStatusPublishOutcome::Updated
        );
        responder.await.expect("mock responder completes");
    }

    #[tokio::test]
    async fn publish_is_idempotent_when_the_device_status_is_current() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let responder = tokio::spawn(async move {
            let (_get, send) = handle.next_request().await.expect("claim get request");
            send.send_response(response(
                200,
                allocated_claim(json::json!([{
                    "driver": DRIVER,
                    "pool": "widget-pool",
                    "device": "widget-0",
                    "data": {"phase": "prepared"}
                }])),
            ));
        });

        assert_eq!(
            publisher
                .publish(&claim_ref(), [status()])
                .await
                .expect("publish status"),
            ClaimDeviceStatusPublishOutcome::Unchanged
        );
        responder.await.expect("mock responder completes");
    }

    #[tokio::test]
    async fn publish_rejects_an_unallocated_or_foreign_device_before_patching() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let responder = tokio::spawn(async move {
            let (_get, send) = handle.next_request().await.expect("claim get request");
            send.send_response(response(200, allocated_claim(json::Value::Null)));
        });
        let foreign =
            ClaimDeviceStatus::new("widget-pool".parse().unwrap(), "widget-1".parse().unwrap());

        assert!(matches!(
            publisher.publish(&claim_ref(), [foreign]).await,
            Err(ClaimDeviceStatusError::DeviceNotAllocated { .. })
        ));
        responder.await.expect("mock responder completes");
    }

    #[tokio::test]
    async fn publish_surfaces_authorization_failures() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let expected_claim = allocated_claim(json::Value::Null);
        let responder = tokio::spawn(async move {
            let (_get, send) = handle.next_request().await.expect("claim get request");
            send.send_response(response(200, expected_claim));
            let (_patch, send) = handle
                .next_request()
                .await
                .expect("claim status patch request");
            send.send_response(response(
                403,
                kube::core::Status::failure("test failure", "Forbidden").with_code(403),
            ));
        });

        let error = publisher
            .publish(&claim_ref(), [status()])
            .await
            .expect_err("forbidden patch must fail");
        assert!(
            matches!(error, ClaimDeviceStatusError::Kubernetes(kube::Error::Api(error)) if error.code == 403)
        );
        responder.await.expect("mock responder completes");
    }

    #[tokio::test]
    async fn publish_rejects_duplicate_status_keys_without_an_api_request() {
        let (client, _handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let duplicate = publisher.desired_statuses([status(), status()]);

        assert!(matches!(
            duplicate,
            Err(ClaimDeviceStatusError::DuplicateDeviceStatus(key)) if key == status().key()
        ));
    }

    #[tokio::test]
    async fn status_validation_errors_precede_duplicate_check() {
        let (client, _handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let valid = ClaimDeviceStatus {
            share_id: Some("share-0".into()),
            ..status()
        };
        let key = valid.key();
        let mut invalid = ClaimDeviceStatus {
            conditions: Some(vec![attached_condition(); 9]),
            // The enclosing JSON quotes add two bytes.
            data: Some(json::Value::String("x".repeat(MAX_DATA_BYTES - 1))),
            ..valid.clone()
        };
        let result = publisher.desired_statuses([valid.clone(), invalid.clone()]);
        assert!(matches!(
            result,
            Err(ClaimDeviceStatusError::TooManyConditions(device)) if device == key
        ));

        invalid.conditions = None;
        let result = publisher.desired_statuses([valid, invalid]);
        assert!(matches!(
            result,
            Err(ClaimDeviceStatusError::DataTooLarge { device, bytes })
                if device == key && bytes == MAX_DATA_BYTES + 1
        ));
    }

    async fn read_patch(request: http::Request<client::Body>) -> json::Value {
        assert_eq!(request.method(), http::Method::PATCH);
        assert_eq!(
            request.headers()[http::header::CONTENT_TYPE],
            "application/merge-patch+json"
        );
        let bytes = request
            .into_body()
            .collect()
            .await
            .expect("read patch")
            .to_bytes();
        json::from_slice(&bytes).expect("decode patch")
    }

    #[tokio::test]
    async fn removal_preserves_other_drivers_and_exact_pool_device_share_keys() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap())
            .with_field_manager("status-cleanup");
        let preserved = json::json!([
            {
                "driver": "other.example.com",
                "pool": "widget-pool",
                "device": "widget-0",
                "data": {"foreign": true}
            },
            {
                "driver": DRIVER,
                "pool": "other-pool",
                "device": "widget-0"
            },
            {
                "driver": DRIVER,
                "pool": "widget-pool",
                "device": "widget-1"
            },
            {
                "driver": DRIVER,
                "pool": "widget-pool",
                "device": "widget-0",
                "shareID": "other-share"
            }
        ]);
        let responder = tokio::spawn(async move {
            let mut devices = preserved.as_array().unwrap().clone();
            devices.push(ready_device_status());
            let mut shared = ready_device_status();
            shared["shareID"] = json::json!("removed-share");
            devices.push(shared);
            let mut current = allocated_claim(json::Value::Array(devices));
            // Withdrawal must work even after the allocation is gone.
            current["status"]["allocation"] = json::Value::Null;
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(200, current.clone()));
            let (request, send) = handle.next_request().await.unwrap();
            assert_eq!(
                request.uri().path(),
                "/apis/resource.k8s.io/v1/namespaces/default/resourceclaims/claim/status"
            );
            assert_eq!(request.uri().query(), Some("&fieldManager=status-cleanup"));
            let patch = read_patch(request).await;
            assert_eq!(patch["metadata"]["uid"], "claim-uid");
            assert_eq!(patch["metadata"]["resourceVersion"], "1");
            assert_eq!(patch["status"]["devices"], preserved);
            assert!(patch.get("spec").is_none());
            assert!(patch["status"].get("allocation").is_none());
            send.send_response(response(200, current));
        });
        let key = status().key();
        let shared = ClaimDeviceStatusKey {
            share_id: Some("removed-share".into()),
            ..key.clone()
        };
        assert_eq!(
            publisher
                .remove(&claim_ref(), [key.clone(), shared, key])
                .await
                .unwrap(),
            ClaimDeviceStatusPublishOutcome::Updated
        );
        responder.await.unwrap();
    }

    #[tokio::test]
    async fn removal_clears_the_last_entry_and_then_converges() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let responder = tokio::spawn(async move {
            let current = allocated_claim(json::json!([ready_device_status()]));
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(200, current.clone()));
            let (request, send) = handle.next_request().await.unwrap();
            assert_eq!(
                read_patch(request).await["status"]["devices"],
                json::json!([])
            );
            send.send_response(response(200, current));
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(200, allocated_claim(json::Value::Null)));
        });
        assert_eq!(
            publisher
                .remove(&claim_ref(), [status().key()])
                .await
                .unwrap(),
            ClaimDeviceStatusPublishOutcome::Updated
        );
        assert_eq!(
            publisher
                .remove(&claim_ref(), [status().key()])
                .await
                .unwrap(),
            ClaimDeviceStatusPublishOutcome::Unchanged
        );
        responder.await.unwrap();
    }

    #[tokio::test]
    async fn removal_of_empty_or_absent_keys_is_unchanged() {
        let (client, _handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        assert_eq!(
            publisher.remove(&claim_ref(), []).await.unwrap(),
            ClaimDeviceStatusPublishOutcome::Unchanged
        );
        for devices in [
            json::Value::Null,
            json::json!([]),
            json::json!([{
                "driver": "other.example.com",
                "pool": "widget-pool",
                "device": "widget-0"
            }]),
        ] {
            let (client, mut handle) = mock_kube_client();
            let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
            let responder = tokio::spawn(async move {
                let mut current = allocated_claim(devices);
                current["status"]["allocation"] = json::Value::Null;
                let (_, send) = handle.next_request().await.unwrap();
                send.send_response(response(200, current));
            });
            assert_eq!(
                publisher
                    .remove(&claim_ref(), [status().key()])
                    .await
                    .unwrap(),
                ClaimDeviceStatusPublishOutcome::Unchanged
            );
            responder.await.unwrap();
        }
    }

    #[tokio::test]
    async fn removal_rereads_and_preserves_concurrent_updates_after_conflict() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let responder = tokio::spawn(async move {
            for version in ["1", "2"] {
                let foreign = json::json!({
                    "driver": "other.example.com",
                    "pool": "p",
                    "device": "d",
                    "data": {"version": version}
                });
                let mut current =
                    allocated_claim(json::json!([ready_device_status(), foreign.clone()]));
                current["metadata"]["resourceVersion"] = json::json!(version);
                if version == "2" {
                    current["status"]["allocation"] = json::Value::Null;
                }
                let (_, send) = handle.next_request().await.unwrap();
                send.send_response(response(200, current.clone()));
                let (request, send) = handle.next_request().await.unwrap();
                let patch = read_patch(request).await;
                assert_eq!(patch["metadata"]["resourceVersion"], version);
                assert_eq!(patch["status"]["devices"], json::json!([foreign]));
                send.send_response(if version == "1" {
                    conflict_response()
                } else {
                    response(200, current)
                });
            }
        });
        assert_eq!(
            publisher
                .remove(&claim_ref(), [status().key()])
                .await
                .unwrap(),
            ClaimDeviceStatusPublishOutcome::Updated
        );
        responder.await.unwrap();
    }

    #[tokio::test]
    async fn removal_converges_when_a_conflicting_writer_already_removed_the_entry() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let responder = tokio::spawn(async move {
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(
                200,
                allocated_claim(json::json!([ready_device_status()])),
            ));
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(conflict_response());
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(200, allocated_claim(json::json!([]))));
        });
        assert_eq!(
            publisher
                .remove(&claim_ref(), [status().key()])
                .await
                .unwrap(),
            ClaimDeviceStatusPublishOutcome::Unchanged
        );
        responder.await.unwrap();
    }

    #[tokio::test]
    async fn removal_checks_uid_and_resource_version_initially_and_after_conflicts() {
        for retry in [false, true] {
            for replaced in [false, true] {
                let (client, mut handle) = mock_kube_client();
                let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
                let responder = tokio::spawn(async move {
                    let mut current = allocated_claim(json::json!([ready_device_status()]));
                    if retry {
                        let (_, send) = handle.next_request().await.unwrap();
                        send.send_response(response(200, current.clone()));
                        let (_, send) = handle.next_request().await.unwrap();
                        send.send_response(conflict_response());
                    }
                    if replaced {
                        current["metadata"]["uid"] = json::json!("replacement");
                        // Identity is checked even when no matching entry remains.
                        current["status"]["devices"] = json::Value::Null;
                    } else {
                        current["metadata"]["resourceVersion"] = json::Value::Null;
                    }
                    let (_, send) = handle.next_request().await.unwrap();
                    send.send_response(response(200, current));
                });
                let error = publisher
                    .remove(&claim_ref(), [status().key()])
                    .await
                    .unwrap_err();
                if replaced {
                    assert!(matches!(
                        error,
                        ClaimDeviceStatusError::ClaimIdentityMismatch { .. }
                    ));
                } else {
                    assert!(matches!(
                        error,
                        ClaimDeviceStatusError::MissingResourceVersion { .. }
                    ));
                }
                responder.await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn removal_returns_authorization_errors_and_bounds_conflicts() {
        for (code, fail_read, attempts) in [(403, true, 1), (403, false, 1), (409, false, 3)] {
            let (client, mut handle) = mock_kube_client();
            let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
            let responder = tokio::spawn(async move {
                for _ in 0..attempts {
                    let (_, send) = handle.next_request().await.unwrap();
                    if !fail_read {
                        send.send_response(response(
                            200,
                            allocated_claim(json::json!([ready_device_status()])),
                        ));
                        let (_, patch_send) = handle.next_request().await.unwrap();
                        patch_send.send_response(response(
                            code,
                            kube::core::Status::failure("test failure", "Failure").with_code(code),
                        ));
                    } else {
                        send.send_response(response(
                            code,
                            kube::core::Status::failure("test failure", "Forbidden")
                                .with_code(code),
                        ));
                    }
                }
            });
            assert!(
                matches!(publisher.remove(&claim_ref(), [status().key()]).await,
                Err(ClaimDeviceStatusError::Kubernetes(kube::Error::Api(error))) if error.code == code)
            );
            responder.await.unwrap();
        }
    }

    fn conflict_response() -> http::Response<client::Body> {
        response(
            409,
            kube::core::Status::failure("test failure", "Conflict").with_code(409),
        )
    }

    #[tokio::test]
    async fn successive_upserts_preserve_omitted_foreign_and_shared_entries() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let responder = tokio::spawn(async move {
            let preserved = json::json!([
                {
                    "driver": DRIVER,
                    "pool": "widget-pool",
                    "device": "widget-1",
                    "data": {"keep": true}
                },
                {
                    "driver": "other.example.com",
                    "pool": "widget-pool",
                    "device": "widget-0",
                    "data": {"foreign": true}
                },
                {
                    "driver": DRIVER,
                    "pool": "widget-pool",
                    "device": "widget-0",
                    "shareID": "00000000-0000-0000-0000-000000000001",
                    "data": {"shared": true}
                }
            ]);
            let mut current = allocated_claim(preserved.clone());
            // Model the array-replacement semantics of JSON merge patch, not SSA.
            for version in 1..=2 {
                let (_get, send) = handle.next_request().await.expect("claim read");
                send.send_response(response(200, current.clone()));
                let (patch, send) = handle.next_request().await.expect("status patch");
                let patch = read_patch(patch).await;
                assert_eq!(patch["metadata"]["resourceVersion"], version.to_string());
                let devices = patch["status"]["devices"].as_array().expect("devices");
                assert_eq!(
                    &devices[..3],
                    preserved.as_array().expect("preserved entries")
                );
                assert_eq!(devices.len(), 4);
                assert_eq!(
                    devices[3]["data"]["phase"],
                    if version == 1 { "prepared" } else { "ready" }
                );
                current["status"]["devices"] = patch["status"]["devices"].clone();
                current["metadata"]["resourceVersion"] = json::json!((version + 1).to_string());
                send.send_response(response(200, current.clone()));
            }
        });
        publisher
            .publish(&claim_ref(), [status()])
            .await
            .expect("first upsert");
        let mut updated = status();
        updated.data = Some(json::json!({"phase": "ready"}));
        publisher
            .publish(&claim_ref(), [updated])
            .await
            .expect("second upsert");
        responder.await.expect("responder finishes");
    }

    #[tokio::test]
    async fn conflict_rereads_and_preserves_concurrent_foreign_update() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let responder = tokio::spawn(async move {
            let (_get, send) = handle.next_request().await.expect("initial read");
            send.send_response(response(200, allocated_claim(json::Value::Null)));
            let (patch, send) = handle.next_request().await.expect("initial patch");
            assert_eq!(read_patch(patch).await["metadata"]["resourceVersion"], "1");
            send.send_response(conflict_response());
            let foreign = json::json!({
                "driver": "other.example.com",
                "pool": "p",
                "device": "d",
                "data": {"new": true}
            });
            let mut current = allocated_claim(json::json!([foreign.clone()]));
            current["metadata"]["resourceVersion"] = json::json!("2");
            let (_get, send) = handle.next_request().await.expect("reread after conflict");
            send.send_response(response(200, current.clone()));
            let (patch, send) = handle.next_request().await.expect("retry patch");
            let patch = read_patch(patch).await;
            assert_eq!(patch["metadata"]["resourceVersion"], "2");
            assert_eq!(patch["status"]["devices"][0], foreign);
            assert_eq!(
                patch["status"]["devices"]
                    .as_array()
                    .expect("devices")
                    .len(),
                2
            );
            send.send_response(response(200, current));
        });
        publisher
            .publish(&claim_ref(), [status()])
            .await
            .expect("conflict retry succeeds");
        responder.await.expect("responder finishes");
    }

    #[tokio::test]
    async fn conflict_revalidates_uid_and_allocation_before_retry() {
        for replaced in [false, true] {
            let (client, mut handle) = mock_kube_client();
            let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
            let responder = tokio::spawn(async move {
                let (_get, send) = handle.next_request().await.expect("initial read");
                send.send_response(response(200, allocated_claim(json::Value::Null)));
                let (_patch, send) = handle.next_request().await.expect("initial patch");
                send.send_response(conflict_response());
                let mut current = allocated_claim(json::Value::Null);
                if replaced {
                    current["metadata"]["uid"] = json::json!("replacement-uid");
                } else {
                    current["status"]["allocation"] = json::Value::Null;
                }
                let (_get, send) = handle.next_request().await.expect("reread");
                send.send_response(response(200, current));
                handle
            });
            let error = publisher
                .publish(&claim_ref(), [status()])
                .await
                .expect_err("reject stale allocation");
            if replaced {
                assert!(matches!(
                    error,
                    ClaimDeviceStatusError::ClaimIdentityMismatch { .. }
                ));
            } else {
                assert!(matches!(
                    error,
                    ClaimDeviceStatusError::DriverNotAllocated { .. }
                ));
            }
            let mut handle = responder.await.expect("responder finishes");
            assert!(
                tokio::time::timeout(Duration::from_millis(20), handle.next_request())
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn conflict_retries_are_bounded() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let responder = tokio::spawn(async move {
            for _ in 0..MAX_PATCH_ATTEMPTS {
                let (_get, send) = handle.next_request().await.expect("claim read");
                send.send_response(response(200, allocated_claim(json::Value::Null)));
                let (_patch, send) = handle.next_request().await.expect("patch attempt");
                send.send_response(conflict_response());
            }
        });
        assert!(matches!(publisher.publish(&claim_ref(), [status()]).await,
            Err(ClaimDeviceStatusError::Kubernetes(kube::Error::Api(error))) if error.code == 409));
        responder.await.expect("responder finishes");
    }

    #[tokio::test]
    async fn missing_resource_version_refuses_unconditional_patch() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let responder = tokio::spawn(async move {
            let mut current = allocated_claim(json::Value::Null);
            current["metadata"]["resourceVersion"] = json::Value::Null;
            let (_get, send) = handle.next_request().await.expect("claim read");
            send.send_response(response(200, current));
        });
        assert!(matches!(
            publisher.publish(&claim_ref(), [status()]).await,
            Err(ClaimDeviceStatusError::MissingResourceVersion { .. })
        ));
        responder.await.expect("responder finishes");
    }

    #[tokio::test]
    async fn status_data_equality_ignores_json_whitespace_and_key_order() {
        let (client, _handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let mut desired = status();
        desired.data = Some(json::from_str(r#"{ "b": 2, "a": 1 }"#).expect("valid JSON"));
        let current = json::from_value(allocated_claim(json::json!([{
            "driver": DRIVER,
            "pool": "widget-pool",
            "device": "widget-0",
            "data": {"a": 1, "b": 2}
        }])))
        .expect("valid claim");
        assert!(publisher.statuses_are_current(
            &current,
            &publisher.desired_statuses([desired]).expect("valid status")
        ));
    }

    fn attached_condition() -> metav1::Condition {
        metav1::Condition {
            type_: "dra.example.com/Attached".into(),
            status: "True".into(),
            reason: "Attached".into(),
            message: "ready".into(),
            last_transition_time: metav1::Time("2026-10-23T10:00:00Z".parse().unwrap()),
            observed_generation: None,
        }
    }

    fn ready_device_status() -> json::Value {
        let mut status =
            ClaimDeviceStatus::new("widget-pool".parse().unwrap(), "widget-0".parse().unwrap());
        status.conditions = Some(vec![attached_condition()]);
        status.data = Some(json::json!({"phase": "old"}));
        status.network_data = Some(resourcev1::NetworkDeviceData {
            interface_name: Some("eth-test".into()),
            ..default()
        });
        // These tests mutate null/omitted fields and compare serialized merge
        // patches, so convert the valid typed fixture at the wire boundary.
        let (_, status) = status.into_kubernetes(DRIVER).unwrap();
        json::to_value(status).unwrap()
    }

    async fn patch_json(request: http::Request<client::Body>) -> json::Value {
        let bytes = request.into_body().collect().await.unwrap().to_bytes();
        json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn partial_data_update_retains_controller_conditions_network_and_other_drivers() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let current = ready_device_status();
        let foreign = json::json!({
            "driver": "other.example.com",
            "pool": "other",
            "device": "foreign"
        });
        let script = async {
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(
                200,
                allocated_claim(json::json!([current.clone(), foreign.clone()])),
            ));
            let (request, send) = handle.next_request().await.unwrap();
            let body = patch_json(request).await;
            assert_eq!(body["metadata"]["resourceVersion"], "1");
            assert_eq!(
                body["status"]["devices"][0]["conditions"],
                current["conditions"]
            );
            assert_eq!(
                body["status"]["devices"][0]["networkData"],
                current["networkData"]
            );
            assert_eq!(body["status"]["devices"][0]["data"]["phase"], "prepared");
            assert_eq!(body["status"]["devices"][1], foreign);
            send.send_response(response(
                200,
                allocated_claim(body["status"]["devices"].clone()),
            ));
        };
        let publication = async { publisher.publish_fields(&claim_ref(), [status()]).await };
        let (_, result) = tokio::join!(script, publication);
        assert_eq!(result.unwrap(), ClaimDeviceStatusPublishOutcome::Updated);
    }

    #[tokio::test]
    async fn complete_publication_still_replaces_unspecified_fields() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let script = async {
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(
                200,
                allocated_claim(json::json!([ready_device_status()])),
            ));
            let (request, send) = handle.next_request().await.unwrap();
            let body = patch_json(request).await;
            assert!(body["status"]["devices"][0].get("conditions").is_none());
            assert!(body["status"]["devices"][0].get("networkData").is_none());
            assert!(body["status"]["devices"][0].get("data").is_none());
            send.send_response(response(
                200,
                allocated_claim(body["status"]["devices"].clone()),
            ));
        };
        let publication = async {
            publisher
                .publish(
                    &claim_ref(),
                    [ClaimDeviceStatus::new(
                        "widget-pool".parse().unwrap(),
                        "widget-0".parse().unwrap(),
                    )],
                )
                .await
        };
        let (_, result) = tokio::join!(script, publication);
        assert_eq!(result.unwrap(), ClaimDeviceStatusPublishOutcome::Updated);
    }

    #[tokio::test]
    async fn partial_condition_update_remerges_data_after_a_conflict() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let mut desired =
            ClaimDeviceStatus::new("widget-pool".parse().unwrap(), "widget-0".parse().unwrap());
        desired.conditions =
            Some(json::from_value(ready_device_status()["conditions"].clone()).unwrap());
        let script = async {
            for version in ["1", "2"] {
                let mut current = ready_device_status();
                current["conditions"] = json::Value::Null;
                current["data"]["phase"] = json::json!(format!("concurrent-{version}"));
                let mut claim = allocated_claim(json::json!([current]));
                claim["metadata"]["resourceVersion"] = json::json!(version);
                let (_, send) = handle.next_request().await.unwrap();
                send.send_response(response(200, claim.clone()));
                let (request, send) = handle.next_request().await.unwrap();
                let body = patch_json(request).await;
                assert_eq!(body["metadata"]["resourceVersion"], version);
                assert_eq!(
                    body["status"]["devices"][0]["data"]["phase"],
                    format!("concurrent-{version}")
                );
                assert_eq!(
                    body["status"]["devices"][0]["conditions"][0]["status"],
                    "True"
                );
                if version == "1" {
                    send.send_response(response(
                        409,
                        kube::core::Status::failure("raced", "Conflict").with_code(409),
                    ));
                } else {
                    send.send_response(response(200, claim));
                }
            }
        };
        let publication = async { publisher.publish_fields(&claim_ref(), [desired]).await };
        let (_, result) = tokio::join!(script, publication);
        assert_eq!(result.unwrap(), ClaimDeviceStatusPublishOutcome::Updated);
    }

    #[tokio::test]
    async fn empty_partial_conditions_clear_once_and_then_converge() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let mut desired =
            ClaimDeviceStatus::new("widget-pool".parse().unwrap(), "widget-0".parse().unwrap());
        desired.conditions = Some(vec![]);
        let script = async {
            let mut current = ready_device_status();
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(
                200,
                allocated_claim(json::json!([current.clone()])),
            ));
            let (request, send) = handle.next_request().await.unwrap();
            let body = patch_json(request).await;
            assert_eq!(body["status"]["devices"][0]["conditions"], json::json!([]));
            assert_eq!(body["status"]["devices"][0]["data"], current["data"]);
            current.as_object_mut().unwrap().remove("conditions");
            send.send_response(response(
                200,
                allocated_claim(json::json!([current.clone()])),
            ));
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(200, allocated_claim(json::json!([current]))));
            assert!(
                tokio::time::timeout(Duration::from_millis(50), handle.next_request())
                    .await
                    .is_err()
            );
        };
        let publications = async {
            assert_eq!(
                publisher
                    .publish_fields(&claim_ref(), [desired.clone()])
                    .await
                    .unwrap(),
                ClaimDeviceStatusPublishOutcome::Updated
            );
            publisher.publish_fields(&claim_ref(), [desired]).await
        };
        let (_, result) = tokio::join!(script, publications);
        assert_eq!(result.unwrap(), ClaimDeviceStatusPublishOutcome::Unchanged);
    }

    #[tokio::test]
    async fn partial_publication_rechecks_claim_identity_before_retrying() {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let script = async {
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(
                200,
                allocated_claim(json::json!([ready_device_status()])),
            ));
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(
                409,
                kube::core::Status::failure("raced", "Conflict").with_code(409),
            ));
            let mut replaced = allocated_claim(json::json!([ready_device_status()]));
            replaced["metadata"]["uid"] = json::json!("replacement-uid");
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(200, replaced));
            assert!(
                tokio::time::timeout(Duration::from_millis(50), handle.next_request())
                    .await
                    .is_err()
            );
        };
        let publication = async { publisher.publish_fields(&claim_ref(), [status()]).await };
        let (_, result) = tokio::join!(script, publication);
        assert!(matches!(
            result,
            Err(ClaimDeviceStatusError::ClaimIdentityMismatch { .. })
        ));
    }
}
