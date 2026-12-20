//! Driver-side KEP-5304 identity/attribute snapshots; no API-server extension.
use std::sync::Weak;

use camino::Utf8Component;
use parking_lot::Mutex;

use k8s_device_plugin_dra_core::PreparedDeviceWithMetadata;

use super::*;

mod store;
mod wire;

const CONTAINER_ROOT: &str = "/var/run/kubernetes.io/dra-device-attributes";
const POD_CLAIM_NAME: &str = "resource.kubernetes.io/pod-claim-name";

/// Explicitly selects the beta metadata protocol. Disabled unless attached to
/// the runtime. Paths name directories already exposed to the container runtime.
#[derive(Clone, Debug)]
pub struct DeviceMetadataOptions {
    plugin_directories: Option<(Utf8PathBuf, Utf8PathBuf)>,
    cdi_directory: Utf8PathBuf,
}

impl DeviceMetadataOptions {
    #[must_use]
    pub fn v1beta1() -> Self {
        Self {
            plugin_directories: None,
            cdi_directory: "/var/run/cdi".into(),
        }
    }

    /// Sets driver-local and node-host paths for the same plugin-data mount.
    #[must_use]
    pub fn with_plugin_directories(
        mut self,
        local: impl Into<Utf8PathBuf>,
        host: impl Into<Utf8PathBuf>,
    ) -> Self {
        self.plugin_directories = Some((local.into(), host.into()));
        self
    }

    #[must_use]
    pub fn with_cdi_directory(mut self, directory: impl Into<Utf8PathBuf>) -> Self {
        self.cdi_directory = directory.into();
        self
    }
}

#[derive(Debug)]
pub(crate) struct MetadataRuntime {
    driver: DriverName,
    local: Utf8PathBuf,
    host: Utf8PathBuf,
    cdi: Utf8PathBuf,
    // Held only during registry lookup/update, never across an await.
    locks: Mutex<BTreeMap<String, Weak<tokio::sync::Mutex<()>>>>,
}

impl MetadataRuntime {
    pub fn new(driver: DriverName, options: DeviceMetadataOptions) -> io::Result<Self> {
        // DriverName already enforces DNS syntax. CDI uses the entire driver
        // as the vendor in <driver>/metadata and requires a leading letter.
        if !driver.as_bytes()[0].is_ascii_alphabetic() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "device metadata uses {driver} as its CDI vendor, which must start with a letter"
                ),
            ));
        }
        let default = Utf8Path::new(dra::KUBELET_PLUGINS_PATH).join(driver.as_str());
        let (local, host) = options
            .plugin_directories
            .unwrap_or_else(|| (default.clone(), default));
        for path in [&local, &host, &options.cdi_directory] {
            if !path.is_absolute()
                || path
                    .components()
                    .any(|p| matches!(p, Utf8Component::ParentDir))
                || path.as_str().contains('\0')
            {
                return Err(invalid(
                    "metadata directories must be absolute UTF-8 paths without parent traversal",
                ));
            }
        }
        Ok(Self {
            driver,
            local,
            host,
            cdi: options.cdi_directory,
            locks: Mutex::new(BTreeMap::new()),
        })
    }

    pub async fn publish(
        self: &Arc<Self>,
        claim: resourcev1::ResourceClaim,
        devices: Vec<PreparedDeviceWithMetadata>,
        guards: Arc<Vec<tokio::sync::OwnedMutexGuard<()>>>,
    ) -> io::Result<Vec<PreparedDevice>> {
        let plan = Plan::build(self, &claim, devices)?;
        let runtime = Arc::clone(self);
        task::spawn_blocking(move || {
            let _guards = guards; // Keep ownership through I/O even if the RPC is cancelled.
            runtime.persist(&plan)?;
            Ok(plan.devices)
        })
        .await
        .map_err(io::Error::other)?
    }

    pub async fn cleanup(
        self: &Arc<Self>,
        claim: ClaimRef,
        guards: Arc<Vec<tokio::sync::OwnedMutexGuard<()>>>,
    ) -> io::Result<()> {
        let runtime = Arc::clone(self);
        task::spawn_blocking(move || {
            let _guards = guards;
            runtime.cleanup_blocking(&claim)
        })
        .await
        .map_err(io::Error::other)?
    }

    pub async fn lock_claims(&self, claims: &[ClaimRef]) -> Vec<tokio::sync::OwnedMutexGuard<()>> {
        let ids = claims
            .iter()
            .map(|c| c.uid.as_str())
            .collect::<BTreeSet<_>>();
        let mut guards = Vec::with_capacity(ids.len());
        for id in ids {
            let mutex = {
                let mut locks = self.locks.lock();
                locks.retain(|_, value| value.strong_count() > 0);
                if let Some(mutex) = locks.get(id).and_then(Weak::upgrade) {
                    mutex
                } else {
                    let mutex = Arc::new(tokio::sync::Mutex::new(()));
                    locks.insert(id.to_string(), Arc::downgrade(&mutex));
                    mutex
                }
            };
            guards.push(mutex.lock_owned().await);
        }
        guards
    }
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn component(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name.as_bytes()[name.len() - 1].is_ascii_alphanumeric()
}

fn label(name: &str, limit: usize) -> bool {
    name.len() <= limit && component(name)
}

fn dns_subdomain(name: &str, limit: usize) -> bool {
    name.len() <= limit && name.split('.').all(component)
}

fn request_ref(name: &str) -> io::Result<&str> {
    let parts = name.split('/').collect::<Vec<_>>();
    if !(1..=2).contains(&parts.len()) || !parts.iter().all(|part| label(part, 63)) {
        return Err(invalid("invalid device request reference"));
    }
    Ok(parts[0])
}

fn attribute_key(key: &str) -> bool {
    let (domain, name) = key
        .split_once('/')
        .map_or((None, key), |(d, n)| (Some(d), n));
    domain.is_none_or(|d| dns_subdomain(d, 63))
        && !name.is_empty()
        && name.len() <= 32
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && (name.as_bytes()[0].is_ascii_alphabetic() || name.starts_with('_'))
}

fn attribute_value(value: &AttributeValue) -> bool {
    match value {
        AttributeValue::String(value) => value.len() <= 64,
        AttributeValue::Version(value) => {
            value.len() <= 64 && semver::Version::parse(value).is_ok()
        }
        AttributeValue::Int(_) | AttributeValue::Bool(_) => true,
    }
}

/// Immutable journal contents; the complete plan is recorded before CDI is visible.
#[derive(Debug)]
struct Plan {
    claim: ClaimRef,
    documents: BTreeMap<String, String>,
    specs: BTreeMap<String, String>,
    devices: Vec<PreparedDevice>,
    legacy_wildcards: BTreeSet<usize>,
}

impl Plan {
    fn build(
        runtime: &MetadataRuntime,
        claim: &resourcev1::ResourceClaim,
        prepared: Vec<PreparedDeviceWithMetadata>,
    ) -> io::Result<Self> {
        let identity = ClaimRef {
            namespace: claim.namespace().unwrap_or_default(),
            name: claim.metadata().name.clone().unwrap_or_default(),
            uid: claim.uid().unwrap_or_default(),
        };
        if !dns_subdomain(&identity.name, 253)
            || !label(&identity.namespace, 63)
            || !label(&identity.uid, 64)
        {
            return Err(invalid("invalid metadata claim identity"));
        }
        let annotation = claim.annotations().get(POD_CLAIM_NAME);
        if annotation.is_some_and(|a| !label(a, 63)) {
            return Err(invalid("invalid pod claim name annotation"));
        }
        let requests = claim
            .spec()
            .and_then(|spec| spec.devices.as_ref())
            .and_then(|devices| devices.requests.as_deref())
            .unwrap_or_default();
        let declared = requests
            .iter()
            .map(|r| r.name.as_str())
            .collect::<BTreeSet<_>>();
        if declared.iter().any(|r| !label(r, 63)) {
            return Err(invalid("invalid declared request name"));
        }
        let allocations = claim.allocation_results().unwrap_or_default();
        let local = allocations
            .iter()
            .filter(|a| a.driver == runtime.driver.as_str())
            .collect::<Vec<_>>();
        for allocation in &local {
            let base = request_ref(&allocation.request)?;
            let declared_request = requests
                .iter()
                .find(|request| request.name == base)
                .ok_or_else(|| invalid("allocation references an undeclared request"))?;
            if let Some((_, subrequest)) = allocation.request.split_once('/')
                && !declared_request
                    .first_available
                    .as_ref()
                    .is_some_and(|requests| {
                        requests.iter().any(|request| request.name == subrequest)
                    })
            {
                return Err(invalid("allocation references an undeclared subrequest"));
            }
        }
        if local.iter().any(|a| a.share_id.is_some()) {
            return Err(invalid(
                "container metadata does not yet support device share IDs",
            ));
        }
        let mut by_request: BTreeMap<
            String,
            BTreeMap<(PoolName, DeviceName), wire::DeviceMetadataEntry>,
        > = BTreeMap::new();
        let mut full_names: BTreeMap<String, String> = BTreeMap::new();
        let mut wire = Vec::with_capacity(prepared.len());
        let mut legacy_wildcards = BTreeSet::new();
        for entry in prepared {
            let device = entry.device;
            if entry.attributes.len() > 32
                || entry
                    .attributes
                    .iter()
                    .any(|(k, v)| !attribute_key(k) || !attribute_value(v))
            {
                return Err(invalid(
                    "invalid metadata attribute name or attribute count exceeds 32",
                ));
            }
            let attributes = entry
                .attributes
                .into_iter()
                .map(|(k, v)| (k, v.into()))
                .collect::<BTreeMap<_, _>>();
            let requested = if device.request_names.is_empty() {
                declared.iter().map(|r| (*r).to_string()).collect()
            } else {
                device.request_names.clone()
            };
            let mut base_names = BTreeSet::new();
            for requested in requested {
                let base = request_ref(&requested)?;
                if !declared.contains(base) {
                    return Err(invalid("prepared device references an undeclared request"));
                }
                let matching = local
                    .iter()
                    .filter(|a| {
                        a.pool == device.pool_name.as_str()
                            && a.device == device.device_name.as_str()
                            && (a.request == requested
                                || (requested == base
                                    && a.request.starts_with(&format!("{base}/"))))
                    })
                    .collect::<Vec<_>>();
                // An all-requests result is valid only for actual allocations;
                // do not invent this physical device in another request's file.
                if matching.is_empty() {
                    if device.request_names.is_empty() {
                        continue;
                    }
                    return Err(invalid(
                        "prepared metadata device does not match this driver's allocation",
                    ));
                }
                for allocation in matching {
                    if request_ref(&allocation.request)? != base {
                        return Err(invalid("invalid allocated request reference"));
                    }
                    if full_names
                        .get(base)
                        .is_some_and(|old| old != &allocation.request)
                    {
                        return Err(invalid("conflicting subrequests for one metadata file"));
                    }
                    full_names.insert(base.to_string(), allocation.request.clone());
                    let content = wire::DeviceMetadataEntry {
                        attributes: attributes.clone(),
                        driver: runtime.driver.to_string(),
                        name: device.device_name.to_string(),
                        pool: device.pool_name.to_string(),
                    };
                    let key = (device.pool_name.clone(), device.device_name.clone());
                    let devices = by_request.entry(base.to_string()).or_default();
                    if devices.get(&key).is_some_and(|old| old != &content) {
                        return Err(invalid(
                            "conflicting attributes for the same allocated device",
                        ));
                    }
                    devices.insert(key, content);
                }
                base_names.insert(base.to_string());
            }
            if base_names.is_empty() {
                return Err(invalid(
                    "prepared metadata device has no local request allocation",
                ));
            }
            let mut physical = device;
            let wildcard = physical.request_names.is_empty();
            if !wildcard || base_names.len() < declared.len() {
                if wildcard {
                    legacy_wildcards.insert(wire.len());
                }
                physical.request_names = base_names.into_iter().collect();
            }
            wire.push(physical);
        }
        let mut documents = BTreeMap::new();
        let mut specs = BTreeMap::new();
        for (base, devices) in by_request {
            let representative = devices
                .keys()
                .next()
                .cloned()
                .ok_or_else(|| invalid("empty metadata request group"))?;
            let object = wire::DeviceMetadata {
                api_version: "metadata.resource.k8s.io/v1beta1",
                kind: "DeviceMetadata",
                metadata: metav1::ObjectMeta {
                    generation: Some(1),
                    name: Some(identity.name.clone()),
                    namespace: Some(identity.namespace.clone()),
                    uid: Some(identity.uid.clone()),
                    ..default()
                },
                pod_claim_name: annotation.map(String::as_str),
                requests: vec![wire::RequestMetadata {
                    devices: devices.into_values().collect(),
                    name: &full_names[&base],
                }],
            };
            let document = json::to_string(&object).map_err(io::Error::other)? + "\n";
            documents.insert(base.clone(), document);
            let id = format!("{}_{}", identity.uid, base);
            let host = runtime
                .host
                .join("dra-device-metadata")
                .join(&identity.uid)
                .join(&base)
                .join("metadata.json");
            let container = if let Some(annotation) = annotation {
                format!(
                    "{CONTAINER_ROOT}/resourceclaimtemplates/{annotation}/{base}/{}-metadata.json",
                    runtime.driver
                )
            } else {
                format!(
                    "{CONTAINER_ROOT}/resourceclaims/{}/{base}/{}-metadata.json",
                    identity.name, runtime.driver
                )
            };
            let spec = cdi::Spec {
                cdi_version: "0.8.0",
                kind: format!("{}/metadata", runtime.driver),
                devices: vec![cdi::Device {
                    name: id.clone(),
                    container_edits: cdi::ContainerEdits {
                        mounts: vec![cdi::Mount {
                            host_path: host.into_string(),
                            container_path: container,
                            options: vec!["ro", "bind"],
                        }],
                        ..default()
                    },
                }],
            };
            specs.insert(
                base.clone(),
                json::to_string(&spec).map_err(io::Error::other)? + "\n",
            );
            wire.push(PreparedDevice {
                request_names: vec![base],
                pool_name: representative.0,
                device_name: representative.1,
                cdi_device_ids: vec![format!("{}/metadata={id}", runtime.driver)],
            });
        }
        Ok(Self {
            claim: identity,
            documents,
            specs,
            devices: wire,
            legacy_wildcards,
        })
    }

    fn journal(&self, driver: &str) -> wire::Journal {
        wire::Journal {
            claim: self.claim.clone(),
            devices: self
                .devices
                .iter()
                .enumerate()
                .map(|(index, device)| {
                    let mut recorded = wire::JournalDevice::from(device);
                    // Keep version-1 journal bytes during retries. Only the RPC
                    // response uses the checked scope of an old wildcard.
                    if self.legacy_wildcards.contains(&index) {
                        recorded.requests.clear();
                    }
                    recorded
                })
                .collect(),
            documents: self.documents.clone(),
            driver: driver.to_string(),
            version: 1,
            specs: self.specs.clone(),
        }
    }
}

#[cfg(test)]
mod tests;
