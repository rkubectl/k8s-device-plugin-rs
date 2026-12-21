//! Publication identity, ownership and node access.

use super::*;

const WRITER_ANNOTATION: &str = "k8s-device-plugin.rs/publisher-id";

/// Nodes that can access all pools in a cluster publisher's snapshot.
#[derive(Clone, Debug, PartialEq)]
pub enum ClusterAccess {
    /// Every node can access the devices.
    AllNodes,
    /// Only nodes matching the selector can access the devices.
    /// Kubernetes requires exactly one selector term per ResourceSlice.
    NodeSelector(corev1::NodeSelector),
}

/// Kubelet operations for all devices published together.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum NodeOperations {
    /// Prepare and unprepare through the node plugin.
    #[default]
    Required,
    /// Skip all operations. Requires DRAOptionalNodeOperations on the cluster.
    SkipAll,
}

impl NodeOperations {
    /// Checks the scheduler's copy of the policy, including the default when absent.
    #[must_use]
    pub fn matches(self, result: &resourcev1::DeviceRequestAllocationResult) -> bool {
        k8s_openapi::k8s_if_ge_1_37! {
            let skipped = result.skip_node_operations.as_deref().unwrap_or_default();
            let matches = match self {
                Self::Required => skipped.is_empty(),
                Self::SkipAll => matches!(skipped, [op] if op == "*"),
            };
        }
        k8s_openapi::k8s_if_le_1_36! {
            let _ = result;
            let matches = self == Self::Required;
        }
        matches
    }
}

pub(super) enum PublicationScope {
    Node(NodeName),
    Cluster {
        writer: String,
        access: ClusterAccess,
        operations: NodeOperations,
    },
}

impl PublicationScope {
    pub(super) fn node_name(&self) -> Option<&str> {
        match self {
            Self::Node(node) => Some(node.as_str()),
            Self::Cluster { .. } => None,
        }
    }

    pub(super) fn writer(&self) -> Option<&str> {
        match self {
            Self::Node(_) => None,
            Self::Cluster { writer, .. } => Some(writer),
        }
    }

    pub(super) fn list_params(&self, driver: &DriverName) -> api::ListParams {
        match self {
            Self::Cluster { .. } => {
                api::ListParams::default().fields(&format!("spec.driver={driver}"))
            }
            Self::Node(node) => api::ListParams::default()
                .fields(&format!("spec.driver={driver},spec.nodeName={node}")),
        }
    }

    pub(super) fn owns(&self, slice: &resourcev1::ResourceSlice) -> bool {
        match self {
            Self::Node(node) => slice.spec.node_name.as_deref() == Some(node.as_str()),
            Self::Cluster { writer, .. } => {
                slice.spec.node_name.is_none()
                    && slice.spec.per_device_node_selection.is_none()
                    && slice.owner_references().is_empty()
                    && slice.annotations().get(WRITER_ANNOTATION) == Some(writer)
            }
        }
    }

    pub(super) fn prepare_replacement(
        &self,
        slice: &mut resourcev1::ResourceSlice,
        mut metadata: metav1::ObjectMeta,
    ) -> kube::Result<()> {
        match self {
            Self::Node(_) => {
                metadata.owner_references = slice.metadata_mut().owner_references.take()
            }
            Self::Cluster { .. } => {
                // Keep the listed writer marker, UID and version, including on dry runs.
                // Never turn a malformed list result into an unconditional update.
                if metadata
                    .resource_version
                    .as_deref()
                    .is_none_or(str::is_empty)
                    || metadata.uid.as_deref().is_none_or(str::is_empty)
                {
                    return Err(invalid_pool_error(
                        &slice.spec.pool.name,
                        "cannot replace a slice without UID and resourceVersion",
                    ));
                }
            }
        }
        *slice.metadata_mut() = metadata;
        Ok(())
    }

    pub(super) fn verify_stored_owner(
        &self,
        pool: &PoolName,
        name: &str,
        stored: &resourcev1::ResourceSlice,
    ) -> kube::Result<()> {
        if let Self::Cluster { .. } = self
            && (stored.metadata().name.as_deref() != Some(name) || !self.owns(stored))
        {
            return Err(invalid_pool_error(
                pool,
                &format!(
                    "lost publisher identity ({WRITER_ANNOTATION}) or ownership of ResourceSlice {name}"
                ),
            ));
        }
        Ok(())
    }

    pub(super) async fn template(
        &self,
        client: &kube::Client,
    ) -> kube::Result<resourcev1::ResourceSlice> {
        let mut slice = resourcev1::ResourceSlice::default();
        match self {
            Self::Cluster {
                writer,
                access,
                operations,
            } => {
                if *operations == NodeOperations::SkipAll {
                    k8s_openapi::k8s_if_ge_1_37! {
                        slice.spec.skip_node_operations = Some(vec!["*".into()]);
                    }
                }
                slice
                    .annotations_mut()
                    .insert(WRITER_ANNOTATION.into(), writer.clone());
                match access {
                    ClusterAccess::AllNodes => slice.spec.all_nodes = Some(true),
                    ClusterAccess::NodeSelector(selector) => {
                        slice.spec.node_selector = Some(selector.clone())
                    }
                }
            }
            Self::Node(name) => {
                let node = client.nodes().get(name).await?;
                let owner = node.controller_owner_ref(&()).ok_or_else(|| {
                    kube::Error::Api(
                        kube::core::Status::failure("node object is missing a UID", "Invalid")
                            .with_code(422)
                            .boxed(),
                    )
                })?;
                slice.metadata_mut().owner_references = Some(vec![owner]);
                slice.spec.node_name = Some(name.to_string());
            }
        }
        Ok(slice)
    }

    pub(super) fn slice_names(
        &self,
        driver: &str,
        pool: &str,
        count: usize,
    ) -> impl Iterator<Item = String> + use<> {
        let (prefix, mut label, identity) = match self {
            Self::Node(node) => (
                "",
                format!("{driver}-{node}"),
                format!("{driver}|{node}|{pool}"),
            ),
            // Only the hash contains the opaque writer ID. The visible prefix
            // separates cluster names from the hex indices of node publishers.
            Self::Cluster { writer, .. } => (
                "cluster-",
                driver.to_owned(),
                format!("cluster|{driver}|{writer}|{pool}"),
            ),
        };
        // Match the Go controller's minimum width and keep lexical order across
        // the entire pool, including shared-counter slices.
        let width = format!("{:05x}", count.saturating_sub(1)).len();
        // The driver and pool cannot contain '|'. A 17-byte budget retains
        // just the separator and the existing 16-digit identity hash.
        let hash_suffix = k8s_device_plugin_core::sanitize_socket_name(&identity, 17);
        label.truncate(63 - prefix.len() - width - 1 - hash_suffix.len());
        // Truncation may split a DNS component or leave a trailing dot.
        let suffix = format!("{}{hash_suffix}", label.trim_end_matches(['.', '-']));
        (0..count).map(move |index| format!("{prefix}{index:0width$x}-{suffix}"))
    }
}
