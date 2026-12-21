use k8s_openapi::NamespaceResourceScope;
use k8s_openapi::jiff;

use super::*;

mod sealed {
    pub trait Sealed {}

    impl Sealed for kube::Client {}
}

/// A namespace selector for [`KubeClientExt`] factories.
///
/// Pass a string slice, an owned or borrowed `String`, a [`ClaimRef`] by
/// reference, or an `Option<&str>`. Only `None` selects the client's default
/// namespace. Use [`KubeClientExt::all_resource_claims`] for a cluster-wide query.
pub trait NamespaceArg {
    /// Borrows the namespace for the duration of API construction.
    fn namespace(&self) -> Option<&str>;
}

impl NamespaceArg for &str {
    fn namespace(&self) -> Option<&str> {
        Some(self)
    }
}

impl NamespaceArg for String {
    fn namespace(&self) -> Option<&str> {
        Some(self)
    }
}

impl NamespaceArg for &String {
    fn namespace(&self) -> Option<&str> {
        Some(self)
    }
}

impl NamespaceArg for Option<&str> {
    fn namespace(&self) -> Option<&str> {
        *self
    }
}

impl NamespaceArg for &ClaimRef {
    fn namespace(&self) -> Option<&str> {
        (*self).into()
    }
}

/// Typed Kubernetes API factories for [`kube::Client`].
///
/// This trait is sealed. Import it to use the factories on a client.
///
/// # Examples
///
/// ```
/// use k8s_openapi::api::core::v1 as corev1;
///
/// use k8s_device_plugin_dra_controller::KubeClientExt as _;
///
/// async fn read_pod(client: &kube::Client) -> kube::Result<corev1::Pod> {
///     client.pods("fabric-example").get("member-a").await
/// }
/// ```
pub trait KubeClientExt: sealed::Sealed {
    /// Selects a resource across the cluster. For namespaced resources,
    /// use this handle only for listing or watching across all namespaces.
    fn cluster_k<K>(&self) -> api::Api<K>
    where
        K: kube::Resource,
        <K as kube::Resource>::DynamicType: Default;

    /// Selects one namespace. `None` uses the client's configured default namespace.
    fn namespaced_k<K>(&self, namespace: impl NamespaceArg) -> api::Api<K>
    where
        K: kube::Resource<Scope = NamespaceResourceScope>,
        <K as kube::Resource>::DynamicType: Default;

    /// Selects nodes across the cluster.
    fn nodes(&self) -> api::Api<corev1::Node> {
        self.cluster_k()
    }

    /// Selects Pods in one namespace, using the client's default for `None`.
    fn pods(&self, namespace: impl NamespaceArg) -> api::Api<corev1::Pod> {
        self.namespaced_k(namespace)
    }

    /// Selects ConfigMaps in one namespace, using the client's default for `None`.
    fn config_maps(&self, namespace: impl NamespaceArg) -> api::Api<corev1::ConfigMap> {
        self.namespaced_k(namespace)
    }

    /// Selects ResourceClaims in one namespace using a [`NamespaceArg`].
    /// Pass `None` for the client's default namespace or use
    /// [`Self::all_resource_claims`] for a cluster-wide list or watch.
    fn resource_claims(&self, namespace: impl NamespaceArg) -> api::Api<resourcev1::ResourceClaim> {
        self.namespaced_k(namespace)
    }

    /// Lists or watches ResourceClaims across all namespaces.
    fn all_resource_claims(&self) -> api::Api<resourcev1::ResourceClaim> {
        self.cluster_k()
    }

    /// Selects ResourceSlices across the cluster.
    fn resource_slices(&self) -> api::Api<resourcev1::ResourceSlice> {
        self.cluster_k()
    }

    /// Selects ResourcePoolStatusRequests across the cluster.
    fn resource_pool_status_requests(
        &self,
    ) -> api::Api<resourcev1alpha3::ResourcePoolStatusRequest> {
        self.cluster_k()
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "Kubernetes API construction is centralized in this extension trait"
)]
impl KubeClientExt for kube::Client {
    fn cluster_k<K>(&self) -> api::Api<K>
    where
        K: kube::Resource,
        <K as kube::Resource>::DynamicType: Default,
    {
        api::Api::<K>::all(self.clone())
    }

    fn namespaced_k<K>(&self, selector: impl NamespaceArg) -> api::Api<K>
    where
        K: kube::Resource<Scope = NamespaceResourceScope>,
        <K as kube::Resource>::DynamicType: Default,
    {
        if let Some(namespace) = selector.namespace() {
            api::Api::<K>::namespaced(self.clone(), namespace)
        } else {
            api::Api::<K>::default_namespaced(self.clone())
        }
    }
}

/// Accesses a claim's spec and allocation state across Kubernetes schemas.
pub trait ResourceClaimExt {
    /// Borrows the existing spec. Kubernetes v1.36 always has a spec, while
    /// v1.37 can omit it.
    fn spec(&self) -> Option<&resourcev1::ResourceClaimSpec>;

    /// Mutably borrows the existing spec, if present.
    fn spec_mut(&mut self) -> Option<&mut resourcev1::ResourceClaimSpec>;

    /// Borrows the scheduler's allocation, if present.
    fn allocation(&self) -> Option<&resourcev1::AllocationResult>;

    /// Mutably borrows the scheduler's allocation, if present.
    fn allocation_mut(&mut self) -> Option<&mut resourcev1::AllocationResult>;

    /// Borrows the scheduler's device allocation results. An absent results
    /// field returns `None`, while an explicitly empty list returns `Some(&[])`.
    fn allocation_results(&self) -> Option<&[resourcev1::DeviceRequestAllocationResult]>;

    /// Mutably borrows the existing device allocation results, if present.
    fn allocation_results_mut(
        &mut self,
    ) -> Option<&mut [resourcev1::DeviceRequestAllocationResult]>;

    /// Borrows the device statuses reported by drivers, if present.
    fn device_statuses(&self) -> Option<&[resourcev1::AllocatedDeviceStatus]>;
}

impl ResourceClaimExt for resourcev1::ResourceClaim {
    fn spec(&self) -> Option<&resourcev1::ResourceClaimSpec> {
        (&self.spec).into()
    }

    fn spec_mut(&mut self) -> Option<&mut resourcev1::ResourceClaimSpec> {
        (&mut self.spec).into()
    }

    fn allocation(&self) -> Option<&resourcev1::AllocationResult> {
        self.status.as_ref()?.allocation.as_ref()
    }

    fn allocation_mut(&mut self) -> Option<&mut resourcev1::AllocationResult> {
        self.status.as_mut()?.allocation.as_mut()
    }

    fn allocation_results(&self) -> Option<&[resourcev1::DeviceRequestAllocationResult]> {
        self.allocation()?.devices.as_ref()?.results.as_deref()
    }

    fn allocation_results_mut(
        &mut self,
    ) -> Option<&mut [resourcev1::DeviceRequestAllocationResult]> {
        self.allocation_mut()?
            .devices
            .as_mut()?
            .results
            .as_deref_mut()
    }

    fn device_statuses(&self) -> Option<&[resourcev1::AllocatedDeviceStatus]> {
        self.status.as_ref()?.devices.as_deref()
    }
}

/// Constructors for Kubernetes timestamps.
pub trait TimeExt: Sized {
    /// Returns the current system time.
    ///
    /// # Panics
    ///
    /// Follows [`jiff::Timestamp::now`], which panics if the clock is outside
    /// Jiff's representable range.
    fn now() -> Self;

    /// Constructs a timestamp from signed seconds since the Unix epoch.
    ///
    /// # Errors
    ///
    /// Returns an error if `second` is outside Jiff's representable range.
    fn from_second(second: i64) -> Result<Self, jiff::Error>;
}

impl TimeExt for metav1::Time {
    fn now() -> Self {
        jiff::Timestamp::now().into()
    }

    fn from_second(second: i64) -> Result<Self, jiff::Error> {
        jiff::Timestamp::from_second(second).map(Self::from)
    }
}

/// Checks optional strings without consuming them.
pub trait OptionExt {
    /// Returns true for a missing or empty string. Whitespace counts as content.
    fn is_none_or_empty(&self) -> bool;
}

impl OptionExt for Option<&str> {
    fn is_none_or_empty(&self) -> bool {
        self.is_none_or(str::is_empty)
    }
}

impl OptionExt for Option<String> {
    fn is_none_or_empty(&self) -> bool {
        self.as_deref().is_none_or_empty()
    }
}

#[cfg(test)]
mod tests {
    use k8s_device_plugin_test::kube_mock::mock_kube_client;
    use k8s_device_plugin_test::kube_mock::mock_kube_client_in;
    use k8s_device_plugin_test::kube_mock::respond;

    use super::*;

    #[test]
    fn optional_strings_distinguish_missing_or_empty_from_present_content() {
        for (value, expected) in [
            (None, true),
            (Some(""), true),
            (Some(" "), false),
            (Some("uid"), false),
        ] {
            assert_eq!(value.is_none_or_empty(), expected);
            assert_eq!(value.map(str::to_owned).is_none_or_empty(), expected);
        }
    }

    #[tokio::test]
    async fn reads_a_named_pod_in_one_namespace() {
        let (client, mut handle) = mock_kube_client();
        let pods = client.pods("fabric-example");
        let pod = corev1::Pod::default();
        let (request, result) = tokio::join!(respond(&mut handle, 200, &pod), pods.get("member-a"));
        assert_eq!(request.method(), http::Method::GET);
        assert_eq!(
            request.uri().path(),
            "/api/v1/namespaces/fabric-example/pods/member-a"
        );
        assert_eq!(result.unwrap(), pod);
    }

    #[tokio::test]
    async fn namespaced_factories_use_the_configured_default_unless_overridden() {
        let (client, _handle) = mock_kube_client_in("tenant");
        assert_eq!(
            client.pods(None).resource_url(),
            "/api/v1/namespaces/tenant/pods"
        );
        assert_eq!(
            client.config_maps(None).resource_url(),
            "/api/v1/namespaces/tenant/configmaps"
        );
        assert_eq!(
            client.config_maps(Some("fabric-system")).resource_url(),
            "/api/v1/namespaces/fabric-system/configmaps"
        );
    }

    #[tokio::test]
    async fn factories_accept_borrowed_and_owned_namespace_strings() {
        let (client, _handle) = mock_kube_client_in("tenant");
        let namespace = String::from("workload");
        let pods = client.pods(&namespace);
        let maps = client.config_maps(&namespace);
        let claims = client.resource_claims(namespace);

        assert_eq!(pods.resource_url(), "/api/v1/namespaces/workload/pods");
        assert_eq!(
            maps.resource_url(),
            "/api/v1/namespaces/workload/configmaps"
        );
        assert_eq!(
            claims.resource_url(),
            "/apis/resource.k8s.io/v1/namespaces/workload/resourceclaims"
        );
    }

    #[tokio::test]
    async fn resource_claims_use_one_namespace_unless_explicitly_cluster_wide() {
        let (client, _handle) = mock_kube_client_in("tenant");
        let claim = ClaimRef {
            namespace: "workload".into(),
            name: "shared".into(),
            uid: "claim-uid".into(),
        };

        assert_eq!(
            client.all_resource_claims().resource_url(),
            "/apis/resource.k8s.io/v1/resourceclaims"
        );
        for (api, namespace) in [
            (client.resource_claims(None), "tenant"),
            (client.resource_claims("default"), "default"),
            (client.resource_claims(Some("namespace")), "namespace"),
            (client.resource_claims(&claim), "workload"),
        ] {
            assert_eq!(
                api.resource_url(),
                format!("/apis/resource.k8s.io/v1/namespaces/{namespace}/resourceclaims")
            );
        }
    }

    #[test]
    fn time_from_second_preserves_wire_format_and_rejects_out_of_range_values() {
        let time = metav1::Time::from_second(-1).unwrap();
        assert_eq!(json::to_value(time).unwrap(), "1969-12-31T23:59:59Z");
        assert!(metav1::Time::from_second(i64::MAX).is_err());
    }

    #[test]
    fn allocation_results_distinguish_missing_and_empty_lists() {
        let mut claim = resourcev1::ResourceClaim {
            status: Some(resourcev1::ResourceClaimStatus {
                allocation: Some(resourcev1::AllocationResult {
                    devices: Some(default()),
                    ..default()
                }),
                ..default()
            }),
            ..default()
        };
        assert!(claim.allocation().is_some());
        assert!(claim.allocation_results().is_none());
        assert!(claim.allocation_results_mut().is_none());

        claim
            .allocation_mut()
            .unwrap()
            .devices
            .as_mut()
            .unwrap()
            .results = Some(Vec::new());
        assert!(matches!(claim.allocation_results(), Some([])));
        assert!(matches!(claim.allocation_results_mut(), Some([])));
    }
}
