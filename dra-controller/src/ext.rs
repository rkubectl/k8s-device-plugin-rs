use k8s_openapi::jiff;

use super::*;

/// Typed API factories that centralize Kubernetes resource scope selection.
pub trait KubeClientExt {
    fn nodes(&self) -> api::Api<corev1::Node>;

    /// Selects Pods in one namespace, for example
    /// `client.pods("fabric-example").get("member-a").await`.
    #[expect(
        clippy::disallowed_methods,
        reason = "Centralized namespaced API factory"
    )]
    fn pods(&self, namespace: &str) -> api::Api<corev1::Pod>
    where
        Self: Clone + Into<kube::Client>,
    {
        api::Api::namespaced(self.clone().into(), namespace)
    }

    /// Selects ConfigMaps in one namespace, for example
    /// `client.config_maps("fabric-system").get("fabric-slot").await`.
    #[expect(
        clippy::disallowed_methods,
        reason = "Centralized namespaced API factory"
    )]
    fn config_maps(&self, namespace: &str) -> api::Api<corev1::ConfigMap>
    where
        Self: Clone + Into<kube::Client>,
    {
        api::Api::namespaced(self.clone().into(), namespace)
    }

    /// Selects one namespace with a `&ClaimRef`, `&str` or `Some(namespace)`.
    /// Pass `None` to list or watch claims across all namespaces.
    fn resource_claims<'a>(
        &self,
        namespace: impl Into<Option<&'a str>>,
    ) -> api::Api<resourcev1::ResourceClaim>
    where
        Self: Sized;

    fn resource_slices(&self) -> api::Api<resourcev1::ResourceSlice>;
    fn resource_pool_status_requests(
        &self,
    ) -> api::Api<resourcev1alpha3::ResourcePoolStatusRequest>;
}

#[expect(
    clippy::disallowed_methods,
    reason = "Kubernetes API construction is centralized in this extension trait"
)]
impl KubeClientExt for kube::Client {
    fn nodes(&self) -> api::Api<corev1::Node> {
        api::Api::all(self.clone())
    }

    fn resource_claims<'a>(
        &self,
        namespace: impl Into<Option<&'a str>>,
    ) -> api::Api<resourcev1::ResourceClaim> {
        match namespace.into() {
            Some(namespace) => api::Api::namespaced(self.clone(), namespace),
            None => api::Api::all(self.clone()),
        }
    }

    fn resource_slices(&self) -> api::Api<resourcev1::ResourceSlice> {
        api::Api::all(self.clone())
    }

    fn resource_pool_status_requests(
        &self,
    ) -> api::Api<resourcev1alpha3::ResourcePoolStatusRequest> {
        api::Api::all(self.clone())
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

#[cfg(test)]
mod tests {
    use k8s_device_plugin_test::kube_mock::mock_kube_client;
    use k8s_device_plugin_test::kube_mock::respond;

    use super::*;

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
    async fn config_maps_require_a_namespace() {
        let (client, _handle) = mock_kube_client();
        assert_eq!(
            client.config_maps("fabric-system").resource_url(),
            "/api/v1/namespaces/fabric-system/configmaps"
        );
    }

    #[tokio::test]
    async fn resource_claims_selects_namespace_or_all_namespaces() {
        let (client, _handle) = mock_kube_client();
        let claim = ClaimRef {
            namespace: "workload".into(),
            name: "shared".into(),
            uid: "claim-uid".into(),
        };

        assert_eq!(
            client.resource_claims(None).resource_url(),
            "/apis/resource.k8s.io/v1/resourceclaims"
        );
        for (api, namespace) in [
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
                    devices: Some(resourcev1::DeviceAllocationResult::default()),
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
