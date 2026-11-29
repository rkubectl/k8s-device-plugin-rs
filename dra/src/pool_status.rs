//! Opt-in requests to Kubernetes' pool-status controller. No driver accounting.

use super::*;

const API_VERSION: &str = "resource.k8s.io/v1alpha3";

/// Errors from discovery, processing, or UID-safe request cleanup.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PoolStatusError {
    #[error(
        "ResourcePoolStatusRequest is not served; enable DRAResourcePoolStatus and resource.k8s.io/v1alpha3"
    )]
    Unsupported,
    #[error(transparent)]
    Api(#[from] kube::Error),
    #[error("pool-status request did not complete within {0:?}")]
    Timeout(Duration),
    #[error("pool-status request failed: {reason}: {message}")]
    Failed { reason: String, message: String },
    #[error("pool-status request {0} was replaced")]
    Replaced(String),
    #[error("created pool-status request has no server-assigned name or UID")]
    MissingIdentity,
}

/// Creates explicit, one-shot requests to the optional Kubernetes controller.
///
/// This has no effect on the default node-driver lifecycle. The caller supplies
/// a client with appropriate transport timeouts and create/get/delete access
/// to cluster-scoped ResourcePoolStatusRequests.
#[derive(Clone)]
pub struct PoolStatusClient {
    client: kube::Client,
}

impl fmt::Debug for PoolStatusClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolStatusClient").finish_non_exhaustive()
    }
}

impl PoolStatusClient {
    pub fn new(client: kube::Client) -> Self {
        Self { client }
    }

    /// Discovers the alpha API before creating a generated-name request.
    ///
    /// Keep the returned handle until explicit deletion succeeds. Cancelling
    /// creation after the server accepts it can leave a `dra-pool-status-*`
    /// object; callers must account for ambiguous writes in their own recovery.
    pub async fn create(
        &self,
        spec: resourcev1alpha3::ResourcePoolStatusRequestSpec,
    ) -> Result<PoolStatusQuery, PoolStatusError> {
        let discovery = match self.client.list_api_group_resources(API_VERSION).await {
            Ok(discovery) => discovery,
            Err(kube::Error::Api(error)) if error.code == 404 => {
                return Err(PoolStatusError::Unsupported);
            }
            Err(error) => return Err(error.into()),
        };
        if !discovery
            .resources
            .iter()
            .any(|resource| resource.name == "resourcepoolstatusrequests" && !resource.namespaced)
        {
            return Err(PoolStatusError::Unsupported);
        }
        let api = self.client.resource_pool_status_requests();
        let request = resourcev1alpha3::ResourcePoolStatusRequest {
            metadata: metav1::ObjectMeta {
                generate_name: Some("dra-pool-status-".to_string()),
                ..default()
            },
            spec,
            status: None,
        };
        let pp = api::PostParams::default();
        let mut created = api.create(&pp, &request).await?;
        let metadata = created.metadata_mut();
        let name = metadata.name.take().filter(|name| !name.is_empty());
        let uid = metadata.uid.take().filter(|uid| !uid.is_empty());
        match (name, uid) {
            (Some(name), Some(uid)) => Ok(PoolStatusQuery { api, name, uid }),
            _ => Err(PoolStatusError::MissingIdentity),
        }
    }
}

/// An owned request identity. Waiting never relinquishes ownership.
///
/// Call [`Self::delete`] after success, failure or timeout. Dropping this handle
/// does not spawn cleanup tasks or delete objects. A completed request is an
/// immutable snapshot: create a new request to observe later allocation changes.
#[must_use = "pool-status requests require explicit UID-safe deletion"]
pub struct PoolStatusQuery {
    api: api::Api<resourcev1alpha3::ResourcePoolStatusRequest>,
    name: String,
    uid: String,
}

impl fmt::Debug for PoolStatusQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolStatusQuery")
            .field("name", &self.name)
            .field("uid", &self.uid)
            .finish_non_exhaustive()
    }
}

impl PoolStatusQuery {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Waits for Complete=True or Failed=True, bounding both HTTP reads and
    /// polling sleeps. Returned types follow the application's selected schema;
    /// v1.37 includes optional partition/shareable summaries from the controller.
    /// Missing device counts remain None, including pools with validationError.
    pub async fn wait(
        &self,
        timeout: Duration,
    ) -> Result<resourcev1alpha3::ResourcePoolStatusRequestStatus, PoolStatusError> {
        tokio::time::timeout(timeout, async {
            loop {
                let current = self.api.get(&self.name).await?;
                if current.metadata().uid.as_deref() != Some(self.uid.as_str()) {
                    return Err(PoolStatusError::Replaced(self.name.clone()));
                }
                if let Some(status) = current.status {
                    let conditions = status.conditions.as_deref().unwrap_or_default();
                    if let Some(failed) = conditions
                        .iter()
                        .find(|condition| condition.type_ == "Failed" && condition.status == "True")
                    {
                        return Err(PoolStatusError::Failed {
                            reason: failed.reason.clone(),
                            message: failed.message.clone(),
                        });
                    }
                    if conditions.iter().any(|condition| {
                        condition.type_ == "Complete" && condition.status == "True"
                    }) {
                        return Ok(status);
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
        .await
        .map_err(|_| PoolStatusError::Timeout(timeout))?
    }

    /// Deletes only this UID, atomically refusing any replacement at the same
    /// name. Already absent is success. Other errors retain the handle for retry.
    pub async fn delete(&self) -> Result<(), PoolStatusError> {
        let params = api::DeleteParams::default().preconditions(api::Preconditions {
            uid: Some(self.uid.clone()),
            ..default()
        });
        match self.api.delete(&self.name, &params).await {
            Ok(_) => Ok(()),
            Err(kube::Error::Api(error)) if error.code == 404 => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;
    use serde_json as json;

    use k8s_device_plugin_test::kube_mock::mock_kube_client;
    use k8s_device_plugin_test::kube_mock::not_found;
    use k8s_device_plugin_test::kube_mock::respond;

    use super::*;

    fn discovery() -> metav1::APIResourceList {
        metav1::APIResourceList {
            group_version: API_VERSION.into(),
            resources: vec![metav1::APIResource {
                name: "resourcepoolstatusrequests".into(),
                singular_name: "resourcepoolstatusrequest".into(),
                namespaced: false,
                kind: "ResourcePoolStatusRequest".into(),
                verbs: ["create", "get", "delete"].map(String::from).into(),
                ..default()
            }],
        }
    }

    fn request(
        status: Option<resourcev1alpha3::ResourcePoolStatusRequestStatus>,
    ) -> resourcev1alpha3::ResourcePoolStatusRequest {
        resourcev1alpha3::ResourcePoolStatusRequest {
            metadata: metav1::ObjectMeta {
                name: Some("dra-pool-status-test".into()),
                uid: Some("request-uid".into()),
                ..default()
            },
            spec: resourcev1alpha3::ResourcePoolStatusRequestSpec {
                driver: "dra.example.com".into(),
                ..default()
            },
            status,
        }
    }

    fn status(condition: &str) -> resourcev1alpha3::ResourcePoolStatusRequestStatus {
        resourcev1alpha3::ResourcePoolStatusRequestStatus {
            pool_count: 1,
            conditions: Some(vec![metav1::Condition {
                type_: condition.into(),
                status: "True".into(),
                reason: "Test".into(),
                message: "controller result".into(),
                last_transition_time: metav1::Time("2026-10-23T00:00:00Z".parse().unwrap()),
                observed_generation: None,
            }]),
            pools: Some(vec![resourcev1alpha3::PoolStatus {
                driver: "dra.example.com".into(),
                pool_name: "widget-pool".into(),
                generation: 7,
                validation_error: Some("incomplete publication".into()),
                ..default()
            }]),
        }
    }

    fn query(client: kube::Client) -> PoolStatusQuery {
        PoolStatusQuery {
            api: client.resource_pool_status_requests(),
            name: "dra-pool-status-test".into(),
            uid: "request-uid".into(),
        }
    }

    #[tokio::test]
    async fn discovery_create_complete_and_uid_safe_delete() {
        let (client, mut handle) = mock_kube_client();
        let responder = tokio::spawn(async move {
            let get = respond(&mut handle, 200, &discovery()).await;
            assert_eq!(get.uri().path(), "/apis/resource.k8s.io/v1alpha3");
            let create = respond(&mut handle, 201, &request(None)).await;
            assert_eq!(
                create.uri().path(),
                "/apis/resource.k8s.io/v1alpha3/resourcepoolstatusrequests"
            );
            assert_eq!(create.method(), http::Method::POST);
            let body = json::from_slice::<json::Value>(
                &create.into_body().collect().await.unwrap().to_bytes(),
            )
            .unwrap();
            assert_eq!(body["metadata"]["generateName"], "dra-pool-status-");
            assert!(body["metadata"]["name"].is_null());
            assert_eq!(
                body["spec"],
                json::json!({"driver":"dra.example.com", "poolName":"widget-pool", "limit":1})
            );
            respond(&mut handle, 200, &request(Some(status("Complete")))).await;
            let delete = respond(&mut handle, 200, &request(Some(status("Complete")))).await;
            assert_eq!(delete.method(), http::Method::DELETE);
            let body = json::from_slice::<json::Value>(
                &delete.into_body().collect().await.unwrap().to_bytes(),
            )
            .unwrap();
            assert_eq!(body, json::json!({"preconditions": {"uid": "request-uid"}}));
        });
        #[allow(
            clippy::needless_update,
            reason = "v1.37 adds optional fields that are absent in the v1.36 schema"
        )]
        let spec = resourcev1alpha3::ResourcePoolStatusRequestSpec {
            driver: "dra.example.com".into(),
            pool_name: Some("widget-pool".into()),
            limit: Some(1),
            ..default()
        };
        let query = PoolStatusClient::new(client).create(spec).await.unwrap();
        let status = query.wait(Duration::from_secs(5)).await.unwrap();
        let pool = &status.pools.unwrap()[0];
        assert_eq!(pool.total_devices, None);
        assert_eq!(pool.allocated_devices, None);
        assert_eq!(pool.available_devices, None);
        assert_eq!(
            pool.validation_error.as_deref(),
            Some("incomplete publication")
        );
        query.delete().await.unwrap();
        responder.await.unwrap();
    }

    #[tokio::test]
    async fn unsupported_discovery_never_creates_a_request() {
        for code in [200, 404] {
            let (client, mut handle) = mock_kube_client();
            let responder = tokio::spawn(async move {
                if code == 404 {
                    respond(&mut handle, code, &not_found()).await;
                } else {
                    let mut body = discovery();
                    body.resources.clear();
                    respond(&mut handle, code, &body).await;
                }
            });
            let result = PoolStatusClient::new(client)
                .create(resourcev1alpha3::ResourcePoolStatusRequestSpec::default())
                .await;
            assert!(matches!(result, Err(PoolStatusError::Unsupported)));
            responder.await.unwrap();
        }
    }

    #[tokio::test]
    async fn discovery_forbidden_is_an_api_error() {
        let (client, mut handle) = mock_kube_client();
        let responder = tokio::spawn(async move {
            respond(
                &mut handle,
                403,
                &kube::core::Status::failure("test failure", "Forbidden").with_code(403),
            )
            .await;
        });
        let result = PoolStatusClient::new(client)
            .create(resourcev1alpha3::ResourcePoolStatusRequestSpec::default())
            .await;
        assert!(
            matches!(result, Err(PoolStatusError::Api(kube::Error::Api(error))) if error.code == 403)
        );
        responder.await.unwrap();
    }

    #[tokio::test]
    async fn failed_processing_retains_handle_for_cleanup() {
        let (client, mut handle) = mock_kube_client();
        let responder = tokio::spawn(async move {
            respond(&mut handle, 200, &request(Some(status("Failed")))).await;
            respond(&mut handle, 404, &not_found()).await;
        });
        let query = query(client);
        assert!(matches!(query.wait(Duration::from_secs(5)).await,
            Err(PoolStatusError::Failed { reason, message }) if reason == "Test" && message == "controller result"));
        query.delete().await.unwrap();
        responder.await.unwrap();
    }

    #[tokio::test]
    async fn timeout_bounds_a_stalled_http_read_and_still_allows_cleanup() {
        let (client, mut handle) = mock_kube_client();
        let query = query(client);
        let responder = tokio::spawn(async move {
            let (_get, send) = handle.next_request().await.unwrap();
            // Hold the response beyond the outer wait deadline.
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(send);
            respond(&mut handle, 404, &not_found()).await;
        });
        assert!(matches!(
            query.wait(Duration::from_millis(10)).await,
            Err(PoolStatusError::Timeout(_))
        ));
        query.delete().await.unwrap();
        responder.await.unwrap();
    }

    #[tokio::test]
    async fn replaced_request_is_not_read_as_ours_or_deleted_without_a_uid_guard() {
        let (client, mut handle) = mock_kube_client();
        let responder = tokio::spawn(async move {
            let mut replacement = request(Some(status("Complete")));
            replacement.metadata_mut().uid = Some("replacement-uid".into());
            respond(&mut handle, 200, &replacement).await;
            let delete = respond(
                &mut handle,
                409,
                &kube::core::Status::failure("test failure", "Conflict").with_code(409),
            )
            .await;
            let body = json::from_slice::<json::Value>(
                &delete.into_body().collect().await.unwrap().to_bytes(),
            )
            .unwrap();
            assert_eq!(body["preconditions"]["uid"], "request-uid");
        });
        let query = query(client);
        assert!(matches!(
            query.wait(Duration::from_secs(5)).await,
            Err(PoolStatusError::Replaced(_))
        ));
        assert!(
            matches!(query.delete().await, Err(PoolStatusError::Api(kube::Error::Api(error))) if error.code == 409)
        );
        responder.await.unwrap();
    }
}
