use kube::client;

use k8s_device_plugin_test::kube_mock::allocated_claim_status;
use k8s_device_plugin_test::kube_mock::mock_kube_client;
use k8s_device_plugin_test::kube_mock::resource_claim;
use k8s_device_plugin_test::kube_mock::resource_claim_json;

use super::*;

fn mock_resolver() -> (
    ClaimResolver,
    k8s_device_plugin_test::kube_mock::MockKubeHandle,
) {
    let (client, handle) = mock_kube_client();
    (
        ClaimResolver::new(client, "example.com".parse().unwrap()),
        handle,
    )
}

/// Waits for the next request on `handle` and responds with `body`, run as
/// its own task so it can proceed concurrently with the `resolve` call that
/// triggers the request -- `next_request` would otherwise deadlock waiting
/// for a request that only gets sent once `resolve` is polled.
fn respond_once(
    mut handle: k8s_device_plugin_test::kube_mock::MockKubeHandle,
    body: impl serde::Serialize,
) -> task::JoinHandle<http::Request<client::Body>> {
    let bytes = json::to_vec(&body).expect("serialize response body");
    tokio::spawn(async move {
        let (request, send) = handle.next_request().await.expect("request sent");
        send.send_response(http::Response::new(client::Body::from(bytes)));
        request
    })
}

#[tokio::test]
async fn resolve_returns_resolved_claim_for_allocated_claim() {
    let (resolver, handle) = mock_resolver();
    let claim_ref = ClaimRef {
        namespace: "tenant-a".to_string(),
        uid: "claim-uid-0".to_string(),
        name: "my-claim".to_string(),
    };
    let body = resource_claim(
        "my-claim",
        "tenant-a",
        "claim-uid-0",
        Some(allocated_claim_status(
            "example.com",
            "node-0",
            "widget-0",
            "req-0",
        )),
    );
    let server = respond_once(handle, body);

    let resolved = resolver
        .resolve(&claim_ref)
        .await
        .expect("resolve succeeds");
    let request = server.await.expect("server task completes");

    assert_eq!(request.method(), http::Method::GET);
    assert_eq!(
        request.uri().path(),
        "/apis/resource.k8s.io/v1/namespaces/tenant-a/resourceclaims/my-claim"
    );
    assert_eq!(resolved.claim, claim_ref);
    assert_eq!(resolved.devices.len(), 1);
    assert_eq!(resolved.devices[0].pool_name.as_str(), "node-0");
    assert_eq!(resolved.devices[0].device_name.as_str(), "widget-0");
    assert_eq!(resolved.devices[0].request_name, Some("req-0".to_string()));
    assert_eq!(resolved.devices[0].opaque_configs().len(), 0);
}

#[tokio::test]
async fn resolve_scopes_opaque_configs_to_the_driver_and_each_allocation_request() {
    let (resolver, handle) = mock_resolver();
    let claim_ref = ClaimRef {
        namespace: "default".into(),
        uid: "claim-uid".into(),
        name: "claim".into(),
    };
    let config = |source: &str, requests: &[&str], driver: &str, profile: &str| {
        json::json!({
            "source": source,
            "requests": requests,
            "opaque": { "driver": driver, "parameters": { "profile": profile } }
        })
    };
    let default = json::json!({
        "source": "FromClass",
        "opaque": {"driver": "example.com", "parameters": {"profile": "default"}}
    });
    let exact = config(
        "FromClaim",
        &["widget/preferred"],
        "example.com",
        "test-profile-do-not-log",
    );
    let parent = config("FromClass", &["widget"], "example.com", "parent");
    let wildcard = config("FromClaim", &[], "example.com", "wildcard");
    let ordinary = config("FromClaim", &["ordinary"], "example.com", "ordinary");
    let body = resource_claim_json(
        "claim",
        "default",
        "claim-uid",
        json::json!({
            "allocation": {
                "devices": {
                    "results": [
                        {
                            "driver": "example.com",
                            "pool": "pool",
                            "device": "widget-0",
                            "request": "widget/preferred"
                        },
                        {
                            "driver": "example.com",
                            "pool": "pool",
                            "device": "widget-1",
                            "request": "ordinary"
                        },
                        {
                            "driver": "example.com",
                            "pool": "pool",
                            "device": "widget-2",
                            "request": ""
                        },
                        {
                            "driver": "foreign.example.com",
                            "pool": "pool",
                            "device": "widget-3",
                            "request": "widget/preferred"
                        },
                        {
                            "driver": "Example.com",
                            "pool": "pool",
                            "device": "widget-4",
                            "request": "widget/preferred"
                        }
                    ],
                    "config": [
                        default,
                        exact,
                        config("FromClass", &["widget/other"], "example.com", "wrong-subrequest"),
                        config("FromClaim", &[], "foreign.example.com", "wrong-driver"),
                        config("FromClaim", &[], "Example.com", "different-case"),
                        parent,
                        wildcard,
                        ordinary
                    ]
                }
            }
        }),
    );
    let server = respond_once(handle, body);
    let resolved = resolver.resolve(&claim_ref).await.unwrap();
    server.await.unwrap();

    let [preferred, other, unnamed] = resolved.devices.as_slice() else {
        panic!("expected only the three local allocation results");
    };
    let delivered = |device: &AllocatedDevice| {
        json::to_value(device.opaque_configs().collect::<Vec<_>>()).unwrap()
    };
    assert_eq!(
        delivered(preferred),
        json::json!([default, exact, parent, wildcard])
    );
    assert_eq!(delivered(other), json::json!([default, wildcard, ordinary]));
    assert_eq!(delivered(unnamed), json::json!([default, wildcard]));
    assert!(!format!("{resolved:?}").contains("test-profile-do-not-log"));
}

#[tokio::test]
async fn resolve_preserves_tolerations_and_admin_access_per_device() {
    let (resolver, handle) = mock_resolver();
    let claim_ref = ClaimRef {
        namespace: "default".into(),
        uid: "claim-uid".into(),
        name: "claim".into(),
    };
    let status = json::json!({
        "allocation": {
            "devices": {
                "results": [
                    {
                        "driver": "foreign.example.com",
                        "pool": "pool",
                        "device": "widget-0",
                        "request": "diagnostics/preferred",
                        "tolerations": [{ "key": "example.com/foreign", "operator": "Exists" }]
                    },
                    {
                        "driver": "example.com",
                        "pool": "pool",
                        "device": "widget-0",
                        "request": "diagnostics/preferred",
                        "adminAccess": true,
                        "tolerations": [
                            {
                                "key": "example.com/maintenance",
                                "operator": "Equal",
                                "value": "scheduled",
                                "effect": "NoExecute",
                                "tolerationSeconds": 30
                            },
                            { "operator": "Exists" }
                        ]
                    },
                    {
                        "driver": "example.com",
                        "pool": "pool",
                        "device": "widget-1",
                        "request": "ordinary"
                    },
                    {
                        "driver": "example.com",
                        "pool": "pool",
                        "device": "widget-2",
                        "request": "ordinary",
                        "adminAccess": false,
                        "tolerations": []
                    }
                ]
            }
        }
    });
    let server = respond_once(
        handle,
        resource_claim_json("claim", "default", "claim-uid", status),
    );

    let resolved = resolver.resolve(&claim_ref).await.unwrap();
    server.await.unwrap();

    let [diagnostic, omitted, empty] = resolved.devices.as_slice() else {
        panic!("expected only the three local allocation results");
    };
    assert_eq!(diagnostic.device_name.as_str(), "widget-0");
    assert!(diagnostic.admin_access());
    assert_eq!(
        diagnostic.request_name.as_deref(),
        Some("diagnostics/preferred")
    );
    let [maintenance, wildcard] = diagnostic.tolerations() else {
        panic!("expected exactly the two local tolerations");
    };
    assert_eq!(maintenance.key.as_deref(), Some("example.com/maintenance"));
    assert_eq!(maintenance.operator.as_deref(), Some("Equal"));
    assert_eq!(maintenance.value.as_deref(), Some("scheduled"));
    assert_eq!(maintenance.effect.as_deref(), Some("NoExecute"));
    assert_eq!(maintenance.toleration_seconds, Some(30));
    assert_eq!(wildcard.operator.as_deref(), Some("Exists"));
    assert_eq!(wildcard.key, None);
    assert_eq!(wildcard.value, None);
    assert_eq!(wildcard.effect, None);
    assert_eq!(wildcard.toleration_seconds, None);
    assert_eq!(omitted.device_name.as_str(), "widget-1");
    assert!(!omitted.admin_access());
    assert!(omitted.tolerations().is_empty());
    assert_eq!(empty.device_name.as_str(), "widget-2");
    assert!(!empty.admin_access());
    assert!(empty.tolerations().is_empty());
}

#[tokio::test]
async fn resolve_detects_uid_mismatch() {
    let (resolver, handle) = mock_resolver();
    let claim_ref = ClaimRef {
        namespace: "default".to_string(),
        uid: "expected-uid".to_string(),
        name: "my-claim".to_string(),
    };
    let body = resource_claim(
        "my-claim",
        "default",
        "different-uid",
        Some(allocated_claim_status(
            "example.com",
            "node-0",
            "widget-0",
            "req-0",
        )),
    );
    let server = respond_once(handle, body);

    let err = resolver
        .resolve(&claim_ref)
        .await
        .expect_err("uid mismatch must be rejected");
    server.await.expect("server task completes");

    assert!(matches!(err, PrepareError::ResolutionFailed(_)));
    assert!(err.to_string().contains("uid mismatch"));
}

#[tokio::test]
async fn resolve_rejects_claim_without_allocation() {
    let (resolver, handle) = mock_resolver();
    let claim_ref = ClaimRef {
        namespace: "default".to_string(),
        uid: "claim-uid-0".to_string(),
        name: "my-claim".to_string(),
    };
    let body = resource_claim("my-claim", "default", "claim-uid-0", None);
    let server = respond_once(handle, body);

    let err = resolver
        .resolve(&claim_ref)
        .await
        .expect_err("unallocated claim must be rejected");
    server.await.expect("server task completes");

    assert_eq!(err, PrepareError::ClaimNotAllocated(claim_ref));
}

#[tokio::test]
async fn resolve_all_resolves_a_batch_concurrently() {
    let (resolver, mut handle) = mock_resolver();
    let claim_refs = vec![
        ClaimRef {
            namespace: "default".to_string(),
            uid: "uid-a".to_string(),
            name: "claim-a".to_string(),
        },
        ClaimRef {
            namespace: "default".to_string(),
            uid: "uid-b".to_string(),
            name: "claim-b".to_string(),
        },
    ];

    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (request, send) = handle.next_request().await.expect("request sent");
            let path = request.uri().path().to_string();
            let (name, uid, pool) = if path.contains("claim-a") {
                ("claim-a", "uid-a", "node-0")
            } else {
                ("claim-b", "uid-b", "node-1")
            };
            let body = resource_claim(
                name,
                "default",
                uid,
                Some(allocated_claim_status(
                    "example.com",
                    pool,
                    "widget-0",
                    "req-0",
                )),
            );
            let bytes = json::to_vec(&body).expect("serialize response body");
            send.send_response(http::Response::new(client::Body::from(bytes)));
        }
    });

    let results = resolver.resolve_all(&claim_refs).await;
    server.await.expect("server task completes");

    assert_eq!(results.len(), 2);
    for (claim_ref, result) in &results {
        let resolved = result.as_ref().expect("resolve succeeds");
        let expected_pool = if claim_ref.name == "claim-a" {
            "node-0"
        } else {
            "node-1"
        };
        assert_eq!(resolved.devices[0].pool_name.as_str(), expected_pool);
    }
}

#[tokio::test]
async fn resolve_retries_a_transient_api_failure() {
    let (resolver, mut handle) = mock_resolver();
    let resolver = resolver.with_retry_policy(2, Duration::ZERO);
    let claim_ref = ClaimRef {
        namespace: "default".to_string(),
        uid: "claim-uid-0".to_string(),
        name: "my-claim".to_string(),
    };
    let expected = resource_claim(
        "my-claim",
        "default",
        "claim-uid-0",
        Some(allocated_claim_status(
            "example.com",
            "pool-0",
            "widget-0",
            "req-0",
        )),
    );

    let server = tokio::spawn(async move {
        let (first, send) = handle.next_request().await.expect("first request sent");
        assert_eq!(first.method(), http::Method::GET);
        send.send_response(
            http::Response::builder()
                .status(500)
                .body(client::Body::from(
                    json::to_vec(
                        &kube::core::Status::failure("test failure", "InternalError")
                            .with_code(500),
                    )
                    .expect("serialize error status"),
                ))
                .expect("build error response"),
        );

        let (second, send) = handle.next_request().await.expect("retry request sent");
        assert_eq!(second.method(), http::Method::GET);
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&expected).expect("serialize resolved claim"),
        )));
    });

    let resolved = resolver.resolve(&claim_ref).await.expect("retry succeeds");
    server.await.expect("server task completes");
    assert_eq!(resolved.devices[0].pool_name.as_str(), "pool-0");
}

#[tokio::test]
async fn resolve_all_honors_the_concurrency_bound_and_request_order() {
    let (resolver, mut handle) = mock_resolver();
    let resolver = resolver.with_max_concurrent_resolves(1);
    let claim_refs = vec![
        ClaimRef {
            namespace: "default".to_string(),
            uid: "uid-a".to_string(),
            name: "claim-a".to_string(),
        },
        ClaimRef {
            namespace: "default".to_string(),
            uid: "uid-b".to_string(),
            name: "claim-b".to_string(),
        },
    ];
    let resolve = tokio::spawn(async move { resolver.resolve_all(&claim_refs).await });

    let (first, send) = handle.next_request().await.expect("first request sent");
    assert!(first.uri().path().contains("claim-a"));
    let second_before_first_response =
        tokio::time::timeout(Duration::from_millis(20), handle.next_request()).await;
    assert!(
        second_before_first_response.is_err(),
        "the configured bound must prevent a second in-flight request"
    );
    send.send_response(http::Response::new(client::Body::from(
        json::to_vec(&resource_claim(
            "claim-a",
            "default",
            "uid-a",
            Some(allocated_claim_status(
                "example.com",
                "pool-a",
                "widget-0",
                "req-0",
            )),
        ))
        .expect("serialize first claim"),
    )));

    let (second, send) = handle.next_request().await.expect("second request sent");
    assert!(second.uri().path().contains("claim-b"));
    send.send_response(http::Response::new(client::Body::from(
        json::to_vec(&resource_claim(
            "claim-b",
            "default",
            "uid-b",
            Some(allocated_claim_status(
                "example.com",
                "pool-b",
                "widget-0",
                "req-0",
            )),
        ))
        .expect("serialize second claim"),
    )));

    let results = resolve.await.expect("resolution task completes");
    assert_eq!(results[0].0.name, "claim-a");
    assert_eq!(results[1].0.name, "claim-b");
}

#[tokio::test]
async fn resolve_retries_only_transient_http_errors_and_respects_attempt_limit() {
    for (code, attempts) in [
        (401, 1),
        (403, 1),
        (404, 1),
        (422, 1),
        (408, 3),
        (429, 3),
        (500, 3),
        (503, 3),
    ] {
        let (resolver, mut handle) = mock_resolver();
        let resolver = resolver.with_retry_policy(3, Duration::ZERO);
        let server = tokio::spawn(async move {
            for _ in 0..attempts {
                let (_request, send) = handle.next_request().await.expect("expected attempt");
                send.send_response(
                    http::Response::builder()
                        .status(code)
                        .body(client::Body::from(
                            json::to_vec(
                                &kube::core::Status::failure("test failure", "TestError")
                                    .with_code(code),
                            )
                            .expect("serialize error"),
                        ))
                        .expect("error response"),
                );
            }
            handle
        });
        let claim = ClaimRef {
            namespace: "default".into(),
            name: "claim".into(),
            uid: "uid".into(),
        };
        let error = tokio::time::timeout(Duration::from_secs(1), resolver.resolve(&claim))
            .await
            .expect("resolution terminates without further requests")
            .expect_err("API failure");
        assert!(
            error
                .to_string()
                .contains(&format!("after {attempts} attempt(s)")),
            "{error}"
        );
        let mut handle = server.await.expect("server finishes");
        assert!(
            tokio::time::timeout(Duration::from_millis(20), handle.next_request())
                .await
                .is_err()
        );
    }
}

#[test]
fn retry_classification_excludes_decoding_and_permanent_io_errors() {
    let decode_error =
        json::from_str::<resourcev1::ResourceClaim>("invalid").expect_err("invalid JSON");
    assert!(!is_transient_read_error(&kube::Error::SerdeError(
        decode_error
    )));
    for (kind, retry) in [
        (io::ErrorKind::TimedOut, true),
        (io::ErrorKind::ConnectionReset, true),
        (io::ErrorKind::ConnectionRefused, true),
        (io::ErrorKind::PermissionDenied, false),
        (io::ErrorKind::InvalidInput, false),
    ] {
        assert_eq!(
            is_transient_read_error(&kube::Error::Service(Box::new(io::Error::from(kind)))),
            retry
        );
    }
}

#[tokio::test]
async fn resolve_filters_foreign_allocations_and_rejects_only_local_shares() {
    for local_share in [false, true] {
        let (resolver, handle) = mock_resolver();
        let reference = ClaimRef {
            namespace: "default".into(),
            name: "claim".into(),
            uid: "uid".into(),
        };
        let mut status = allocated_claim_status("example.com", "pool", "device", "a/fast");
        let results = status
            .allocation
            .as_mut()
            .unwrap()
            .devices
            .as_mut()
            .unwrap()
            .results
            .as_mut()
            .unwrap();
        results[0].share_id = local_share.then(|| "local-share".into());
        let mut foreign = results[0].clone();
        foreign.driver = "foreign.example.com".into();
        foreign.share_id = Some("foreign-share".into());
        results.insert(0, foreign);
        let server = respond_once(
            handle,
            resource_claim("claim", "default", "uid", Some(status)),
        );
        let result = resolver.resolve(&reference).await;
        server.await.unwrap();
        if local_share {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("does not yet support device share IDs")
            );
        } else {
            let resolved = result.unwrap();
            assert_eq!(resolved.devices.len(), 1);
            assert_eq!(resolved.devices[0].request_name.as_deref(), Some("a/fast"));
        }
    }
}

#[tokio::test]
async fn malformed_local_identities_are_isolated_and_foreign_data_is_ignored() {
    for malformed_pool in [true, false] {
        let (resolver, mut handle) = mock_resolver();
        let refs = [
            ClaimRef {
                namespace: "default".into(),
                name: "bad".into(),
                uid: "uid-bad".into(),
            },
            ClaimRef {
                namespace: "default".into(),
                name: "good".into(),
                uid: "uid-good".into(),
            },
        ];
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (request, send) = handle.next_request().await.unwrap();
                let bad = request.uri().path().ends_with("/bad");
                let name = if bad { "bad" } else { "good" };
                let uid = if bad { "uid-bad" } else { "uid-good" };
                let mut status = allocated_claim_status("example.com", "pool", "device", "request");
                let results = status
                    .allocation
                    .as_mut()
                    .unwrap()
                    .devices
                    .as_mut()
                    .unwrap()
                    .results
                    .as_mut()
                    .unwrap();
                if bad {
                    if malformed_pool {
                        results[0].pool = "bad//pool".into();
                    } else {
                        results[0].device = "Bad.Device".into();
                    }
                } else {
                    let mut foreign = results[0].clone();
                    foreign.driver = "foreign.example".into();
                    foreign.pool = "bad//pool".into();
                    foreign.device = "Bad.Device".into();
                    foreign.share_id = Some("foreign-share".into());
                    results.push(foreign);
                }
                let body = resource_claim(name, "default", uid, Some(status));
                send.send_response(http::Response::new(client::Body::from(
                    json::to_vec(&body).unwrap(),
                )));
            }
        });
        let results = resolver.resolve_all(&refs).await;
        server.await.unwrap();
        assert_eq!(results[0].0, refs[0]);
        assert!(if malformed_pool {
            matches!(results[0].1, Err(PrepareError::InvalidAllocatedPool(_)))
        } else {
            matches!(results[0].1, Err(PrepareError::InvalidAllocatedDevice(_)))
        });
        assert_eq!(results[1].0, refs[1]);
        assert_eq!(results[1].1.as_ref().unwrap().devices.len(), 1);
    }
}

#[tokio::test]
async fn local_share_rejection_precedes_malformed_identity() {
    let (resolver, handle) = mock_resolver();
    let reference = ClaimRef {
        namespace: "default".into(),
        name: "claim".into(),
        uid: "uid".into(),
    };
    let mut status = allocated_claim_status("example.com", "bad//pool", "Bad.Device", "request");
    let results = status
        .allocation
        .as_mut()
        .unwrap()
        .devices
        .as_mut()
        .unwrap()
        .results
        .as_mut()
        .unwrap();
    results.push(resourcev1::DeviceRequestAllocationResult {
        driver: "example.com".into(),
        pool: "pool".into(),
        device: "widget".into(),
        request: "request".into(),
        share_id: Some("share".into()),
        ..default()
    });
    let server = respond_once(
        handle,
        resource_claim("claim", "default", "uid", Some(status)),
    );
    let error = resolver.resolve(&reference).await.unwrap_err();
    server.await.unwrap();
    assert!(
        matches!(&error, PrepareError::ResolutionFailed(message) if message.contains("share IDs"))
    );
}
