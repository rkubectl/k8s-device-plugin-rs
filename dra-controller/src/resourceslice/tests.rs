use http_body_util::BodyExt;
use kube::client;
use tokio::time::Instant;
use tracing::Level;

use k8s_device_plugin_dra_core::AttributeValue;
use k8s_device_plugin_dra_core::DeviceTaint;
use k8s_device_plugin_dra_core::DeviceTaintEffect;
use k8s_device_plugin_dra_core::Quantity;
use k8s_device_plugin_test::capture::CapturedEvents;
use k8s_device_plugin_test::kube_mock::MockKubeHandle;
use k8s_device_plugin_test::kube_mock::device;
use k8s_device_plugin_test::kube_mock::mock_kube_client;
use k8s_device_plugin_test::kube_mock::node;
use k8s_device_plugin_test::kube_mock::resource_slice;
use k8s_device_plugin_test::kube_mock::respond;

use super::*;

mod cluster;
mod counters;

fn assert_publications(captured: &CapturedEvents, expected: &[&str]) {
    let events = captured.events();
    let summaries = events
        .iter()
        .filter(|(_, fields)| fields.contains("message=ResourceSlice publication"))
        .collect::<Vec<_>>();
    assert_eq!(summaries.len(), expected.len(), "{summaries:?}");
    for ((level, fields), expected) in summaries.into_iter().zip(expected) {
        assert_eq!(*level, Level::DEBUG);
        let tokens = fields.split_whitespace().collect::<BTreeSet<_>>();
        for field in ["driver=\"example.com\"", "node=\"node-0\""]
            .into_iter()
            .chain(expected.split_whitespace())
        {
            assert!(tokens.contains(field), "missing {field} in {fields}");
        }
    }
}

const POOL_SLICES: [&str; 2] = [
    "00000-example.com-node-0-908ab3b00bbdb582",
    "00001-example.com-node-0-908ab3b00bbdb582",
];
const PADDED_SLICES: [&str; 2] = [
    "slice-00000000000000000000-example-com-node-0--908ab3b00bbdb582",
    "slice-00000000000000000001-example-com-node-0--908ab3b00bbdb582",
];

#[test]
fn owned_device_conversion_preserves_typed_attributes_and_capacity() {
    let device = PoolDevice::new("widget-0".parse().unwrap())
        .attribute("model", "widget")
        .attribute("count", 7)
        .attribute("enabled", true)
        .attribute("firmware", AttributeValue::version("1.2.3"))
        .capacity("memory", Quantity::from(4096));
    let wire = resourcev1::Device::from(device);
    assert_eq!(
        json::to_value(wire).unwrap(),
        json::json!({
            "name": "widget-0",
            "attributes": {
                "model": {"string": "widget"},
                "count": {"int": 7},
                "enabled": {"bool": true},
                "firmware": {"version": "1.2.3"}
            },
            "capacity": {"memory": {"value": "4096"}}
        })
    );
}

#[test]
fn owned_device_conversion_omits_empty_optional_maps() {
    let wire = resourcev1::Device::from(PoolDevice::new("widget-0".parse().unwrap()));
    assert_eq!(
        json::to_value(wire).unwrap(),
        json::json!({"name": "widget-0"})
    );
}

struct StaticPool(BTreeMap<PoolName, Vec<PoolDevice>>);

#[async_trait::async_trait]
impl ResourcePool for StaticPool {
    async fn devices(&self) -> BTreeMap<PoolName, Vec<PoolDevice>> {
        self.0.clone()
    }
}

fn one_pool(pool_name: &str, devices: Vec<PoolDevice>) -> StaticPool {
    StaticPool(BTreeMap::from([(pool_name.parse().unwrap(), devices)]))
}

fn mock_publisher(
    resource_pool: impl ResourcePool + 'static,
) -> (ResourceSlicePublisher, MockKubeHandle) {
    let (client, handle) = mock_kube_client();
    let publisher = ResourceSlicePublisher::new(
        client,
        "example.com".parse().unwrap(),
        "node-0".parse().unwrap(),
        resource_pool,
    );
    (publisher, handle)
}

fn resource_slice_list(
    items: Vec<resourcev1::ResourceSlice>,
) -> k8s_openapi::List<resourcev1::ResourceSlice> {
    k8s_openapi::List { items, ..default() }
}

fn owned_slice(
    name: &str,
    generation: i64,
    pool_name: &str,
    slice_count: i64,
    devices: Vec<resourcev1::Device>,
) -> resourcev1::ResourceSlice {
    let mut slice = resource_slice(
        name,
        "example.com",
        "node-0",
        generation,
        pool_name,
        devices,
    );
    slice.spec.pool.resource_slice_count = slice_count;
    let metadata = slice.metadata_mut();
    metadata.uid = Some(format!("uid-{name}"));
    metadata.resource_version = Some("7".into());
    metadata.owner_references = Some(vec![metav1::OwnerReference {
        api_version: "v1".into(),
        kind: "Node".into(),
        name: "node-0".into(),
        uid: "node-uid-0".into(),
        controller: Some(true),
        ..default()
    }]);
    slice
}

fn widgets(count: usize) -> Vec<PoolDevice> {
    (0..count)
        .map(|index| PoolDevice::new(format!("widget-{index:03}").parse().unwrap()))
        .collect()
}

async fn reply_to_write(
    handle: &mut MockKubeHandle,
    method: http::Method,
) -> resourcev1::ResourceSlice {
    reply_to_write_with(handle, method, |_| {}).await
}

async fn reply_to_write_with(
    handle: &mut MockKubeHandle,
    method: http::Method,
    change: impl FnOnce(&mut resourcev1::ResourceSliceSpec),
) -> resourcev1::ResourceSlice {
    let (request, send) = tokio::time::timeout(Duration::from_secs(2), handle.next_request())
        .await
        .expect("slice write before timeout")
        .expect("slice write");
    assert_eq!(request.method(), method);
    assert!(!request.uri().query().unwrap_or_default().contains("dryRun"));
    let bytes = request.into_body().collect().await.unwrap().to_bytes();
    let mut slice = json::from_slice::<resourcev1::ResourceSlice>(&bytes).unwrap();
    let metadata = slice.metadata_mut();
    metadata.uid = Some(format!("uid-{}", metadata.name.as_deref().unwrap()));
    metadata.resource_version = Some("8".into());
    change(&mut slice.spec);
    send.send_response(http::Response::new(client::Body::from(
        json::to_vec(&slice).unwrap(),
    )));
    slice
}

#[tokio::test(start_paused = true)]
async fn dropped_constraints_block_initial_readiness_until_a_successful_retry() {
    let (publisher, mut handle) = inventory_publisher(vec![constrained_widget()]);
    // Poll twice before the dry-run probe is due.
    let publisher = publisher.with_poll_interval(Duration::from_secs(5));
    let ready = Arc::new(AtomicBool::new(false));
    let task = tokio::spawn(publisher.run(Some(ready.clone())));
    let owner = node("node-0", "node-uid-0");
    respond(&mut handle, 200, &owner).await;
    respond(&mut handle, 200, &resource_slice_list(vec![])).await;
    let stored = reply_to_write_with(&mut handle, http::Method::POST, |spec| {
        spec.devices = Some(vec![device("widget-0")]);
    })
    .await;
    let mut listed = resource_slice_list(vec![stored]);
    for _ in 0..2 {
        let req = respond(&mut handle, 200, &owner).await;
        assert_eq!(req.method(), http::Method::GET);
        assert!(!ready.load(Ordering::Relaxed));
        respond(&mut handle, 200, &listed).await;
    }
    // A new resource version allows a fresh attempt.
    listed.items[0].metadata_mut().resource_version = Some("9".into());
    let req = respond(&mut handle, 200, &owner).await;
    assert_eq!(req.method(), http::Method::GET);
    assert!(!ready.load(Ordering::Relaxed));
    respond(&mut handle, 200, &listed).await;
    let fixed = reply_to_write(&mut handle, http::Method::PUT).await;
    let widget = &fixed.spec.devices.unwrap()[0];
    assert!(widget.taints.is_some());
    assert!(widget.binding_conditions.is_some());
    assert!(widget.binding_failure_conditions.is_some());
    assert_eq!(widget.binds_to_node, Some(true));
    let req = respond(&mut handle, 200, &owner).await;
    assert_eq!(req.method(), http::Method::GET);
    assert!(ready.load(Ordering::Relaxed));
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn dropped_fields_on_replace_require_a_successful_dry_run_before_retry() {
    let captured = CapturedEvents::default();
    let _guard = captured.install();
    let (publisher, mut handle) = inventory_publisher(vec![constrained_widget()]);
    let owner = node("node-0", "node-uid-0");
    let script = async {
        let current = owned_slice(POOL_SLICES[0], 4, "pool-0", 1, vec![device("widget-0")]);
        let legacy = owned_slice("legacy", 3, "pool-0", 1, vec![device("old")]);
        respond(&mut handle, 200, &owner).await;
        respond(
            &mut handle,
            200,
            &resource_slice_list(vec![current, legacy.clone()]),
        )
        .await;
        let stored = reply_to_write_with(&mut handle, http::Method::PUT, |spec| {
            assert_eq!(spec.pool.generation, 5);
            spec.devices = Some(vec![device("widget-0")]);
        })
        .await;
        let listed = resource_slice_list(vec![stored, legacy]);
        for supported in [false, true] {
            assert_eq!(
                respond(&mut handle, 200, &owner).await.method(),
                http::Method::GET
            );
            respond(&mut handle, 200, &listed).await;
            let (probe, send) = handle.next_request().await.unwrap();
            assert_eq!(probe.method(), http::Method::PUT);
            assert!(probe.uri().query().unwrap().contains("dryRun=All"));
            let mut body = request_body_json(probe).await;
            assert_eq!(body["metadata"]["resourceVersion"], "8");
            assert_eq!(body["spec"]["pool"]["generation"], 6);
            assert_eq!(body["spec"]["devices"][0]["bindsToNode"], true);
            if !supported {
                body["spec"]["devices"] = json::json!([{"name": "widget-0"}]);
            }
            send.send_response(http::Response::new(client::Body::from(
                json::to_vec(&body).unwrap(),
            )));
        }
        let saved = reply_to_write(&mut handle, http::Method::PUT).await;
        assert_eq!(saved.spec.pool.generation, 6);
        let delete = respond(&mut handle, 200, &listed.items[1]).await;
        assert_eq!(delete.method(), http::Method::DELETE);
        assert!(delete.uri().path().ends_with("/legacy"));
    };
    let work = async {
        for _ in 0..2 {
            let error = publisher.publish_once().await.unwrap_err().to_string();
            for field in [
                "pool-0",
                POOL_SLICES[0],
                "taints",
                "bindingConditions",
                "bindingFailureConditions",
                "bindsToNode",
            ] {
                assert!(error.contains(field), "{error}");
            }
            tokio::time::advance(DEFAULT_RETRY_MAX_DELAY).await;
        }
        publisher.publish_once().await.unwrap();
    };
    tokio::pin!(script, work);
    tokio::time::timeout(Duration::from_secs(90), async {
        tokio::join!(script, work)
    })
    .await
    .unwrap();
    assert_publications(
        &captured,
        &[
            "created=0 updated=1 deleted=0 failures=1 unchanged=false",
            "created=0 updated=0 deleted=0 failures=1 unchanged=false",
            "created=0 updated=1 deleted=1 failures=0 unchanged=false",
        ],
    );
}

async fn request_body_json(request: http::Request<client::Body>) -> json::Value {
    let bytes = request
        .into_body()
        .collect()
        .await
        .expect("collect request body")
        .to_bytes();
    json::from_slice(&bytes).expect("request body is valid JSON")
}

#[tokio::test]
async fn publish_once_creates_slice_when_absent() {
    let (publisher, mut handle) = mock_publisher(one_pool(
        "pool-0",
        vec![
            PoolDevice::new("widget-0".parse().unwrap())
                .attribute("model", "local")
                .attribute("vendor.example.com/model", "foreign")
                .capacity("memory", Quantity::from(1))
                .capacity("example.com.vendor/memory", Quantity::from(2)),
        ],
    ));

    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let list = respond(&mut handle, 200, &resource_slice_list(vec![])).await;
        assert_eq!(list.method(), http::Method::GET);
        assert!(
            list.uri()
                .query()
                .is_some_and(|query| query.contains("fieldSelector="))
        );

        let (create_request, send) = handle.next_request().await.expect("create request sent");
        assert_eq!(create_request.method(), http::Method::POST);
        let body = request_body_json(create_request).await;
        assert_eq!(body["spec"]["driver"], "example.com");
        assert_eq!(body["spec"]["nodeName"], "node-0");
        assert_eq!(body["spec"]["pool"]["name"], "pool-0");
        assert_eq!(body["spec"]["pool"]["generation"], 1);
        assert_eq!(body["spec"]["pool"]["resourceSliceCount"], 1);
        let widget = &body["spec"]["devices"][0];
        assert_eq!(widget["name"], "widget-0");
        assert_eq!(widget["attributes"]["model"]["string"], "local");
        assert_eq!(
            widget["attributes"]["vendor.example.com/model"]["string"],
            "foreign"
        );
        assert_eq!(widget["capacity"]["memory"]["value"], "1");
        assert_eq!(
            widget["capacity"]["example.com.vendor/memory"]["value"],
            "2"
        );
        let owner = &body["metadata"]["ownerReferences"][0];
        assert_eq!(owner["uid"], "node-uid-0");
        assert_eq!(owner["controller"], true);
        assert!(owner.get("blockOwnerDeletion").is_none());
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&body).expect("serialize created slice"),
        )));
    };

    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.expect("publish_once succeeds");
}

#[tokio::test(start_paused = true)]
async fn self_qualified_keys_reject_the_entire_pool_before_any_write() {
    let widget = PoolDevice::new("widget-999".parse().unwrap());
    let attribute = widget.clone().attribute("example.com/model", "a");
    let capacity = widget.capacity("example.com/memory", Quantity::from(1));
    for (invalid, kind, key) in [
        (attribute.clone(), "attribute", "model"),
        (attribute.attribute("model", "b"), "attribute", "model"),
        (capacity.clone(), "capacity", "memory"),
        (
            capacity.capacity("memory", Quantity::from(2)),
            "capacity",
            "memory",
        ),
    ] {
        // The invalid device would go in the second slice.
        let mut devices = widgets(MAX_DEVICES_PER_SLICE);
        devices.push(invalid);
        let (publisher, mut handle) = mock_publisher(StaticPool(BTreeMap::from([
            ("bad".parse().unwrap(), devices),
            ("healthy".parse().unwrap(), widgets(1)),
        ])));
        let script = async {
            respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
            let old = owned_slice("bad-old", 1, "bad", 1, vec![device("old")]);
            respond(&mut handle, 200, &resource_slice_list(vec![old])).await;
            let created = reply_to_write(&mut handle, http::Method::POST).await;
            assert_eq!(created.spec.pool.name, "healthy");
            assert!(
                tokio::time::timeout(Duration::from_millis(50), handle.next_request())
                    .await
                    .is_err()
            );
        };
        let (_, result) = tokio::join!(script, publisher.publish_once());
        let kube::Error::Api(status) = result.unwrap_err() else {
            panic!("expected a pool validation error");
        };
        assert!(status.is_invalid());
        assert_eq!(status.code, 422);
        assert_eq!(
            status.message,
            format!(
                "ResourcePool bad device widget-999 has {kind} key \"example.com/{key}\". \
                 Use \"{key}\" because the driver domain is implicit"
            )
        );
    }
}

#[tokio::test]
async fn publish_once_is_a_noop_when_existing_pool_is_complete() {
    let captured = CapturedEvents::default();
    let _guard = captured.install();
    let (publisher, mut handle) = mock_publisher(one_pool(
        "pool-0",
        vec![PoolDevice::new("widget-0".parse().unwrap())],
    ));

    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let existing = owned_slice(POOL_SLICES[0], 4, "pool-0", 1, vec![device("widget-0")]);
        respond(&mut handle, 200, &resource_slice_list(vec![existing])).await;

        let extra = tokio::time::timeout(Duration::from_millis(50), handle.next_request()).await;
        assert!(
            extra.is_err(),
            "complete desired state must not be rewritten"
        );
    };

    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.expect("publish_once succeeds");
    assert_publications(
        &captured,
        &["created=0 updated=0 deleted=0 failures=0 unchanged=true"],
    );
}

#[tokio::test(start_paused = true)]
async fn background_publication_reports_read_failures_and_resets_each_poll() {
    let captured = CapturedEvents::default();
    let _guard = captured.install();
    let (publisher, mut handle) = mock_publisher(StaticPool(BTreeMap::new()));
    let task = publisher.spawn();
    let unavailable =
        kube::core::Status::failure("unavailable", "ServiceUnavailable").with_code(503);
    let owner = node("node-0", "node-uid-0");

    // Fail the node lookup, then the slice list, then reconcile an empty inventory.
    respond(&mut handle, 503, &unavailable).await;
    respond(&mut handle, 200, &owner).await;
    respond(&mut handle, 503, &unavailable).await;
    respond(&mut handle, 200, &owner).await;
    respond(&mut handle, 200, &resource_slice_list(vec![])).await;
    // The next lookup confirms the previous poll finished.
    let (_, pending) = handle.next_request().await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drop(pending);
    assert_publications(
        &captured,
        &[
            "created=0 updated=0 deleted=0 failures=1 unchanged=false",
            "created=0 updated=0 deleted=0 failures=1 unchanged=false",
            "created=0 updated=0 deleted=0 failures=0 unchanged=true",
        ],
    );
}

#[tokio::test]
async fn publish_once_is_a_noop_when_existing_devices_are_reordered() {
    let (publisher, mut handle) = mock_publisher(one_pool(
        "pool-0",
        vec![
            PoolDevice::new("widget-0".parse().unwrap()),
            PoolDevice::new("widget-1".parse().unwrap()),
        ],
    ));

    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let existing = owned_slice(
            POOL_SLICES[0],
            4,
            "pool-0",
            1,
            vec![device("widget-1"), device("widget-0")],
        );
        respond(&mut handle, 200, &resource_slice_list(vec![existing])).await;

        let extra = tokio::time::timeout(Duration::from_millis(50), handle.next_request()).await;
        assert!(
            extra.is_err(),
            "device ordering alone must not advance the generation"
        );
    };

    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.expect("publish_once succeeds");
}

#[tokio::test]
async fn publish_once_repairs_the_owner_without_advancing_the_generation() {
    let (publisher, mut handle) = mock_publisher(one_pool(
        "pool-0",
        vec![PoolDevice::new("widget-0".parse().unwrap())],
    ));

    let script = async {
        respond(&mut handle, 200, &node("node-0", "new-node-uid")).await;
        let existing = owned_slice(POOL_SLICES[0], 4, "pool-0", 1, vec![device("widget-0")]);
        respond(&mut handle, 200, &resource_slice_list(vec![existing])).await;
        let (replace, send) = handle.next_request().await.unwrap();
        assert_eq!(replace.method(), http::Method::PUT);
        let body = request_body_json(replace).await;
        assert_eq!(body["spec"]["pool"]["generation"], 4);
        assert_eq!(
            body["metadata"]["ownerReferences"][0]["uid"],
            "new-node-uid"
        );
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&body).unwrap(),
        )));
    };

    let (script_result, result) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(2), script),
        publisher.publish_once()
    );
    script_result.unwrap();
    result.unwrap();
}

#[tokio::test]
async fn publish_once_updates_changed_pool_with_next_generation() {
    let (publisher, mut handle) = mock_publisher(one_pool(
        "pool-0",
        vec![PoolDevice::new("widget-1".parse().unwrap())],
    ));

    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let existing = owned_slice(POOL_SLICES[0], 4, "pool-0", 1, vec![device("widget-0")]);
        respond(&mut handle, 200, &resource_slice_list(vec![existing])).await;

        let (replace_request, send) = handle.next_request().await.expect("replace request sent");
        assert_eq!(replace_request.method(), http::Method::PUT);
        let body = request_body_json(replace_request).await;
        assert_eq!(body["spec"]["pool"]["generation"], 5);
        assert_eq!(body["spec"]["devices"][0]["name"], "widget-1");
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&body).expect("serialize replaced slice"),
        )));
    };

    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.expect("publish_once succeeds");
}

async fn reply_to_delete(handle: &mut MockKubeHandle, name: &str, version: &str) {
    let delete = tokio::time::timeout(
        Duration::from_secs(2),
        respond(handle, 200, &metav1::Status::default()),
    )
    .await
    .expect("stale slice deletion before timeout");
    assert_eq!(delete.method(), http::Method::DELETE);
    assert!(delete.uri().path().ends_with(name));
    assert_eq!(
        request_body_json(delete).await["preconditions"],
        json::json!({"uid": format!("uid-{name}"), "resourceVersion": version})
    );
}

#[tokio::test(start_paused = true)]
async fn managed_empty_pool_is_created_once_and_removed_only_when_omitted() {
    let (publisher, mut handle) = mock_publisher(one_pool("pool-0", vec![]));
    let script = async {
        let owner = node("node-0", "node-uid-0");
        respond(&mut handle, 200, &owner).await;
        respond(&mut handle, 200, &resource_slice_list(vec![])).await;
        let mut empty = reply_to_write(&mut handle, http::Method::POST).await;
        assert_eq!(empty.name_any(), POOL_SLICES[0]);
        assert_eq!(empty.spec.pool.name, "pool-0");
        assert_eq!(empty.spec.pool.generation, 1);
        assert_eq!(empty.spec.pool.resource_slice_count, 1);
        assert!(empty.spec.devices.is_none());
        assert!(empty.spec.shared_counters.is_none());

        // An API response with explicit empty arrays is equivalent to omitted fields.
        empty.spec.devices = Some(vec![]);
        empty.spec.shared_counters = Some(vec![]);
        respond(&mut handle, 200, &owner).await;
        respond(&mut handle, 200, &resource_slice_list(vec![empty.clone()])).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), handle.next_request())
                .await
                .is_err()
        );
        empty
    };
    let publish = async {
        publisher.publish_once().await.unwrap();
        publisher.publish_once().await.unwrap();
    };
    let (empty, ()) = tokio::join!(script, publish);

    let (publisher, mut handle) = mock_publisher(StaticPool(BTreeMap::new()));
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(&mut handle, 200, &resource_slice_list(vec![empty])).await;
        reply_to_delete(&mut handle, POOL_SLICES[0], "8").await;
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();
}

#[tokio::test]
async fn split_pool_becomes_empty_then_repopulates_with_coherent_generations() {
    let (publisher, mut handle) = mock_publisher(one_pool("pool-0", vec![]));
    let script = async {
        let existing = vec![
            owned_slice(POOL_SLICES[0], 4, "pool-0", 2, vec![device("a")]),
            owned_slice(POOL_SLICES[1], 4, "pool-0", 2, vec![device("b")]),
        ];
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(&mut handle, 200, &resource_slice_list(existing)).await;
        let empty = reply_to_write(&mut handle, http::Method::PUT).await;
        assert_eq!(empty.name_any(), POOL_SLICES[0]);
        assert_eq!(empty.spec.pool.generation, 5);
        assert_eq!(empty.spec.pool.resource_slice_count, 1);
        assert!(empty.spec.devices.is_none());
        assert!(empty.spec.shared_counters.is_none());
        reply_to_delete(&mut handle, POOL_SLICES[1], "7").await;
        empty
    };
    let (empty, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();

    let (publisher, mut handle) = mock_publisher(one_pool("pool-0", widgets(129)));
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(&mut handle, 200, &resource_slice_list(vec![empty])).await;
        for (name, method, count) in [
            (POOL_SLICES[0], http::Method::PUT, 128),
            (POOL_SLICES[1], http::Method::POST, 1),
        ] {
            let slice = reply_to_write(&mut handle, method).await;
            assert_eq!(slice.name_any(), name);
            assert_eq!(slice.spec.pool.generation, 6);
            assert_eq!(slice.spec.pool.resource_slice_count, 2);
            assert_eq!(slice.spec.devices.unwrap().len(), count);
        }
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();
}

#[tokio::test]
async fn publish_once_splits_large_pool_with_one_generation_and_count() {
    let captured = CapturedEvents::default();
    let _guard = captured.install();
    let (publisher, mut handle) = mock_publisher(one_pool("pool-0", widgets(129)));

    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(&mut handle, 200, &resource_slice_list(vec![])).await;

        for expected_devices in [128, 1] {
            let (request, send) = handle.next_request().await.expect("create request sent");
            assert_eq!(request.method(), http::Method::POST);
            let body = request_body_json(request).await;
            assert_eq!(body["spec"]["pool"]["generation"], 1);
            assert_eq!(body["spec"]["pool"]["resourceSliceCount"], 2);
            assert_eq!(
                body["spec"]["devices"].as_array().map(Vec::len),
                Some(expected_devices)
            );
            send.send_response(http::Response::new(client::Body::from(
                json::to_vec(&body).expect("serialize created slice"),
            )));
        }
    };

    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.expect("publish_once succeeds");
    assert_publications(
        &captured,
        &["created=2 updated=0 deleted=0 failures=0 unchanged=false"],
    );
}

#[tokio::test]
async fn publish_once_completes_new_generation_before_deleting_stale_slices() {
    let (publisher, mut handle) = mock_publisher(one_pool(
        "pool-0",
        vec![PoolDevice::new("widget-0".parse().unwrap())],
    ));

    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let current = owned_slice(POOL_SLICES[0], 4, "pool-0", 1, vec![device("widget-old")]);
        let stale = owned_slice(
            "example.com-node-0-removed-pool",
            3,
            "removed-pool",
            1,
            vec![device("widget-old")],
        );
        respond(&mut handle, 200, &resource_slice_list(vec![current, stale])).await;

        let (replace_request, send) = handle.next_request().await.expect("replace request sent");
        assert_eq!(replace_request.method(), http::Method::PUT);
        let body = request_body_json(replace_request).await;
        assert_eq!(body["spec"]["pool"]["generation"], 5);
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&body).expect("serialize replaced slice"),
        )));

        let (delete_request, send) = handle.next_request().await.expect("delete request sent");
        assert_eq!(delete_request.method(), http::Method::DELETE);
        assert!(
            delete_request
                .uri()
                .path()
                .ends_with("example.com-node-0-removed-pool")
        );
        send.send_response(
            http::Response::builder()
                .status(200)
                .body(client::Body::from(
                    json::to_vec(&metav1::Status {
                        status: Some("Success".into()),
                        ..default()
                    })
                    .expect("serialize status"),
                ))
                .expect("build delete response"),
        );
    };

    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.expect("publish_once succeeds");
}

#[tokio::test]
async fn publish_once_rejects_duplicate_devices_before_mutation() {
    let (publisher, mut handle) = mock_publisher(one_pool(
        "pool-0",
        vec![
            PoolDevice::new("widget-0".parse().unwrap()),
            PoolDevice::new("widget-0".parse().unwrap()),
        ],
    ));

    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(&mut handle, 200, &resource_slice_list(vec![])).await;
        let extra = tokio::time::timeout(Duration::from_millis(50), handle.next_request()).await;
        assert!(extra.is_err(), "invalid input must not mutate slices");
    };

    let (_, result) = tokio::join!(script, publisher.publish_once());
    let error = result.expect_err("duplicate device names must fail");
    assert!(error.to_string().contains("duplicate device names"));
}

#[tokio::test(start_paused = true)]
async fn invalid_inventory_polls_and_wakes_for_a_corrected_snapshot() {
    struct ChangingPool {
        corrected: AtomicBool,
    }

    #[async_trait::async_trait]
    impl ResourcePool for ChangingPool {
        async fn devices(&self) -> BTreeMap<PoolName, Vec<PoolDevice>> {
            let mut devices = widgets(1);
            if !self.corrected.load(Ordering::Relaxed) {
                devices.extend(widgets(1));
            }
            BTreeMap::from([("pool-0".parse().unwrap(), devices)])
        }
    }

    let pool = Arc::new(ChangingPool {
        corrected: AtomicBool::new(false),
    });
    let (publisher, mut handle) = mock_publisher(pool.clone());
    let interval = Duration::from_secs(60);
    let publisher = publisher.with_poll_interval(interval);
    let trigger = publisher.publish_trigger();
    let ready = Arc::new(AtomicBool::new(false));
    let task = tokio::spawn(publisher.run(Some(ready.clone())));
    let owner = node("node-0", "node-uid-0");
    let slices = resource_slice_list(vec![]);
    let start = Instant::now();
    for elapsed in [Duration::ZERO, interval] {
        let request = respond(&mut handle, 200, &owner).await;
        assert_eq!(request.uri().path(), "/api/v1/nodes/node-0");
        assert_eq!(start.elapsed(), elapsed);
        assert!(!ready.load(Ordering::Relaxed));
        respond(&mut handle, 200, &slices).await;
    }
    // Let the second invalid snapshot finish before correcting it.
    assert!(
        tokio::time::timeout(Duration::from_secs(2), handle.next_request())
            .await
            .is_err()
    );
    pool.corrected.store(true, Ordering::Relaxed);
    let changed = Instant::now();
    trigger.request_reconcile();
    respond(&mut handle, 200, &owner).await;
    assert_eq!(changed.elapsed(), Duration::ZERO);
    respond(&mut handle, 200, &slices).await;
    let saved = reply_to_write(&mut handle, http::Method::POST).await;
    assert_eq!(saved.spec.devices.unwrap().len(), 1);
    respond(&mut handle, 200, &owner).await;
    assert_eq!(changed.elapsed(), interval);
    assert!(ready.load(Ordering::Relaxed));
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn invalid_write_waits_for_poll_but_transient_cleanup_still_retries() {
    let (publisher, mut handle) = mock_publisher(one_pool("pool-0", widgets(1)));
    let interval = Duration::from_secs(45);
    let base = Duration::from_secs(3);
    let task = publisher
        .with_poll_interval(interval)
        .with_retry_backoff(base, Duration::from_secs(12))
        .spawn();
    let owner = node("node-0", "node-uid-0");
    let stale = owned_slice("old", 1, "removed", 1, vec![device("widget-0")]);
    let slices = resource_slice_list(vec![stale.clone()]);
    let invalid = kube::core::Status::failure("invalid device", "Invalid").with_code(422);
    let conflict = kube::core::Status::failure("busy", "Conflict").with_code(409);
    // The first error is always Invalid. A later conflict must still drive
    // backoff, and a cycle with only Invalid must reset it.
    respond(&mut handle, 200, &owner).await;
    for (cleanup_conflict, delay) in [
        (true, base),
        (true, base * 2),
        (false, interval),
        (true, base),
    ] {
        let started = Instant::now();
        respond(&mut handle, 200, &slices).await;
        let create = respond(&mut handle, 422, &invalid).await;
        assert_eq!(create.method(), http::Method::POST);
        let delete = if cleanup_conflict {
            respond(&mut handle, 409, &conflict).await
        } else {
            respond(&mut handle, 200, &stale).await
        };
        assert_eq!(delete.method(), http::Method::DELETE);
        let request = respond(&mut handle, 200, &owner).await;
        assert_eq!(request.uri().path(), "/api/v1/nodes/node-0");
        assert_eq!(started.elapsed(), delay);
    }
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn failed_pools_keep_their_slices_without_blocking_unrelated_work() {
    let captured = CapturedEvents::default();
    let _guard = captured.install();
    let bad_device = PoolDevice::new("duplicate".parse().unwrap());
    let (publisher, mut handle) = mock_publisher(StaticPool(BTreeMap::from([
        ("bad".parse().unwrap(), vec![bad_device.clone(), bad_device]),
        (
            "conflict".parse().unwrap(),
            widgets(MAX_DEVICES_PER_SLICE + 1),
        ),
        ("healthy".parse().unwrap(), widgets(1)),
    ])));

    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let existing = [
            ("bad-old", "bad"),
            ("conflict-old", "conflict"),
            ("removed-a", "removed"),
            ("removed-b", "removed"),
        ]
        .into_iter()
        .map(|(name, pool)| owned_slice(name, 1, pool, 1, vec![device("old")]))
        .collect();
        respond(&mut handle, 200, &resource_slice_list(existing)).await;

        let conflict = kube::core::Status::failure("busy", "Conflict").with_code(409);
        for (pool, status) in [("conflict", 200), ("conflict", 409), ("healthy", 200)] {
            let (request, send) = handle.next_request().await.unwrap();
            assert_eq!(request.method(), http::Method::POST);
            let body = request_body_json(request).await;
            assert_eq!(body["spec"]["pool"]["name"], pool);
            let body = if status == 200 {
                body
            } else {
                json::to_value(&conflict).unwrap()
            };
            send.send_response(
                http::Response::builder()
                    .status(status)
                    .body(client::Body::from(json::to_vec(&body).unwrap()))
                    .unwrap(),
            );
        }

        for (name, status) in [("removed-a", 409), ("removed-b", 404)] {
            let (request, send) = handle.next_request().await.unwrap();
            assert_eq!(request.method(), http::Method::DELETE);
            assert!(request.uri().path().ends_with(name));
            let status_body = kube::core::Status::failure("delete", "Failure").with_code(status);
            send.send_response(
                http::Response::builder()
                    .status(status)
                    .body(client::Body::from(json::to_vec(&status_body).unwrap()))
                    .unwrap(),
            );
        }
    };

    let (script_result, result) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(2), script),
        publisher.publish_once()
    );
    script_result.unwrap();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("duplicate device names")
    );
    assert_publications(
        &captured,
        &["created=2 updated=0 deleted=0 failures=3 unchanged=false"],
    );
}

#[tokio::test]
async fn stale_delete_tolerates_only_not_found_and_preserves_preconditions() {
    for code in [404, 409, 403, 500] {
        let captured = CapturedEvents::default();
        let _guard = captured.install();
        let (publisher, mut handle) = mock_publisher(StaticPool(BTreeMap::new()));
        let script = async {
            respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
            let stale = owned_slice("stale", 3, "removed-pool", 1, vec![device("old")]);
            respond(&mut handle, 200, &resource_slice_list(vec![stale])).await;
            let (request, send) = handle.next_request().await.unwrap();
            assert_eq!(request.method(), http::Method::DELETE);
            assert!(request.uri().path().ends_with("/stale"));
            let body = request_body_json(request).await;
            assert_eq!(body["preconditions"]["uid"], "uid-stale");
            assert_eq!(body["preconditions"]["resourceVersion"], "7");
            send.send_response(
                http::Response::builder()
                    .status(code)
                    .body(client::Body::from(
                        json::to_vec(&metav1::Status {
                            code: Some(i32::from(code)),
                            status: Some("Failure".into()),
                            reason: Some("scripted deletion failure".into()),
                            ..default()
                        })
                        .unwrap(),
                    ))
                    .unwrap(),
            );
        };
        let (_, result) = tokio::join!(script, publisher.publish_once());
        if code == 404 {
            result.expect("an already deleted stale slice is success");
            assert_publications(
                &captured,
                &["created=0 updated=0 deleted=0 failures=0 unchanged=true"],
            );
        } else {
            assert!(matches!(result, Err(kube::Error::Api(status)) if status.code == code));
            assert_publications(
                &captured,
                &["created=0 updated=0 deleted=0 failures=1 unchanged=false"],
            );
        }
    }
}

#[test]
fn empty_capacity_policy_values_match_but_nonempty_values_remain_distinct() {
    let mut desired = owned_slice("slice", 4, "pool-0", 1, vec![device("widget-0")]);
    desired.spec.devices.as_mut().unwrap()[0].capacity = Some(BTreeMap::from([(
        "memory".into(),
        resourcev1::DeviceCapacity {
            value: apiresource::Quantity("1".into()),
            request_policy: Some(resourcev1::CapacityRequestPolicy {
                default: Some(apiresource::Quantity("1".into())),
                ..default()
            }),
        },
    )]));
    let mut current = desired.clone();
    let capacity = current.spec.devices.as_mut().unwrap()[0]
        .capacity
        .as_mut()
        .unwrap()
        .get_mut("memory")
        .unwrap();
    capacity.request_policy.as_mut().unwrap().valid_values = Some(vec![]);
    let name = "slice".to_string();
    let desired = [(name.clone(), desired)];
    assert_eq!(
        pool_generation(&[(&name, &current)], "pool-0", &desired).unwrap(),
        4
    );

    let capacity = current.spec.devices.as_mut().unwrap()[0]
        .capacity
        .as_mut()
        .unwrap()
        .get_mut("memory")
        .unwrap();
    capacity.request_policy.as_mut().unwrap().valid_values =
        Some(vec![apiresource::Quantity("1".into())]);
    assert_eq!(
        pool_generation(&[(&name, &current)], "pool-0", &desired).unwrap(),
        5
    );
}

#[test]
fn retry_delay_is_bounded() {
    assert_eq!(
        retry_delay(Duration::from_millis(10), Duration::from_millis(50), 1),
        Duration::from_millis(10)
    );
    assert_eq!(
        retry_delay(Duration::from_millis(10), Duration::from_millis(50), 4),
        Duration::from_millis(50)
    );
}

struct TaintedInventory(Vec<InventoryDevice>);

#[async_trait::async_trait]
impl ResourcePool for TaintedInventory {
    async fn devices(&self) -> BTreeMap<PoolName, Vec<PoolDevice>> {
        panic!("publication must use the complete inventory override")
    }

    async fn inventory(&self) -> BTreeMap<PoolName, Vec<InventoryDevice>> {
        BTreeMap::from([("pool-0".parse().unwrap(), self.0.clone())])
    }
}

fn constrained_widget() -> InventoryDevice {
    use k8s_device_plugin_dra_core::DeviceBinding;

    tainted_widget().with_binding(
        DeviceBinding::new()
            .with_condition("example.com/Ready")
            .with_failure_condition("example.com/Failed")
            .with_node_binding(),
    )
}

fn tainted_widget() -> InventoryDevice {
    InventoryDevice::new(PoolDevice::new("widget-0".parse().unwrap())).with_taint(DeviceTaint::new(
        "example.com/maintenance",
        DeviceTaintEffect::NoSchedule,
    ))
}

fn inventory_publisher(devices: Vec<InventoryDevice>) -> (ResourceSlicePublisher, MockKubeHandle) {
    let (client, handle) = mock_kube_client();
    let pool: Arc<dyn ResourcePool> = Arc::new(TaintedInventory(devices));
    (
        ResourceSlicePublisher::new(
            client,
            "example.com".parse().unwrap(),
            "node-0".parse().unwrap(),
            pool,
        ),
        handle,
    )
}

fn tainted_slice(effect: &str) -> resourcev1::ResourceSlice {
    let mut device = device("widget-0");
    device.taints = Some(vec![resourcev1::DeviceTaint {
        key: "example.com/maintenance".into(),
        effect: effect.into(),
        time_added: Some(metav1::Time("2026-10-23T10:00:00Z".parse().unwrap())),
        ..default()
    }]);
    owned_slice(POOL_SLICES[0], 4, "pool-0", 1, vec![device])
}

#[test]
fn taint_conversion_preserves_effects_values_and_explicit_times() {
    for effect in [
        DeviceTaintEffect::None,
        DeviceTaintEffect::NoSchedule,
        DeviceTaintEffect::NoExecute,
    ] {
        let device = InventoryDevice::new(PoolDevice::new("widget-0".parse().unwrap())).with_taint(
            DeviceTaint::new("example.com/maintenance", effect)
                .with_value("yes")
                .with_time_added(0),
        );
        let wire = inventory_device_to_wire(device, "pool-0").unwrap();
        let taint = &wire.taints.unwrap()[0];
        assert_eq!(taint.effect, effect.as_str());
        assert_eq!(taint.value.as_deref(), Some("yes"));
        assert_eq!(taint.time_added.as_ref().unwrap().0.as_second(), 0);
    }
}

#[test]
fn invalid_taints_are_rejected_before_publication() {
    let duplicate = tainted_widget().with_taint(DeviceTaint::new(
        "example.com/maintenance",
        DeviceTaintEffect::NoSchedule,
    ));
    let invalid_time = InventoryDevice::new(PoolDevice::new("widget-0".parse().unwrap()))
        .with_taint(
            DeviceTaint::new("example.com/maintenance", DeviceTaintEffect::NoExecute)
                .with_time_added(i64::MAX),
        );
    let mut too_many = InventoryDevice::new(PoolDevice::new("widget-0".parse().unwrap()));
    for index in 0..17 {
        too_many = too_many.with_taint(DeviceTaint::new(
            format!("example.com/taint-{index}"),
            DeviceTaintEffect::None,
        ));
    }
    for inventory in [duplicate, invalid_time, too_many] {
        let error = inventory_device_to_wire(inventory, "pool-0").unwrap_err();
        assert!(matches!(error, kube::Error::Api(status) if status.code == 422));
    }
}

#[tokio::test]
async fn tainted_pool_splits_at_64_devices_with_coherent_generation_and_count() {
    let devices = (0..129)
        .map(|index| {
            let mut inventory = tainted_widget();
            inventory.device.name = format!("widget-{index:03}").parse().unwrap();
            inventory
        })
        .collect();
    let (publisher, mut handle) = inventory_publisher(devices);
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(&mut handle, 200, &resource_slice_list(vec![])).await;
        for size in [64, 64, 1] {
            let (request, send) = handle.next_request().await.unwrap();
            let body = request_body_json(request).await;
            assert_eq!(body["spec"]["devices"].as_array().unwrap().len(), size);
            assert_eq!(body["spec"]["pool"]["resourceSliceCount"], 3);
            assert_eq!(body["spec"]["pool"]["generation"], 1);
            assert_eq!(
                body["spec"]["devices"][0]["taints"][0]["effect"],
                "NoSchedule"
            );
            assert!(
                body["spec"]["devices"][0]["taints"][0]
                    .get("timeAdded")
                    .is_none()
            );
            send.send_response(http::Response::new(client::Body::from(
                json::to_vec(&body).unwrap(),
            )));
        }
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();
}

#[tokio::test]
async fn defaulted_taint_time_and_empty_value_do_not_republish() {
    let (publisher, mut handle) = inventory_publisher(vec![tainted_widget()]);
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let mut existing = tainted_slice("NoSchedule");
        existing.spec.devices.as_mut().unwrap()[0]
            .taints
            .as_mut()
            .unwrap()[0]
            .value = Some(String::new());
        respond(&mut handle, 200, &resource_slice_list(vec![existing])).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), handle.next_request())
                .await
                .is_err()
        );
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();
}

#[tokio::test]
async fn changing_a_taint_effect_gets_a_new_time_and_generation() {
    let desired = InventoryDevice::new(PoolDevice::new("widget-0".parse().unwrap())).with_taint(
        DeviceTaint::new("example.com/maintenance", DeviceTaintEffect::NoExecute),
    );
    let (publisher, mut handle) = inventory_publisher(vec![desired]);
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(
            &mut handle,
            200,
            &resource_slice_list(vec![tainted_slice("NoSchedule")]),
        )
        .await;
        let (request, send) = handle.next_request().await.unwrap();
        assert_eq!(request.method(), http::Method::PUT);
        let body = request_body_json(request).await;
        assert_eq!(body["spec"]["pool"]["generation"], 5);
        assert_eq!(
            body["spec"]["devices"][0]["taints"][0]["effect"],
            "NoExecute"
        );
        assert!(
            body["spec"]["devices"][0]["taints"][0]
                .get("timeAdded")
                .is_none()
        );
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&body).unwrap(),
        )));
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();
}

#[tokio::test]
async fn removing_a_taint_is_published_with_next_generation() {
    let (publisher, mut handle) =
        inventory_publisher(vec![PoolDevice::new("widget-0".parse().unwrap()).into()]);
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(
            &mut handle,
            200,
            &resource_slice_list(vec![tainted_slice("NoSchedule")]),
        )
        .await;
        let (request, send) = handle.next_request().await.unwrap();
        let body = request_body_json(request).await;
        assert_eq!(body["spec"]["pool"]["generation"], 5);
        assert!(body["spec"]["devices"][0].get("taints").is_none());
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&body).unwrap(),
        )));
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();
}

#[tokio::test]
async fn taint_reordering_does_not_advance_generation() {
    let desired = tainted_widget().with_taint(DeviceTaint::new(
        "example.com/diagnostic",
        DeviceTaintEffect::None,
    ));
    let (publisher, mut handle) = inventory_publisher(vec![desired]);
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let mut existing = tainted_slice("NoSchedule");
        existing.spec.devices.as_mut().unwrap()[0]
            .taints
            .as_mut()
            .unwrap()
            .push(resourcev1::DeviceTaint {
                key: "example.com/diagnostic".into(),
                effect: "None".into(),
                time_added: Some(metav1::Time("2026-10-23T09:00:00Z".parse().unwrap())),
                ..default()
            });
        respond(&mut handle, 200, &resource_slice_list(vec![existing])).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), handle.next_request())
                .await
                .is_err()
        );
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();
}

#[tokio::test]
async fn newly_added_taint_converges_after_server_defaults_its_time() {
    let (publisher, mut handle) = inventory_publisher(vec![tainted_widget()]);
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let existing = owned_slice(POOL_SLICES[0], 4, "pool-0", 1, vec![device("widget-0")]);
        respond(&mut handle, 200, &resource_slice_list(vec![existing])).await;
        let (request, send) = handle.next_request().await.unwrap();
        let mut body = request_body_json(request).await;
        assert_eq!(body["spec"]["pool"]["generation"], 5);
        body["spec"]["devices"][0]["taints"][0]["timeAdded"] = json::json!("2026-10-23T11:00:00Z");
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&body).unwrap(),
        )));
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(
            &mut handle,
            200,
            &resource_slice_list(vec![json::from_value(body).unwrap()]),
        )
        .await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), handle.next_request())
                .await
                .is_err()
        );
    };
    let publications = async {
        publisher.publish_once().await?;
        publisher.publish_once().await
    };
    let (_, result) = tokio::join!(script, publications);
    result.unwrap();
}

#[tokio::test]
async fn backend_can_explicitly_change_a_taint_timestamp() {
    let mut desired = tainted_widget();
    desired.taints[0].time_added = Some(0);
    let (publisher, mut handle) = inventory_publisher(vec![desired]);
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(
            &mut handle,
            200,
            &resource_slice_list(vec![tainted_slice("NoSchedule")]),
        )
        .await;
        let (request, send) = handle.next_request().await.unwrap();
        let body = request_body_json(request).await;
        assert_eq!(body["spec"]["pool"]["generation"], 5);
        assert_eq!(
            body["spec"]["devices"][0]["taints"][0]["timeAdded"],
            "1970-01-01T00:00:00Z"
        );
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&body).unwrap(),
        )));
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();
}

#[test]
fn binding_metadata_is_optional_and_maps_to_the_device() {
    use k8s_device_plugin_dra_core::DeviceBinding;
    let inventory = InventoryDevice::new(PoolDevice::new("widget-0".parse().unwrap()))
        .with_binding(
            DeviceBinding::new()
                .with_condition("example.com/Attached")
                .with_failure_condition("example.com/AttachFailed")
                .with_node_binding(),
        );
    let wire = inventory_device_to_wire(inventory, "pool-0").unwrap();
    assert_eq!(
        wire.binding_conditions,
        Some(vec!["example.com/Attached".to_string()])
    );
    assert_eq!(
        wire.binding_failure_conditions,
        Some(vec!["example.com/AttachFailed".to_string()])
    );
    assert_eq!(wire.binds_to_node, Some(true));
    let plain = inventory_device_to_wire(
        PoolDevice::new("widget-0".parse().unwrap()).into(),
        "pool-0",
    )
    .unwrap();
    assert!(plain.binding_conditions.is_none());
    assert!(plain.binding_failure_conditions.is_none());
    assert!(plain.binds_to_node.is_none());
}

#[test]
fn binding_condition_limits_and_duplicates_are_rejected() {
    use k8s_device_plugin_dra_core::DeviceBinding;
    let duplicate = DeviceBinding::new()
        .with_condition("example.com/Ready")
        .with_condition("example.com/Ready");
    let duplicate_failure = DeviceBinding::new()
        .with_failure_condition("example.com/Failed")
        .with_failure_condition("example.com/Failed");
    let mut too_many = DeviceBinding::new();
    let mut too_many_failures = DeviceBinding::new();
    for index in 0..5 {
        too_many = too_many.with_condition(format!("example.com/Ready{index}"));
        too_many_failures =
            too_many_failures.with_failure_condition(format!("example.com/Failed{index}"));
    }
    for binding in [duplicate, duplicate_failure, too_many, too_many_failures] {
        let inventory = InventoryDevice::new(PoolDevice::new("widget-0".parse().unwrap()))
            .with_binding(binding);
        assert!(
            matches!(inventory_device_to_wire(inventory, "pool-0"), Err(kube::Error::Api(status)) if status.code == 422)
        );
    }
}

#[tokio::test]
async fn binding_condition_order_and_default_false_do_not_advance_generation() {
    use k8s_device_plugin_dra_core::DeviceBinding;
    let desired = InventoryDevice::new(PoolDevice::new("widget-0".parse().unwrap())).with_binding(
        DeviceBinding::new()
            .with_condition("example.com/ZReady")
            .with_condition("example.com/AReady"),
    );
    let (publisher, mut handle) = inventory_publisher(vec![desired]);
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let mut device = device("widget-0");
        device.binding_conditions = Some(vec![
            "example.com/AReady".into(),
            "example.com/ZReady".into(),
        ]);
        device.binding_failure_conditions = Some(vec![]);
        device.binds_to_node = Some(false);
        let existing = owned_slice(POOL_SLICES[0], 4, "pool-0", 1, vec![device]);
        respond(&mut handle, 200, &resource_slice_list(vec![existing])).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), handle.next_request())
                .await
                .is_err()
        );
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();
}

#[tokio::test]
async fn adding_binding_conditions_advances_generation_and_preserves_taints() {
    use k8s_device_plugin_dra_core::DeviceBinding;
    let desired = tainted_widget().with_binding(
        DeviceBinding::new()
            .with_condition("example.com/Attached")
            .with_node_binding(),
    );
    let (publisher, mut handle) = inventory_publisher(vec![desired]);
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(
            &mut handle,
            200,
            &resource_slice_list(vec![tainted_slice("NoSchedule")]),
        )
        .await;
        let (request, send) = handle.next_request().await.unwrap();
        let body = request_body_json(request).await;
        assert_eq!(body["spec"]["pool"]["generation"], 5);
        assert_eq!(
            body["spec"]["devices"][0]["bindingConditions"],
            json::json!(["example.com/Attached"])
        );
        assert_eq!(
            body["spec"]["devices"][0]["taints"][0]["timeAdded"],
            "2026-10-23T10:00:00Z"
        );
        assert_eq!(body["spec"]["devices"][0]["bindsToNode"], true);
        send.send_response(http::Response::new(client::Body::from(
            json::to_vec(&body).unwrap(),
        )));
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    result.unwrap();
}

fn slice_names(driver: &str, node: &str, pool: &str, count: usize) -> impl Iterator<Item = String> {
    PublicationScope::Node(node.parse().unwrap()).slice_names(driver, pool, count)
}

#[test]
fn slice_names_preserve_dots_and_hash_the_full_identity() {
    let first =
        |driver: &str, node: &str, pool: &str| slice_names(driver, node, pool, 1).next().unwrap();
    assert_eq!(
        first("dra.example.com", "worker-01", "worker-01"),
        "00000-dra.example.com-worker-01-14008a39d2bec005"
    );
    assert_ne!(first("driver", "a", "b-c"), first("driver", "a-b", "c"));
    assert_ne!(
        first("driver", "node", "pool/tenant-a"),
        first("driver", "node", "pool-tenant-a")
    );
    let driver = "d".repeat(63);
    let node = "n".repeat(253);
    let name = first(&driver, &node, "pool");
    assert_eq!(name.len(), 63);
    assert_ne!(name, first(&driver, &node, "other"));
    assert_ne!(name, first(&driver, "other", "pool"));
    assert_ne!(name, first(&format!("{}e", "d".repeat(62)), &node, "pool"));
}

#[test]
fn truncating_dotted_names_keeps_valid_dns_subdomains() {
    // The readable part has 40 bytes with a five-digit index.
    for driver in [
        format!("{}.com", "a".repeat(39)),
        format!("{}.a---b", "a".repeat(37)),
    ] {
        let name = slice_names(&driver, "node", "pool", 1).next().unwrap();
        assert!(name.parse::<DriverName>().is_ok(), "{name}");
    }
}

#[test]
fn slice_indices_sort_numerically_and_expand_together() {
    let names = |count| slice_names("example.com", "node-0", "pool-0", count);
    assert!(names(2).eq(POOL_SLICES));
    assert!(names(16).nth(10).unwrap().starts_with("0000a-"));
    let mut indices = names(17);
    let previous = indices.nth(15).unwrap();
    let next = indices.next().unwrap();
    assert!(previous.starts_with("0000f-"));
    assert!(next.starts_with("00010-"));
    assert!(previous < next);
    assert!(names(0x100000).next().unwrap().starts_with("00000-"));
    assert!(names(0x100001).next().unwrap().starts_with("000000-"));
    let name = slice_names(&"d".repeat(63), "node", "pool", usize::MAX)
        .next()
        .unwrap();
    assert_eq!(name.len(), 63);
}

#[tokio::test]
async fn migrate_unpadded_chunks_then_reconcile_without_writes() {
    assert_slice_migration([
        "slice-0-example-com-node-0-pool-0-908ab3b00bbdb582",
        "slice-1-example-com-node-0-pool-0-908ab3b00bbdb582",
    ])
    .await;
}

#[tokio::test]
async fn migrate_padded_chunks_then_reconcile_without_writes() {
    assert_slice_migration(PADDED_SLICES).await;
}

#[test]
fn rollback_to_padded_names_advances_generation_even_with_unchanged_devices() {
    let compact = owned_slice(POOL_SLICES[0], 5, "pool-0", 1, vec![device("widget-0")]);
    let padded = owned_slice(PADDED_SLICES[0], 0, "pool-0", 1, vec![device("widget-0")]);
    let existing = [(compact.metadata().name.as_ref().unwrap(), &compact)];
    let desired = [(PADDED_SLICES[0].to_owned(), padded)];
    assert_eq!(pool_generation(&existing, "pool-0", &desired).unwrap(), 6);
}

async fn assert_slice_migration(old_names: [&str; 2]) {
    let (publisher, mut handle) = mock_publisher(one_pool("pool-0", widgets(129)));
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let old = old_names
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let devices = if i == 0 {
                    (0..128)
                        .map(|n| device(&format!("widget-{n:03}")))
                        .collect()
                } else {
                    vec![device("widget-128")]
                };
                owned_slice(name, 4, "pool-0", 2, devices)
            })
            .collect();
        respond(&mut handle, 200, &resource_slice_list(old)).await;
        let mut created = Vec::new();
        for name in POOL_SLICES {
            let (request, send) = handle.next_request().await.unwrap();
            assert_eq!(request.method(), http::Method::POST);
            let body = request_body_json(request).await;
            assert_eq!(body["metadata"]["name"], name);
            assert_eq!(body["spec"]["pool"]["generation"], 5);
            assert_eq!(body["spec"]["pool"]["resourceSliceCount"], 2);
            created.push(json::from_value::<resourcev1::ResourceSlice>(body.clone()).unwrap());
            send.send_response(http::Response::new(client::Body::from(
                json::to_vec(&body).unwrap(),
            )));
        }
        for name in old_names {
            let (request, send) = handle.next_request().await.unwrap();
            assert_eq!(request.method(), http::Method::DELETE);
            assert!(request.uri().path().ends_with(name));
            let body = request_body_json(request).await;
            assert_eq!(
                body["preconditions"],
                json::json!({"uid": format!("uid-{name}"), "resourceVersion": "7"})
            );
            send.send_response(http::Response::new(client::Body::from(
                json::to_vec(&metav1::Status {
                    status: Some("Success".into()),
                    ..default()
                })
                .unwrap(),
            )));
        }
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(&mut handle, 200, &resource_slice_list(created)).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), handle.next_request())
                .await
                .is_err()
        );
    };
    let work = async {
        publisher.publish_once().await?;
        publisher.publish_once().await
    };
    let (_, result) = tokio::join!(script, work);
    result.unwrap();
}

#[tokio::test]
async fn migration_retries_only_the_stale_delete_after_a_conflict() {
    let (publisher, mut handle) = mock_publisher(one_pool(
        "pool/tenant-a",
        vec![PoolDevice::new("widget-0".parse().unwrap())],
    ));
    let script = async {
        let legacy = owned_slice(
            "legacy-slice",
            4,
            "pool/tenant-a",
            1,
            vec![device("widget-0")],
        );
        let mut listed = resource_slice_list(vec![legacy]);
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(&mut handle, 200, &listed).await;
        let created = reply_to_write(&mut handle, http::Method::POST).await;
        assert_eq!(created.spec.pool.generation, 5);
        assert_eq!(created.spec.pool.name, "pool/tenant-a");
        assert!(created.metadata().name.as_deref().unwrap().len() <= 63);

        let conflict = kube::core::Status::failure("replacement object", "Conflict").with_code(409);
        let delete = respond(&mut handle, 409, &conflict).await;
        assert_eq!(delete.method(), http::Method::DELETE);
        assert!(delete.uri().path().ends_with("/legacy-slice"));
        assert_eq!(
            request_body_json(delete).await["preconditions"],
            json::json!({"uid": "uid-legacy-slice", "resourceVersion": "7"})
        );

        // The next list sees both generations and fresh deletion preconditions.
        let metadata = listed.items[0].metadata_mut();
        metadata.uid = Some("replacement-uid".into());
        metadata.resource_version = Some("9".into());
        listed.items.push(created);
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        respond(&mut handle, 200, &listed).await;
        let retry = respond(&mut handle, 200, &listed.items[0]).await;
        assert_eq!(retry.method(), http::Method::DELETE);
        assert!(retry.uri().path().ends_with("/legacy-slice"));
        assert_eq!(
            request_body_json(retry).await["preconditions"],
            json::json!({"uid": "replacement-uid", "resourceVersion": "9"})
        );
    };
    let work = async {
        let result = publisher.publish_once().await;
        assert!(matches!(result, Err(kube::Error::Api(status)) if status.code == 409));
        publisher.publish_once().await.unwrap();
    };
    tokio::pin!(script, work);
    tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(script, work) })
        .await
        .unwrap();
}

#[test]
fn older_slices_cannot_complete_the_highest_generation() {
    let desired = [(POOL_SLICES[0], "widget-0"), (POOL_SLICES[1], "widget-1")].map(|(name, id)| {
        (
            name.to_owned(),
            owned_slice(name, 0, "pool-0", 2, vec![device(id)]),
        )
    });
    let mut first = desired[0].1.clone();
    first.spec.pool.generation = 5;
    let mut second = desired[1].1.clone();
    second.spec.pool.generation = 4;
    let existing = [(&desired[0].0, &first), (&desired[1].0, &second)];
    assert_eq!(pool_generation(&existing, "pool-0", &desired).unwrap(), 6);
}

#[tokio::test]
async fn refuse_cross_pool_name_collision_before_replacing_a_slice() {
    let (publisher, mut handle) = mock_publisher(one_pool(
        "pool-0",
        vec![PoolDevice::new("widget-0".parse().unwrap())],
    ));
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let foreign = owned_slice(
            POOL_SLICES[0],
            4,
            "foreign-pool",
            1,
            vec![device("foreign-device")],
        );
        respond(&mut handle, 200, &resource_slice_list(vec![foreign])).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), handle.next_request())
                .await
                .is_err()
        );
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("owned by another pool")
    );
}

#[tokio::test]
async fn refuse_invalid_pool_and_unidentified_stale_slices_without_mutation() {
    assert!("pool//invalid".parse::<PoolName>().is_err());
    let (publisher, mut handle) = mock_publisher(StaticPool(BTreeMap::new()));
    let script = async {
        respond(&mut handle, 200, &node("node-0", "node-uid-0")).await;
        let mut stale = owned_slice("stale", 1, "removed", 1, vec![]);
        stale.metadata_mut().uid = None;
        respond(&mut handle, 200, &resource_slice_list(vec![stale])).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), handle.next_request())
                .await
                .is_err()
        );
    };
    let (_, result) = tokio::join!(script, publisher.publish_once());
    let error = result.unwrap_err().to_string();
    assert!(error.contains("missing a UID"), "{error}");
}

#[tokio::test]
async fn zero_poll_and_backoff_intervals_have_positive_lower_bounds() {
    let (publisher, _) = mock_publisher(one_pool("pool", vec![]));
    let publisher = publisher
        .with_poll_interval(Duration::ZERO)
        .with_retry_backoff(Duration::ZERO, Duration::ZERO);
    assert!(publisher.poll_interval > Duration::ZERO);
    assert!(retry_delay(publisher.retry_base_delay, publisher.retry_max_delay, 1) > Duration::ZERO);
}
