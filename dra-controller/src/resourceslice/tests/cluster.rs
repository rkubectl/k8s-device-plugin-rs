use super::*;

const MARKER: &str = "k8s-device-plugin.rs/publisher-id";

fn island() -> ClusterAccess {
    ClusterAccess::NodeSelector(corev1::NodeSelector {
        node_selector_terms: vec![corev1::NodeSelectorTerm {
            match_expressions: Some(vec![corev1::NodeSelectorRequirement {
                key: "fabric.example.com/island".into(),
                operator: "In".into(),
                values: Some(vec!["a".into()]),
            }]),
            ..default()
        }],
    })
}

fn fabric() -> StaticPool {
    one_pool("island-a", vec![PoolDevice::new("slot-0".parse().unwrap())])
}

// Each pass starts with a fresh publisher. A request outside the script
// blocks the pass and fails the timeout, including a stray Node lookup.
async fn publish<T>(
    pool: StaticPool,
    access: ClusterAccess,
    items: Vec<resourcev1::ResourceSlice>,
    script: impl AsyncFnOnce(&mut MockKubeHandle) -> T,
) -> (T, kube::Result<()>) {
    let (client, mut handle) = mock_kube_client();
    let publisher = ResourceSlicePublisher::for_cluster(
        client,
        "example.com".parse().unwrap(),
        "fabric/a",
        access,
        pool,
    )
    .unwrap();
    let server = async {
        let list = respond(&mut handle, 200, &resource_slice_list(items)).await;
        assert_eq!(list.method(), http::Method::GET);
        assert_eq!(list.uri().path(), "/apis/resource.k8s.io/v1/resourceslices");
        let query = list.uri().query().unwrap();
        assert!(
            query.contains("spec.driver") && query.contains("example.com"),
            "{query}"
        );
        assert!(!query.contains("nodeName"));
        script(&mut handle).await
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(server, publisher.publish_once())
    })
    .await
    .expect("unexpected or missing API request")
}

async fn published_slot() -> resourcev1::ResourceSlice {
    let (created, result) = publish(fabric(), island(), vec![], async |handle| {
        reply_to_write(handle, http::Method::POST).await
    })
    .await;
    result.unwrap();
    created
}

fn marked_slice(name: &str, pool: &str) -> resourcev1::ResourceSlice {
    let mut slice = owned_slice(name, 1, pool, 1, vec![device("slot-0")]);
    slice.spec.node_name = None;
    slice.spec.all_nodes = Some(true);
    slice.metadata_mut().owner_references = None;
    slice
        .annotations_mut()
        .insert(MARKER.into(), "fabric/a".into());
    slice
}

#[tokio::test]
async fn rejects_blank_writer_and_invalid_selector_before_publication() {
    let (client, mut handle) = mock_kube_client();
    for (writer, access) in [
        ("", ClusterAccess::AllNodes),
        ("  ", island()),
        ("writer", ClusterAccess::NodeSelector(default())),
        (
            "writer",
            ClusterAccess::NodeSelector(corev1::NodeSelector {
                node_selector_terms: vec![default(), default()],
            }),
        ),
    ] {
        let err = ResourceSlicePublisher::for_cluster(
            client.clone(),
            "example.com".parse().unwrap(),
            writer,
            access,
            fabric(),
        )
        .unwrap_err();
        assert!(matches!(err, kube::Error::Api(status) if status.is_invalid()));
    }
    drop(client);
    assert!(handle.next_request().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn one_slot_restarts_without_writes_then_withdraws_only_owned_inventory() {
    let mut other_driver = marked_slice("other-driver", "island-a");
    other_driver.spec.driver = "other.example.com".into();
    let mut other_writer = marked_slice("other-writer", "island-b");
    other_writer
        .annotations_mut()
        .insert(MARKER.into(), "fabric/b".into());
    let mut unmarked = marked_slice("unmarked", "island-c");
    unmarked.metadata_mut().annotations = None;
    let mut node_slice = owned_slice("node", 1, "node-0", 1, vec![]);
    node_slice
        .annotations_mut()
        .insert(MARKER.into(), "fabric/a".into());
    let mut has_owner = marked_slice("has-owner", "managed");
    has_owner.metadata_mut().owner_references = node_slice.metadata().owner_references.clone();
    let mut listed = vec![node_slice, other_driver, unmarked, other_writer, has_owner];
    let (created, result) = publish(fabric(), island(), listed.clone(), async |handle| {
        reply_to_write(handle, http::Method::POST).await
    })
    .await;
    result.unwrap();
    let name = created.name_any();
    assert!(name.starts_with("cluster-00000-") && name.len() <= 63);
    assert_eq!(created.annotations()[MARKER], "fabric/a");
    assert!(created.metadata().owner_references.is_none());
    assert_eq!(
        json::to_value(&created.spec).unwrap(),
        json::json!({
            "driver": "example.com",
            "pool": {
                "name": "island-a",
                "generation": 1,
                "resourceSliceCount": 1
            },
            "devices": [{"name": "slot-0"}],
            "nodeSelector": {
                "nodeSelectorTerms": [{
                    "matchExpressions": [{
                        "key": "fabric.example.com/island",
                        "operator": "In",
                        "values": ["a"]
                    }]
                }]
            }
        })
    );
    listed.push(created);
    publish(fabric(), island(), listed.clone(), async |_| {})
        .await
        .1
        .unwrap();
    publish(
        StaticPool(default()),
        ClusterAccess::AllNodes,
        listed,
        async |handle| {
            reply_to_delete(handle, &name, "8").await;
        },
    )
    .await
    .1
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn changing_access_updates_each_chunk_once_without_renaming() {
    let pool = || one_pool("island-a", widgets(129));
    let (initial, result) = publish(pool(), ClusterAccess::AllNodes, vec![], async |handle| {
        let mut slices = vec![];
        for _ in 0..2 {
            let slice = reply_to_write(handle, http::Method::POST).await;
            assert_eq!(slice.spec.all_nodes, Some(true));
            assert!(slice.spec.node_selector.is_none());
            assert!(slice.spec.node_name.is_none());
            assert!(slice.spec.per_device_node_selection.is_none());
            assert_eq!(slice.spec.pool.generation, 1);
            assert_eq!(slice.spec.pool.resource_slice_count, 2);
            slices.push(slice);
        }
        slices
    })
    .await;
    result.unwrap();
    let names = initial
        .iter()
        .map(kube::ResourceExt::name_any)
        .collect::<Vec<_>>();
    assert_ne!(names[0], names[1]);
    let (updated, result) = publish(pool(), island(), initial, async |handle| {
        let mut slices = vec![];
        for name in names {
            let slice = reply_to_write(handle, http::Method::PUT).await;
            assert_eq!(slice.name_any(), name);
            assert_eq!(slice.spec.pool.generation, 2);
            assert_eq!(slice.spec.pool.resource_slice_count, 2);
            assert_eq!(
                ClusterAccess::NodeSelector(slice.spec.node_selector.clone().unwrap()),
                island()
            );
            assert!(slice.spec.all_nodes.is_none());
            assert!(slice.spec.node_name.is_none());
            assert!(slice.spec.per_device_node_selection.is_none());
            assert_eq!(slice.annotations()[MARKER], "fabric/a");
            slices.push(slice);
        }
        slices
    })
    .await;
    result.unwrap();
    publish(pool(), island(), updated, async |_| {})
        .await
        .1
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn foreign_pool_or_target_name_blocks_only_the_conflicting_pool() {
    let created = published_slot().await;
    let mut unmarked = marked_slice("unmarked", "island-a");
    unmarked.metadata_mut().annotations = None;
    let mut other_writer = marked_slice("other", "island-a");
    other_writer
        .annotations_mut()
        .insert(MARKER.into(), "other".into());
    let mut collision = marked_slice(&created.name_any(), "other");
    collision.spec.driver = "foreign.example.com".into();

    for conflict in [
        unmarked,
        other_writer,
        collision,
        owned_slice("local", 1, "island-a", 1, vec![]),
    ] {
        let mut pool = fabric();
        pool.0.insert("island-b".parse().unwrap(), widgets(1));
        let stale = marked_slice("stale", "island-a");
        let (_, result) = publish(pool, island(), vec![stale, conflict], async |handle| {
            let independent = reply_to_write(handle, http::Method::POST).await;
            assert_eq!(independent.spec.pool.name, "island-b");
        })
        .await;
        assert!(result.unwrap_err().to_string().contains("island-a"));
    }
}

#[tokio::test(start_paused = true)]
async fn node_owner_repair_ignores_cluster_inventory_for_the_same_driver() {
    let (publisher, mut handle) = mock_publisher(one_pool("pool-0", vec![]));
    let script = async {
        respond(&mut handle, 200, &node("node-0", "replacement")).await;
        let local = owned_slice(POOL_SLICES[0], 4, "pool-0", 1, vec![]);
        let cluster = marked_slice("cluster-slot", "island-a");
        respond(&mut handle, 200, &resource_slice_list(vec![local, cluster])).await;
        let updated = reply_to_write(&mut handle, http::Method::PUT).await;
        assert_eq!(updated.owner_references()[0].uid, "replacement");
        assert_eq!(updated.name_any(), POOL_SLICES[0]);
        assert_eq!(updated.spec.node_name.as_deref(), Some("node-0"));
        assert_eq!(updated.spec.pool.generation, 4);
    };
    let (_, result) = tokio::join!(
        script,
        tokio::time::timeout(Duration::from_secs(3), publisher.publish_once())
    );
    result.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn lost_writer_marker_blocks_cleanup_and_adoption() {
    let (unmarked, result) = publish(
        fabric(),
        island(),
        vec![marked_slice("old", "island-a")],
        async |handle| {
            let (request, send) = handle.next_request().await.unwrap();
            assert_eq!(request.method(), http::Method::POST);
            let bytes = request.into_body().collect().await.unwrap().to_bytes();
            let mut stored = json::from_slice::<resourcev1::ResourceSlice>(&bytes).unwrap();
            stored.metadata_mut().annotations = None;
            send.send_response(http::Response::new(client::Body::from(
                json::to_vec(&stored).unwrap(),
            )));
            stored
        },
    )
    .await;
    assert!(result.unwrap_err().to_string().contains(MARKER));
    let (_, retry) = publish(fabric(), island(), vec![unmarked], async |_| {}).await;
    assert!(retry.unwrap_err().to_string().contains("another publisher"));
}

#[tokio::test(start_paused = true)]
async fn dropped_selector_on_second_chunk_blocks_pruning_until_full_recovery() {
    let pool = || one_pool("island-a", widgets(129));
    let stale = marked_slice("old", "island-a");
    let ((first, second), result) =
        publish(pool(), island(), vec![stale.clone()], async |handle| {
            let first = reply_to_write(handle, http::Method::POST).await;
            let second = reply_to_write_with(handle, http::Method::POST, |spec| {
                spec.node_selector = None;
                spec.all_nodes = Some(true);
            })
            .await;
            (first, second)
        })
        .await;
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("spec.nodeSelector") && err.contains("spec.allNodes"),
        "{err}"
    );
    assert_eq!(first.spec.pool.generation, 2);
    assert_eq!(second.spec.pool.generation, 2);
    publish(
        pool(),
        island(),
        vec![first, second, stale],
        async |handle| {
            for _ in 0..2 {
                let updated = reply_to_write(handle, http::Method::PUT).await;
                assert_eq!(updated.spec.pool.generation, 3);
                assert_eq!(updated.spec.pool.resource_slice_count, 2);
                assert!(updated.spec.node_selector.is_some());
                assert!(updated.spec.all_nodes.is_none());
            }
            reply_to_delete(handle, "old", "7").await;
        },
    )
    .await
    .1
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn empty_pool_retains_one_slice_until_omitted() {
    let created = published_slot().await;
    let name = created.name_any();
    let (empty, result) = publish(
        one_pool("island-a", vec![]),
        island(),
        vec![created],
        async |handle| reply_to_write(handle, http::Method::PUT).await,
    )
    .await;
    result.unwrap();
    assert_eq!(empty.name_any(), name);
    assert_eq!(empty.spec.pool.generation, 2);
    assert_eq!(empty.spec.pool.resource_slice_count, 1);
    assert!(empty.spec.devices.is_none());
    assert!(empty.spec.node_selector.is_some());
    publish(
        StaticPool(default()),
        island(),
        vec![empty],
        async |handle| {
            reply_to_delete(handle, &name, "8").await;
        },
    )
    .await
    .1
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn retry_after_conflict_rechecks_the_recreated_objects_writer() {
    let original = published_slot().await;
    for remove in [false, true] {
        let (client, mut handle) = mock_kube_client();
        let publisher = ResourceSlicePublisher::for_cluster(
            client,
            "example.com".parse().unwrap(),
            "fabric/a",
            ClusterAccess::AllNodes,
            if remove {
                StaticPool(default())
            } else {
                fabric()
            },
        )
        .unwrap();
        let script = async {
            respond(
                &mut handle,
                200,
                &resource_slice_list(vec![original.clone()]),
            )
            .await;
            let conflict =
                kube::core::Status::failure("version changed", "Conflict").with_code(409);
            let request = respond(&mut handle, 409, &conflict).await;
            let (method, key) = if remove {
                (http::Method::DELETE, "preconditions")
            } else {
                (http::Method::PUT, "metadata")
            };
            assert_eq!(request.method(), method);
            assert!(request.uri().path().ends_with(&original.name_any()));
            let body = request_body_json(request).await;
            assert_eq!(
                body[key]["uid"],
                original.metadata().uid.as_deref().unwrap()
            );
            assert_eq!(body[key]["resourceVersion"], "8");

            let mut foreign = original.clone();
            foreign.metadata_mut().uid = Some("new-uid".into());
            foreign.metadata_mut().resource_version = Some("9".into());
            foreign
                .annotations_mut()
                .insert(MARKER.into(), "fabric/b".into());
            let list = respond(&mut handle, 200, &resource_slice_list(vec![foreign])).await;
            assert_eq!(list.method(), http::Method::GET);
        };
        let work = async {
            assert!(
                matches!(publisher.publish_once().await, Err(kube::Error::Api(status)) if status.code == 409)
            );
            let retry = publisher.publish_once().await;
            if remove {
                retry.unwrap();
            } else {
                assert!(retry.unwrap_err().to_string().contains("another publisher"));
            }
        };
        tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(script, work) })
            .await
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn missing_version_or_uid_prevents_replacement() {
    let original = published_slot().await;
    let mut missing_uid = original.clone();
    missing_uid.metadata_mut().uid = None;
    let mut missing_version = original;
    missing_version.metadata_mut().resource_version = None;
    for invalid in [missing_uid, missing_version] {
        let (_, result) = publish(
            fabric(),
            ClusterAccess::AllNodes,
            vec![invalid],
            async |_| {},
        )
        .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("UID and resourceVersion")
        );
    }
}

#[tokio::test]
async fn skip_all_requires_cluster_publication_and_a_supported_schema() {
    let (local, _) = mock_publisher(fabric());
    assert!(local.with_node_operations(NodeOperations::SkipAll).is_err());
    let (client, _) = mock_kube_client();
    let cluster = ResourceSlicePublisher::for_cluster(
        client,
        "example.com".parse().unwrap(),
        "fabric/a",
        island(),
        fabric(),
    )
    .unwrap()
    .with_node_operations(NodeOperations::SkipAll);
    k8s_openapi::k8s_if_le_1_36! {
        assert!(cluster.unwrap_err().to_string().contains("schema 1.37"));
    }
    k8s_openapi::k8s_if_ge_1_37! {
        cluster.unwrap();
    }
}

k8s_openapi::k8s_if_ge_1_37! {
    #[tokio::test(start_paused = true)]
    async fn skip_all_checks_dry_run_and_stored_policy_on_create_and_replace() {
        for replacing in [false, true] {
            for drop_at in [Some(true), Some(false), None] {
                let (client, mut handle) = mock_kube_client();
                let publisher = ResourceSlicePublisher::for_cluster(
                    client, "example.com".parse().unwrap(), "fabric/a", island(), fabric(),
                ).unwrap().with_node_operations(NodeOperations::SkipAll).unwrap();
                let list = if replacing { vec![published_slot().await] } else { vec![] };
                let server = async {
                    respond(&mut handle, 200, &resource_slice_list(list)).await;
                    for dry in [true, false] {
                        let (request, send) = handle.next_request().await.unwrap();
                        assert_eq!(request.method(), if replacing { "PUT" } else { "POST" });
                        assert_eq!(request.uri().query().unwrap_or_default().contains("dryRun=All"), dry);
                        let mut body = request_body_json(request).await;
                        assert_eq!(body["spec"]["skipNodeOperations"], json::json!(["*"]));
                        assert_eq!(body["spec"]["pool"]["generation"], if replacing { 2 } else { 1 });
                        if replacing {
                            assert_eq!(body["metadata"]["resourceVersion"], "8");
                        }
                        if drop_at == Some(dry) {
                            body["spec"].as_object_mut().unwrap().remove("skipNodeOperations");
                        }
                        send.send_response(http::Response::new(client::Body::from(
                            json::to_vec(&body).unwrap(),
                        )));
                        if drop_at == Some(dry) {
                            break;
                        }
                    }
                };
                let (_, result) = tokio::time::timeout(Duration::from_secs(3), async {
                    tokio::join!(server, publisher.publish_once())
                }).await.unwrap();
                if drop_at.is_some() {
                    assert!(result.unwrap_err().to_string().contains("spec.skipNodeOperations"));
                } else {
                    result.unwrap();
                }
            }
        }
    }
}
