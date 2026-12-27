use std::fs;

use camino_tempfile::Utf8TempDir;
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;

use k8s_device_plugin_dra_controller::TimeExt as _;
use k8s_device_plugin_test::kube_mock::MockKubeHandle;
use k8s_device_plugin_test::kube_mock::mock_kube_client;
use k8s_device_plugin_test::kube_mock::respond;

use super::*;
use crate::tests::active;
use crate::tests::active_claim;

fn local(operations: NodeOperations) -> Participant {
    Participant {
        name: "member-a".into(),
        uid: "first".into(),
        node: "node-a".into(),
        operations,
        slot: fabric(operations).unwrap(),
    }
}

fn reservation(name: &str, uid: &str) -> resourcev1::ResourceClaimConsumerReference {
    resourcev1::ResourceClaimConsumerReference {
        name: name.into(),
        uid: uid.into(),
        resource: "pods".into(),
        ..default()
    }
}

async fn shared() -> resourcev1::ResourceClaim {
    let mut claim = active_claim().await;
    claim.status.as_mut().unwrap().reserved_for = Some(vec![
        reservation("member-a", "first"),
        reservation("member-b", "second"),
    ]);
    claim
}

fn message(uid: &str, node: &str) -> json::Value {
    json::json!({
        "version": 1,
        "podUid": uid,
        "node": node,
        "claimUid": "claim",
        "epoch": "backend:1"
    })
}

fn pod(name: &str, uid: &str, node: &str) -> corev1::Pod {
    corev1::Pod {
        metadata: metav1::ObjectMeta {
            namespace: Some(NAMESPACE.into()),
            name: Some(name.into()),
            uid: Some(uid.into()),
            ..default()
        },
        spec: Some(corev1::PodSpec {
            node_name: Some(node.into()),
            resource_claims: Some(vec![corev1::PodResourceClaim {
                name: "fabric".into(),
                resource_claim_name: Some("shared".into()),
                ..default()
            }]),
            ..default()
        }),
        status: Some(corev1::PodStatus {
            phase: Some("Pending".into()),
            init_container_statuses: Some(vec![corev1::ContainerStatus {
                name: "arrive".into(),
                state: Some(corev1::ContainerState {
                    terminated: Some(corev1::ContainerStateTerminated {
                        message: Some(message(uid, node).to_string()),
                        ..default()
                    }),
                    ..default()
                }),
                ..default()
            }]),
            ..default()
        }),
    }
}

async fn get(handle: &mut MockKubeHandle, path: &str, value: &impl Serialize) {
    let request = respond(handle, 200, value).await;
    assert_eq!(request.method(), http::Method::GET);
    assert_eq!(request.uri().path(), path);
}

const CLAIM_PATH: &str = "/apis/resource.k8s.io/v1/namespaces/fabric-example/resourceclaims/shared";
const BACKEND_PATH: &str = "/api/v1/namespaces/fabric-system/configmaps/fabric-slot";

async fn current(handle: &mut MockKubeHandle, claim: &resourcev1::ResourceClaim) {
    get(handle, CLAIM_PATH, claim).await;
    get(handle, BACKEND_PATH, &active("claim", 1)).await;
}

async fn arrive(
    operations: NodeOperations,
    claim: &resourcev1::ResourceClaim,
    mount: Option<&json::Value>,
    success: bool,
) {
    let dir = Utf8TempDir::new().unwrap();
    let file = dir.path().join("metadata");
    let output = dir.path().join("message");
    if let Some(value) = mount {
        fs::write(&file, value.to_string()).unwrap();
    }
    let (client, mut handle) = mock_kube_client();
    let participant = local(operations);
    let script = async {
        current(&mut handle, claim).await;
        if success {
            current(&mut handle, claim).await;
        }
        drop(handle);
    };
    let (_, result) = tokio::join!(script, participant.arrive(&client, &file, &output));
    if success {
        result.unwrap();
        assert_eq!(
            json::from_slice::<json::Value>(&fs::read(output).unwrap()).unwrap(),
            message("first", "node-a")
        );
    } else {
        assert!(result.is_err());
        assert!(!output.exists());
    }
}

#[tokio::test]
async fn arrival_verifies_the_local_mount_and_reservation() {
    let mut claim = shared().await;
    let mut doc = json::json!({
        "apiVersion": "metadata.resource.k8s.io/v1beta1",
        "kind": "DeviceMetadata",
        "metadata": {
            "namespace": "fabric-example",
            "name": "shared",
            "uid": "claim"
        },
        "requests": [{
            "name": "fabric",
            "devices": [{
                "driver": "fabric.example.com",
                "pool": "island-a",
                "name": "slot-0"
            }]
        }]
    });
    let op = NodeOperations::Required;
    arrive(op, &claim, Some(&doc), true).await;
    arrive(op, &claim, None, false).await;
    for pointer in [
        "/metadata/name",
        "/metadata/namespace",
        "/metadata/uid",
        "/requests/0/name",
        "/requests/0/devices/0/name",
        "/requests/0/devices/0/pool",
        "/requests/0/devices/0/driver",
    ] {
        let mut wrong = doc.clone();
        *wrong.pointer_mut(pointer).unwrap() = "wrong".into();
        assert!(validate_mount(&json::to_vec(&wrong).unwrap(), "claim").is_err());
    }
    claim
        .status
        .as_mut()
        .unwrap()
        .reserved_for
        .as_mut()
        .unwrap()[0]
        .api_group = Some("wrong".into());
    arrive(op, &claim, Some(&doc), false).await;
    doc["metadata"]["uid"] = "old".into();
    arrive(op, &shared().await, Some(&doc), false).await;
}

k8s_openapi::k8s_if_ge_1_37! {
    #[tokio::test]
    async fn wildcard_arrival_requires_no_local_file() {
        let mut claim = shared().await;
        arrive(NodeOperations::SkipAll,&claim,None,false).await;
        claim.allocation_results_mut().unwrap()[0].skip_node_operations = Some(vec!["*".into()]);
        arrive(NodeOperations::SkipAll,&claim,None,true).await;
    }
}

#[test]
fn only_current_successful_arrivals_count() {
    let b = pod("member-b", "second", "node-b");
    let check = |p: &corev1::Pod| Arrival::from_pod(p, "member-b");
    assert!(check(&b).unwrap().is_some());
    let mut changed = b.clone();
    changed.metadata_mut().uid = Some("replacement".into());
    assert!(check(&changed).is_err());
    let mut deleting = b.clone();
    deleting.metadata_mut().deletion_timestamp = Some(metav1::Time::now());
    assert!(check(&deleting).unwrap().is_none());
    let mut failed = b.clone();
    failed.status.as_mut().unwrap().phase = Some("Failed".into());
    assert!(check(&failed).unwrap().is_none());
    let mut previous = b.clone();
    let status = &mut previous
        .status
        .as_mut()
        .unwrap()
        .init_container_statuses
        .as_mut()
        .unwrap()[0];
    status.last_state = status.state.take();
    assert!(check(&previous).unwrap().is_none());
    for (code, body) in [
        (1, Some(message("second", "node-b").to_string())),
        (0, None),
        (0, Some("{".into())),
    ] {
        let mut invalid = b.clone();
        let done = invalid
            .status
            .as_mut()
            .unwrap()
            .init_container_statuses
            .as_mut()
            .unwrap()[0]
            .state
            .as_mut()
            .unwrap()
            .terminated
            .as_mut()
            .unwrap();
        done.exit_code = code;
        done.message = body;
        assert!(check(&invalid).is_err());
    }
}

const A: &str = "/api/v1/namespaces/fabric-example/pods/member-a";
const B: &str = "/api/v1/namespaces/fabric-example/pods/member-b";

async fn pair(handle: &mut MockKubeHandle, claim: &resourcev1::ResourceClaim, peer: &corev1::Pod) {
    current(handle, claim).await;
    get(handle, A, &pod("member-a", "first", "node-a")).await;
    get(handle, B, peer).await;
}

async fn wait(client: &kube::Client) -> io::Result<()> {
    let unused = Utf8Path::new("/unused");
    bounded(coordinate(
        &local(NodeOperations::Required),
        client,
        "wait",
        unused,
        unused,
    ))
    .await
}

#[tokio::test(start_paused = true)]
async fn requires_two_current_arrivals_even_after_peer_replacement() {
    let claim = shared().await;
    let b = pod("member-b", "second", "node-b");
    let mut changed = claim.clone();
    changed
        .status
        .as_mut()
        .unwrap()
        .reserved_for
        .as_mut()
        .unwrap()[1]
        .uid = "new".into();
    let replacement = pod("member-b", "new", "node-b");
    let (client, mut handle) = mock_kube_client();
    let script = async {
        let request = respond(
            &mut handle,
            503,
            &kube::core::Status::failure("retry", "ServiceUnavailable").with_code(503),
        )
        .await;
        assert_eq!(request.method(), http::Method::GET);
        let mut waiting = b.clone();
        waiting.status.as_mut().unwrap().init_container_statuses = None;
        pair(&mut handle, &claim, &waiting).await;
        pair(&mut handle, &claim, &b).await;
        current(&mut handle, &claim).await;
        // A membership change between the two claim reads breaks stability.
        pair(&mut handle, &claim, &b).await;
        current(&mut handle, &changed).await;
        pair(&mut handle, &changed, &b).await;
        for _ in 0..2 {
            pair(&mut handle, &changed, &replacement).await;
            current(&mut handle, &changed).await;
        }
        drop(handle);
    };
    tokio::join!(script, wait(&client)).1.unwrap();
}

#[tokio::test]
async fn ambiguous_or_stale_pair_cannot_release_the_waiter() {
    let claim = shared().await;
    let peer = pod("member-b", "second", "node-b");
    let mut extra = claim.clone();
    extra
        .status
        .as_mut()
        .unwrap()
        .reserved_for
        .as_mut()
        .unwrap()
        .push(reservation("member-c", "third"));
    let mut duplicate = claim.clone();
    duplicate
        .status
        .as_mut()
        .unwrap()
        .reserved_for
        .as_mut()
        .unwrap()[1] = reservation("member-a", "first");
    let mut stale = peer.clone();
    let mut wrong_epoch = message("second", "node-b");
    wrong_epoch["epoch"] = "backend:0".into();
    stale
        .status
        .as_mut()
        .unwrap()
        .init_container_statuses
        .as_mut()
        .unwrap()[0]
        .state
        .as_mut()
        .unwrap()
        .terminated
        .as_mut()
        .unwrap()
        .message = Some(wrong_epoch.to_string());
    let participant = local(NodeOperations::Required);
    for (snapshot, b) in [
        (&extra, &peer),
        (&duplicate, &peer),
        (&claim, &stale),
        (&claim, &pod("member-b", "second", "node-a")),
    ] {
        let (client, mut handle) = mock_kube_client();
        let (_, observed) =
            tokio::join!(pair(&mut handle, snapshot, b), participant.observe(&client));
        assert!(observed.unwrap().is_none());
    }
    let mut recreated = claim.clone();
    recreated.metadata_mut().uid = Some("new".into());
    let mut mismatched = claim.clone();
    mismatched.allocation_results_mut().unwrap()[0].device = "other".into();
    for invalid in [recreated, mismatched] {
        let (client, mut handle) = mock_kube_client();
        let script = async {
            pair(&mut handle, &claim, &peer).await;
            current(&mut handle, &invalid).await;
        };
        assert!(
            tokio::join!(script, participant.observe(&client))
                .1
                .is_err()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn stalled_backend_reads_retry_until_the_collective_deadline() {
    let claim = shared().await;
    let (client, mut handle) = mock_kube_client();
    let mut attempts = 0;
    let script = async {
        loop {
            get(&mut handle, CLAIM_PATH, &claim).await;
            let (request, reply) = handle.next_request().await.unwrap();
            assert_eq!(request.method(), http::Method::GET);
            assert_eq!(request.uri().path(), BACKEND_PATH);
            attempts += 1;
            time::sleep(Duration::from_secs(6)).await;
            drop(reply);
        }
    };
    let start = time::Instant::now();
    tokio::select! {
        () = script => unreachable!(),
        result = wait(&client) => assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut),
    }
    assert!(attempts > 1);
    assert_eq!(start.elapsed(), Duration::from_secs(120));
}

#[tokio::test(start_paused = true)]
async fn missing_peer_and_stalled_get_share_a_hard_deadline() {
    let claim = shared().await;
    for stalled in [false, true] {
        let (client, mut handle) = mock_kube_client();
        let script = async {
            loop {
                current(&mut handle, &claim).await;
                get(&mut handle, A, &pod("member-a", "first", "node-a")).await;
                if stalled {
                    std::future::pending::<()>().await;
                }
                let request = respond(
                    &mut handle,
                    404,
                    &kube::core::Status::failure("absent", "NotFound").with_code(404),
                )
                .await;
                assert_eq!(request.uri().path(), B);
                assert_eq!(request.method(), http::Method::GET);
            }
        };
        let start = time::Instant::now();
        tokio::select! {
            () = script => unreachable!(),
            result = wait(&client) => assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut),
        }
        assert_eq!(start.elapsed(), Duration::from_secs(120));
    }
}

#[tokio::test(start_paused = true)]
async fn denied_api_read_fails_promptly_without_leaking_response() {
    let (client, mut handle) = mock_kube_client();
    let denied = kube::core::Status::failure("sensitive", "Forbidden").with_code(403);
    let start = time::Instant::now();
    let (request, result) = tokio::join!(respond(&mut handle, 403, &denied), wait(&client));
    assert_eq!(request.method(), http::Method::GET);
    assert_eq!(
        result.unwrap_err().to_string(),
        "participant API read failed"
    );
    assert!(start.elapsed() < Duration::from_secs(1));
}
