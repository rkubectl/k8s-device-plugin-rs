//! Isolated API compatibility check. Never infer a client from the host.
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::Child;
use std::process::Command;

use futures::TryStreamExt as _;
use k8s_openapi::apimachinery::pkg::api::resource as apiresource;
use kube::api;
use tokio::net;
use tokio::time;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport;

use k8s_device_plugin_test::dra_plugin::MockDraPluginClient;

use super::*;

mod multi;
mod restart;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct Server(Child);

impl Server {
    fn component(assets: &Path, dir: &Utf8Path, name: &str, args: &[&str]) -> Result<Self> {
        let mut command = Command::new(assets.join(name));
        command.current_dir(dir).env_clear();
        let version = Command::new(assets.join(name))
            .env_clear()
            .arg("--version")
            .output()?;
        assert!(version.status.success(), "{name} --version failed");
        assert_eq!(
            String::from_utf8(version.stdout)?.trim(),
            "Kubernetes v1.38.0"
        );
        Ok(Self(
            command
                .args([
                    "--kubeconfig=fixture.conf",
                    "--leader-elect=false",
                    "--secure-port=0",
                ])
                .args(args)
                .spawn()?,
        ))
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

// Keep Unix socket paths short and credentials and worker data private.
fn private_dir() -> io::Result<Utf8TempDir> {
    camino_tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
}

#[tokio::test]
#[ignore = "requires pinned control plane binaries and the 1.37 schema, run dra/hack/check-kubernetes-1.38.sh"]
async fn kubernetes_1_38() -> Result<()> {
    let assets = fs::canonicalize(env::var("KUBEBUILDER_ASSETS")?)?;
    let dir = private_dir()?;
    let path = dir.path();
    // Cargo can replace the example at the same path when another schema
    // builds. Run all controller passes from this invocation's private copy.
    fs::copy(env::current_exe()?, path.join(restart::EXECUTABLE))?;
    let mut random = [0; 16];
    getrandom::fill(&mut random).unwrap();
    let token = format!("{:032x}", u128::from_ne_bytes(random));
    fs::write(
        path.join("tokens"),
        format!("{token},fixture,fixture,system:masters\n"),
    )?;
    fs::write(path.join("fixture.token"), &token)?;
    assert!(
        Command::new("openssl")
            .current_dir(path)
            .args(["genrsa", "-out", "sign.key", "2048"])
            .status()?
            .success()
    );

    let socket = format!("unix://{path}/client.sock");
    let mut etcd = Server(
        Command::new(assets.join("etcd"))
            .current_dir(path)
            .env_clear()
            .args([
                "--data-dir=data",
                &format!("--listen-client-urls={socket}"),
                &format!("--advertise-client-urls={socket}"),
                "--listen-peer-urls=http://127.0.0.1:0",
                "--initial-advertise-peer-urls=http://127.0.0.1:0",
                "--initial-cluster=default=http://127.0.0.1:0",
                "--log-level=error",
            ])
            .spawn()?,
    );
    let addr = TcpListener::bind(("127.0.0.1", 0))?.local_addr()?;
    let mut api = Server(
        Command::new(assets.join("kube-apiserver"))
            .current_dir(path)
            .env_clear()
            .args([
                "--bind-address=127.0.0.1",
                "--advertise-address=127.0.0.1",
                "--endpoint-reconciler-type=none",
                &format!("--secure-port={}", addr.port()),
                &format!("--cert-dir={path}"),
                &format!("--etcd-servers={socket}"),
                "--authorization-mode=RBAC",
                "--anonymous-auth=false",
                "--token-auth-file=tokens",
                "--service-cluster-ip-range=10.0.0.0/24",
                "--service-account-issuer=https://kubernetes.default.svc",
                "--service-account-key-file=sign.key",
                "--service-account-signing-key-file=sign.key",
            ])
            .spawn()?,
    );

    let cert = path.join("apiserver.crt");
    let mut config = kube::Config::new(format!("https://{addr}").parse()?);
    config.auth_info.token = Some(token.into());
    config.root_cert_file = Some(cert.clone().into_std_path_buf());
    let client = time::timeout(Duration::from_secs(60), async {
        loop {
            assert_eq!(etcd.0.try_wait()?, None, "etcd exited");
            assert_eq!(api.0.try_wait()?, None, "kube-apiserver exited");
            if cert.exists() {
                let client = kube::Client::try_from(config.clone())?;
                let request = http::Request::get("/readyz").body(Vec::new())?;
                if client.request_text(request).await.is_ok() {
                    return Result::Ok(client);
                }
            }
            time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await??;
    assert_eq!(client.apiserver_version().await?.git_version, "v1.38.0");
    // All child processes resolve the CA and token relative to this private file.
    fs::write(
        path.join("fixture.conf"),
        format!(
            "apiVersion: v1
kind: Config
clusters:
- name: local
  cluster:
    server: https://{addr}
    certificate-authority: apiserver.crt
users:
- name: fixture
  user:
    tokenFile: fixture.token
contexts:
- name: local
  context:
    cluster: local
    user: fixture
current-context: local
"
        ),
    )?;
    let mut controller = Server::component(
        &assets,
        path,
        "kube-controller-manager",
        &["--controllers=resourceclaim-controller"],
    )?;
    let mut scheduler = Server::component(&assets, path, "kube-scheduler", &[])?;
    tokio::select! {
        result = time::timeout(Duration::from_secs(180), exercise(&client, path)) => result?,
        result = async {
            loop {
                time::sleep(Duration::from_millis(250)).await;
                assert_eq!(scheduler.0.try_wait()?, None, "kube-scheduler exited");
                assert_eq!(controller.0.try_wait()?, None, "kube-controller-manager exited");
            }
        } => result,
    }
}

async fn exercise(client: &kube::Client, dir: &Utf8Path) -> Result<()> {
    for name in [backend::SYSTEM, NAMESPACE] {
        let mut namespace = corev1::Namespace::default();
        namespace.metadata_mut().name = Some(name.into());
        client
            .cluster_k::<corev1::Namespace>()
            .create(&default(), &namespace)
            .await?;
    }
    let mut account = corev1::ServiceAccount::default();
    account.metadata_mut().name = Some("default".into());
    client
        .namespaced_k::<corev1::ServiceAccount>(NAMESPACE)
        .create(&default(), &account)
        .await?;
    let spec = resourcev1::DeviceClassSpec {
        selectors: Some(vec![resourcev1::DeviceSelector {
            cel: Some(resourcev1::CELDeviceSelector {
                expression: format!("device.driver == '{DRIVER}'"),
            }),
        }]),
        ..default()
    };
    k8s_openapi::k8s_if_ge_1_37! {
        let spec = Some(spec);
    }
    let class = resourcev1::DeviceClass {
        metadata: metav1::ObjectMeta {
            name: Some("fabric".into()),
            ..default()
        },
        spec,
    };
    client
        .cluster_k::<resourcev1::DeviceClass>()
        .create(&default(), &class)
        .await?;
    let nodes = client.nodes();
    for name in ["worker-a", "worker-b"] {
        let mut node = corev1::Node::default();
        node.metadata_mut().name = Some(name.into());
        node.labels_mut()
            .insert("fabric.example.com/island".into(), "a".into());
        node.labels_mut()
            .insert("kubernetes.io/hostname".into(), name.into());
        let mut node = nodes.create(&default(), &node).await?;
        // A, B and C can each run one consumer here. Only fabric capacity
        // should keep C waiting when both devices are allocated.
        let capacity = BTreeMap::from([("pods".into(), apiresource::Quantity("3".into()))]);
        node.status = Some(corev1::NodeStatus {
            allocatable: Some(capacity.clone()),
            capacity: Some(capacity),
            conditions: Some(vec![corev1::NodeCondition {
                type_: "Ready".into(),
                status: "True".into(),
                ..default()
            }]),
            declared_features: Some(vec!["DRAOptionalNodeOperations".into()]),
            ..default()
        });
        let mut node = nodes.replace_status(name, &default(), &node).await?;
        node.spec.get_or_insert_default().taints = None;
        nodes.replace(name, &default(), &node).await?;
    }
    for binding in std::iter::once(SINGLE).chain(PAIR) {
        let mut map = slot_record(binding, String::new(), 0, &json::json!("Idle"));
        map.metadata_mut().uid = None;
        map.metadata_mut().resource_version = None;
        client
            .config_maps(backend::SYSTEM)
            .create(&default(), &map)
            .await?;
    }

    for mode in [NodeOperations::Required, NodeOperations::SkipAll] {
        lifecycle(client, mode, dir).await?;
        Box::pin(multi::exercise(client, mode)).await?;
    }
    Ok(())
}

async fn create_claim(client: &kube::Client, name: &str) -> Result<resourcev1::ResourceClaim> {
    let mut claim = resourcev1::ResourceClaim::default();
    claim.metadata_mut().name = Some(name.into());
    set_fabric_request(&mut claim);
    let created = client
        .resource_claims(NAMESPACE)
        .create(&default(), &claim)
        .await?;
    assert!(created.allocation().is_none());
    Ok(created)
}

async fn submit(
    client: &kube::Client,
    claim: &str,
    name: &str,
) -> Result<resourcev1::ResourceClaimConsumerReference> {
    let labels = BTreeMap::from([("fabric.example.com/claim".into(), claim.into())]);
    let pod = corev1::Pod {
        metadata: metav1::ObjectMeta {
            name: Some(name.into()),
            labels: Some(labels.clone()),
            ..default()
        },
        spec: Some(corev1::PodSpec {
            affinity: Some(corev1::Affinity {
                pod_anti_affinity: Some(corev1::PodAntiAffinity {
                    required_during_scheduling_ignored_during_execution: Some(vec![
                        corev1::PodAffinityTerm {
                            label_selector: Some(metav1::LabelSelector {
                                match_labels: Some(labels),
                                ..default()
                            }),
                            topology_key: "kubernetes.io/hostname".into(),
                            ..default()
                        },
                    ]),
                    ..default()
                }),
                ..default()
            }),
            automount_service_account_token: Some(false),
            restart_policy: Some("Never".into()),
            resource_claims: Some(vec![corev1::PodResourceClaim {
                name: "fabric".into(),
                resource_claim_name: Some(claim.into()),
                ..default()
            }]),
            containers: vec![corev1::Container {
                name: "participant".into(),
                image: Some("busybox:1.37".into()),
                resources: Some(corev1::ResourceRequirements {
                    claims: Some(vec![corev1::ResourceClaim {
                        name: "fabric".into(),
                        ..default()
                    }]),
                    ..default()
                }),
                ..default()
            }],
            ..default()
        }),
        ..default()
    };
    let created = client.pods(NAMESPACE).create(&default(), &pod).await?;
    Ok(resourcev1::ResourceClaimConsumerReference {
        api_group: None,
        resource: "pods".into(),
        name: created.metadata.name.unwrap(),
        uid: created.metadata.uid.unwrap(),
    })
}

async fn reservations(
    client: &kube::Client,
    name: &str,
    pods: &[&resourcev1::ResourceClaimConsumerReference],
) -> Result<resourcev1::ResourceClaim> {
    let claims = client.resource_claims(NAMESPACE);
    let deadline = time::Instant::now() + Duration::from_secs(25);
    loop {
        let claim = claims.get(name).await?;
        let refs = claim
            .status
            .as_ref()
            .and_then(|s| s.reserved_for.as_deref())
            .unwrap_or_default();
        let allocation_matches = if pods.is_empty() {
            claim.allocation().is_none() && claim.finalizers().is_empty()
        } else {
            claim.allocation().is_some()
        };
        if allocation_matches
            && refs.len() == pods.len()
            && pods.iter().all(|pod| refs.contains(pod))
        {
            return Ok(claim);
        }
        if time::Instant::now() >= deadline {
            let events = client
                .namespaced_k::<corev1::Event>(NAMESPACE)
                .list(&default())
                .await?;
            panic!(
                "waiting for {} reservations on {name}, found {refs:?}, events: {:?}",
                pods.len(),
                events.items.iter().map(|e| &e.message).collect::<Vec<_>>()
            );
        }
        time::sleep(Duration::from_millis(100)).await;
    }
}

async fn assert_unbound(
    client: &kube::Client,
    pod: &resourcev1::ResourceClaimConsumerReference,
) -> Result<()> {
    let current = client.pods(NAMESPACE).get(&pod.name).await?;
    assert_eq!(current.metadata().uid.as_ref(), Some(&pod.uid));
    assert!(current.spec.unwrap().node_name.is_none());
    Ok(())
}

async fn assert_unbound_event(
    client: &kube::Client,
    pod: &resourcev1::ResourceClaimConsumerReference,
    reason: &str,
    message: &str,
) -> Result<()> {
    // Names are reused between modes. Only accept events for this Pod UID.
    let events = client.namespaced_k::<corev1::Event>(NAMESPACE);
    let filter = api::ListParams::default()
        .fields(&format!("involvedObject.uid={},reason={reason}", pod.uid));
    let deadline = time::Instant::now() + Duration::from_secs(25);
    loop {
        let observed = events.list(&filter).await?;
        if observed
            .items
            .iter()
            .any(|e| e.message.as_deref().is_some_and(|m| m.contains(message)))
        {
            break;
        }
        assert!(
            time::Instant::now() < deadline,
            "missing {reason} with {message:?} for {}: {:?}",
            pod.name,
            observed
                .items
                .iter()
                .map(|e| &e.message)
                .collect::<Vec<_>>()
        );
        time::sleep(Duration::from_millis(100)).await;
    }
    assert_unbound(client, pod).await
}

async fn bound_node(
    client: &kube::Client,
    pod: &resourcev1::ResourceClaimConsumerReference,
) -> Result<String> {
    let pods = client.pods(NAMESPACE);
    let name = &pod.name;
    let deadline = time::Instant::now() + Duration::from_secs(25);
    loop {
        let current = pods.get(name).await?;
        assert_eq!(current.metadata().uid.as_ref(), Some(&pod.uid));
        if let Some(node) = current.spec.unwrap().node_name {
            return Ok(node);
        }
        assert!(
            time::Instant::now() < deadline,
            "{name} never bound: {:?}",
            current.status
        );
        time::sleep(Duration::from_millis(100)).await;
    }
}

async fn mark_pending(
    client: &kube::Client,
    fabric: &FabricSlot,
    pod: &resourcev1::ResourceClaimConsumerReference,
) -> Result<()> {
    reconcile(client, fabric).await?;
    reconcile(client, fabric).await?;
    assert_unbound_event(
        client,
        pod,
        "BindingConditionsPending",
        "waiting for binding conditions",
    )
    .await
}

async fn activate(
    client: &kube::Client,
    fabric: &FabricSlot,
    pod: &resourcev1::ResourceClaimConsumerReference,
) -> Result<String> {
    reconcile(client, fabric).await?;
    assert_unbound(client, pod).await?;
    reconcile(client, fabric).await?;
    bound_node(client, pod).await
}

// Force a genuine conditional-write failure at activation. A lost race is
// retryable and must neither publish Ready nor invalidate the pending epoch.
async fn conflict_at_activation(client: &kube::Client, fabric: &FabricSlot) -> Result<String> {
    let stale = Backend::read(client, SINGLE, fabric).await?;
    let claims = client.resource_claims(NAMESPACE);
    let revision = claims.get("shared").await?.resource_version();
    let maps = client.config_maps(backend::SYSTEM);
    let epoch = stale.epoch().to_owned();
    let patch = json::json!({
        "metadata": {
            "resourceVersion": stale.map.resource_version(),
            "annotations": { "fixture": epoch }
        }
    });
    maps.patch(SINGLE.name, &default(), &api::Patch::Merge(&patch))
        .await?;
    let error = fabric.reconcile(client, stale).await.unwrap_err();
    assert_conflict(error);
    let fresh = Backend::read(client, SINGLE, fabric).await?;
    assert!(matches!(fresh.state(), State::Pending { .. }));
    assert_eq!(fresh.epoch(), epoch);
    assert_eq!(claims.get("shared").await?.resource_version(), revision);
    Ok(epoch)
}

fn assert_conflict(error: io::Error) {
    let source = error
        .get_ref()
        .and_then(|e| e.downcast_ref::<kube::Error>());
    assert!(
        matches!(source, Some(kube::Error::Api(status)) if status.code == 409),
        "{error}"
    );
}

// A device can also give a definitive negative answer. Simulate its report
// on the exact Pending revision, independently of retryable activation errors.
async fn reject_provisioning(
    client: &kube::Client,
    fabric: &FabricSlot,
    pod: &resourcev1::ResourceClaimConsumerReference,
) -> Result<String> {
    mark_pending(client, fabric, pod).await?;
    let epoch = {
        let pending = Backend::read(client, SINGLE, fabric).await?;
        assert!(matches!(pending.state(), State::Pending { .. }));
        pending.epoch().to_owned()
    };
    let claims = client.resource_claims(NAMESPACE);
    let mut claim = reservations(client, "shared", &[pod]).await?;
    assert!(fabric.allocated(&claim));
    let [device] = claim
        .status
        .as_mut()
        .unwrap()
        .devices
        .as_deref_mut()
        .unwrap()
    else {
        panic!("expected one pending device");
    };
    let conditions = device.conditions.as_mut().unwrap();
    assert!(
        conditions
            .iter()
            .any(|c| c.type_ == READY && c.status == "False")
    );
    let failure = conditions.iter_mut().find(|c| c.type_ == FAILED).unwrap();
    assert_eq!(failure.status, "False");
    failure.status = "True".into();
    failure.reason = "ProvisioningRejected".into();
    failure.message = "Simulated device rejected the fabric".into();
    failure.last_transition_time = metav1::Time::now();
    let rejected = claims.replace_status("shared", &default(), &claim).await?;
    assert_unbound_event(client, pod, "FailedScheduling", "ProvisioningRejected").await?;
    await_deallocation(client, &rejected).await?;
    // The scheduler may already have reallocated this UID. The missing
    // marker must still retire the failed epoch before a fresh reservation.
    reconcile(client, fabric).await?;
    assert_eq!(
        Backend::read(client, SINGLE, fabric).await?.state(),
        &State::Idle
    );
    Ok(epoch)
}

async fn await_deallocation(
    client: &kube::Client,
    rejected: &resourcev1::ResourceClaim,
) -> Result<()> {
    // The same Pod may have been scheduled again before the next GET.
    // Require an intervening deallocation with the failed marker cleared.
    let params = api::WatchParams::default()
        .fields("metadata.name=shared")
        .disable_bookmarks()
        .timeout(25);
    let events = client
        .resource_claims(NAMESPACE)
        .watch(&params, &rejected.resource_version().unwrap())
        .await?;
    let mut events = std::pin::pin!(events);
    loop {
        let Some(api::WatchEvent::Modified(current)) = events.try_next().await? else {
            panic!("expected deallocation after binding failure");
        };
        assert_eq!(current.uid(), rejected.uid());
        if current.allocation().is_none() {
            assert!(current.device_statuses().is_none_or(<[_]>::is_empty));
            assert!(
                current
                    .status
                    .and_then(|s| s.reserved_for)
                    .is_none_or(|r| r.is_empty())
            );
            return Ok(());
        }
    }
}

async fn finish(
    client: &kube::Client,
    pod: &resourcev1::ResourceClaimConsumerReference,
    phase: &str,
) -> Result<()> {
    // Simulate only the kubelet's terminal status update. Leave the Pod bound.
    let pods = client.pods(NAMESPACE);
    let mut current = pods.get(&pod.name).await?;
    assert_eq!(current.metadata().uid.as_ref(), Some(&pod.uid));
    current.status.get_or_insert_default().phase = Some(phase.into());
    pods.replace_status(&pod.name, &default(), &current).await?;
    Ok(())
}

struct RetainedAttempt {
    failed: resourcev1::ResourceClaimConsumerReference,
    succeeded: resourcev1::ResourceClaimConsumerReference,
    epoch: String,
}

async fn retained_attempt(
    client: &kube::Client,
    fabric: &FabricSlot,
    controller: restart::Controller<'_>,
) -> Result<RetainedAttempt> {
    let failed = submit(client, "shared", "first-a").await?;
    let allocated = reservations(client, "shared", &[&failed]).await?;
    let epoch = Box::pin(controller.acquire(client, fabric, &failed, &allocated)).await?;
    let first_node = bound_node(client, &failed).await?;
    let succeeded = submit(client, "shared", "first-b").await?;
    assert_ne!(first_node, bound_node(client, &succeeded).await?);
    let shared = reservations(client, "shared", &[&failed, &succeeded]).await?;
    let active = Backend::read(client, SINGLE, fabric).await?;
    assert_eq!(active.epoch(), epoch);
    assert_eq!(shared.allocation(), allocated.allocation());
    assert!(fabric.ready(&shared, &active)?);

    finish(client, &failed, "Failed").await?;
    let remaining = reservations(client, "shared", &[&succeeded]).await?;
    assert_eq!(remaining.allocation(), shared.allocation());
    assert!(fabric.ready(&remaining, &active)?);
    finish(client, &succeeded, "Succeeded").await?;
    let released = reservations(client, "shared", &[]).await?;
    assert!(released.device_statuses().is_none_or(<[_]>::is_empty));
    reconcile(client, fabric).await?;
    assert_eq!(
        Backend::read(client, SINGLE, fabric).await?.state(),
        &State::Idle
    );
    Ok(RetainedAttempt {
        failed,
        succeeded,
        epoch,
    })
}

// Polling can miss a terminal UID that reappears for just one revision
// (Kubernetes #141276). Replay from creation through the exact deletion.
async fn assert_reservation_history(
    client: &kube::Client,
    created: &resourcev1::ResourceClaim,
    retained: &RetainedAttempt,
    a: &resourcev1::ResourceClaimConsumerReference,
    b: &resourcev1::ResourceClaimConsumerReference,
) -> Result<()> {
    let claims = client.resource_claims(NAMESPACE);
    let params = api::WatchParams::default()
        .fields("metadata.name=shared")
        .disable_bookmarks()
        .timeout(10);
    let events = claims
        .watch(&params, &created.resource_version().unwrap())
        .await?;
    let mut events = std::pin::pin!(events);
    let mut history = vec![BTreeSet::new()];
    loop {
        let event = events
            .try_next()
            .await?
            .expect("claim watch ended before deletion");
        let claim = match event {
            api::WatchEvent::Modified(claim) => claim,
            api::WatchEvent::Deleted(claim) => {
                assert_eq!(claim.uid(), created.uid());
                break;
            }
            other => panic!("unexpected claim event {other:?}"),
        };
        assert_eq!(claim.uid(), created.uid());
        let uids = claim
            .status
            .and_then(|s| s.reserved_for)
            .unwrap_or_default()
            .into_iter()
            .map(|r| r.uid)
            .collect::<BTreeSet<_>>();
        if history.last() != Some(&uids) {
            history.push(uids);
        }
    }
    let failed = &retained.failed.uid;
    let succeeded = &retained.succeeded.uid;
    assert_eq!(
        history,
        [
            BTreeSet::new(),
            BTreeSet::from([failed.clone()]),
            BTreeSet::from([failed.clone(), succeeded.clone()]),
            BTreeSet::from([succeeded.clone()]),
            BTreeSet::new(),
            BTreeSet::from([a.uid.clone()]),
            BTreeSet::new(),
            BTreeSet::from([a.uid.clone()]),
            BTreeSet::from([a.uid.clone(), b.uid.clone()]),
            BTreeSet::from([b.uid.clone()]),
            BTreeSet::new(),
        ]
    );
    Ok(())
}

async fn lifecycle(client: &kube::Client, mode: NodeOperations, dir: &Utf8Path) -> Result<()> {
    let fabric = fabric(mode)?;
    let publisher = fabric.publisher(client.clone(), WRITER, island())?;
    publisher.publish_once().await?;
    let slices = client.resource_slices();
    let listed = slices.list(&default()).await?;
    let [slice] = listed.items.as_slice() else {
        panic!("expected one fabric slice")
    };
    let spec = &slice.spec;
    assert_eq!(spec.driver, DRIVER);
    assert_eq!(spec.pool.name, POOL);
    let [device] = spec.devices.as_deref().unwrap() else {
        panic!("expected one fabric slot")
    };
    assert_eq!(device.name, SLOT);
    assert_eq!(device.binding_conditions, Some(vec![READY.into()]));
    assert_eq!(device.binding_failure_conditions, Some(vec![FAILED.into()]));
    publisher.publish_once().await?;
    assert_eq!(
        slices.get(&slice.name_any()).await?.resource_version(),
        slice.resource_version()
    );

    let claims = client.resource_claims(NAMESPACE);
    let created = create_claim(client, "shared").await?;
    let retained = retained_attempt(client, &fabric, restart::Controller { dir, mode }).await?;
    let a = submit(client, "shared", "participant-a").await?;
    reservations(client, "shared", &[&a]).await?;
    let rejected = reject_provisioning(client, &fabric, &a).await?;
    let mut allocated = reservations(client, "shared", &[&a]).await?;
    assert_eq!(allocated.uid(), created.uid());
    assert!(fabric.allocated(&allocated));
    assert!(allocated.device_statuses().is_none_or(<[_]>::is_empty));
    let result = &allocated.allocation_results().unwrap()[0];
    assert_eq!(device.binding_conditions, result.binding_conditions);
    assert_eq!(
        device.binding_failure_conditions,
        result.binding_failure_conditions
    );
    k8s_openapi::k8s_if_ge_1_37! {
        let expected = (mode == NodeOperations::SkipAll).then(|| vec!["*".into()]);
        assert_eq!(spec.skip_node_operations, expected);
        assert_eq!(result.skip_node_operations, expected);
    }
    let uid = allocated.uid().unwrap();
    let first = Worker::new(client)?;

    reconcile(client, &fabric).await?;
    let stale_epoch = {
        let stale = Backend::read(client, SINGLE, &fabric).await?;
        assert!(matches!(stale.state(), State::Pending { .. }));
        stale.epoch().to_owned()
    };
    assert_ne!(stale_epoch, rejected);
    first
        .reject_prepare(&uid, "device unavailable: no ready fabric")
        .await?;
    allocated
        .annotations_mut()
        .insert("fixture".into(), "changed".into());
    claims.replace("shared", &default(), &allocated).await?;
    reconcile(client, &fabric).await?;
    assert_eq!(
        Backend::read(client, SINGLE, &fabric).await?.state(),
        &State::Idle
    );

    mark_pending(client, &fabric, &a).await?;
    let first_node = activate(client, &fabric, &a).await?;
    let active = Backend::read(client, SINGLE, &fabric).await?;
    assert_ne!(active.epoch(), rejected);
    assert_ne!(active.epoch(), retained.epoch);
    let b = submit(client, "shared", "participant-b").await?;
    let second_node = bound_node(client, &b).await?;
    assert_ne!(first_node, second_node);
    let ready = reservations(client, "shared", &[&a, &b]).await?;
    assert_eq!(ready.allocation(), allocated.allocation());
    assert_ne!(stale_epoch, active.epoch());
    assert!(fabric.ready(&ready, &active)?);

    let second = match mode {
        NodeOperations::Required => {
            let second = Worker::new(client)?;
            let prepared = first.prepare(&uid).await?;
            assert!(prepared.error.is_empty(), "{}", prepared.error);
            assert!(prepared.devices.iter().any(|device| {
                device.cdi_device_ids == [format!("{DRIVER}/metadata={uid}_fabric")]
            }));
            let metadata = assert_attached(first.root.path(), &uid);
            assert_eq!(metadata["requests"][0]["devices"][0]["name"], SLOT);
            assert_eq!(first.prepare(&uid).await?, prepared);
            assert_eq!(assert_attached(first.root.path(), &uid), metadata);
            assert_eq!(second.prepare(&uid).await?, prepared);
            first.unprepare(&uid).await?;
            assert_eq!(assert_attached(second.root.path(), &uid), metadata);
            Some(second)
        }
        // Even a misdirected RPC for a ready controller-only claim must fail.
        NodeOperations::SkipAll => {
            first
                .reject_prepare(&uid, "device unavailable: no ready fabric")
                .await?;
            None
        }
        _ => panic!("untested node policy {mode:?}"),
    };

    // A steady-state pass and a refused withdrawal must leave all three
    // resources untouched.
    reconcile(client, &fabric).await?;
    let blocked = withdraw(client.clone(), Deployment::Single)
        .await
        .unwrap_err();
    assert_eq!(
        blocked.to_string(),
        "remove all fixture claims before withdrawal"
    );
    assert_eq!(
        slices.get(&slice.name_any()).await?.resource_version(),
        slice.resource_version()
    );
    assert_eq!(
        Backend::read(client, SINGLE, &fabric)
            .await?
            .map
            .resource_version(),
        active.map.resource_version()
    );
    assert_eq!(
        claims.get("shared").await?.resource_version(),
        ready.resource_version()
    );

    // Only the resource claim controller retires reservations and the allocation.
    let pods = client.pods(NAMESPACE);
    let delete = api::DeleteParams::default().grace_period(0);
    pods.delete(&a.name, &delete).await?;
    let remaining = reservations(client, "shared", &[&b]).await?;
    assert_eq!(remaining.allocation(), ready.allocation());
    assert!(fabric.ready(&remaining, &active)?);
    pods.delete(&b.name, &delete).await?;
    let released = reservations(client, "shared", &[]).await?;
    assert_eq!(released.uid(), created.uid());
    assert!(released.device_statuses().is_none_or(<[_]>::is_empty));
    first
        .reject_prepare(&uid, "claim is not allocated:")
        .await?;
    reconcile(client, &fabric).await?;
    assert_eq!(
        Backend::read(client, SINGLE, &fabric).await?.state(),
        &State::Idle
    );
    claims.delete("shared", &default()).await?;
    assert_reservation_history(client, &created, &retained, &a, &b).await?;
    for (pod, phase) in [
        (retained.failed, "Failed"),
        (retained.succeeded, "Succeeded"),
    ] {
        let current = pods.get(&pod.name).await?;
        assert_eq!(current.metadata().uid.as_ref(), Some(&pod.uid));
        assert_eq!(current.status.unwrap().phase.as_deref(), Some(phase));
        pods.delete(&pod.name, &delete).await?;
    }
    if let Some(second) = second {
        // Cleanup after claim deletion must be local and safe to retry.
        assert_attached(second.root.path(), &uid);
        second.unprepare(&uid).await?;
        second.unprepare(&uid).await?;
    }
    withdraw(client.clone(), Deployment::Single).await?;
    assert!(slices.list(&default()).await?.items.is_empty());
    Ok(())
}

struct Worker<'a> {
    client: &'a kube::Client,
    root: Utf8TempDir,
}

impl<'a> Worker<'a> {
    fn new(client: &'a kube::Client) -> io::Result<Self> {
        Ok(Self {
            client,
            root: private_dir()?,
        })
    }

    // Rebuild the plugin for each RPC. Only this worker's files survive.
    async fn rpc<T>(&self, call: impl AsyncFnOnce(MockDraPluginClient) -> Result<T>) -> Result<T> {
        let plugin = worker_service(self.client.clone(), self.root.path(), Deployment::Single);
        let dir = Utf8TempDir::new_in(self.root.path())?;
        let socket = dir.path().join("plugin.sock");
        let incoming = UnixListenerStream::new(net::UnixListener::bind(&socket)?);
        let server =
            transport::Server::builder().add_service(dra::v1::DraPluginServer::new(plugin));
        tokio::select! {
            result = server.serve_with_incoming(incoming) => panic!("plugin exited: {result:?}"),
            result = async { call(MockDraPluginClient::connect(socket).await?).await } => result,
        }
    }

    async fn prepare(&self, uid: &str) -> Result<dra::v1::NodePrepareResourceResponse> {
        self.rpc(async |mut plugin| {
            let mut reply = plugin.prepare_resources(vec![reference(uid)]).await?;
            Ok(reply.claims.remove(uid).unwrap())
        })
        .await
    }

    async fn reject_prepare(&self, uid: &str, reason: &str) -> Result<()> {
        let reply = self.prepare(uid).await?;
        assert!(
            reply.error.starts_with(reason),
            "expected {reason}, got {reply:?}"
        );
        assert!(reply.devices.is_empty());
        self.assert_detached(uid);
        Ok(())
    }

    async fn unprepare(&self, uid: &str) -> Result<()> {
        self.rpc(async |mut plugin| {
            let reply = plugin.unprepare_resources(vec![reference(uid)]).await?;
            let error = &reply.claims[uid].error;
            assert!(error.is_empty(), "{error}");
            Ok(())
        })
        .await?;
        self.assert_detached(uid);
        Ok(())
    }

    fn assert_detached(&self, uid: &str) {
        let root = self.root.path();
        assert!(!root.join(format!("dra-device-metadata/{uid}")).exists());
        assert!(
            !root
                .join(format!("cdi/{DRIVER}_metadata_{uid}_fabric.json"))
                .exists()
        );
    }
}
