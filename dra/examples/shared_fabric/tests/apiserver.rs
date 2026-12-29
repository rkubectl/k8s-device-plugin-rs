//! Isolated API compatibility check. Never infer a client from the host.
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt as _;
use std::process::Child;
use std::process::Command;

use tokio::net;
use tokio::time;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport;

use k8s_device_plugin_test::dra_plugin::MockDraPluginClient;

use super::*;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct Server(Child);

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
#[ignore = "requires pinned envtest binaries and the 1.37 schema, run dra/hack/check-kubernetes-1.38.sh"]
async fn kubernetes_1_38() -> Result<()> {
    let assets = fs::canonicalize(env::var("KUBEBUILDER_ASSETS")?)?;
    let dir = private_dir()?;
    let path = dir.path();
    let mut random = [0; 16];
    getrandom::fill(&mut random).unwrap();
    let token = format!("{:032x}", u128::from_ne_bytes(random));
    fs::write(
        path.join("tokens"),
        format!("{token},fixture,fixture,system:masters\n"),
    )?;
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
    time::timeout(Duration::from_secs(60), exercise(&client)).await?
}

async fn exercise(client: &kube::Client) -> Result<()> {
    for name in [backend::SYSTEM, NAMESPACE] {
        let mut namespace = corev1::Namespace::default();
        namespace.metadata_mut().name = Some(name.into());
        client
            .cluster_k::<corev1::Namespace>()
            .create(&default(), &namespace)
            .await?;
    }
    let mut map = slot(0, &json::json!("Idle"));
    map.metadata_mut().uid = None;
    map.metadata_mut().resource_version = None;
    client
        .config_maps(backend::SYSTEM)
        .create(&default(), &map)
        .await?;

    for mode in [NodeOperations::Required, NodeOperations::SkipAll] {
        lifecycle(client, mode).await?;
    }
    Ok(())
}

async fn lifecycle(client: &kube::Client, mode: NodeOperations) -> Result<()> {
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
    publisher.publish_once().await?;
    assert_eq!(
        slices.get(&slice.name_any()).await?.resource_version(),
        slice.resource_version()
    );

    // Stand in for the scheduler. Match the fixture to the published slot.
    let claims = client.resource_claims(NAMESPACE);
    let mut claim = allocation("");
    claim.metadata_mut().uid = None;
    claim.metadata_mut().resource_version = None;
    claim.allocation_mut().unwrap().allocation_timestamp = Some(metav1::Time::now());
    let result = &mut claim.allocation_results_mut().unwrap()[0];
    assert_eq!(device.binding_conditions, result.binding_conditions);
    assert_eq!(
        device.binding_failure_conditions,
        result.binding_failure_conditions
    );
    k8s_openapi::k8s_if_ge_1_37! {
        let expected = (mode == NodeOperations::SkipAll).then(|| vec!["*".into()]);
        assert_eq!(spec.skip_node_operations, expected);
        result.skip_node_operations.clone_from(&spec.skip_node_operations);
    }
    let status = claim.status.take();
    let mut created = claims.create(&default(), &claim).await?;
    created.status = status;
    let mut allocated = claims
        .replace_status("shared", &default(), &created)
        .await?;
    assert!(fabric.allocated(&allocated));
    let uid = allocated.uid().unwrap();
    let first = Worker::new(client)?;

    reconcile(client, &fabric).await?;
    let stale = Backend::read(client, SINGLE, &fabric).await?;
    assert!(matches!(stale.state(), State::Pending { .. }));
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

    // Reserve, record Pending, activate and report Ready on fresh observations.
    for _ in 0..4 {
        reconcile(client, &fabric).await?;
    }
    let active = Backend::read(client, SINGLE, &fabric).await?;
    let mut ready = claims.get("shared").await?;
    assert_ne!(stale.epoch(), active.epoch());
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

    // The API server must drop device markers when the allocation is removed.
    ready.status.as_mut().unwrap().allocation = None;
    let released = claims.replace_status("shared", &default(), &ready).await?;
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
