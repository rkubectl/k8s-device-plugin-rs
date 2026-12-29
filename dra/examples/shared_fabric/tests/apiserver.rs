//! Isolated API compatibility check. Never infer a client from the host.
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt as _;
use std::process::Child;
use std::process::Command;

use tokio::time;

use super::*;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
#[ignore = "requires pinned envtest binaries and the 1.37 schema, run dra/hack/check-kubernetes-1.38.sh"]
async fn kubernetes_1_38() -> Result<()> {
    let assets = fs::canonicalize(env::var("KUBEBUILDER_ASSETS")?)?;
    // Keep the etcd socket path short and credentials private.
    let dir = camino_tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")?;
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

    reconcile(client, &fabric).await?;
    let stale = Backend::read(client, SINGLE, &fabric).await?;
    assert!(matches!(stale.state(), State::Pending { .. }));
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
    reconcile(client, &fabric).await?;
    assert_eq!(
        Backend::read(client, SINGLE, &fabric).await?.state(),
        &State::Idle
    );
    claims.delete("shared", &default()).await?;
    withdraw(client.clone(), Deployment::Single).await?;
    assert!(slices.list(&default()).await?.items.is_empty());
    Ok(())
}
