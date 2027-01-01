//! Private loopback control plane for fabric tests. Never load the host kubeconfig.
use std::env;
use std::fs;
use std::io;
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt as _;
use std::process::Child;
use std::process::Command;
use std::time::Duration;

use camino::Utf8Path;
use camino_tempfile::Utf8TempDir;
use tokio::time;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub(crate) struct Server(pub(crate) Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

// Keep Unix socket paths short and credentials and worker data private.
pub(crate) fn private_dir() -> io::Result<Utf8TempDir> {
    camino_tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
}

pub(crate) struct ControlPlane {
    pub(crate) client: kube::Client,
    _api: Server,
    _etcd: Server,
}

// The serving certificate can be visible before the API server finishes
// writing it. Retry client construction and the readiness request together.
async fn ready_client(config: &kube::Config) -> Option<kube::Client> {
    let client = kube::Client::try_from(config.clone()).ok()?;
    let request = http::Request::get("/readyz").body(Vec::new()).ok()?;
    client.request_text(request).await.ok()?;
    Some(client)
}

pub(crate) async fn start(path: &Utf8Path) -> Result<ControlPlane> {
    start_with(path, &[]).await
}

pub(crate) async fn start_with(path: &Utf8Path, args: &[&str]) -> Result<ControlPlane> {
    let assets = fs::canonicalize(env::var("KUBEBUILDER_ASSETS")?)?;
    let mut random = [0; 16];
    getrandom::fill(&mut random).map_err(|_| io::Error::other("cannot generate fixture token"))?;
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
            .args(args)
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

    let mut config = kube::Config::new(format!("https://{addr}").parse()?);
    config.auth_info.token = Some(token.into());
    config.root_cert_file = Some(path.join("apiserver.crt").into_std_path_buf());
    let client = time::timeout(Duration::from_secs(60), async {
        loop {
            assert_eq!(etcd.0.try_wait()?, None, "etcd exited");
            assert_eq!(api.0.try_wait()?, None, "kube-apiserver exited");
            if let Some(client) = ready_client(&config).await {
                return Result::Ok(client);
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
    Ok(ControlPlane {
        client,
        _api: api,
        _etcd: etcd,
    })
}

#[tokio::test]
async fn incomplete_serving_certificate_is_not_ready() -> Result<()> {
    let dir = private_dir()?;
    let cert = dir.path().join("apiserver.crt");
    let mut config = kube::Config::new("https://127.0.0.1:0".parse()?);
    config.root_cert_file = Some(cert.as_std_path().into());
    assert!(ready_client(&config).await.is_none());
    for content in ["", "-----BEGIN CERTIFICATE-----\n"] {
        fs::write(&cert, content)?;
        assert!(ready_client(&config).await.is_none());
    }
    Ok(())
}
