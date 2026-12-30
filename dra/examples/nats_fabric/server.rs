//! A reload is complete only after a new TLS login and full live enumeration.
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::process::Stdio;

use camino::Utf8PathBuf;
use camino_tempfile::NamedUtf8TempFile;
use camino_tempfile::Utf8TempDir;
use http_body_util::BodyExt as _;
use http_body_util::Empty;
use hyper_util::client::legacy;
use hyper_util::rt::TokioExecutor;
use nkeys::KeyPair;
use tokio::process;
use tokio::time;

use super::*;

pub(super) type Accounts = BTreeMap<String, BTreeSet<String>>;

#[derive(Deserialize)]
struct AccountList {
    server_id: String,
    accounts: Vec<String>,
}

#[derive(Deserialize)]
struct Connections {
    server_id: String,
    offset: usize,
    total: usize,
    num_connections: usize,
    connections: Vec<Connection>,
}

#[derive(Deserialize)]
struct Connection {
    cid: u64,
    account: String,
    authorized_user: String,
}

pub(super) struct Server {
    child: process::Child,
    dir: Utf8TempDir,
    tls: Utf8PathBuf,
    listen: &'static str,
    pub(super) url: String,
    monitor: String,
    probe: KeyPair,
    accounts: Accounts,
}

fn configure(
    dir: &Utf8Path,
    tls: &Utf8Path,
    listen: &str,
    accounts: &Accounts,
) -> io::Result<KeyPair> {
    let probe = KeyPair::new_user();
    let mut config = json::json!({
        "listen": listen,
        "http": "127.0.0.1:-1",
        "tls": {
            "cert_file": tls.join("tls.crt").as_str(),
            "key_file": tls.join("tls.key").as_str()
        },
        "accounts": {
            "control": {"users": [{"nkey": probe.public_key()}]}
        }
    });
    let mut seen = BTreeSet::new();
    for (name, members) in accounts {
        if !name.starts_with("fabric-") {
            return Err(invalid());
        }
        let mut users = Vec::new();
        for key in members {
            if !seen.insert(key) || !participant::valid_key(key) {
                return Err(invalid());
            }
            users.push(json::json!({
                "nkey": key,
                "permissions": {
                    "publish": ["fabric.*", "_INBOX.>"],
                    "subscribe": ["fabric.*", "_INBOX.>"]
                }
            }));
        }
        config["accounts"][name] = json::json!({"users": users});
    }
    let file = NamedUtf8TempFile::new_in(dir)?;
    json::to_writer(file.as_file(), &config)?;
    file.persist(dir.join("broker.conf"))
        .map_err(io::Error::other)?;
    Ok(probe)
}

impl Server {
    pub(super) async fn start(tls: &Utf8Path, listen: &'static str) -> io::Result<Self> {
        #[derive(Deserialize)]
        struct Ports {
            nats: Vec<String>,
            monitoring: [String; 1],
        }

        let version = process::Command::new("nats-server")
            .arg("-v")
            .output()
            .await?;
        if !version.status.success() || version.stdout.trim_ascii() != b"nats-server: v2.15.4" {
            return Err(io::Error::other("requires nats-server v2.15.4"));
        }
        let dir = camino_tempfile::Builder::new()
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()?;
        let accounts = Accounts::new();
        let probe = configure(dir.path(), tls, listen, &accounts)?;
        let mut child = process::Command::new("nats-server")
            .arg("-c")
            .arg(dir.path().join("broker.conf"))
            .arg("--ports_file_dir")
            .arg(dir.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let pid = child.id().ok_or_else(invalid)?;
        let ports = dir.path().join(format!("nats-server_{pid}.ports"));
        let (url, monitor) = loop {
            if child.try_wait()?.is_some() {
                return Err(io::Error::other("broker startup failed"));
            }
            if let Ok(bytes) = fs::read(&ports)
                && let Ok(Ports {
                    nats,
                    monitoring: [monitor],
                }) = json::from_slice(&bytes)
            {
                let (_, port) = nats
                    .first()
                    .ok_or_else(invalid)?
                    .rsplit_once(':')
                    .ok_or_else(invalid)?;
                break (format!("tls://127.0.0.1:{port}"), monitor);
            }
            time::sleep(Duration::from_millis(25)).await;
        };
        Ok(Self {
            child,
            dir,
            tls: tls.into(),
            listen,
            url,
            monitor,
            probe,
            accounts,
        })
    }

    async fn signal(&mut self) -> io::Result<()> {
        if self.child.try_wait()?.is_some() {
            return Err(invalid());
        }
        let pid = self.child.id().ok_or_else(invalid)?;
        let status = process::Command::new("nats-server")
            .args(["--signal", &format!("reload={pid}")])
            .kill_on_drop(true)
            .status()
            .await?;
        if !status.success() {
            return Err(invalid());
        }
        Ok(())
    }

    async fn read<T: serde::de::DeserializeOwned>(&self, path: &str) -> io::Result<T> {
        let client =
            legacy::Client::builder(TokioExecutor::new()).build_http::<Empty<&'static [u8]>>();
        let uri = format!("{}/{path}", self.monitor)
            .parse()
            .map_err(io::Error::other)?;
        let response = client.get(uri).await.map_err(io::Error::other)?;
        if !response.status().is_success() {
            return Err(invalid());
        }
        let body = response
            .into_body()
            .collect()
            .await
            .map_err(io::Error::other)?;
        json::from_slice(&body.to_bytes()).map_err(io::Error::other)
    }

    async fn verify(&self) -> io::Result<()> {
        let seed = self.probe.seed().map_err(|_| invalid())?;
        let control = options(seed, &self.tls.join("ca.crt"))
            .connect(&self.url)
            .await
            .map_err(|e| io::Error::other(e.kind().to_string()))?;
        let id = control.server_info().server_id;
        let list = self.read::<AccountList>("accountz").await?;
        let sessions = self.read::<Connections>("connz?auth=1").await?;
        let mut expected = self.accounts.keys().cloned().collect::<BTreeSet<_>>();
        expected.extend(["control".into(), "$G".into(), "$SYS".into()]);
        if id.is_empty()
            || list.server_id != id
            || sessions.server_id != id
            || list.accounts.len() != expected.len()
            || list.accounts.into_iter().collect::<BTreeSet<_>>() != expected
            || sessions.offset != 0
            || sessions.total != sessions.num_connections
            || sessions.total != sessions.connections.len()
        {
            return Err(invalid());
        }
        let mut probe = false;
        let mut ids = BTreeSet::new();
        for session in sessions.connections {
            if !ids.insert(session.cid) {
                return Err(invalid());
            }
            if session.account == "control" && session.authorized_user == self.probe.public_key() {
                probe = true;
            } else if !self
                .accounts
                .get(&session.account)
                .is_some_and(|keys| keys.contains(&session.authorized_user))
            {
                return Err(invalid());
            }
        }
        if !probe {
            return Err(invalid());
        }
        Ok(())
    }

    pub(super) async fn apply(&mut self, accounts: Accounts, refresh: bool) -> io::Result<()> {
        if refresh || accounts != self.accounts {
            self.probe = configure(self.dir.path(), &self.tls, self.listen, &accounts)?;
            self.signal().await?;
            self.accounts = accounts;
        }
        let deadline = time::Instant::now() + Duration::from_secs(5);
        loop {
            match self.verify().await {
                Ok(()) => return Ok(()),
                Err(error) if time::Instant::now() >= deadline => return Err(error),
                Err(_) => time::sleep(Duration::from_millis(80)).await,
            }
        }
    }
}

#[cfg(test)]
pub(super) async fn test_tls(dir: &Utf8Path) -> io::Result<()> {
    let result = process::Command::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/examples/nats_fabric/tls.sh"
    ))
    .arg(dir)
    .kill_on_drop(true)
    .output()
    .await?;
    if !result.status.success() {
        return Err(io::Error::other("test certificate generation failed"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
