//! A disposable Core NATS broker for the fabric lifecycle test.
//! Only the test owns the server, the configuration and the two clients per account.

use std::os::unix::fs::PermissionsExt as _;
use std::process::Stdio;

use async_nats::connection;
use camino_tempfile::NamedUtf8TempFile;
use futures::StreamExt as _;
use serde::Deserialize;
use serde::Serialize;
use tokio::process;
use tokio::sync::Mutex;
use tokio::time;

use k8s_device_plugin_dra_fabric::Owner;

use super::*;

const SUBJECT: &str = "fabric.ping";

fn random_id() -> String {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).unwrap();
    format!("{:032x}", u128::from_be_bytes(bytes))
}

// Never derive Debug for credentials or pass them on the command line.
#[derive(Clone, Serialize)]
struct User {
    user: String,
    password: String,
}

impl User {
    fn new() -> Self {
        Self {
            user: random_id(),
            password: random_id(),
        }
    }

    async fn connect(&self, url: &str) -> Result<async_nats::Client, async_nats::ConnectError> {
        async_nats::ConnectOptions::with_user_and_password(self.user.clone(), self.password.clone())
            .max_reconnects(1)
            .connect(url)
            .await
    }

    async fn denied(&self, url: &str) {
        let Err(error) = self.connect(url).await else {
            panic!("revoked account still accepts connections");
        };
        assert_eq!(
            error.kind(),
            async_nats::ConnectErrorKind::AuthorizationViolation
        );
    }
}

#[derive(Serialize)]
struct Account {
    users: [User; 2],
}

impl Account {
    fn new() -> Self {
        Self {
            users: [User::new(), User::new()],
        }
    }
}

struct Broker {
    child: process::Child,
    dir: Utf8TempDir,
    url: String,
    accounts: BTreeMap<String, Account>,
}

impl Broker {
    async fn start() -> Self {
        #[derive(Deserialize)]
        struct Ports {
            nats: [String; 1],
        }

        let dir = camino_tempfile::Builder::new()
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        // Even an empty pool must require authentication.
        let accounts = BTreeMap::from([("guard".into(), Account::new())]);
        Self::write_config(dir.path(), &accounts);
        let mut child = process::Command::new("nats-server")
            .arg("-c")
            .arg(dir.path().join("broker.conf"))
            .arg("--ports_file_dir")
            .arg(dir.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        let ports = dir.path().join(format!("nats-server_{pid}.ports"));
        let url = loop {
            assert!(
                child.try_wait().unwrap().is_none(),
                "broker exited during startup"
            );
            if let Ok(data) = fs::read(&ports)
                && let Ok(Ports { nats: [url] }) = json::from_slice(&data)
            {
                assert!(url.starts_with("nats://127.0.0.1:"));
                break url;
            }
            time::sleep(Duration::from_millis(20)).await;
        };
        Self {
            child,
            dir,
            url,
            accounts,
        }
    }

    fn write_config(dir: &Utf8Path, accounts: &BTreeMap<String, Account>) {
        let config = json::json!({
            "listen": "127.0.0.1:-1",
            "accounts": accounts
        });
        let file = NamedUtf8TempFile::new_in(dir).unwrap();
        json::to_writer(file.as_file(), &config).unwrap();
        file.persist(dir.join("broker.conf")).unwrap();
    }

    async fn reload(&mut self) -> io::Result<()> {
        if self.child.try_wait()?.is_some() {
            return Err(io::Error::other("broker stopped"));
        }
        Self::write_config(self.dir.path(), &self.accounts);
        let pid = self.child.id().unwrap();
        let status = process::Command::new("nats-server")
            .args(["--signal", &format!("reload={pid}")])
            .kill_on_drop(true)
            .status()
            .await?;
        if !status.success() {
            return Err(io::Error::other("broker reload failed"));
        }
        Ok(())
    }

    async fn provision(&mut self, name: &str) -> io::Result<[async_nats::Client; 2]> {
        self.accounts
            .entry(name.to_owned())
            .or_insert_with(Account::new);
        self.reload().await?;
        // Signal delivery alone does not prove the broker applied the new policy.
        let [first, second] = &self.accounts[name].users;
        let client = loop {
            match first.connect(&self.url).await {
                Ok(client) => break client,
                Err(error)
                    if error.kind() == async_nats::ConnectErrorKind::AuthorizationViolation =>
                {
                    time::sleep(Duration::from_millis(20)).await;
                }
                Err(error) => return Err(io::Error::other(error.kind().to_string())),
            }
        };
        let peer = second
            .connect(&self.url)
            .await
            .map_err(|e| io::Error::other(e.kind().to_string()))?;
        Ok([client, peer])
    }

    async fn revoke(
        &mut self,
        name: &str,
        participants: Option<&[async_nats::Client; 2]>,
    ) -> io::Result<()> {
        let account = self.accounts.remove(name).unwrap();
        if let Err(error) = self.reload().await {
            self.accounts.insert(name.to_owned(), account);
            return Err(error);
        }
        for client in participants.into_iter().flatten() {
            while client.connection_state() != connection::State::Disconnected {
                time::sleep(Duration::from_millis(20)).await;
            }
        }
        for user in account.users {
            user.denied(&self.url).await;
        }
        Ok(())
    }
}

// A record is exclusively borrowed for a complete pass. No stale snapshot can
// outlive its record or race a later acquisition in this single-process fixture.
struct Record {
    state: State,
    epoch: String,
    clients: Option<[async_nats::Client; 2]>,
}

impl Record {
    fn account_name(&self, owner: &Owner) -> String {
        format!("{}-{}", owner.uid, self.epoch)
    }

    fn idle() -> Self {
        Self {
            state: State::Idle,
            epoch: String::new(),
            clients: None,
        }
    }
}

struct Snapshot<'a> {
    record: &'a mut Record,
    broker: &'a Mutex<Broker>,
}

#[async_trait]
impl FabricSnapshot for Snapshot<'_> {
    fn state(&self) -> &State {
        &self.record.state
    }

    fn epoch(&self) -> &str {
        &self.record.epoch
    }

    async fn reserve(self, owner: Owner, revision: String) -> io::Result<()> {
        assert_eq!(self.record.state, State::Idle);
        self.record.epoch = random_id();
        self.record.state = State::Pending { owner, revision };
        Ok(())
    }

    async fn activate(self) -> io::Result<()> {
        let State::Pending { owner, .. } = &self.record.state else {
            panic!("expected a pending reservation");
        };
        let name = self.record.account_name(owner);
        let clients = self.broker.lock().await.provision(&name).await?;
        self.record.clients = Some(clients);
        self.record.state = State::Active(owner.clone());
        Ok(())
    }

    async fn release(self) -> io::Result<()> {
        let owner = match &self.record.state {
            State::Idle => return Ok(()),
            State::Active(owner) | State::Pending { owner, .. } => owner,
        };
        let name = self.record.account_name(owner);
        let mut broker = self.broker.lock().await;
        if self.record.clients.is_some() || broker.accounts.contains_key(&name) {
            broker.revoke(&name, self.record.clients.as_ref()).await?;
        }
        self.record.clients = None;
        self.record.state = State::Idle;
        Ok(())
    }
}

struct Fixture {
    pool: FabricPool,
    records: [Record; 2],
    broker: Mutex<Broker>,
    claims: [resourcev1::ResourceClaim; 2],
}

impl Fixture {
    async fn new(operations: NodeOperations) -> Self {
        let claims = [shared(0, NAMESPACE, "a"), shared(1, OTHER_NAMESPACE, "b")];
        k8s_openapi::k8s_if_ge_1_37! {
            let mut claims = claims;
            if operations == NodeOperations::SkipAll {
                for claim in &mut claims {
                    claim.allocation_results_mut().unwrap()[0].skip_node_operations =
                        Some(vec!["*".into()]);
                }
            }
        }
        Self {
            pool: pair([SLOT, SECOND], operations)
                .with_namespace(OTHER_NAMESPACE)
                .unwrap(),
            records: [Record::idle(), Record::idle()],
            broker: Mutex::new(Broker::start().await),
            claims,
        }
    }

    async fn step(&mut self) -> io::Result<()> {
        let (client, mut handle) = mock_kube_client();
        let observations = PAIR
            .into_iter()
            .zip(&mut self.records)
            .map(|(binding, record)| {
                let snapshot = Snapshot {
                    record,
                    broker: &self.broker,
                };
                (binding.device.parse().unwrap(), Ok(snapshot))
            })
            .collect();
        let pool = &self.pool;
        let run = async move { pool.reconcile(&client, observations).await };
        let api = async {
            all_claims(&mut handle, self.claims.to_vec()).await;
            while let Some((request, send)) = handle.next_request().await {
                assert_eq!(request.method(), http::Method::PATCH);
                let path = request.uri().path().to_owned();
                let bytes = patch_status(&mut self.claims, &path, body(request).await);
                send.send_response(http::Response::new(client::Body::from(bytes)));
            }
        };
        tokio::join!(run, api).0
    }

    fn ready(&mut self, slot: usize) -> bool {
        let snapshot = Snapshot {
            record: &mut self.records[slot],
            broker: &self.broker,
        };
        self.pool
            .slot(PAIR[slot].device)
            .unwrap()
            .ready(&self.claims[slot], &snapshot)
            .unwrap()
    }

    async fn acquire(&mut self) {
        self.step().await.unwrap();
        self.step().await.unwrap();
        assert!(!self.ready(0));
        assert!(self.records[0].clients.is_none());
        self.step().await.unwrap();
        assert!(self.records[0].clients.is_some());
        assert!(!self.ready(0));
        self.step().await.unwrap();
        assert!(self.ready(0));
        for (record, claim) in self.records.iter().zip(&self.claims) {
            if record.state == State::Idle {
                assert!(claim.allocation().is_none());
                continue;
            }
            let status = &claim.device_statuses().unwrap()[0];
            assert_eq!(
                status.data.as_ref().unwrap().0,
                json::json!({
                    "fabricID": claim.uid().unwrap(),
                    "allocationEpoch": record.epoch
                })
            );
        }
    }
}

async fn exchange(clients: &[async_nats::Client; 2], other: &async_nats::Client) {
    let [sender, receiver] = clients;
    let mut messages = receiver.subscribe(SUBJECT).await.unwrap();
    // A local flush doesn't order commands across connections. Have the broker
    // echo readiness and retire the subscription on ping before we swap accounts.
    messages.unsubscribe_after(2).await.unwrap();
    receiver.publish(SUBJECT, "ready".into()).await.unwrap();
    assert_eq!(messages.next().await.unwrap().payload, "ready");
    let error = other.request(SUBJECT, "outside".into()).await.unwrap_err();
    assert_eq!(
        error.kind(),
        async_nats::client::RequestErrorKind::NoResponders
    );
    let reply = async {
        let message = messages.next().await.unwrap();
        assert_eq!(&message.payload[..], b"ping");
        receiver
            .publish(message.reply.unwrap(), "pong".into())
            .await
            .unwrap();
    };
    let (response, ()) = tokio::join!(sender.request(SUBJECT, "ping".into()), reply);
    assert_eq!(&response.unwrap().payload[..], b"pong");
    assert!(messages.next().await.is_none());
}

async fn exercise(operations: NodeOperations) {
    time::timeout(Duration::from_secs(30), async {
        let mut fixture = Fixture::new(operations).await;
        fixture.acquire().await;
        assert!(fixture.ready(1));
        let a = fixture.records[0].clients.as_ref().unwrap();
        let b = fixture.records[1].clients.as_ref().unwrap().clone();
        let peer_ids = b.each_ref().map(|client| client.server_info().client_id);
        exchange(a, &b[0]).await;
        exchange(&b, &a[0]).await;
        let first = fixture.records[0].epoch.clone();
        // Hold a retired credential outside the broker through reassignment.
        let old = fixture.broker.get_mut().accounts[&format!("a-{first}")].users[0].clone();
        let peer = fixture.claims[1].clone();
        let mut reallocated = fixture.claims[0].status.clone().unwrap();
        reallocated.devices = None;
        fixture.claims[0].status = None;
        fixture.step().await.unwrap();
        assert_eq!(fixture.records[0].state, State::Idle);
        assert!(fixture.records[0].clients.is_none());

        // Kubernetes can reallocate the same device to the same claim UID.
        fixture.claims[0].status = Some(reallocated);
        fixture.acquire().await;
        assert_ne!(fixture.records[0].epoch, first);
        old.denied(&fixture.broker.get_mut().url).await;
        assert_eq!(fixture.claims[1], peer);
        let replacement = fixture.records[0].clients.as_ref().unwrap();
        exchange(replacement, &b[0]).await;
        exchange(&b, &replacement[0]).await;
        assert_eq!(
            b.each_ref().map(|client| client.server_info().client_id),
            peer_ids
        );

        for claim in &mut fixture.claims {
            claim.status = None;
        }
        fixture.step().await.unwrap();
        assert!(fixture.records.iter().all(|r| r.state == State::Idle));
        let broker = fixture.broker.get_mut();
        assert_eq!(broker.accounts.len(), 1);
        broker.child.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "starts a disposable loopback nats-server from PATH"]
async fn accounts_follow_acquisitions() {
    exercise(NodeOperations::Required).await;
}

k8s_openapi::k8s_if_ge_1_37! {
    #[tokio::test]
    #[ignore = "starts a disposable loopback nats-server from PATH"]
    async fn controller_only_accounts_follow_acquisitions() {
        exercise(NodeOperations::SkipAll).await;
    }
}

#[tokio::test]
#[ignore = "starts and stops a disposable loopback nats-server from PATH"]
async fn broker_failure_blocks_activation_and_reuse() {
    time::timeout(Duration::from_secs(30), async {
        let mut fixture = Fixture::new(NodeOperations::Required).await;
        let second = fixture.claims[1].status.take();
        fixture.acquire().await;
        fixture.claims[1].status = second;
        fixture.step().await.unwrap();
        fixture.step().await.unwrap();
        let pending = fixture.claims[1].clone();
        let owner = fixture.records[0].state.clone();
        fixture.claims[0].status = None;
        fixture.broker.get_mut().child.kill().await.unwrap();

        let error = fixture.step().await.unwrap_err().to_string();
        assert!(error.contains(SLOT) && error.contains(SECOND), "{error}");
        assert_eq!(fixture.records[0].state, owner);
        assert!(matches!(fixture.records[1].state, State::Pending { .. }));
        assert_eq!(fixture.claims[1], pending);
        assert!(!fixture.ready(1));
    })
    .await
    .unwrap();
}
