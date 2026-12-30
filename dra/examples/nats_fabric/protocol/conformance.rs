//! Drive the real controller and supervisor one pass at a time. The suite
//! supplies synthetic owners. The API server assigns the actual UID and
//! resourceVersion used to fence every write.
use futures::StreamExt as _;
use nkeys::KeyPair;
use parking_lot::Mutex;
use tokio::sync;

use k8s_device_plugin_dra_fabric::conformance::check;

use super::*;

#[path = "../../shared_fabric/tests/envtest.rs"]
mod envtest;

struct Fixture {
    client: kube::Client,
    installation: Installation,
    broker: sync::Mutex<Supervisor>,
    // Only the test participants retain private keys, including retired ones.
    keys: Mutex<BTreeMap<String, KeyPair>>,
    url: String,
    ca: camino::Utf8PathBuf,
}

struct Pass<'a> {
    fixture: &'a Fixture,
    record: Record<'a>,
    evidence: Observation,
}

fn conflict(error: &io::Error) -> bool {
    matches!(
        error.get_ref().and_then(|e| e.downcast_ref::<kube::Error>()),
        Some(kube::Error::Api(status)) if status.code == 409 && status.reason == "Conflict"
    )
}

fn awaiting(result: io::Result<()>) -> io::Result<()> {
    let Err(error) = result else {
        return Err(io::Error::other("committed without broker confirmation"));
    };
    if let Some(cause) = error.get_ref()
        && cause.is::<controller::Awaiting>()
    {
        return Ok(());
    }
    Err(error)
}

impl Fixture {
    async fn read(&self) -> io::Result<Pass<'_>> {
        let record = Record::read(&self.client, &self.installation)
            .await?
            .remove(SLOT)
            .ok_or_else(invalid)?;
        // We own the child process directly. No Pod or host cluster is involved.
        let evidence = Observation::stored(&self.client).await?;
        if !evidence.matches(&record)
            || evidence.instance != self.broker.lock().await.applied.instance
        {
            return Err(invalid());
        }
        Ok(Pass {
            fixture: self,
            record,
            evidence,
        })
    }

    async fn apply(&self) -> io::Result<()> {
        self.broker
            .lock()
            .await
            .apply(&self.client, &self.installation)
            .await
    }

    async fn interrupt_revocation(&self, epoch: &str) -> io::Result<()> {
        if !self.probe(epoch).await? {
            return Err(io::Error::other("revoke request alone removed access"));
        }
        let records = Record::read(&self.client, &self.installation).await?;
        self.broker.lock().await.reload(&records).await?;
        if self.probe(epoch).await? {
            return Err(io::Error::other("revoked key still works"));
        }
        let unconfirmed = self.read().await?;
        if unconfirmed.epoch() != epoch || unconfirmed.evidence.confirms(&unconfirmed.record) {
            return Err(invalid());
        }
        awaiting(
            controller::Snapshot::new(unconfirmed.record, &unconfirmed.evidence)
                .release()
                .await,
        )
    }

    async fn probe(&self, epoch: &str) -> io::Result<bool> {
        let seed = self
            .keys
            .lock()
            .get(epoch)
            .ok_or_else(invalid)?
            .seed()
            .map_err(|_| invalid())?;
        let client = match options(seed, &self.ca).connect(&self.url).await {
            Ok(client) => client,
            Err(error) if error.kind() == async_nats::ConnectErrorKind::AuthorizationViolation => {
                return Ok(false);
            }
            Err(error) => return Err(io::Error::other(error.kind().to_string())),
        };
        let mut sub = client
            .subscribe("fabric.ping")
            .await
            .map_err(io::Error::other)?;
        let challenge = nonce()?;
        client
            .publish("fabric.ping", challenge.clone().into())
            .await
            .map_err(io::Error::other)?;
        if sub.next().await.ok_or_else(invalid)?.payload != challenge {
            return Err(invalid());
        }
        Ok(true)
    }
}

impl Pass<'_> {
    // Discard the issuing controller's snapshot. Reconstruct the pending
    // operation from storage, then require confirmation of that exact write.
    async fn confirmed(self) -> io::Result<Self> {
        let before = self.record.revision();
        self.fixture.apply().await?;
        let after = self.fixture.read().await?;
        if after.record.revision() != before || !after.evidence.confirms(&after.record) {
            return Err(invalid());
        }
        Ok(after)
    }
}

#[async_trait]
impl FabricSnapshot for Pass<'_> {
    fn state(&self) -> &State {
        self.record.backend.state()
    }

    fn epoch(&self) -> &str {
        self.record.backend.epoch()
    }

    async fn reserve(self, owner: Owner, revision: String) -> io::Result<()> {
        controller::Snapshot::new(self.record, &self.evidence)
            .reserve(owner, revision)
            .await?;
        let pending = self.fixture.read().await?;
        let mut keys = self.fixture.keys.lock();
        if keys
            .insert(pending.epoch().into(), KeyPair::new_user())
            .is_some()
        {
            return Err(io::Error::other("reused epoch"));
        }
        Ok(())
    }

    async fn activate(self) -> io::Result<()> {
        let epoch = self.epoch().to_owned();
        awaiting(
            controller::Snapshot::new(self.record, &self.evidence)
                .activate()
                .await,
        )?;
        let pending = self.fixture.read().await?;
        if pending.epoch() != epoch || !matches!(pending.state(), State::Pending { .. }) {
            return Err(invalid());
        }
        let confirmed = pending.confirmed().await?;
        controller::Snapshot::new(confirmed.record, &confirmed.evidence)
            .activate()
            .await?;

        // The controller activates an empty account. A test participant must
        // enroll separately before the suite can observe effective access.
        let active = self.fixture.read().await?;
        if active.epoch() != epoch || !matches!(active.state(), State::Active(_)) {
            return Err(invalid());
        }
        let key = self
            .fixture
            .keys
            .lock()
            .get(&epoch)
            .ok_or_else(invalid)?
            .public_key();
        let members = Members::from([("participant".into(), key)]);
        active
            .record
            .issue(&active.evidence.instance, Policy::Open(members), nonce()?)
            .await?;
        self.fixture.read().await?.confirmed().await?;
        Ok(())
    }

    async fn release(self) -> io::Result<()> {
        let epoch = self.epoch().to_owned();
        let state = self.state().clone();
        let result = controller::Snapshot::new(self.record, &self.evidence)
            .release()
            .await;
        if state == State::Idle {
            return result;
        }
        awaiting(result)?;
        let pending = self.fixture.read().await?;
        if pending.epoch() != epoch
            || pending.state() != &state
            || pending.record.policy() != Some(&Policy::Revoke)
        {
            return Err(invalid());
        }
        // Interrupt the supervisor after the broker removes the account but
        // before it publishes evidence. The old owner must still fence reuse.
        if matches!(state, State::Active(_)) {
            self.fixture.interrupt_revocation(&epoch).await?;
        }
        let confirmed = pending.confirmed().await?;
        controller::Snapshot::new(confirmed.record, &confirmed.evidence)
            .release()
            .await
    }
}

#[tokio::test]
#[ignore = "requires pinned envtest binaries, NATS 2.15.4 and OpenSSL"]
async fn durable_handoff() -> Result<(), Box<dyn std::error::Error>> {
    let dir = envtest::private_dir()?;
    let plane = envtest::start(dir.path()).await?;
    let client = plane.client;
    let mut namespace = corev1::Namespace::default();
    namespace.metadata_mut().name = Some(SYSTEM.into());
    client
        .cluster_k::<corev1::Namespace>()
        .create(&default(), &namespace)
        .await?;
    let maps = client.config_maps(SYSTEM);
    for (index, binding) in PAIR.iter().enumerate() {
        let mut map = corev1::ConfigMap::default();
        map.metadata_mut().name = Some(binding.name.into());
        map.data = tests::slot_map(index, &State::Idle, 0).data;
        maps.create(&default(), &map).await?;
    }
    let mut map = corev1::ConfigMap::default();
    map.metadata_mut().name = Some(OBSERVATION.into());
    maps.create(&default(), &map).await?;

    let tls = dir.path().join("tls");
    server::test_tls(&tls).await?;
    let installation = Installation::new(Workloads::Fixed, NodeOperations::SkipAll)?;
    let supervisor =
        Supervisor::start(&client, &installation, nonce()?, &tls, "127.0.0.1:-1").await?;
    let fixture = Fixture {
        client,
        installation,
        url: supervisor.server.url.clone(),
        ca: tls.join("ca.crt"),
        broker: sync::Mutex::new(supervisor),
        keys: default(),
    };
    let owner = |uid: &str| Owner {
        namespace: FIRST.into(),
        name: "fabric-a".into(),
        uid: uid.into(),
    };
    time::timeout(Duration::from_secs(60), async {
        fixture.apply().await?;
        Box::pin(check(
            fixture.installation.pool.slot(SLOT).ok_or_else(invalid)?,
            [&owner("original"), &owner("replacement")],
            async || fixture.read().await,
            conflict,
            async |binding| fixture.probe(&binding.epoch).await,
            None,
        ))
        .await
    })
    .await??;
    Ok(())
}
