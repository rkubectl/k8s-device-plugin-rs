use tokio::time;

use k8s_device_plugin_dra_fabric::Membership;
use k8s_device_plugin_dra_fabric::Owner;

use super::*;

struct Snapshot<'a> {
    record: Record<'a>,
    observation: &'a Observation,
}

#[async_trait]
impl FabricSnapshot for Snapshot<'_> {
    fn state(&self) -> &State {
        self.record.backend.state()
    }

    fn epoch(&self) -> &str {
        self.record.backend.epoch()
    }

    async fn reserve(self, owner: Owner, revision: String) -> io::Result<()> {
        self.record.reserve(owner, revision).await
    }

    async fn activate(self) -> io::Result<()> {
        if !self.observation.targeted(&self.record) {
            self.record
                .issue(
                    &self.observation.instance,
                    Policy::Open(default()),
                    nonce()?,
                )
                .await?;
        } else if self.observation.confirms(&self.record)
            && matches!(self.record.policy(), Some(Policy::Open(keys)) if keys.is_empty())
        {
            return self.record.backend.activate().await;
        }
        Err(io::Error::other("awaiting empty account"))
    }

    async fn release(self) -> io::Result<()> {
        if self.state() == &State::Idle {
            return Ok(());
        }
        if self.record.policy() != Some(&Policy::Revoke) || !self.observation.targeted(&self.record)
        {
            self.record
                .issue(&self.observation.instance, Policy::Revoke, nonce()?)
                .await?;
        } else if self.observation.confirms(&self.record) {
            return self.record.close().await;
        }
        Err(io::Error::other("awaiting account removal"))
    }
}

pub(super) async fn reconcile(
    client: &kube::Client,
    installation: &Installation,
) -> io::Result<()> {
    let records = Record::read(client, installation).await?;
    let observation = Observation::current(client).await?;
    let mut snapshots = BTreeMap::new();
    for (device, record) in records {
        if !observation.matches(&record) {
            return Err(invalid());
        }
        let snapshot = Snapshot {
            record,
            observation: &observation,
        };
        // A persisted removal takes precedence over a new holder or marker.
        if snapshot.state() != &State::Idle && snapshot.record.policy() == Some(&Policy::Revoke) {
            return snapshot.release().await;
        }
        if matches!(snapshot.state(), State::Active(_)) && !observation.targeted(&snapshot.record) {
            // Never copy a prior process's grants. Rebuild from current Pods below.
            return snapshot
                .record
                .issue(&observation.instance, Policy::Open(default()), nonce()?)
                .await;
        }
        let observed = if matches!(snapshot.state(), State::Active(_))
            && !observation.confirms(&snapshot.record)
        {
            Err(io::Error::other("awaiting broker confirmation"))
        } else {
            Ok(snapshot)
        };
        snapshots.insert(device, observed);
    }
    let result = installation.pool.reconcile(client, snapshots).await;
    membership(client, installation, &observation, result.is_ok()).await?;
    result
}

async fn arrivals(
    client: &kube::Client,
    records: &BTreeMap<DeviceName, Record<'_>>,
) -> io::Result<BTreeMap<DeviceName, Membership<String>>> {
    let mut groups = BTreeMap::new();
    for (device, record) in records {
        if let Some(Policy::Open(_)) = record.policy()
            && let State::Active(owner) = record.backend.state()
        {
            let members = participant::members(client, record, owner).await?;
            groups.insert(device.clone(), members);
        }
    }
    Ok(groups)
}

async fn membership(
    client: &kube::Client,
    installation: &Installation,
    observation: &Observation,
    allow: bool,
) -> io::Result<()> {
    let records = Record::read(client, installation).await?;
    let eligible = arrivals(client, &records).await?;
    let mut seen = BTreeSet::new();
    let mut duplicate = BTreeSet::new();
    for key in eligible.values().flat_map(|group| group.members().values()) {
        if !seen.insert(key) {
            duplicate.insert(key);
        }
    }
    // Commit removals first, even if an unrelated claim blocks new grants.
    let mut changes = BTreeMap::new();
    for (device, group) in &eligible {
        let record = &records[device];
        let Some(Policy::Open(existing)) = record.policy() else {
            return Err(invalid());
        };
        if !observation.confirms(record) {
            continue;
        }
        let mut retained = existing.clone();
        retained
            .retain(|uid, key| group.members().get(uid) == Some(key) && !duplicate.contains(key));
        if retained != *existing {
            changes.insert(device.clone(), retained);
        }
    }
    if changes.is_empty() && allow {
        for (device, group) in &eligible {
            let record = &records[device];
            if !observation.confirms(record) {
                return Ok(());
            }
            let mut keys = group.members().clone();
            keys.retain(|_, key| !duplicate.contains(key));
            if !matches!(record.policy(), Some(Policy::Open(current)) if current == &keys) {
                changes.insert(device.clone(), keys);
            }
        }
    }
    if changes.is_empty() {
        return Ok(());
    }
    let latest = Record::read(client, installation).await?;
    if !Record::unchanged(&records, &latest)
        || arrivals(client, &latest).await? != eligible
        || Observation::current(client).await?.instance != observation.instance
    {
        return Err(invalid());
    }
    for (device, record) in records {
        if let Some(members) = changes.remove(&device) {
            record
                .issue(&observation.instance, Policy::Open(members), nonce()?)
                .await?;
        }
    }
    Ok(())
}

pub(super) async fn run(client: kube::Client, mode: NodeOperations) -> io::Result<()> {
    let installation = Installation::new(Workloads::configured()?, mode)?;
    Record::read(&client, &installation).await?;
    let publication = installation
        .pool
        .publisher(client.clone(), WRITER, backend::island())
        .map_err(io::Error::other)?;
    if mode == NodeOperations::SkipAll {
        publication.publish_once().await.map_err(io::Error::other)?;
    }
    tokio::select! {
        () = publication.run(None) => Err(io::Error::other("publisher exited")),
        result = async {
            loop {
                if let Err(error) = Box::pin(reconcile(&client, &installation)).await {
                    tracing::warn!(%error, "retrying fabric reconciliation");
                }
                time::sleep(TICK).await;
            }
        } => result,
    }
}

pub(super) async fn withdraw(client: kube::Client) -> io::Result<()> {
    let installation = Installation::new(Workloads::configured()?, NodeOperations::Required)?;
    let start = Observation::current(&client).await?;
    let records = Record::read(&client, &installation).await?;
    installation.pool.ensure_drained(&client).await?;
    let challenge = nonce()?;
    for record in records.into_values() {
        if !start.matches(&record) {
            return Err(invalid());
        }
        record
            .issue(&start.instance, Policy::Revoke, challenge.clone())
            .await?;
    }
    time::timeout(Duration::from_secs(30), async {
        loop {
            let observation = Observation::current(&client).await?;
            if observation.instance != start.instance {
                return Err(invalid());
            }
            let records = Record::read(&client, &installation).await?;
            if records
                .values()
                .all(|r| observation.challenge(r, &challenge))
            {
                for record in records.into_values() {
                    if record.backend.state() != &State::Idle {
                        record.close().await?;
                    }
                }
                break;
            }
            time::sleep(TICK).await;
        }
        Ok(())
    })
    .await
    .map_err(io::Error::other)??;
    let mut idle = BTreeMap::new();
    for (device, record) in Record::read(&client, &installation).await? {
        if !start.matches(&record) || matches!(record.policy(), Some(Policy::Open(_))) {
            return Err(invalid());
        }
        idle.insert(device, record.backend);
    }
    if Observation::current(&client).await?.instance != start.instance {
        return Err(invalid());
    }
    installation
        .pool
        .withdraw(client.clone(), WRITER, &idle)
        .await
}
