//! Desired access travels with the ownership CAS. Only the broker writes evidence.
use tokio::time;

use k8s_device_plugin_dra_fabric::Owner;

use super::*;

const INTENT: &str = "broker.json";
const RESULT: &str = "observation.json";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Instance {
    pod: String,
    process: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Policy {
    Open(Members),
    Revoke,
}

impl Policy {
    fn validate(&self, workloads: Workloads, state: &State) -> io::Result<()> {
        if let Self::Open(keys) = self {
            let limit = owner(state)
                .and_then(|o| workloads.select(o))
                .map_or(0, |workload| workload.pods.limit());
            if state == &State::Idle
                || (!keys.is_empty() && !matches!(state, State::Active(_)))
                || keys.len() > limit
                || keys.keys().any(String::is_empty)
                || keys.values().any(|key| !participant::valid_key(key))
                || keys.values().collect::<BTreeSet<_>>().len() != keys.len()
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    target: Instance,
    operation: String,
    device: String,
    epoch: String,
    owner: Option<Owner>,
    pub policy: Policy,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    version: u8,
    action: Action,
}

#[derive(Deserialize, Serialize)]
enum Action {
    Closed,
    Apply(Box<Request>),
}

pub(super) struct Record<'a> {
    pub workloads: Workloads,
    pub backend: Backend<'a>,
    pub request: Option<Request>,
}

impl<'a> Record<'a> {
    fn decode(workloads: Workloads, backend: Backend<'a>) -> io::Result<Self> {
        let raw = backend
            .map
            .data
            .as_ref()
            .and_then(|d| d.get(INTENT))
            .ok_or_else(invalid)?;
        let intent = json::from_str::<Intent>(raw).map_err(|_| invalid())?;
        if intent.version != 1 {
            return Err(invalid());
        }
        let request = match intent.action {
            Action::Closed if !matches!(backend.state(), State::Active(_)) => None,
            Action::Closed => return Err(invalid()),
            Action::Apply(request) => {
                if request.device != backend.binding.device
                    || request.epoch != backend.epoch()
                    || request.target.pod.is_empty()
                    || request.target.process.is_empty()
                    || request.operation.is_empty()
                    || request.owner.as_ref() != owner(backend.state())
                {
                    return Err(invalid());
                }
                request.policy.validate(workloads, backend.state())?;
                Some(*request)
            }
        };
        Ok(Self {
            workloads,
            backend,
            request,
        })
    }

    pub async fn read(
        client: &'a kube::Client,
        installation: &'a Installation,
    ) -> io::Result<BTreeMap<DeviceName, Self>> {
        let mut records = BTreeMap::new();
        for binding in PAIR {
            let slot = installation.pool.slot(binding.device).ok_or_else(invalid)?;
            let backend = Backend::read(client, binding, slot).await?;
            records.insert(
                binding.device.parse().map_err(io::Error::other)?,
                Self::decode(installation.workloads, backend)?,
            );
        }
        Ok(records)
    }

    fn revision(&self) -> (&Option<String>, &Option<String>) {
        let meta = self.backend.map.metadata();
        (&meta.uid, &meta.resource_version)
    }

    pub fn unchanged(
        before: &BTreeMap<DeviceName, Record<'_>>,
        after: &BTreeMap<DeviceName, Record<'_>>,
    ) -> bool {
        before.len() == after.len()
            && before.iter().all(|(device, record)| {
                after
                    .get(device)
                    .is_some_and(|current| current.revision() == record.revision())
            })
    }

    pub fn policy(&self) -> Option<&Policy> {
        self.request.as_ref().map(|r| &r.policy)
    }

    fn set(&mut self, action: Action) -> io::Result<()> {
        let value = json::to_string(&Intent { version: 1, action })?;
        self.backend
            .map
            .data
            .as_mut()
            .ok_or_else(invalid)?
            .insert(INTENT.into(), value);
        Ok(())
    }

    pub async fn issue(
        mut self,
        instance: &Instance,
        policy: Policy,
        operation: String,
    ) -> io::Result<()> {
        policy.validate(self.workloads, self.backend.state())?;
        let state = self.backend.state().clone();
        self.set(Action::Apply(Box::new(Request {
            target: instance.clone(),
            operation,
            device: self.backend.binding.device.into(),
            epoch: self.backend.epoch().into(),
            owner: owner(&state).cloned(),
            policy,
        })))?;
        self.backend.commit(state).await
    }

    pub async fn close(mut self) -> io::Result<()> {
        self.set(Action::Closed)?;
        self.backend.release().await
    }

    pub async fn reserve(mut self, owner: Owner, revision: String) -> io::Result<()> {
        self.set(Action::Closed)?;
        self.backend.reserve(owner, revision).await
    }
}

fn owner(state: &State) -> Option<&Owner> {
    match state {
        State::Idle => None,
        State::Pending { owner, .. } | State::Active(owner) => Some(owner),
    }
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Observation {
    version: u8,
    pub instance: Instance,
    slots: BTreeMap<String, String>,
    confirmed: BTreeMap<String, Request>,
}

impl Observation {
    pub fn matches(&self, record: &Record<'_>) -> bool {
        self.slots
            .get(record.backend.binding.device)
            .map(String::as_str)
            == record.backend.uid()
    }

    pub fn targeted(&self, record: &Record<'_>) -> bool {
        record
            .request
            .as_ref()
            .is_some_and(|r| r.target == self.instance)
    }

    pub fn confirms(&self, record: &Record<'_>) -> bool {
        self.matches(record)
            && self.targeted(record)
            && self.confirmed.get(record.backend.binding.device) == record.request.as_ref()
    }

    pub fn challenge(&self, record: &Record<'_>, operation: &str) -> bool {
        self.confirms(record)
            && record.policy() == Some(&Policy::Revoke)
            && record
                .request
                .as_ref()
                .is_some_and(|r| r.operation == operation)
    }

    async fn stored(client: &kube::Client) -> io::Result<Self> {
        let map = observation_map(client).await?;
        let raw = map
            .data
            .as_ref()
            .and_then(|d| d.get(RESULT))
            .ok_or_else(invalid)?;
        json::from_str(raw).map_err(|_| invalid())
    }

    pub async fn current(client: &kube::Client) -> io::Result<Self> {
        let result = Self::stored(client).await?;
        let pod = client
            .pods(SYSTEM)
            .get(BROKER)
            .await
            .map_err(io::Error::other)?;
        if result.version != 1
            || result.instance.process.is_empty()
            || result.instance.pod.is_empty()
            || pod.metadata().name.as_deref() != Some(BROKER)
            || pod.metadata().namespace.as_deref() != Some(SYSTEM)
            || pod.metadata().uid.as_ref() != Some(&result.instance.pod)
            || pod.metadata().deletion_timestamp.is_some()
            || !matches!(pod.status.and_then(|s| s.container_statuses).as_deref(), Some([c]) if c.name == BROKER && c.ready && c.restart_count == 0)
        {
            return Err(invalid());
        }
        Ok(result)
    }

    fn desired(&self, records: &BTreeMap<DeviceName, Record<'_>>) -> io::Result<Self> {
        let mut confirmed = BTreeMap::new();
        for (device, record) in records {
            if !self.matches(record) {
                return Err(invalid());
            }
            if let Some(r) = &record.request
                && r.target == self.instance
            {
                confirmed.insert(device.to_string(), r.clone());
            }
        }
        Ok(Self {
            version: 1,
            instance: self.instance.clone(),
            slots: self.slots.clone(),
            confirmed,
        })
    }

    fn accounts(&self) -> io::Result<server::Accounts> {
        let mut accounts = server::Accounts::new();
        for r in self.confirmed.values() {
            if let Policy::Open(keys) = &r.policy {
                let owner = r.owner.as_ref().ok_or_else(invalid)?;
                let name = format!(
                    "fabric-{}-{}-{}",
                    r.device,
                    owner.uid,
                    r.epoch.replace(':', "-")
                );
                accounts.insert(name, keys.values().cloned().collect());
            }
        }
        Ok(accounts)
    }
}

async fn observation_map(client: &kube::Client) -> io::Result<corev1::ConfigMap> {
    let map = client
        .config_maps(SYSTEM)
        .get(OBSERVATION)
        .await
        .map_err(io::Error::other)?;
    let meta = map.metadata();
    if meta.name.as_deref() != Some(OBSERVATION)
        || meta.namespace.as_deref() != Some(SYSTEM)
        || meta.deletion_timestamp.is_some()
        || meta.uid.as_deref().is_none_or(str::is_empty)
        || meta.resource_version.as_deref().is_none_or(str::is_empty)
    {
        return Err(invalid());
    }
    Ok(map)
}

struct Supervisor {
    applied: Observation,
    uid: String,
    server: server::Server,
}

impl Supervisor {
    async fn start(
        client: &kube::Client,
        installation: &Installation,
        pod: String,
        tls: &Utf8Path,
        listen: &'static str,
    ) -> io::Result<Self> {
        let records = Record::read(client, installation).await?;
        let slots = records
            .iter()
            .map(|(device, r)| {
                Ok((
                    device.to_string(),
                    r.backend.uid().ok_or_else(invalid)?.into(),
                ))
            })
            .collect::<io::Result<_>>()?;
        let instance = Instance {
            pod,
            process: nonce()?,
        };
        let applied = Observation {
            version: 1,
            instance,
            slots,
            confirmed: default(),
        };
        let uid = observation_map(client).await?.uid().ok_or_else(invalid)?;
        let server = time::timeout(Duration::from_secs(12), server::Server::start(tls, listen))
            .await
            .map_err(io::Error::other)??;
        Ok(Self {
            applied,
            uid,
            server,
        })
    }

    async fn reload(&mut self, records: &BTreeMap<DeviceName, Record<'_>>) -> io::Result<()> {
        let desired = self.applied.desired(records)?;
        self.server
            .apply(desired.accounts()?, desired != self.applied)
            .await?;
        self.applied = desired;
        Ok(())
    }

    async fn apply(
        &mut self,
        client: &kube::Client,
        installation: &Installation,
    ) -> io::Result<()> {
        let mut map = observation_map(client).await?;
        if map.metadata().uid.as_ref() != Some(&self.uid) {
            return Err(invalid());
        }
        let before = Record::read(client, installation).await?;
        self.reload(&before).await?;
        let evidence = json::to_string(&self.applied)?;
        let data = map.data.get_or_insert_default();
        if data.get(RESULT) == Some(&evidence) {
            return Ok(());
        }
        data.insert(RESULT.into(), evidence);
        let after = Record::read(client, installation).await?;
        if !Record::unchanged(&before, &after) {
            return Ok(());
        }
        match client
            .config_maps(SYSTEM)
            .replace(OBSERVATION, &default(), &map)
            .await
        {
            Ok(stored)
                if stored.metadata().uid.as_ref() == Some(&self.uid) && stored.data == map.data =>
            {
                Ok(())
            }
            Err(kube::Error::Api(status)) if status.code == 409 => Ok(()),
            _ => Err(io::Error::other("observation write failed")),
        }
    }
}

pub(super) async fn supervise(client: &kube::Client) -> io::Result<()> {
    let installation = Installation::new(Workloads::configured()?, NodeOperations::Required)?;
    let mut supervisor = Supervisor::start(
        client,
        &installation,
        identity("POD_UID")?,
        Utf8Path::new("/tls"),
        "0.0.0.0:4222",
    )
    .await?;
    loop {
        time::timeout(
            Duration::from_secs(15),
            supervisor.apply(client, &installation),
        )
        .await
        .map_err(io::Error::other)??;
        time::sleep(TICK).await;
    }
}

#[cfg(test)]
k8s_openapi::k8s_if_ge_1_37! {
    mod conformance;
}

#[cfg(test)]
pub(super) use tests::active_record;

#[cfg(test)]
mod tests;
