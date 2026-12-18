//! The ConfigMap *is* the simulated device. A successful conditional PUT
//! changes ownership atomically. Never refresh a stale write's preconditions.

use serde::Deserialize;
use serde::Serialize;

use super::*;

const SYSTEM: &str = "fabric-system";
const NAME: &str = "fabric-slot";
const KEY: &str = "slot.json";

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Owner {
    namespace: String,
    name: String,
    uid: String,
}

impl TryFrom<&resourcev1::ResourceClaim> for Owner {
    type Error = io::Error;

    fn try_from(claim: &resourcev1::ResourceClaim) -> io::Result<Self> {
        let owner = Self {
            namespace: claim.namespace().unwrap_or_default(),
            name: claim.name_any(),
            uid: claim.uid().unwrap_or_default(),
        };
        owner.validate()?;
        Ok(owner)
    }
}

impl Owner {
    fn validate(&self) -> io::Result<()> {
        if self.namespace != NAMESPACE || self.name.is_empty() || self.uid.is_empty() {
            return Err(io::Error::other("invalid fabric claim identity"));
        }
        Ok(())
    }

    pub(super) fn matches(&self, claim: &resourcev1::ResourceClaim) -> bool {
        claim.metadata.namespace.as_ref() == Some(&self.namespace)
            && claim.metadata.name.as_ref() == Some(&self.name)
            && claim.metadata.uid.as_ref() == Some(&self.uid)
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum State {
    Idle,
    Pending { owner: Owner, revision: String },
    Active(Owner),
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    driver: String,
    pool: String,
    device: String,
    counter: u64,
    state: State,
}

pub(super) struct Backend {
    map: corev1::ConfigMap,
    record: Record,
    epoch: String,
}

impl TryFrom<corev1::ConfigMap> for Backend {
    type Error = io::Error;

    fn try_from(map: corev1::ConfigMap) -> io::Result<Self> {
        let invalid = || io::Error::other("invalid fabric backend");
        if map.metadata.name.as_deref() != Some(NAME)
            || map.metadata.namespace.as_deref() != Some(SYSTEM)
            || map.metadata.deletion_timestamp.is_some()
            || map
                .metadata
                .resource_version
                .as_deref()
                .is_none_or(str::is_empty)
        {
            return Err(invalid());
        }
        let raw = map
            .data
            .as_ref()
            .and_then(|d| d.get(KEY))
            .ok_or_else(invalid)?;
        let record: Record = json::from_str(raw).map_err(io::Error::other)?;
        if record.version != 1
            || record.driver != DRIVER
            || record.pool != POOL
            || record.device != SLOT
            || (record.state != State::Idle && record.counter == 0)
        {
            return Err(invalid());
        }
        match &record.state {
            State::Idle => (),
            State::Pending { revision, .. } if revision.is_empty() => return Err(invalid()),
            State::Pending { owner, .. } | State::Active(owner) => owner.validate()?,
        }
        let uid = map
            .metadata
            .uid
            .as_deref()
            .filter(|v| !v.is_empty())
            .ok_or_else(invalid)?;
        let epoch = format!("{uid}:{}", record.counter);
        Ok(Self { map, record, epoch })
    }
}

impl Backend {
    pub(super) async fn read(client: &kube::Client) -> io::Result<Self> {
        client
            .config_maps(SYSTEM)
            .get(NAME)
            .await
            .map_err(io::Error::other)?
            .try_into()
    }

    pub(super) fn state(&self) -> &State {
        &self.record.state
    }

    pub(super) fn epoch(&self) -> &str {
        &self.epoch
    }

    // Consume the observed snapshot so the same decision cannot be issued
    // against a later revision. The owner and counter are part of that snapshot.
    async fn commit(mut self, client: &kube::Client, state: State) -> io::Result<()> {
        self.record.state = state;
        let data = json::to_string(&self.record).map_err(io::Error::other)?;
        self.map
            .data
            .get_or_insert_default()
            .insert(KEY.into(), data);
        let stored = client
            .config_maps(SYSTEM)
            .replace(NAME, &default(), &self.map)
            .await
            .map_err(io::Error::other)?;
        let stored = Self::try_from(stored)?;
        if stored.map.metadata.uid != self.map.metadata.uid || stored.record != self.record {
            return Err(io::Error::other("backend write did not persist"));
        }
        Ok(())
    }

    pub(super) async fn reserve(
        mut self,
        client: &kube::Client,
        claim: &resourcev1::ResourceClaim,
    ) -> io::Result<()> {
        if self.state() != &State::Idle {
            return Err(io::Error::other("fabric already reserved"));
        }
        let owner = Owner::try_from(claim)?;
        let revision = claim
            .resource_version()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| io::Error::other("missing claim resourceVersion"))?;
        self.record.counter = self
            .record
            .counter
            .checked_add(1)
            .ok_or_else(|| io::Error::other("fabric epoch exhausted"))?;
        self.commit(client, State::Pending { owner, revision })
            .await
    }

    pub(super) async fn activate(mut self, client: &kube::Client) -> io::Result<()> {
        let State::Pending { owner, .. } = std::mem::replace(&mut self.record.state, State::Idle)
        else {
            return Err(io::Error::other("no pending acquisition"));
        };
        self.commit(client, State::Active(owner)).await
    }

    pub(super) async fn release(self, client: &kube::Client) -> io::Result<()> {
        if self.state() == &State::Idle {
            return Ok(());
        }
        self.commit(client, State::Idle).await
    }
}
