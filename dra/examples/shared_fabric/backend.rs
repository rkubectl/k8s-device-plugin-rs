//! The ConfigMap *is* the simulated device. A successful conditional PUT
//! changes ownership atomically. Never refresh a stale write's preconditions.

use serde::Deserialize;
use serde::Serialize;

use k8s_device_plugin_dra_fabric::Owner;

use super::*;

const SYSTEM: &str = "fabric-system";
const NAME: &str = "fabric-slot";
const KEY: &str = "slot.json";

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

pub(super) struct Backend<'a> {
    client: &'a kube::Client,
    map: corev1::ConfigMap,
    record: Record,
    epoch: String,
}

impl<'a> Backend<'a> {
    pub(super) fn from_map(client: &'a kube::Client, map: corev1::ConfigMap) -> io::Result<Self> {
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
        record.state.validate(NAMESPACE)?;
        let uid = map
            .metadata
            .uid
            .as_deref()
            .filter(|v| !v.is_empty())
            .ok_or_else(invalid)?;
        let epoch = format!("{uid}:{}", record.counter);
        Ok(Self {
            client,
            map,
            record,
            epoch,
        })
    }

    pub(super) async fn read(client: &'a kube::Client) -> io::Result<Self> {
        let map = client
            .config_maps(SYSTEM)
            .get(NAME)
            .await
            .map_err(io::Error::other)?;
        Self::from_map(client, map)
    }

    // Consume the observed snapshot so the same decision cannot be issued
    // against a later revision. The owner and counter are part of that snapshot.
    async fn commit(mut self, state: State) -> io::Result<()> {
        self.record.state = state;
        let data = json::to_string(&self.record).map_err(io::Error::other)?;
        self.map
            .data
            .get_or_insert_default()
            .insert(KEY.into(), data);
        let stored = self
            .client
            .config_maps(SYSTEM)
            .replace(NAME, &default(), &self.map)
            .await
            .map_err(io::Error::other)?;
        let stored = Self::from_map(self.client, stored)?;
        if stored.map.metadata.uid != self.map.metadata.uid || stored.record != self.record {
            return Err(io::Error::other("backend write did not persist"));
        }
        Ok(())
    }
}

#[async_trait]
impl FabricSnapshot for Backend<'_> {
    fn state(&self) -> &State {
        &self.record.state
    }

    fn epoch(&self) -> &str {
        &self.epoch
    }

    async fn reserve(mut self, owner: Owner, revision: String) -> io::Result<()> {
        if self.state() != &State::Idle {
            return Err(io::Error::other("fabric already reserved"));
        }
        self.record.counter = self
            .record
            .counter
            .checked_add(1)
            .ok_or_else(|| io::Error::other("fabric epoch exhausted"))?;
        self.commit(State::Pending { owner, revision }).await
    }

    async fn activate(mut self) -> io::Result<()> {
        let State::Pending { owner, .. } = std::mem::replace(&mut self.record.state, State::Idle)
        else {
            return Err(io::Error::other("no pending acquisition"));
        };
        self.commit(State::Active(owner)).await
    }

    async fn release(self) -> io::Result<()> {
        if self.state() == &State::Idle {
            return Ok(());
        }
        self.commit(State::Idle).await
    }
}
