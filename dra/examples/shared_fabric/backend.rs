//! The ConfigMap *is* the simulated device. A successful conditional PUT
//! changes ownership atomically. Never refresh a stale write's preconditions.

use serde::Deserialize;
use serde::Serialize;
use tokio::time;

use k8s_device_plugin_dra_fabric::FabricAttachment;
use k8s_device_plugin_dra_fabric::Owner;

use super::*;

pub(super) const SYSTEM: &str = "fabric-system";
const KEY: &str = "slot.json";
pub(super) const ROUTES: &str = "endpoints.json";
const BACKEND_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
pub(super) struct Binding {
    pub device: &'static str,
    pub name: &'static str,
}

pub(super) const SINGLE: Binding = Binding {
    device: SLOT,
    name: "fabric-slot",
};
pub(super) const PAIR: [Binding; 2] = [
    Binding {
        device: SINGLE.device,
        name: "fabric-slot-0",
    },
    Binding {
        device: "slot-1",
        name: "fabric-slot-1",
    },
];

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
    pub(super) binding: Binding,
    pub(super) slot: &'a FabricSlot,
    client: &'a kube::Client,
    pub(super) map: corev1::ConfigMap,
    record: Record,
    epoch: String,
}

impl<'a> Backend<'a> {
    pub(super) fn from_map(
        client: &'a kube::Client,
        binding: Binding,
        slot: &'a FabricSlot,
        map: corev1::ConfigMap,
    ) -> io::Result<Self> {
        let invalid = || io::Error::other("invalid fabric backend");
        let metadata = map.metadata();
        if metadata.name.as_deref() != Some(binding.name)
            || metadata.namespace.as_deref() != Some(SYSTEM)
            || metadata.deletion_timestamp.is_some()
            || metadata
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
        let record = json::from_str::<Record>(raw).map_err(io::Error::other)?;
        if record.version != 1
            || record.driver != DRIVER
            || record.pool != POOL
            || record.device != binding.device
            || (record.state != State::Idle && record.counter == 0)
        {
            return Err(invalid());
        }
        slot.validate_state(&record.state)?;
        let uid = metadata
            .uid
            .as_deref()
            .filter(|v| !v.is_empty())
            .ok_or_else(invalid)?;
        let epoch = format!("{uid}:{}", record.counter);
        Ok(Self {
            binding,
            slot,
            client,
            map,
            record,
            epoch,
        })
    }

    pub(super) async fn read(
        client: &'a kube::Client,
        binding: Binding,
        slot: &'a FabricSlot,
    ) -> io::Result<Self> {
        let map = time::timeout(
            BACKEND_TIMEOUT,
            client.config_maps(SYSTEM).get(binding.name),
        )
        .await
        .map_err(io::Error::other)?
        .map_err(io::Error::other)?;
        Self::from_map(client, binding, slot, map)
    }

    pub(super) fn uid(&self) -> Option<&str> {
        self.map.metadata().uid.as_deref()
    }

    // Compare the ownership record as decoded JSON and any accompanying
    // data as opaque values. JSON field order is immaterial to ownership.
    fn extensions(&self) -> impl Iterator<Item = (&String, &String)> {
        self.map
            .data
            .iter()
            .flatten()
            .filter(|(key, _)| *key != KEY)
    }

    // Consume the observed snapshot so the same decision cannot be issued
    // against a later revision. The owner and counter are part of that snapshot.
    pub(super) async fn commit(mut self, state: State) -> io::Result<()> {
        self.slot.validate_state(&state)?;
        // Revocation is atomic with loss of slot ownership, even if both
        // workers are offline or the controller lost the programming reply.
        if state == State::Idle && self.binding.name == SINGLE.name {
            self.map.data.get_or_insert_default().remove(ROUTES);
        }
        self.record.state = state;
        let data = json::to_string(&self.record).map_err(io::Error::other)?;
        self.map
            .data
            .get_or_insert_default()
            .insert(KEY.into(), data);
        let stored = time::timeout(
            BACKEND_TIMEOUT,
            self.client
                .config_maps(SYSTEM)
                .replace(self.binding.name, &default(), &self.map),
        )
        .await
        .map_err(io::Error::other)?
        .map_err(io::Error::other)?;
        let stored = Self::from_map(self.client, self.binding, self.slot, stored)?;
        if stored.uid() != self.uid()
            || stored.record != self.record
            || !stored.extensions().eq(self.extensions())
        {
            return Err(io::Error::other("backend write did not persist"));
        }
        Ok(())
    }
}

impl TryFrom<Backend<'_>> for FabricAttachment {
    type Error = io::Error;

    fn try_from(backend: Backend<'_>) -> io::Result<Self> {
        let record = backend.record;
        let State::Active(owner) = record.state else {
            return Err(io::Error::other("inactive fabric"));
        };
        Ok(Self {
            driver: record.driver.try_into().map_err(io::Error::other)?,
            pool: record.pool.try_into().map_err(io::Error::other)?,
            device: record.device.try_into().map_err(io::Error::other)?,
            owner,
            epoch: backend.epoch,
        })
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

pub(super) fn island() -> ClusterAccess {
    ClusterAccess::NodeSelector(corev1::NodeSelector {
        node_selector_terms: vec![corev1::NodeSelectorTerm {
            match_expressions: Some(vec![corev1::NodeSelectorRequirement {
                key: "fabric.example.com/island".into(),
                operator: "In".into(),
                values: Some(vec!["a".into()]),
            }]),
            ..default()
        }],
    })
}
