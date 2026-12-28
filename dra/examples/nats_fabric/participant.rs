//! Only the init container can read the API. Its public result is not a credential.
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;

use camino_tempfile::NamedUtf8TempFile;
use futures::StreamExt as _;
use nkeys::KeyPair;
use tokio::time;

use k8s_device_plugin_dra_fabric::Membership;
use k8s_device_plugin_dra_fabric::MembershipPolicy;
use k8s_device_plugin_dra_fabric::Owner;
use k8s_device_plugin_dra_fabric::PodSelection;

use super::*;

const SEED: &str = "/key/seed";
const CA: &str = "/ca/ca.crt";
const URL: &str = "tls://broker.fabric-system.svc:4222";
const READY: &str = "/tmp/ready";
const DENIED: &str = "/tmp/denied";

pub(super) fn valid_key(key: &str) -> bool {
    key.starts_with('U') && KeyPair::from_public_key(key).is_ok_and(|k| k.public_key() == key)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Workloads {
    Fixed,
    Stateful,
    WithJob,
}

impl Workloads {
    pub fn configured() -> io::Result<Self> {
        match env::var("FABRIC_WORKLOADS").as_deref() {
            Err(env::VarError::NotPresent) => Ok(Self::Fixed),
            Ok("stateful") => Ok(Self::Stateful),
            Ok("with-job") => Ok(Self::WithJob),
            _ => Err(invalid()),
        }
    }

    fn allowed(self) -> &'static [Workload] {
        match self {
            Self::Fixed => &PAIRS,
            Self::Stateful => &MANAGED[..1],
            Self::WithJob => &MANAGED,
        }
    }

    pub fn select(self, owner: &Owner) -> Option<Workload> {
        self.allowed()
            .iter()
            .copied()
            .find(|w| w.namespace == owner.namespace && w.claim == owner.name)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Workload {
    pub pods: PodSelection<'static>,
    pub namespace: &'static str,
    pub claim: &'static str,
    pub name: &'static str,
}

pub(super) const PAIRS: [Workload; 3] = [
    Workload {
        pods: PodSelection::Named(&["fabric-a-left", "fabric-a-right"]),
        namespace: FIRST,
        claim: "fabric-a",
        name: "fabric-a",
    },
    Workload {
        pods: PodSelection::Named(&["fabric-b-left", "fabric-b-right"]),
        namespace: SECOND,
        claim: "fabric-a",
        name: "fabric-b",
    },
    Workload {
        pods: PodSelection::Named(&["fabric-c-left", "fabric-c-right"]),
        namespace: SECOND,
        claim: "fabric-c",
        name: "fabric-c",
    },
];

pub(super) const MANAGED: [Workload; 2] = [
    Workload {
        pods: PodSelection::StatefulSet {
            name: "fabric-set",
            max_replicas: 3,
        },
        namespace: FIRST,
        claim: "fabric-a",
        name: "fabric-set",
    },
    Workload {
        pods: PodSelection::IndexedJob {
            name: "fabric-job",
            completions: 2,
        },
        namespace: SECOND,
        claim: "fabric-a",
        name: "fabric-job",
    },
];

impl Workload {
    fn policy(self) -> MembershipPolicy<'static> {
        MembershipPolicy {
            namespace: self.namespace,
            claim: self.claim,
            alias: "fabric",
            service_account: self.name,
            pods: self.pods,
        }
    }

    #[cfg(test)]
    pub fn names(self) -> [String; 2] {
        ["left", "right"].map(|side| format!("{}-{side}", self.name))
    }

    fn local(workloads: Workloads) -> io::Result<(Self, String)> {
        let namespace = identity("POD_NAMESPACE")?;
        let name = identity("POD_NAME")?;
        let workload = workloads
            .allowed()
            .iter()
            .copied()
            .find(|p| p.namespace == namespace && p.pods.index(&name).is_some())
            .ok_or_else(invalid)?;
        Ok((workload, name))
    }

    async fn claim(self, client: &kube::Client) -> io::Result<resourcev1::ResourceClaim> {
        client
            .resource_claims(self.namespace)
            .get(self.claim)
            .await
            .map_err(|_| invalid())
    }

    fn current(
        self,
        pool: &FabricPool,
        claim: &resourcev1::ResourceClaim,
        name: &str,
        uid: &str,
    ) -> io::Result<(Owner, String, String)> {
        let owner = Owner::try_from(claim)?;
        let Some([result]) = claim.allocation_results() else {
            return Err(invalid());
        };
        let Some([status]) = claim.device_statuses() else {
            return Err(invalid());
        };
        let value = &status.data.as_ref().ok_or_else(invalid)?.0;
        let epoch = value["allocationEpoch"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(invalid)?;
        let flag = |kind: &str, expected: &str| {
            let mut conditions = status
                .conditions
                .iter()
                .flatten()
                .filter(|c| c.type_ == kind);
            conditions.next().is_some_and(|c| c.status == expected) && conditions.next().is_none()
        };
        if claim.metadata().deletion_timestamp.is_some()
            || !self.policy().reserves(claim, name, uid)?
            || !pool
                .slot(&result.device)
                .is_some_and(|slot| slot.allocated(claim))
            || status.driver != DRIVER
            || status.pool != POOL
            || status.device != result.device
            || status.share_id.is_some()
            || value["fabricID"] != owner.uid
            || !flag("fabric.example.com/Ready", "True")
            || !flag("fabric.example.com/Failed", "False")
        {
            return Err(invalid());
        }
        Ok((owner, result.device.clone(), epoch.into()))
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Arrival {
    version: u8,
    pod_uid: String,
    claim_uid: String,
    epoch: String,
    key: String,
}

impl Arrival {
    fn from_pod(pod: &corev1::Pod, owner: &Owner, epoch: &str) -> Option<Self> {
        let meta = pod.metadata();
        let status = pod.status.as_ref()?;
        let [init] = status.init_container_statuses.as_deref()? else {
            return None;
        };
        let done = init.state.as_ref()?.terminated.as_ref()?;
        let message = done.message.as_deref()?;
        if message.len() > 1024 || init.name != "arrive" || done.exit_code != 0 {
            return None;
        }
        let arrival = json::from_str::<Self>(message).ok()?;
        (arrival.version == 1
            && !arrival.pod_uid.is_empty()
            && meta.uid.as_ref()? == &arrival.pod_uid
            && arrival.claim_uid == owner.uid
            && arrival.epoch == epoch
            && valid_key(&arrival.key))
        .then_some(arrival)
    }
}

pub(super) async fn members(
    client: &kube::Client,
    record: &Record<'_>,
    owner: &Owner,
) -> io::Result<Membership<String>> {
    let Some(workload) = record.workloads.select(owner) else {
        return Ok(default());
    };
    let backend = &record.backend;
    workload
        .policy()
        .observe(client, backend.slot, backend, |pod| {
            Arrival::from_pod(pod, owner, backend.epoch()).map(|arrival| arrival.key)
        })
        .await
}

// DeviceMetadata is a CDI file outside the REST schema.
fn mount(bytes: &[u8], owner: &Owner, device: &str) -> io::Result<()> {
    let doc = json::from_slice::<json::Value>(bytes).map_err(|_| invalid())?;
    let request = &doc["requests"][0];
    let entry = &request["devices"][0];
    if doc["apiVersion"] != "metadata.resource.k8s.io/v1beta1"
        || doc["kind"] != "DeviceMetadata"
        || doc["metadata"]["namespace"] != owner.namespace
        || doc["metadata"]["name"] != owner.name
        || doc["metadata"]["uid"] != owner.uid
        || request["name"] != "fabric"
        || !doc["requests"].as_array().is_some_and(|a| a.len() == 1)
        || !request["devices"].as_array().is_some_and(|a| a.len() == 1)
        || entry["driver"] != DRIVER
        || entry["pool"] != POOL
        || entry["name"] != device
    {
        return Err(invalid());
    }
    Ok(())
}

fn generate(path: &Utf8Path) -> io::Result<String> {
    let key = KeyPair::new_user();
    // Init can retry in the same emptyDir. Never follow a previous path or expose a partial seed.
    let mut file = NamedUtf8TempFile::new_in(path.parent().ok_or_else(invalid)?)?;
    file.as_file()
        .set_permissions(fs::Permissions::from_mode(0o600))?;
    file.write_all(key.seed().map_err(|_| invalid())?.as_bytes())?;
    file.persist(path).map_err(io::Error::other)?;
    Ok(key.public_key())
}

pub(super) async fn arrive(client: &kube::Client, mode: NodeOperations) -> io::Result<()> {
    let workloads = Workloads::configured()?;
    let (workload, name) = Workload::local(workloads)?;
    let pod_uid = identity("POD_UID")?;
    let pool = Installation::new(workloads, mode)?.pool;
    let claim = workload.claim(client).await?;
    let before = workload.current(&pool, &claim, &name, &pod_uid)?;
    if mode == NodeOperations::Required {
        let path = format!(
            "/var/run/kubernetes.io/dra-device-attributes/resourceclaims/{}/fabric/{DRIVER}-metadata.json",
            workload.claim
        );
        mount(&fs::read(path)?, &before.0, &before.1)?;
    }
    let key = generate(Utf8Path::new(SEED))?;
    let latest = workload.claim(client).await?;
    if before != workload.current(&pool, &latest, &name, &pod_uid)?
        || latest.allocation() != claim.allocation()
    {
        return Err(invalid());
    }
    let arrival = Arrival {
        version: 1,
        pod_uid,
        claim_uid: before.0.uid,
        epoch: before.2,
        key,
    };
    let message = json::to_vec(&arrival)?;
    if message.len() > 1024 {
        return Err(invalid());
    }
    fs::write("/dev/termination-log", message)
}

pub(super) fn ready() -> io::Result<()> {
    recent(Utf8Path::new(READY))
}

fn recent(path: &Utf8Path) -> io::Result<()> {
    if fs::metadata(path)?
        .modified()?
        .elapsed()
        .map_err(io::Error::other)?
        > Duration::from_secs(4)
    {
        return Err(invalid());
    }
    Ok(())
}

mod peer;

async fn exchange(client: &async_nats::Client, workload: Workload, name: &str) -> io::Result<()> {
    let (local, remote) = if name.ends_with("-left") {
        ("left", "right")
    } else {
        ("right", "left")
    };
    let mut sub = client
        .subscribe(format!("fabric.{local}"))
        .await
        .map_err(|_| invalid())?;
    client.flush().await.map_err(|_| invalid())?;
    let respond = async {
        while let Some(message) = sub.next().await {
            let reply = message.reply.ok_or_else(invalid)?;
            let challenge = std::str::from_utf8(&message.payload).map_err(|_| invalid())?;
            let response = format!("{} {local} {challenge}", workload.name);
            client
                .publish(reply, response.into())
                .await
                .map_err(|_| invalid())?;
        }
        Err(invalid())
    };
    let request = async {
        loop {
            let challenge = nonce()?;
            let result = client
                .request(format!("fabric.{remote}"), challenge.clone().into())
                .await;
            match result {
                Ok(reply) => {
                    if reply.payload != format!("{} {remote} {challenge}", workload.name) {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "unexpected responder",
                        ));
                    }
                    fs::write(READY, &challenge)?;
                    println!(
                        "exchange {} {} {challenge}",
                        workload.name,
                        client.server_info().client_id
                    );
                }
                Err(error) if error.kind() == async_nats::RequestErrorKind::NoResponders => {
                    println!("isolated {}", workload.name);
                }
                Err(_) => return Err(invalid()),
            }
            time::sleep(Duration::from_secs(1)).await;
        }
    };
    tokio::select! {
        result = respond => result,
        result = request => result,
    }
}

pub(super) async fn run() -> io::Result<()> {
    let (workload, name) = Workload::local(Workloads::configured()?)?;
    let seed = fs::read_to_string(SEED)?;
    let mut joined = false;
    loop {
        let client = time::timeout(Duration::from_secs(120), async {
            loop {
                match options(seed.clone(), Utf8Path::new(CA)).connect(URL).await {
                    Ok(client) => return Ok::<_, io::Error>(client),
                    Err(error)
                        if joined
                            && error.kind()
                                == async_nats::ConnectErrorKind::AuthorizationViolation =>
                    {
                        println!("reconnect denied");
                        fs::write(DENIED, [])?;
                    }
                    Err(_) => {}
                }
                time::sleep(TICK).await;
            }
        })
        .await
        .map_err(|_| invalid())?;
        let client = client?;
        let _ = fs::remove_file(DENIED);
        joined = true;
        let result = match workload.pods {
            PodSelection::Named(_) => exchange(&client, workload, &name).await,
            PodSelection::StatefulSet { .. } | PodSelection::IndexedJob { .. } => {
                peer::exchange(&client, workload, &name).await
            }
        };
        match result {
            Ok(()) => return Ok(()),
            Err(error)
                if matches!(workload.pods, PodSelection::IndexedJob { .. })
                    || error.kind() == io::ErrorKind::InvalidData =>
            {
                return Err(error);
            }
            Err(_) => {}
        }
        let _ = fs::remove_file(READY);
        time::sleep(TICK).await;
    }
}

// Keep the client alive through revocation. The grace interval also allows the
// acceptance test to observe both the denied reconnect and the isolated peer.
pub(super) async fn drain() -> io::Result<()> {
    time::timeout(Duration::from_secs(75), async {
        while !Utf8Path::new(DENIED).exists() {
            time::sleep(TICK).await;
        }
        time::sleep(Duration::from_secs(5)).await;
    })
    .await
    .map_err(io::Error::other)
}

#[cfg(test)]
pub(super) use tests::consumer_with_key;

#[cfg(test)]
mod tests;
