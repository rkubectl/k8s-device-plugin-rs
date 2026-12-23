//! Only the init container can read the API. Its public result is not a credential.
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;

use futures::StreamExt as _;
use nkeys::KeyPair;
use tokio::time;

use k8s_device_plugin_dra_fabric::Owner;

use super::*;

const SEED: &str = "/key/seed";
const CA: &str = "/ca/ca.crt";
const URL: &str = "tls://broker.fabric-system.svc:4222";
const READY: &str = "/tmp/ready";
const DENIED: &str = "/tmp/denied";

pub(super) fn valid_key(key: &str) -> bool {
    key.starts_with('U') && KeyPair::from_public_key(key).is_ok_and(|k| k.public_key() == key)
}

#[derive(Clone, Copy)]
pub(super) struct Pair {
    pub namespace: &'static str,
    pub claim: &'static str,
    pub name: &'static str,
}

pub(super) const PAIRS: [Pair; 3] = [
    Pair {
        namespace: FIRST,
        claim: "fabric-a",
        name: "fabric-a",
    },
    Pair {
        namespace: SECOND,
        claim: "fabric-a",
        name: "fabric-b",
    },
    Pair {
        namespace: SECOND,
        claim: "fabric-c",
        name: "fabric-c",
    },
];

impl Pair {
    pub fn names(self) -> [String; 2] {
        ["left", "right"].map(|side| format!("{}-{side}", self.name))
    }

    fn local() -> io::Result<(Self, String)> {
        let namespace = identity("POD_NAMESPACE")?;
        let name = identity("POD_NAME")?;
        let pair = PAIRS
            .into_iter()
            .find(|p| p.namespace == namespace && p.names().contains(&name))
            .ok_or_else(invalid)?;
        Ok((pair, name))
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
        if self.namespace != owner.namespace
            || self.claim != owner.name
            || claim.metadata().deletion_timestamp.is_some()
            || !reserved(claim, name, uid)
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

fn reserved(claim: &resourcev1::ResourceClaim, name: &str, uid: &str) -> bool {
    !uid.is_empty()
        && claim
            .status
            .as_ref()
            .and_then(|s| s.reserved_for.as_ref())
            .is_some_and(|refs| {
                refs.iter().any(|r| {
                    r.api_group.as_deref().unwrap_or_default().is_empty()
                        && r.resource == "pods"
                        && r.name == name
                        && r.uid == uid
                })
            })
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
    fn from_pod(
        pod: &corev1::Pod,
        pair: Pair,
        name: &str,
        owner: &Owner,
        epoch: &str,
    ) -> Option<Self> {
        let meta = pod.metadata();
        let spec = pod.spec.as_ref()?;
        let status = pod.status.as_ref()?;
        let [init] = status.init_container_statuses.as_deref()? else {
            return None;
        };
        let done = init.state.as_ref()?.terminated.as_ref()?;
        let message = done.message.as_deref()?;
        if message.len() > 1024
            || init.name != "arrive"
            || done.exit_code != 0
            || meta.name.as_deref()? != name
            || meta.namespace.as_deref()? != pair.namespace
            || meta.deletion_timestamp.is_some()
            || !matches!(status.phase.as_deref(), Some("Pending" | "Running"))
            || spec.service_account_name.as_deref()? != pair.name
            || spec.node_name.as_deref()?.is_empty()
            || !matches!(spec.resource_claims.as_deref(), Some([c]) if c.name == "fabric"
                && c.resource_claim_name.as_deref() == Some(pair.claim) && c.resource_claim_template_name.is_none())
        {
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
    backend: &Backend<'_>,
    owner: &Owner,
) -> io::Result<Members> {
    let mut keys = Members::new();
    let Some(pair) = PAIRS
        .into_iter()
        .find(|p| p.namespace == owner.namespace && p.claim == owner.name)
    else {
        return Ok(keys);
    };
    let Some(claim) = client
        .resource_claims(pair.namespace)
        .get_opt(pair.claim)
        .await
        .map_err(io::Error::other)?
    else {
        return Ok(keys);
    };
    if !backend.slot.ready(&claim, backend)? {
        return Ok(keys);
    }
    let pods = client.pods(pair.namespace);
    let [left, right] = pair.names();
    let (a, b) =
        tokio::try_join!(pods.get_opt(&left), pods.get_opt(&right)).map_err(io::Error::other)?;
    for (name, pod) in [(left, a), (right, b)] {
        if let Some(pod) = pod
            && let Some(arrival) = Arrival::from_pod(&pod, pair, &name, owner, backend.epoch())
            && reserved(&claim, &name, &arrival.pod_uid)
        {
            keys.insert(arrival.pod_uid, arrival.key);
        }
    }
    Ok(keys)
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
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(key.seed().map_err(|_| invalid())?.as_bytes())?;
    Ok(key.public_key())
}

pub(super) async fn arrive(client: &kube::Client, mode: NodeOperations) -> io::Result<()> {
    let (pair, name) = Pair::local()?;
    let pod_uid = identity("POD_UID")?;
    let pool = pool(mode)?;
    let claim = pair.claim(client).await?;
    let before = pair.current(&pool, &claim, &name, &pod_uid)?;
    if mode == NodeOperations::Required {
        let path = format!(
            "/var/run/kubernetes.io/dra-device-attributes/resourceclaims/{}/fabric/{DRIVER}-metadata.json",
            pair.claim
        );
        mount(&fs::read(path)?, &before.0, &before.1)?;
    }
    let key = generate(Utf8Path::new(SEED))?;
    let latest = pair.claim(client).await?;
    if before != pair.current(&pool, &latest, &name, &pod_uid)?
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
    if fs::metadata(READY)?
        .modified()?
        .elapsed()
        .map_err(io::Error::other)?
        > Duration::from_secs(4)
    {
        return Err(invalid());
    }
    Ok(())
}

async fn exchange(client: &async_nats::Client, pair: Pair, name: &str) -> io::Result<()> {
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
            let response = format!("{} {local} {challenge}", pair.name);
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
                    if reply.payload != format!("{} {remote} {challenge}", pair.name) {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "unexpected responder",
                        ));
                    }
                    fs::write(READY, &challenge)?;
                    println!(
                        "exchange {} {} {challenge}",
                        pair.name,
                        client.server_info().client_id
                    );
                }
                Err(error) if error.kind() == async_nats::RequestErrorKind::NoResponders => {
                    println!("isolated {}", pair.name);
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
    let (pair, name) = Pair::local()?;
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
        if let Err(error) = exchange(&client, pair, &name).await
            && error.kind() == io::ErrorKind::InvalidData
        {
            return Err(error);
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
mod tests;
