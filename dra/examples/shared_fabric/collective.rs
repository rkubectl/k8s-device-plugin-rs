//! A fixed pair of Pods coordinates through kubelet-reported init container status.
use camino::Utf8Path;
use k8s_openapi::api::resource::v1 as resourcev1;
use kube::ResourceExt as _;
use serde::Deserialize;
use serde::Serialize;
use tokio::fs;
use tokio::time;

use k8s_device_plugin_dra_controller::ResourceClaimExt as _;

use super::*;

#[cfg(test)]
mod tests;

const MEMBERS: [&str; 2] = ["member-a", "member-b"];
const CLAIM: &str = "shared";
const METADATA: &str = "/var/run/kubernetes.io/dra-device-attributes/resourceclaims/shared/fabric/fabric.example.com-metadata.json";

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Arrival {
    version: u8,
    pod_uid: String,
    node: String,
    claim_uid: String,
    epoch: String,
}

impl Arrival {
    fn from_pod(pod: &corev1::Pod, name: &str) -> io::Result<Option<Self>> {
        let metadata = pod.metadata();
        let status = pod.status.as_ref();
        if pod.name_any() != name
            || metadata.namespace.as_deref() != Some(NAMESPACE)
            || metadata.deletion_timestamp.is_some()
            || !matches!(
                status.and_then(|s| s.phase.as_deref()),
                Some("Pending" | "Running")
            )
        {
            return Ok(None);
        }
        let spec = pod
            .spec
            .as_ref()
            .ok_or_else(|| io::Error::other("missing Pod spec"))?;
        if !matches!(spec.resource_claims.as_deref(), Some([claim])
            if claim.name == "fabric" && claim.resource_claim_name.as_deref() == Some(CLAIM)
                && claim.resource_claim_template_name.is_none())
        {
            return Err(io::Error::other("unexpected Pod claim"));
        }
        let mut statuses = status
            .and_then(|s| s.init_container_statuses.as_deref())
            .unwrap_or_default()
            .iter()
            .filter(|c| c.name == "arrive");
        let Some(done) = statuses
            .next()
            .and_then(|c| c.state.as_ref())
            .and_then(|s| s.terminated.as_ref())
        else {
            return Ok(None);
        };
        if statuses.next().is_some() || done.exit_code != 0 {
            return Err(io::Error::other("invalid arrival container status"));
        }
        let arrival = json::from_str::<Self>(done.message.as_deref().unwrap_or_default())
            .map_err(|_| io::Error::other("invalid arrival message"))?;
        if arrival.version != 1
            || arrival.pod_uid.is_empty()
            || arrival.node.is_empty()
            || metadata.uid.as_ref() != Some(&arrival.pod_uid)
            || spec.node_name.as_ref() != Some(&arrival.node)
        {
            return Err(io::Error::other("arrival does not match Pod"));
        }
        Ok(Some(arrival))
    }
}

struct Participant {
    name: String,
    uid: String,
    node: String,
    operations: NodeOperations,
    slot: FabricSlot,
}

impl Participant {
    fn from_env(operations: NodeOperations) -> io::Result<Self> {
        let read = |key| {
            env::var(key)
                .ok()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| io::Error::other(format!("missing {key}")))
        };
        let name = read("POD_NAME")?;
        if read("POD_NAMESPACE")? != NAMESPACE || !MEMBERS.contains(&name.as_str()) {
            return Err(io::Error::other("unexpected participant"));
        }
        Ok(Self {
            name,
            uid: read("POD_UID")?,
            node: read("NODE_NAME")?,
            operations,
            slot: fabric(operations)?,
        })
    }

    async fn current(
        &self,
        client: &kube::Client,
    ) -> io::Result<(resourcev1::ResourceClaim, Arrival)> {
        let claim = client
            .resource_claims(NAMESPACE)
            .get(CLAIM)
            .await
            .map_err(io::Error::other)?;
        let backend = Backend::read(client, SINGLE, &self.slot).await?;
        if claim.name_any() != CLAIM
            || !reserved(&claim, &self.name, &self.uid)
            || !self.slot.ready(&claim, &backend)?
        {
            return Err(io::Error::other(
                "participant has no active fabric reservation",
            ));
        }
        let arrival = Arrival {
            version: 1,
            pod_uid: self.uid.clone(),
            node: self.node.clone(),
            claim_uid: claim
                .uid()
                .filter(|uid| !uid.is_empty())
                .ok_or_else(|| io::Error::other("missing claim UID"))?,
            epoch: backend.epoch().into(),
        };
        Ok((claim, arrival))
    }

    async fn arrive(
        &self,
        client: &kube::Client,
        metadata: &Utf8Path,
        output: &Utf8Path,
    ) -> io::Result<()> {
        let (claim, arrival) = self.current(client).await?;
        if self.operations == NodeOperations::Required {
            validate_mount(&fs::read(metadata).await?, &arrival.claim_uid)?;
        }
        let (latest, confirmed) = self.current(client).await?;
        if arrival != confirmed || claim.allocation() != latest.allocation() {
            return Err(io::Error::other("allocation changed during arrival"));
        }
        fs::write(output, json::to_vec(&arrival)?).await
    }

    async fn observe(&self, client: &kube::Client) -> io::Result<Option<[Arrival; 2]>> {
        let pods = client.pods(NAMESPACE);
        let (claim, local) = self.current(client).await?;
        let read = async |name: &str| {
            let Some(pod) = pods.get_opt(name).await.map_err(io::Error::other)? else {
                return Ok(None);
            };
            let Some(arrival) = Arrival::from_pod(&pod, name)? else {
                return Ok(None);
            };
            if name == self.name && arrival != local {
                return Err(io::Error::other("stale local arrival"));
            }
            if arrival.claim_uid != local.claim_uid
                || arrival.epoch != local.epoch
                || !reserved(&claim, name, &arrival.pod_uid)
            {
                return Ok(None);
            }
            Ok(Some(arrival))
        };
        let Some(a) = read(MEMBERS[0]).await? else {
            return Ok(None);
        };
        let Some(b) = read(MEMBERS[1]).await? else {
            return Ok(None);
        };
        if a.node == b.node || a.pod_uid == b.pod_uid || reservations(&claim).len() != 2 {
            return Ok(None);
        }
        let (latest, confirmed) = self.current(client).await?;
        if confirmed != local
            || latest.allocation() != claim.allocation()
            || reservations(&latest) != reservations(&claim)
        {
            return Ok(None);
        }
        Ok(Some([a, b]))
    }
}

fn reservations(
    claim: &resourcev1::ResourceClaim,
) -> &[resourcev1::ResourceClaimConsumerReference] {
    claim
        .status
        .as_ref()
        .and_then(|s| s.reserved_for.as_deref())
        .unwrap_or_default()
}

fn reserved(claim: &resourcev1::ResourceClaim, name: &str, uid: &str) -> bool {
    reservations(claim).iter().any(|r| {
        r.api_group.as_deref().unwrap_or_default().is_empty()
            && r.resource == "pods"
            && r.name == name
            && r.uid == uid
    })
}

// DeviceMetadata is a versioned container file, outside the Kubernetes REST schemas.
fn validate_mount(bytes: &[u8], uid: &str) -> io::Result<()> {
    let invalid = || io::Error::other("incorrect mounted fabric identity");
    let doc = json::from_slice::<json::Value>(bytes).map_err(|_| invalid())?;
    let single = |value: &json::Value| value.as_array().is_some_and(|items| items.len() == 1);
    let request = &doc["requests"][0];
    let device = &request["devices"][0];
    if doc["apiVersion"] != "metadata.resource.k8s.io/v1beta1"
        || doc["kind"] != "DeviceMetadata"
        || doc["metadata"]["namespace"] != NAMESPACE
        || doc["metadata"]["name"] != CLAIM
        || doc["metadata"]["uid"] != uid
        || !single(&doc["requests"])
        || request["name"] != "fabric"
        || !single(&request["devices"])
        || device["driver"] != DRIVER
        || device["pool"] != POOL
        || device["name"] != SLOT
    {
        return Err(invalid());
    }
    Ok(())
}

async fn coordinate(
    participant: &Participant,
    client: &kube::Client,
    command: &str,
    metadata: &Utf8Path,
    output: &Utf8Path,
) -> io::Result<()> {
    // Require two complete matching observations. A partial read invalidates the first.
    let mut previous = None;
    loop {
        let result = if command == "arrive" {
            participant
                .arrive(client, metadata, output)
                .await
                .map(|()| true)
        } else {
            participant.observe(client).await.map(|pair| {
                let stable = pair.is_some() && previous == pair;
                previous = pair;
                stable
            })
        };
        match result {
            Ok(true) => return Ok(()),
            Ok(false) => (),
            Err(error) => {
                previous = None;
                let Some(source) = error.get_ref() else {
                    return Err(error);
                };
                match source.downcast_ref::<kube::Error>() {
                    Some(kube::Error::Api(status)) if status.code == 429 || status.code >= 500 => {}
                    Some(kube::Error::Service(_) | kube::Error::HyperError(_)) => (),
                    Some(_) => return Err(io::Error::other("participant API read failed")),
                    None if source.is::<time::error::Elapsed>() => (),
                    None => return Err(error),
                }
            }
        }
        time::sleep(Duration::from_secs(2)).await;
    }
}

async fn bounded(task: impl Future<Output = io::Result<()>>) -> io::Result<()> {
    time::timeout(Duration::from_secs(120), task)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "collective startup timeout"))?
}

pub(super) async fn run(command: &str, operations: NodeOperations) -> io::Result<()> {
    bounded(async {
        let participant = Participant::from_env(operations)?;
        let client = kube::Client::try_default()
            .await
            .map_err(io::Error::other)?;
        coordinate(
            &participant,
            &client,
            command,
            Utf8Path::new(METADATA),
            Utf8Path::new("/dev/termination-log"),
        )
        .await
    })
    .await
}
