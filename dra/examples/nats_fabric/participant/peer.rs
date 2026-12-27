//! A remote responder must have a different Pod UID and a different worker.
use super::*;

const SUBJECT: &str = "fabric.ping";

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Frame {
    workload: String,
    uid: String,
    node: String,
    challenge: String,
}

impl Frame {
    fn accepts(&self, remote: &Self) -> bool {
        remote.workload == self.workload
            && !remote.uid.is_empty()
            && !remote.node.is_empty()
            && remote.uid != self.uid
            && remote.node != self.node
            && !remote.challenge.is_empty()
    }

    fn confirms(&self, remote: &Self, challenge: &str) -> bool {
        self.accepts(remote) && remote.challenge == challenge
    }

    fn payload(&self, challenge: String) -> io::Result<Vec<u8>> {
        json::to_vec(&Self {
            challenge,
            ..self.clone()
        })
        .map_err(io::Error::other)
    }
}

pub(super) async fn exchange(
    client: &async_nats::Client,
    workload: Workload,
    name: &str,
) -> io::Result<()> {
    let index = workload.pods.index(name).ok_or_else(invalid)?;
    let local = Frame {
        workload: workload.name.into(),
        uid: identity("POD_UID")?,
        node: identity("NODE_NAME")?,
        challenge: String::new(),
    };
    let mut sub = client.subscribe(SUBJECT).await.map_err(io::Error::other)?;
    client.flush().await.map_err(io::Error::other)?;
    let respond = async {
        while let Some(message) = sub.next().await {
            let Some(reply) = message.reply else { continue };
            let Ok(frame) = json::from_slice::<Frame>(&message.payload) else {
                continue;
            };
            if local.accepts(&frame) {
                client
                    .publish(reply, local.payload(frame.challenge)?.into())
                    .await
                    .map_err(io::Error::other)?;
            }
        }
        Err(invalid())
    };
    let request = async {
        loop {
            let challenge = nonce()?;
            match client
                .request(SUBJECT, local.payload(challenge.clone())?.into())
                .await
            {
                Ok(reply) => {
                    let remote =
                        json::from_slice::<Frame>(&reply.payload).map_err(|_| invalid())?;
                    if !local.confirms(&remote, &challenge) {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "unexpected responder",
                        ));
                    }
                    println!(
                        "exchange {} {} {challenge} {} {}",
                        workload.name,
                        client.server_info().client_id,
                        remote.uid,
                        remote.node
                    );
                    if matches!(workload.pods, PodSelection::IndexedJob { .. }) {
                        return Ok(());
                    }
                    fs::write(READY, challenge)?;
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        async_nats::RequestErrorKind::NoResponders
                            | async_nats::RequestErrorKind::TimedOut
                    ) => {}
                Err(error) => return Err(io::Error::other(error)),
            }
            time::sleep(Duration::from_secs(1)).await;
        }
    };
    match workload.pods {
        PodSelection::StatefulSet { .. } => tokio::select! {
            result = respond => result,
            result = request => result,
        },
        PodSelection::IndexedJob { .. } if index == 0 => {
            time::timeout(Duration::from_secs(30), request)
                .await
                .map_err(io::Error::other)?
        }
        PodSelection::IndexedJob { .. } => respond.await,
        PodSelection::Named(_) => Err(invalid()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_distinct_workers_and_fresh_evidence() {
        let peer = |uid: &str, node: &str| Frame {
            workload: "set".into(),
            uid: uid.into(),
            node: node.into(),
            challenge: "fresh".into(),
        };
        let local = peer("a", "first");
        assert!(!local.accepts(&local));
        assert!(!local.accepts(&peer("b", "first")));
        assert!(!local.accepts(&peer("a", "second")));
        let mut remote = peer("b", "second");
        assert!(local.confirms(&remote, "fresh"));
        assert!(!local.confirms(&remote, "stale"));
        remote.workload = "other".into();
        assert!(!local.accepts(&remote));
        let dir = camino_tempfile::Utf8TempDir::new().unwrap();
        let path = dir.path().join("ready");
        assert!(recent(&path).is_err());
        let file = fs::File::create(&path).unwrap();
        recent(&path).unwrap();
        file.set_modified(std::time::SystemTime::UNIX_EPOCH)
            .unwrap();
        assert!(recent(&path).is_err());
    }
}
