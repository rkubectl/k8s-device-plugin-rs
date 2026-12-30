use futures::StreamExt as _;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;

use super::*;

async fn denied(key: &KeyPair, url: &str, ca: &Utf8Path) {
    let Err(error) = options(key.seed().unwrap(), ca).connect(url).await else {
        panic!("revoked key accepted");
    };
    assert_eq!(
        error.kind(),
        async_nats::ConnectErrorKind::AuthorizationViolation
    );
}

async fn isolated_delivery(
    sender: &async_nats::Client,
    receiver: &async_nats::Client,
    peer: &async_nats::Client,
    payload: &'static str,
) -> async_nats::Subscriber {
    let mut sub = receiver.subscribe("fabric.ping").await.unwrap();
    receiver.flush().await.unwrap();
    let error = peer.request("fabric.ping", default()).await.unwrap_err();
    assert_eq!(error.kind(), async_nats::RequestErrorKind::NoResponders);
    sender.publish("fabric.ping", payload.into()).await.unwrap();
    assert_eq!(sub.next().await.unwrap().payload, payload);
    sub
}

#[tokio::test]
#[ignore = "requires nats-server v2.15.4, openssl and loopback sockets"]
async fn reload_and_revoke() {
    time::timeout(Duration::from_secs(40), Box::pin(exercise()))
        .await
        .unwrap();
}

async fn exercise() {
    let dir = Utf8TempDir::new().unwrap();
    for name in ["tls", "untrusted"] {
        assert!(
            process::Command::new(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/examples/nats_fabric/tls.sh"
            ))
            .arg(dir.path().join(name))
            .output()
            .await
            .unwrap()
            .status
            .success()
        );
    }
    let tls = dir.path().join("tls");
    let ca = tls.join("ca.crt");
    let mut broker = Server::start(&tls, "127.0.0.1:-1").await.unwrap();
    broker.apply(default(), false).await.unwrap();
    let url = broker.url.clone();
    let guard = &broker.probe;
    assert!(
        options(guard.seed().unwrap(), &dir.path().join("untrusted/ca.crt"))
            .connect(&url)
            .await
            .is_err()
    );
    assert!(
        options(guard.seed().unwrap(), &ca)
            .connect(url.replace("127.0.0.1", "localhost"))
            .await
            .is_err()
    );
    assert!(
        async_nats::ConnectOptions::new()
            .require_tls(true)
            .add_root_certificates(ca.clone().into())
            .connect(&url)
            .await
            .is_err()
    );
    let mut plain = TcpStream::connect(url.trim_start_matches("tls://"))
        .await
        .unwrap();
    let mut buffer = [0; 4096];
    let count = plain.read(&mut buffer).await.unwrap();
    assert!(String::from_utf8_lossy(&buffer[..count]).contains("\"tls_required\":true"));
    plain.write_all(b"CONNECT {}\r\nPING\r\n").await.unwrap();
    let mut response = Vec::new();
    let _ = plain.read_to_end(&mut response).await;
    assert!(!String::from_utf8_lossy(&response).contains("PONG"));
    drop(plain);

    let first = "fabric-slot-0-claim-store-1";
    let replacement = "fabric-slot-0-claim-store-2";
    let second = "fabric-slot-1-peer-other-1";
    let mut accounts = Accounts::from([(first.into(), default()), (second.into(), default())]);
    broker.apply(accounts.clone(), false).await.unwrap();
    let [a, b, c] = [(); 3].map(|()| KeyPair::new_user());
    denied(&a, &url, &ca).await;
    accounts.insert(
        first.into(),
        BTreeSet::from([a.public_key(), b.public_key()]),
    );
    accounts.insert(second.into(), BTreeSet::from([c.public_key()]));
    broker.apply(accounts.clone(), false).await.unwrap();
    let connect = async |key: &KeyPair| {
        options(key.seed().unwrap(), &ca)
            .connect(&url)
            .await
            .unwrap()
    };
    let left = connect(&a).await;
    let right = connect(&b).await;
    let peer = connect(&c).await;
    let ids = [right.server_info().client_id, peer.server_info().client_id];
    let mut sub = isolated_delivery(&left, &right, &peer, "first").await;
    let extra = KeyPair::new_user();
    accounts.get_mut(first).unwrap().insert(extra.public_key());
    broker.apply(accounts.clone(), false).await.unwrap();
    let third = connect(&extra).await;
    let left_id = left.server_info().client_id;
    accounts.get_mut(first).unwrap().remove(&extra.public_key());
    broker.apply(accounts.clone(), false).await.unwrap();
    denied(&extra, &url, &ca).await;
    drop(third);
    left.flush().await.unwrap();
    right.flush().await.unwrap();
    assert_eq!(left_id, left.server_info().client_id);
    assert_eq!(ids[0], right.server_info().client_id);
    let mut duplicate = accounts.clone();
    duplicate.get_mut(second).unwrap().insert(a.public_key());
    assert!(configure(broker.dir.path(), &tls, "127.0.0.1:-1", &duplicate).is_err());
    accounts.get_mut(first).unwrap().remove(&a.public_key());
    broker.apply(accounts.clone(), false).await.unwrap();
    denied(&a, &url, &ca).await;
    assert_eq!(
        ids,
        [right.server_info().client_id, peer.server_info().client_id]
    );
    accounts.remove(first);
    broker.apply(accounts.clone(), false).await.unwrap();
    // Keep the old client alive. Its subscription must end before reuse.
    assert!(sub.next().await.is_none());
    denied(&b, &url, &ca).await;

    // Reacquire the same slot and UID with a new epoch and fresh member keys.
    let [d, e] = [(); 2].map(|()| KeyPair::new_user());
    accounts.insert(replacement.into(), default());
    broker.apply(accounts.clone(), false).await.unwrap();
    denied(&d, &url, &ca).await;
    accounts.insert(
        replacement.into(),
        BTreeSet::from([d.public_key(), e.public_key()]),
    );
    broker.apply(accounts.clone(), false).await.unwrap();
    let new_left = connect(&d).await;
    let new_right = connect(&e).await;
    let mut new_sub = isolated_delivery(&new_left, &new_right, &peer, "replacement").await;
    for retired in [&a, &b, &extra] {
        denied(retired, &url, &ca).await;
    }
    accounts.remove(replacement);
    broker.apply(accounts, false).await.unwrap();
    assert!(new_sub.next().await.is_none());
    denied(&d, &url, &ca).await;
    denied(&e, &url, &ca).await;
    peer.flush().await.unwrap();
    assert_eq!(ids[1], peer.server_info().client_id);

    fs::write(broker.dir.path().join("broker.conf"), "invalid option").unwrap();
    broker.signal().await.unwrap();
    let old = std::mem::replace(&mut broker.probe, KeyPair::new_user());
    time::sleep(Duration::from_millis(150)).await;
    assert!(broker.verify().await.is_err());
    broker.probe = old;
    broker.verify().await.unwrap();
}
