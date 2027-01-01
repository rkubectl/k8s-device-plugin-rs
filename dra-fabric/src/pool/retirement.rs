use k8s_device_plugin_test::kube_mock;
use k8s_device_plugin_test::kube_mock::respond;

use super::*;

const DRIVER: &str = "fabric.example.com";
const POOL: &str = "island";
const WRITER: &str = "island-writer";

fn pool() -> FabricPool {
    FabricPool::for_all_namespaces(
        DRIVER.parse().unwrap(),
        POOL.parse().unwrap(),
        ["a", "b"].map(|device| device.parse().unwrap()),
        "fabric",
        NodeOperations::Required,
    )
    .unwrap()
}

struct Snapshot<'a> {
    state: State,
    epoch: &'static str,
    released: &'a Mutex<Vec<&'static str>>,
    lost_reply: bool,
}

#[async_trait]
impl FabricSnapshot for Snapshot<'_> {
    fn state(&self) -> &State {
        &self.state
    }

    fn epoch(&self) -> &str {
        self.epoch
    }

    async fn reserve(self, _: Owner, _: String) -> io::Result<()> {
        panic!("unexpected reservation")
    }

    async fn activate(self) -> io::Result<()> {
        panic!("unexpected activation")
    }

    async fn release(self) -> io::Result<()> {
        self.released.lock().push(self.epoch);
        if self.lost_reply {
            return Err(io::Error::other("lost response"));
        }
        Ok(())
    }
}

fn records<'a>(
    released: &'a Mutex<Vec<&'static str>>,
    idle: bool,
) -> BTreeMap<DeviceName, Snapshot<'a>> {
    ["a", "b"]
        .into_iter()
        .map(|device| {
            let state = if idle {
                State::Idle
            } else {
                State::Active(Owner {
                    namespace: format!("tenant-{device}"),
                    name: "shared".into(),
                    uid: device.into(),
                })
            };
            (
                device.parse().unwrap(),
                Snapshot {
                    state,
                    epoch: device,
                    released,
                    lost_reply: false,
                },
            )
        })
        .collect()
}

#[tokio::test]
async fn dedicated_methods_cannot_bypass_the_barrier() {
    let (client, mut handle) = kube_mock::mock_kube_client();
    let pool = pool();
    let slot = pool.first();
    let released = Mutex::new(Vec::new());
    let records = records(&released, true);
    assert!(slot.ensure_drained(&client).await.is_err());
    assert!(pool.ensure_drained(&client).await.is_err());
    assert!(
        slot.withdraw(client.clone(), WRITER, &records["a"])
            .await
            .is_err()
    );
    assert!(
        pool.withdraw(client.clone(), WRITER, &records)
            .await
            .is_err()
    );
    drop(client);
    assert!(handle.next_request().await.is_none());
}

type Claims = k8s_openapi::List<resourcev1::ResourceClaim>;

fn claim(driver: &str, pool: &str) -> resourcev1::ResourceClaim {
    let status = kube_mock::allocated_claim_status(driver, pool, "unknown", "other");
    let mut claim = kube_mock::resource_claim(pool, "tenant", driver, Some(status));
    claim.metadata_mut().resource_version = Some("12".into());
    claim
}

async fn list(handle: &mut kube_mock::MockKubeHandle, claims: &Claims) {
    let request = respond(handle, 200, claims).await;
    assert_eq!(request.method(), "GET");
    assert_eq!(
        request.uri().path(),
        "/apis/resource.k8s.io/v1/resourceclaims"
    );
}

#[tokio::test]
async fn both_observations_must_be_complete_and_exclude_every_device_in_the_pool() {
    let mut late = claim(DRIVER, POOL);
    late.metadata_mut().deletion_timestamp = Some(metav1::Time::now());
    let mut malformed = claim("other.example.com", "other");
    malformed.allocation_results_mut().unwrap()[0]
        .device
        .clear();
    let mut partial = Claims::default();
    partial.metadata_mut().continue_ = Some("next".into());
    for blocked in [
        Claims {
            items: vec![late],
            ..default()
        },
        Claims {
            items: vec![malformed],
            ..default()
        },
        partial,
    ] {
        for second in [false, true] {
            let released = Mutex::new(Vec::new());
            let (client, mut handle) = kube_mock::mock_kube_client();
            let run = async {
                let result = pool()
                    .retire_all_namespaces(
                        &client,
                        WRITER,
                        async || Ok(()),
                        async || Ok(records(&released, !released.lock().is_empty())),
                    )
                    .await;
                drop(client);
                assert!(result.is_err());
            };
            let api = async {
                if second {
                    list(&mut handle, &default()).await;
                }
                list(&mut handle, &blocked).await;
                assert!(handle.next_request().await.is_none());
            };
            tokio::join!(run, api);
            assert_eq!(released.lock().len(), if second { 2 } else { 0 });
        }
    }
}

#[tokio::test]
async fn loss_of_exclusion_stops_before_each_release_and_withdrawal() {
    for (fail_at, (count, reason)) in [
        (0, "pending request"),
        (0, "generated claim"),
        (1, "in-flight scheduling"),
        (2, "barrier removed"),
    ]
    .into_iter()
    .enumerate()
    {
        let released = Mutex::new(Vec::new());
        let (client, mut handle) = kube_mock::mock_kube_client();
        let run = async {
            let mut checks = 0;
            let result = pool()
                .retire_all_namespaces(
                    &client,
                    WRITER,
                    async || {
                        if checks == fail_at {
                            return Err(io::Error::other(reason));
                        }
                        checks += 1;
                        Ok(())
                    },
                    async || Ok(records(&released, !released.lock().is_empty())),
                )
                .await;
            drop(client);
            assert_eq!(result.unwrap_err().to_string(), reason);
        };
        let api = async {
            if fail_at > 0 {
                list(&mut handle, &default()).await;
            }
            if fail_at == 3 {
                list(&mut handle, &default()).await;
            }
            assert!(handle.next_request().await.is_none());
        };
        tokio::join!(run, api);
        assert_eq!(released.lock().len(), count);
    }
}

#[tokio::test]
async fn invalid_backend_evidence_and_partial_release_stop_retirement() {
    for failure in [
        "missing",
        "extra",
        "epoch",
        "lost",
        "busy",
        "replaced",
        "unconfirmed",
        "missing idle",
    ] {
        let released = Mutex::new(Vec::new());
        let (client, mut handle) = kube_mock::mock_kube_client();
        let run = async {
            let result = pool()
                .retire_all_namespaces(
                    &client,
                    WRITER,
                    async || Ok(()),
                    async || {
                        let second = !released.lock().is_empty();
                        let mut map = records(&released, second && failure != "busy");
                        match (failure, second) {
                            ("missing", false) | ("missing idle", true) => {
                                map.remove("b");
                            }
                            ("extra", false) => {
                                let extra = records(&released, true).remove("a").unwrap();
                                map.insert("c".parse().unwrap(), extra);
                            }
                            ("epoch", false) => map.get_mut("b").unwrap().epoch = "",
                            ("lost", false) => map.get_mut("a").unwrap().lost_reply = true,
                            ("replaced" | "unconfirmed", true) => {
                                return Err(io::Error::other(failure));
                            }
                            _ => {}
                        }
                        Ok(map)
                    },
                )
                .await;
            drop(client);
            assert!(result.is_err());
        };
        let before_list = matches!(failure, "missing" | "extra" | "epoch");
        let api = async {
            if !before_list {
                list(&mut handle, &default()).await;
            }
            assert!(handle.next_request().await.is_none());
        };
        tokio::join!(run, api);
        assert_eq!(
            released.lock().len(),
            if before_list {
                0
            } else if failure == "lost" {
                1
            } else {
                2
            }
        );
    }
}

#[tokio::test]
async fn unrelated_claims_survive_both_lists_and_only_our_inventory_is_removed() {
    let (client, mut handle) = kube_mock::mock_kube_client();
    let released = Mutex::new(Vec::new());
    let run = async {
        let mut reads = 0;
        pool()
            .retire_all_namespaces(
                &client,
                WRITER,
                async || Ok(()),
                async || {
                    reads += 1;
                    Ok(records(&released, reads == 2))
                },
            )
            .await
            .unwrap();
        assert_eq!(reads, 2);
        drop(client);
    };
    let api = async {
        let claims = Claims {
            items: vec![claim("other.example.com", POOL), claim(DRIVER, "elsewhere")],
            ..default()
        };
        list(&mut handle, &claims).await;
        list(&mut handle, &claims).await;
        assert_eq!(&*released.lock(), &["a", "b"]);
        let slice = |writer: &str| {
            let mut slice = resourcev1::ResourceSlice::default();
            slice.spec.driver = DRIVER.into();
            slice.spec.pool.name = POOL.into();
            slice.metadata_mut().name = Some(writer.into());
            slice.metadata_mut().uid = Some(writer.into());
            slice.metadata_mut().resource_version = Some("8".into());
            slice
                .annotations_mut()
                .insert("k8s-device-plugin.rs/publisher-id".into(), writer.into());
            slice
        };
        let slices = k8s_openapi::List {
            items: vec![slice("another-writer"), slice(WRITER)],
            ..default()
        };
        let get = respond(&mut handle, 200, &slices).await;
        assert!(get.uri().path().ends_with("/resourceslices"));
        let delete = respond(&mut handle, 200, &slices.items[1]).await;
        assert_eq!(delete.method(), "DELETE");
        assert!(
            delete
                .uri()
                .path()
                .ends_with("/resourceslices/island-writer")
        );
        assert!(handle.next_request().await.is_none());
    };
    tokio::join!(run, api);
}
