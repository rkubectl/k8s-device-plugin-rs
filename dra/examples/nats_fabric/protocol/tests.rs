use http_body_util::BodyExt as _;
use k8s_openapi::api::apps::v1 as appsv1;
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;
use kube::client;

use k8s_device_plugin_test::kube_mock;
use k8s_device_plugin_test::kube_mock::mock_kube_client;
use k8s_device_plugin_test::kube_mock::respond;

use super::*;

fn owner_a() -> Owner {
    Owner {
        name: "fabric-a".into(),
        namespace: FIRST.into(),
        uid: "claim".into(),
    }
}

fn observation() -> Observation {
    Observation {
        version: 1,
        instance: Instance {
            pod: "broker-uid".into(),
            process: "process".into(),
        },
        slots: BTreeMap::from([(SLOT.into(), "store".into())]),
        confirmed: default(),
    }
}

pub(crate) fn active_record<'a>(
    client: &'a kube::Client,
    installation: &'a Installation,
    owner: &Owner,
) -> Record<'a> {
    let map = map(&State::Active(owner.clone()), 1);
    let mut open = request(Policy::Open(default()));
    open.owner = Some(owner.clone());
    let slot = installation.pool.slot(SLOT).unwrap();
    let backend = Backend::from_map(client, PAIR[0], slot, with_request(map, open)).unwrap();
    Record::decode(installation.workloads, backend).unwrap()
}

fn map(state: &State, counter: u64) -> corev1::ConfigMap {
    slot_map(0, state, counter)
}

pub(super) fn slot_map(index: usize, state: &State, counter: u64) -> corev1::ConfigMap {
    let binding = PAIR[index];
    let slot = json::json!({
        "version": 1,
        "driver": DRIVER,
        "pool": POOL,
        "device": binding.device,
        "counter": counter,
        "state": state
    });
    corev1::ConfigMap {
        metadata: metav1::ObjectMeta {
            namespace: Some(SYSTEM.into()),
            name: Some(binding.name.into()),
            uid: Some(["store", "other"][index].into()),
            resource_version: Some("42".into()),
            ..default()
        },
        data: Some(BTreeMap::from([
            ("slot.json".into(), slot.to_string()),
            (INTENT.into(), r#"{"version":1,"action":"Closed"}"#.into()),
        ])),
        ..default()
    }
}

fn request(policy: Policy) -> Request {
    Request {
        device: SLOT.into(),
        epoch: "store:1".into(),
        owner: Some(owner_a()),
        operation: "activate".into(),
        target: observation().instance,
        policy,
    }
}

fn with_request(mut object: corev1::ConfigMap, request: Request) -> corev1::ConfigMap {
    object.data.as_mut().unwrap().insert(
        INTENT.into(),
        json::to_string(&Intent {
            version: 1,
            action: Action::Apply(Box::new(request)),
        })
        .unwrap(),
    );
    object
}

#[tokio::test]
async fn incomplete_replaced_and_inconsistent_records_fail_closed() {
    let (client, _) = mock_kube_client();
    let pool = Installation::new(Workloads::Fixed, NodeOperations::Required)
        .unwrap()
        .pool;
    let decode = |map| {
        Record::decode(
            Workloads::Fixed,
            Backend::from_map(&client, PAIR[0], pool.slot(SLOT).unwrap(), map)?,
        )
    };
    let active = map(&State::Active(owner_a()), 1);
    assert!(decode(active.clone()).is_err());
    for bad in [None, Some("{}"), Some(r#"{"version":2,"action":"Closed"}"#)] {
        let mut record = map(&State::Idle, 0);
        let data = record.data.as_mut().unwrap();
        data.remove(INTENT);
        if let Some(value) = bad {
            data.insert(INTENT.into(), value.into());
        }
        assert!(decode(record).is_err());
    }
    let open = request(Policy::Open(default()));
    let original = with_request(active.clone(), open.clone());
    let mut changed = original.clone();
    changed.metadata_mut().uid = Some("different".into());
    assert!(decode(changed).is_err());
    let mut stale = original.clone();
    stale.metadata_mut().resource_version = None;
    assert!(decode(stale).is_err());
    let mut other = open;
    other.owner.as_mut().unwrap().namespace = SECOND.into();
    assert!(decode(with_request(active.clone(), other)).is_err());
    let key = nkeys::KeyPair::new_user().public_key();
    let duplicate = request(Policy::Open(Members::from([
        ("p1".into(), key.clone()),
        ("p2".into(), key),
    ])));
    assert!(decode(with_request(active, duplicate)).is_err());
    let worker = Backend::from_map(&client, PAIR[0], pool.slot(SLOT).unwrap(), original).unwrap();
    assert_eq!(worker.state(), &State::Active(owner_a()));
    assert_eq!(worker.epoch(), "store:1");
}

#[test]
fn same_claim_reacquires_a_distinct_broker_account() {
    let mut observed = observation();
    for (epoch, account) in [
        ("store:1", "fabric-slot-0-claim-store-1"),
        ("store:2", "fabric-slot-0-claim-store-2"),
    ] {
        let open = Request {
            epoch: epoch.into(),
            ..request(Policy::Open(default()))
        };
        observed.confirmed.insert(SLOT.into(), open);
        assert_eq!(
            observed.accounts().unwrap(),
            BTreeMap::from([(account.into(), default())])
        );
    }
}

#[tokio::test]
async fn exact_confirmation_survives_retry_but_never_crosses_incarnations() {
    let (client, _) = mock_kube_client();
    let pool = Installation::new(Workloads::Fixed, NodeOperations::Required)
        .unwrap()
        .pool;
    let decode = |request| {
        let object = with_request(map(&State::Active(owner_a()), 1), request);
        Record::decode(
            Workloads::Fixed,
            Backend::from_map(&client, PAIR[0], pool.slot(SLOT).unwrap(), object).unwrap(),
        )
        .unwrap()
    };
    let open = request(Policy::Open(default()));
    let records = BTreeMap::from([(SLOT.parse().unwrap(), decode(open.clone()))]);
    let mut observed = observation();
    assert!(!observed.confirms(&records[SLOT]));
    observed = observed.desired(&records).unwrap();
    assert!(observed.confirms(&records[SLOT]));
    assert_eq!(observed.accounts().unwrap().len(), 1);
    assert_eq!(observed.desired(&records).unwrap(), observed);
    let mut delayed = open;
    delayed.operation = "earlier".into();
    assert!(!observed.confirms(&decode(delayed)));
    let revoked = decode(request(Policy::Revoke));
    assert!(!observed.confirms(&revoked));
    let mut next = observed
        .desired(&BTreeMap::from([(SLOT.parse().unwrap(), revoked)]))
        .unwrap();
    assert!(next.accounts().unwrap().is_empty());
    assert!(!next.confirms(&records[SLOT]));
    next.instance.process = "new".into();
    assert!(
        next.desired(&records)
            .unwrap()
            .accounts()
            .unwrap()
            .is_empty()
    );
    observed.slots.insert(SLOT.into(), "replaced".into());
    assert!(observed.desired(&records).is_err());
}

#[tokio::test]
async fn conditional_update_cannot_retry_a_stale_release_or_lose_intent() {
    for outcome in ["conflict", "replaced", "lost-intent", "success"] {
        let (client, mut api) = mock_kube_client();
        let pool = Installation::new(Workloads::Fixed, NodeOperations::Required)
            .unwrap()
            .pool;
        let pending = State::Pending {
            owner: owner_a(),
            revision: "claim-rv".into(),
        };
        let object = map(&pending, 1);
        let backend =
            Backend::from_map(&client, PAIR[0], pool.slot(SLOT).unwrap(), object.clone()).unwrap();
        let observed = observation();
        let update = Record::decode(Workloads::Fixed, backend).unwrap().issue(
            &observed.instance,
            Policy::Revoke,
            "remove".into(),
        );
        let serve = async {
            if outcome == "conflict" {
                let request = respond(
                    &mut api,
                    409,
                    &json::json!({
                        "status": "Failure",
                        "code": 409,
                        "reason": "Conflict",
                        "message": "stale"
                    }),
                )
                .await;
                assert_eq!(request.method(), http::Method::PUT);
                return;
            }
            let (request, send) = api.next_request().await.unwrap();
            assert_eq!(request.method(), http::Method::PUT);
            let mut written = json::from_slice::<corev1::ConfigMap>(
                &request.into_body().collect().await.unwrap().to_bytes(),
            )
            .unwrap();
            assert_eq!(written.metadata(), object.metadata());
            assert_eq!(
                json::from_str::<json::Value>(&written.data.as_ref().unwrap()["slot.json"])
                    .unwrap(),
                json::from_str::<json::Value>(&object.data.as_ref().unwrap()["slot.json"]).unwrap()
            );
            written.metadata_mut().resource_version = Some("43".into());
            match outcome {
                "replaced" => written.metadata_mut().uid = Some("another".into()),
                "lost-intent" => written.data = object.data,
                _ => {}
            }
            send.send_response(http::Response::new(client::Body::from(
                json::to_vec(&written).unwrap(),
            )));
        };
        let (result, ()) = tokio::join!(update, serve);
        assert_eq!(result.is_ok(), outcome == "success");
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    None,
    Reservation,
    Parent,
    PeerRevision,
    BrokerRestart,
    LostConfirmation,
    FailedRead,
    LostReply,
}

// Each pass creates a new controller client. Only persisted API objects survive.
struct Fixture {
    maps: [corev1::ConfigMap; 2],
    claim: resourcev1::ResourceClaim,
    peer: Option<resourcev1::ResourceClaim>,
    pods: BTreeMap<String, corev1::Pod>,
    observed: Observation,
}

impl Fixture {
    fn new() -> Self {
        let mut observed = observation();
        observed.slots.insert("slot-1".into(), "other".into());
        let mut claim = kube_mock::resource_claim(
            "fabric-a",
            FIRST,
            "claim",
            Some(kube_mock::allocated_claim_status(
                DRIVER, POOL, SLOT, "fabric",
            )),
        );
        claim.metadata_mut().resource_version = Some("23".into());
        let result = &mut claim.allocation_results_mut().unwrap()[0];
        result.binding_conditions = Some(vec!["fabric.example.com/Ready".into()]);
        result.binding_failure_conditions = Some(vec!["fabric.example.com/Failed".into()]);
        Self {
            maps: [map(&State::Idle, 0), slot_map(1, &State::Idle, 0)],
            claim,
            peer: None,
            pods: default(),
            observed,
        }
    }

    fn state(&self) -> State {
        let data = json::from_str::<json::Value>(&self.maps[0].data.as_ref().unwrap()["slot.json"])
            .unwrap();
        json::from_value(data["state"].clone()).unwrap()
    }

    fn intent(&self) -> Request {
        self.intent_at(0)
    }

    fn intent_at(&self, slot: usize) -> Request {
        let raw = &self.maps[slot].data.as_ref().unwrap()[INTENT];
        let Action::Apply(r) = json::from_str::<Intent>(raw).unwrap().action else {
            panic!("no operation")
        };
        *r
    }

    fn confirm(&mut self) {
        self.observed.confirmed.insert(SLOT.into(), self.intent());
    }

    async fn pass(&mut self) -> io::Result<()> {
        self.pass_with(Fault::None).await
    }

    async fn pass_with(&mut self, fault: Fault) -> io::Result<()> {
        let (client, mut api) = mock_kube_client();
        let run = async move {
            let workloads = if fault == Fault::Parent {
                Workloads::WithJob
            } else {
                Workloads::Fixed
            };
            let pool = Installation::new(workloads, NodeOperations::Required)?;
            controller::reconcile(&client, &pool).await
        };
        let serve = async {
            let mut listed = false;
            let mut claim_reads = 0;
            let mut observation_reads = 0;
            while let Some((request, send)) = api.next_request().await {
                let path = request.uri().path().to_owned();
                let data = match *request.method() {
                    http::Method::GET if path.ends_with("/resourceclaims") => {
                        assert_eq!(path, "/apis/resource.k8s.io/v1/resourceclaims");
                        assert!(!listed);
                        listed = true;
                        json::to_vec(&k8s_openapi::List {
                            items: std::iter::once(&self.claim)
                                .chain(&self.peer)
                                .cloned()
                                .collect(),
                            ..default()
                        })
                    }
                    http::Method::GET
                        if path.ends_with("/fabric-second/resourceclaims/fabric-a") =>
                    {
                        json::to_vec(self.peer.as_ref().unwrap())
                    }
                    http::Method::GET if path.ends_with("/resourceclaims/fabric-a") => {
                        claim_reads += 1;
                        if fault == Fault::Reservation && claim_reads == 2 {
                            self.claim.status.as_mut().unwrap().reserved_for =
                                Some(vec![resourcev1::ResourceClaimConsumerReference {
                                    name: "fabric-a-left".into(),
                                    uid: "new".into(),
                                    resource: "pods".into(),
                                    ..default()
                                }]);
                        }
                        json::to_vec(&self.claim)
                    }
                    http::Method::GET if path.ends_with("/statefulsets/fabric-set") => {
                        json::to_vec(&appsv1::StatefulSet {
                            metadata: metav1::ObjectMeta {
                                name: Some("fabric-set".into()),
                                namespace: Some(FIRST.into()),
                                uid: Some(format!("parent-{claim_reads}")),
                                ..default()
                            },
                            ..default()
                        })
                    }
                    http::Method::GET if path.contains("/pods/fabric-") => {
                        assert_eq!(
                            self.claim.device_statuses().unwrap()[0]
                                .conditions
                                .as_ref()
                                .unwrap()[0]
                                .status,
                            "True"
                        );
                        if let Some(pod) = self.pods.get(path.rsplit('/').next().unwrap()) {
                            send.send_response(http::Response::new(client::Body::from(
                                json::to_vec(pod).unwrap(),
                            )));
                            continue;
                        }
                        let status =
                            kube::core::Status::failure("absent", "NotFound").with_code(404);
                        send.send_response(
                            http::Response::builder()
                                .status(404)
                                .body(client::Body::from(json::to_vec(&status).unwrap()))
                                .unwrap(),
                        );
                        continue;
                    }
                    http::Method::GET if path.ends_with("/pods/broker") => {
                        json::to_vec(&corev1::Pod {
                            metadata: metav1::ObjectMeta {
                                namespace: Some(SYSTEM.into()),
                                name: Some(BROKER.into()),
                                uid: Some("broker-uid".into()),
                                ..default()
                            },
                            status: Some(corev1::PodStatus {
                                container_statuses: Some(vec![corev1::ContainerStatus {
                                    name: BROKER.into(),
                                    ready: true,
                                    ..default()
                                }]),
                                ..default()
                            }),
                            ..default()
                        })
                    }
                    http::Method::GET if path.ends_with(OBSERVATION) => {
                        observation_reads += 1;
                        if observation_reads == 2 {
                            match fault {
                                Fault::BrokerRestart => self.observed.instance.process.push('x'),
                                Fault::LostConfirmation => self.observed.confirmed.clear(),
                                _ => {}
                            }
                        }
                        json::to_vec(&corev1::ConfigMap {
                            metadata: metav1::ObjectMeta {
                                namespace: Some(SYSTEM.into()),
                                name: Some(OBSERVATION.into()),
                                uid: Some("evidence".into()),
                                resource_version: Some("1".into()),
                                ..default()
                            },
                            data: Some(BTreeMap::from([(
                                RESULT.into(),
                                json::to_string(&self.observed).unwrap(),
                            )])),
                            ..default()
                        })
                    }
                    http::Method::GET => {
                        let slot = PAIR
                            .iter()
                            .position(|binding| path.ends_with(binding.name))
                            .unwrap();
                        if slot == 1 && claim_reads == 1 {
                            match fault {
                                Fault::PeerRevision => {
                                    let mut peer = self.maps[1].clone();
                                    peer.metadata_mut().resource_version = Some("99".into());
                                    send.send_response(http::Response::new(client::Body::from(
                                        json::to_vec(&peer).unwrap(),
                                    )));
                                    continue;
                                }
                                Fault::FailedRead => {
                                    send.send_error(io::Error::other("lost peer read"));
                                    continue;
                                }
                                _ => {}
                            }
                        }
                        json::to_vec(&self.maps[slot])
                    }
                    http::Method::PUT => {
                        let slot = PAIR
                            .iter()
                            .position(|binding| path.ends_with(binding.name))
                            .unwrap();
                        assert!(listed || self.intent_at(slot).policy == Policy::Revoke);
                        let body = request.into_body().collect().await.unwrap().to_bytes();
                        let mut written = json::from_slice::<corev1::ConfigMap>(&body).unwrap();
                        assert_eq!(written.metadata(), self.maps[slot].metadata());
                        written
                            .metadata_mut()
                            .resource_version
                            .as_mut()
                            .unwrap()
                            .push('x');
                        self.maps[slot] = written;
                        if fault == Fault::LostReply {
                            send.send_error(io::Error::other("lost write reply"));
                            continue;
                        }
                        json::to_vec(&self.maps[slot])
                    }
                    http::Method::PATCH => {
                        assert!(listed && path.ends_with("/resourceclaims/fabric-a/status"));
                        let body = request.into_body().collect().await.unwrap().to_bytes();
                        let patch = json::from_slice::<json::Value>(&body).unwrap();
                        self.claim.status.as_mut().unwrap().devices =
                            Some(json::from_value(patch["status"]["devices"].clone()).unwrap());
                        json::to_vec(&self.claim)
                    }
                    _ => panic!("unexpected operation"),
                }
                .unwrap();
                send.send_response(http::Response::new(client::Body::from(data)));
            }
        };
        tokio::join!(run, serve).0
    }
}

#[tokio::test]
async fn complete_list_and_current_confirmation_gate_ownership_and_readiness() {
    let mut fixture = Fixture::new();
    fixture.claim.metadata_mut().namespace = Some("outside".into());
    assert!(fixture.pass().await.is_err());
    assert_eq!(fixture.state(), State::Idle);
    fixture.claim.metadata_mut().namespace = Some(FIRST.into());
    fixture.pass().await.unwrap();
    assert!(matches!(fixture.state(), State::Pending { .. }));
    fixture.pass().await.unwrap();
    assert!(fixture.pass().await.is_err());
    assert_eq!(fixture.intent().policy, Policy::Open(default()));
    let pending = fixture.maps.clone();
    assert!(fixture.pass().await.is_err());
    assert_eq!(fixture.maps, pending);
    fixture.confirm();
    fixture.pass().await.unwrap();
    assert!(matches!(fixture.state(), State::Active(_)));
    fixture.observed.confirmed.clear();
    assert!(fixture.pass().await.is_err());
    assert_eq!(
        fixture.claim.device_statuses().unwrap()[0]
            .conditions
            .as_ref()
            .unwrap()[0]
            .status,
        "False"
    );
    fixture.confirm();
    fixture.pass().await.unwrap();
    assert_eq!(
        fixture.claim.device_statuses().unwrap()[0]
            .conditions
            .as_ref()
            .unwrap()[0]
            .status,
        "True"
    );
}

#[tokio::test]
async fn reservation_churn_before_and_after_the_pending_marker() {
    let mut fixture = Fixture::new();
    let failed = resourcev1::ResourceClaimConsumerReference {
        resource: "pods".into(),
        name: "fabric-a-left".into(),
        uid: "failed".into(),
        ..default()
    };
    for (revision, reservations, epoch) in [
        ("24", Some(vec![failed.clone()]), "store:1"),
        ("25", None, "store:2"),
    ] {
        fixture.pass().await.unwrap();
        fixture.claim.metadata_mut().resource_version = Some(revision.into());
        fixture.claim.status.as_mut().unwrap().reserved_for = reservations;
        assert!(fixture.pass().await.is_err());
        assert!(fixture.claim.device_statuses().is_none());
        assert_eq!(fixture.intent().policy, Policy::Revoke);
        assert_eq!(fixture.intent().epoch, epoch);
        fixture.confirm();
        fixture.pass().await.unwrap();
        assert_eq!(fixture.state(), State::Idle);
    }

    // A stable revision lets the third reservation acquire its marker.
    fixture.pass().await.unwrap();
    fixture.pass().await.unwrap();
    let marker = &fixture.claim.device_statuses().unwrap()[0];
    assert_eq!(
        marker.data.as_ref().unwrap().0["allocationEpoch"],
        "store:3"
    );
    assert_eq!(marker.conditions.as_ref().unwrap()[0].status, "False");
    fixture.claim.metadata_mut().resource_version = Some("26".into());
    fixture.claim.status.as_mut().unwrap().reserved_for = Some(vec![failed]);
    assert!(fixture.pass().await.is_err());
    assert_eq!(fixture.intent().epoch, "store:3");
    assert_eq!(fixture.intent().policy, Policy::Open(default()));
    fixture.confirm();
    fixture.pass().await.unwrap();
    assert_eq!(fixture.state(), State::Active(owner_a()));
}

#[tokio::test]
async fn interrupted_activation_revokes_before_same_uid_can_reacquire() {
    let mut fixture = Fixture::new();
    fixture.pass().await.unwrap();
    fixture.pass().await.unwrap();
    assert!(fixture.pass().await.is_err());
    let activate = fixture.intent();
    let fresh = Fixture::new().claim;
    fixture.claim.status = None;
    assert!(fixture.pass().await.is_err());
    assert_eq!(fixture.intent().policy, Policy::Revoke);
    fixture.observed.confirmed.insert(SLOT.into(), activate);
    fixture.claim = fresh;
    let removing = fixture.maps.clone();
    assert!(fixture.pass().await.is_err());
    assert_eq!(fixture.maps, removing);
    fixture.confirm();
    fixture.pass().await.unwrap();
    assert_eq!(fixture.state(), State::Idle);
    fixture.pass().await.unwrap();
    fixture.pass().await.unwrap();
    assert!(fixture.pass().await.is_err());
    assert_eq!(fixture.intent().epoch, "store:2");
    assert!(fixture.pass().await.is_err());
    assert!(matches!(fixture.state(), State::Pending { .. }));
}

#[tokio::test]
async fn concurrent_peer_update_invalidates_the_whole_reload() {
    let (client, _) = mock_kube_client();
    let pool = Installation::new(Workloads::Fixed, NodeOperations::Required)
        .unwrap()
        .pool;
    let decode = |maps: [corev1::ConfigMap; 2]| {
        PAIR.into_iter()
            .zip(maps)
            .map(|(binding, map)| {
                let slot = pool.slot(binding.device).unwrap();
                let backend = Backend::from_map(&client, binding, slot, map).unwrap();
                (
                    binding.device.parse().unwrap(),
                    Record::decode(Workloads::Fixed, backend).unwrap(),
                )
            })
            .collect::<BTreeMap<_, _>>()
    };
    let mut maps = Fixture::new().maps;
    let before = decode(maps.clone());
    assert!(Record::unchanged(&before, &decode(maps.clone())));
    maps[1].metadata_mut().resource_version = Some("43".into());
    assert!(!Record::unchanged(&before, &decode(maps.clone())));
    maps[1].metadata_mut().resource_version = Some("42".into());
    maps[1].metadata_mut().uid = Some("replacement".into());
    assert!(!Record::unchanged(&before, &decode(maps)));
}

#[tokio::test]
async fn membership_limit_matches_the_selected_installation_on_read_and_write() {
    let (client, _) = mock_kube_client();
    let layout = Installation::new(Workloads::WithJob, NodeOperations::Required).unwrap();
    let state = State::Active(owner_a());
    let keys = (0..3)
        .map(|n| (n.to_string(), nkeys::KeyPair::new_user().public_key()))
        .collect::<Members>();
    let open = Policy::Open(keys.clone());
    let record = with_request(map(&state, 1), request(open.clone()));
    for mode in [Workloads::Fixed, Workloads::Stateful, Workloads::WithJob] {
        let backend = Backend::from_map(
            &client,
            PAIR[0],
            layout.pool.slot(SLOT).unwrap(),
            record.clone(),
        )
        .unwrap();
        let allowed = mode != Workloads::Fixed;
        assert_eq!(Record::decode(mode, backend).is_ok(), allowed);
        assert_eq!(open.validate(mode, &state).is_ok(), allowed);
    }
    let mut job = owner_a();
    job.namespace = SECOND.into();
    assert!(
        open.validate(Workloads::WithJob, &State::Active(job))
            .is_err()
    );
    let mut too_many = keys;
    too_many.insert("fourth".into(), nkeys::KeyPair::new_user().public_key());
    assert!(
        Policy::Open(too_many)
            .validate(Workloads::Stateful, &state)
            .is_err()
    );
}

async fn departing() -> Fixture {
    let mut fixture = Fixture::new();
    fixture.pass().await.unwrap();
    fixture.pass().await.unwrap();
    assert!(fixture.pass().await.is_err());
    fixture.confirm();
    fixture.pass().await.unwrap();
    fixture.pass().await.unwrap();
    let mut grants = fixture.intent();
    assert_eq!(grants.policy, Policy::Open(default()));
    grants.policy = Policy::Open(Members::from([(
        "departed".into(),
        nkeys::KeyPair::new_user().public_key(),
    )]));
    fixture.maps[0] = with_request(fixture.maps[0].clone(), grants);
    fixture.confirm();
    fixture
}

#[tokio::test]
async fn interrupted_removals_resume_on_the_confirmed_peer() {
    let mut fixture = departing().await;
    let mut peer = fixture.claim.clone();
    peer.metadata_mut().namespace = Some(SECOND.into());
    peer.metadata_mut().uid = Some("peer".into());
    peer.allocation_results_mut().unwrap()[0].device = "slot-1".into();
    let status = &mut peer.status.as_mut().unwrap().devices.as_mut().unwrap()[0];
    status.device = "slot-1".into();
    let data = &mut status.data.as_mut().unwrap().0;
    data["fabricID"] = "peer".into();
    data["allocationEpoch"] = "other:1".into();
    let owner = Owner::try_from(&peer).unwrap();
    fixture.peer = Some(peer);

    let other = slot_map(1, &State::Active(owner.clone()), 1);
    let grants = Request {
        device: "slot-1".into(),
        owner: Some(owner),
        epoch: "other:1".into(),
        ..request(Policy::Open(Members::from([(
            "gone".into(),
            nkeys::KeyPair::new_user().public_key(),
        )])))
    };
    fixture.maps[1] = with_request(other, grants.clone());
    fixture
        .observed
        .confirmed
        .insert("slot-1".into(), grants.clone());

    assert!(fixture.pass_with(Fault::LostReply).await.is_err());
    assert_eq!(fixture.intent().policy, Policy::Open(default()));
    assert_eq!(fixture.intent_at(1), grants);
    let first = fixture.maps[0].clone();
    // The first slot is still unconfirmed. Only the peer can make progress.
    assert!(fixture.pass().await.is_err());
    assert_eq!(fixture.maps[0], first);
    assert_eq!(fixture.intent_at(1).policy, Policy::Open(default()));
    let pending = fixture.maps.clone();
    fixture.confirm();
    fixture
        .observed
        .confirmed
        .insert("slot-1".into(), fixture.intent_at(1));
    fixture.pass().await.unwrap();
    assert_eq!(fixture.maps, pending);
}

#[tokio::test]
async fn duplicate_arrival_revokes_the_existing_key_until_unique() {
    let mut fixture = departing().await;
    let Policy::Open(keys) = fixture.intent().policy else {
        unreachable!()
    };
    let key = &keys["departed"];
    for (name, uid) in [("fabric-a-left", "departed"), ("fabric-a-right", "new")] {
        fixture
            .claim
            .status
            .as_mut()
            .unwrap()
            .reserved_for
            .get_or_insert_default()
            .push(resourcev1::ResourceClaimConsumerReference {
                name: name.into(),
                uid: uid.into(),
                resource: "pods".into(),
                ..default()
            });
        fixture.pods.insert(
            name.into(),
            participant::consumer_with_key(participant::PAIRS[0], name, uid, None, key.clone()),
        );
    }
    fixture.pass().await.unwrap();
    assert_eq!(fixture.intent().policy, Policy::Open(default()));
    fixture.pods.remove("fabric-a-left");
    assert!(fixture.pass().await.is_err());
    assert_eq!(fixture.intent().policy, Policy::Open(default()));
    fixture.confirm();
    fixture.pass().await.unwrap();
    assert_eq!(
        fixture.intent().policy,
        Policy::Open(Members::from([("new".into(), key.clone())]))
    );
}

#[tokio::test]
async fn revalidation_rejects_changed_or_incomplete_evidence_before_removal() {
    for fault in [
        Fault::Reservation,
        Fault::Parent,
        Fault::PeerRevision,
        Fault::BrokerRestart,
        Fault::LostConfirmation,
        Fault::FailedRead,
    ] {
        let mut fixture = departing().await;
        if fault == Fault::Parent {
            fixture.claim.status.as_mut().unwrap().reserved_for =
                Some(vec![resourcev1::ResourceClaimConsumerReference {
                    name: "fabric-set-0".into(),
                    uid: "gone".into(),
                    resource: "pods".into(),
                    ..default()
                }]);
        }
        let before = fixture.maps.clone();
        assert!(fixture.pass_with(fault).await.is_err(), "{fault:?}");
        assert_eq!(fixture.maps, before);
    }
}

#[tokio::test]
async fn empty_membership_keeps_ready_until_actual_deallocation() {
    let mut fixture = departing().await;
    let ready = fixture.claim.device_statuses().unwrap().to_vec();
    let active = fixture.intent();
    assert!(fixture.pass_with(Fault::LostReply).await.is_err());
    assert_eq!(fixture.intent().policy, Policy::Open(default()));
    assert_eq!(fixture.intent().epoch, active.epoch);
    let before = fixture.maps.clone();
    assert!(fixture.pass().await.is_err());
    assert_eq!(fixture.maps, before);
    fixture.confirm();
    fixture.pass().await.unwrap();
    assert_eq!(fixture.claim.device_statuses().unwrap(), ready);
    fixture.claim.status = None;
    assert!(fixture.pass().await.is_err());
    assert_eq!(fixture.intent().policy, Policy::Revoke);
    fixture.claim = Fixture::new().claim;
    assert!(fixture.pass().await.is_err());
    assert!(matches!(fixture.state(), State::Active(_)));
    fixture.confirm();
    fixture.pass().await.unwrap();
    assert_eq!(fixture.state(), State::Idle);
    fixture.pass().await.unwrap();
    fixture.pass().await.unwrap();
    assert!(fixture.pass().await.is_err());
    assert_ne!(fixture.intent().epoch, active.epoch);
}
