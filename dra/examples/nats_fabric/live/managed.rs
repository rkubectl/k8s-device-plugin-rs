//! Administrative assertions for the managed overlays in isolated clusters.
use k8s_openapi::api::batch::v1 as batchv1;

use super::*;
use participant::MANAGED;

async fn eventually<T>(description: &str, mut check: impl AsyncFnMut() -> Option<T>) -> T {
    time::timeout(Duration::from_secs(150), async {
        loop {
            if let Some(value) = check().await {
                return value;
            }
            time::sleep(TICK).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {description}"))
}

fn public_key(pod: &corev1::Pod) -> Option<String> {
    let init = pod
        .status
        .as_ref()?
        .init_container_statuses
        .as_ref()?
        .first()?;
    let message = init.state.as_ref()?.terminated.as_ref()?.message.as_ref()?;
    let arrival = json::from_str::<json::Value>(message).ok()?;
    Some(arrival["key"].as_str()?.into())
}

impl Cluster {
    async fn submit_managed(&self, kind: &str) {
        let output = Command::new("./managed/render.sh")
            .current_dir(DIR)
            .args([&self.mode, kind])
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        // Start alone. The Job requester must time out before its retry can see a responder.
        let manifest = String::from_utf8(output.stdout).unwrap();
        let (field, initial) = if kind == "job" {
            ("parallelism: 2", "parallelism: 1")
        } else {
            ("replicas: 2", "replicas: 1")
        };
        assert_eq!(manifest.matches(field).count(), 1);
        self.create_manifest(manifest.replace(field, initial).as_bytes())
            .await;
    }

    async fn managed_access(&self) {
        let job = self.installation.workloads == Workloads::WithJob;
        let check = async |ns: &str, verb: &str, target: &str, expected: bool| {
            let answer = self
                .k(&[
                    "auth",
                    "can-i",
                    verb,
                    target,
                    "-n",
                    ns,
                    "--as=system:serviceaccount:fabric-system:controller",
                ])
                .await;
            assert_eq!(
                answer,
                if expected { "yes" } else { "no" },
                "{ns} {verb} {target}"
            );
        };
        for (ns, resource, allowed) in [
            (FIRST, "pods/fabric-set-0", true),
            (FIRST, "pods/fabric-set-2", true),
            (FIRST, "pods/fabric-set-3", false),
            (FIRST, "pods/unrelated", false),
            (FIRST, "statefulsets.apps/fabric-set", true),
            (FIRST, "statefulsets.apps/unrelated", false),
            (SECOND, "pods/generated", job),
            (SECOND, "jobs.batch/fabric-job", job),
            (SECOND, "jobs.batch/unrelated", false),
            ("default", "pods/generated", false),
            (SYSTEM, "pods/unrelated", false),
        ] {
            check(ns, "get", resource, allowed).await;
        }
        for ns in [FIRST, SECOND] {
            for verb in ["list", "watch", "patch", "delete"] {
                check(ns, verb, "pods", false).await;
            }
            check(ns, "get", "secrets/unrelated", false).await;
        }
    }

    async fn workload_pods(&self, workload: Workload) -> Vec<corev1::Pod> {
        self.client
            .pods(workload.namespace)
            .list(&api::ListParams::default().labels(&format!("app={}", workload.name)))
            .await
            .unwrap()
            .items
    }

    async fn scale(&self, count: usize) {
        self.k(&[
            "-n",
            FIRST,
            "scale",
            "statefulset/fabric-set",
            &format!("--replicas={count}"),
        ])
        .await;
    }

    async fn set_state(&self, count: usize) -> Active {
        let set = MANAGED[0];
        eventually(
            "confirmed StatefulSet members and remote replies",
            async || {
                let pods = self.workload_pods(set).await;
                if pods.len() != count
                    || pods
                        .iter()
                        .any(|p| p.metadata().deletion_timestamp.is_some())
                {
                    return None;
                }
                let claim = self
                    .client
                    .resource_claims(FIRST)
                    .get(set.claim)
                    .await
                    .unwrap();
                let device = claim.allocation_results()?.first()?.device.clone();
                let records = Record::read(&self.client, &self.installation)
                    .await
                    .unwrap();
                let record = &records[device.as_str()];
                let Some(Policy::Open(keys)) = record.policy() else {
                    return None;
                };
                if keys.len() != count
                    || !record.backend.slot.ready(&claim, &record.backend).ok()?
                    || !Observation::current(&self.client)
                        .await
                        .ok()?
                        .confirms(record)
                {
                    return None;
                }
                let ready = claim
                    .device_statuses()?
                    .first()?
                    .conditions
                    .as_ref()?
                    .iter()
                    .find(|c| c.type_ == "fabric.example.com/Ready")?;
                let mut state = Active {
                    uid: claim.uid()?,
                    device,
                    epoch: record.backend.epoch().into(),
                    ready_since: json::to_string(&ready.last_transition_time).unwrap(),
                    connections: default(),
                };
                for pod in &pods {
                    let uid = pod.uid()?;
                    if keys.get(&uid)? != &public_key(pod)? {
                        return None;
                    }
                    let app = pod.status.as_ref()?.container_statuses.as_ref()?.first()?;
                    app.state.as_ref()?.running.as_ref()?;
                    self.images(pod);
                    let ready = pod
                        .status
                        .as_ref()?
                        .conditions
                        .as_ref()?
                        .iter()
                        .any(|c| c.type_ == "Ready" && c.status == "True");
                    if ready != (count > 1) {
                        return None;
                    }
                    if count == 1 {
                        continue;
                    }
                    let logs = self.logs(set, &pod.name_any()).await;
                    let fields = logs
                        .lines()
                        .next_back()?
                        .split_whitespace()
                        .collect::<Vec<_>>();
                    let ["exchange", workload, connection, _, remote, node] = fields.as_slice()
                    else {
                        return None;
                    };
                    if *workload != set.name
                        || *remote == uid
                        || *node == pod.spec.as_ref()?.node_name.as_deref()?
                        || !pods.iter().any(|p| {
                            p.metadata().uid.as_deref() == Some(*remote)
                                && p.spec.as_ref().and_then(|s| s.node_name.as_deref())
                                    == Some(*node)
                        })
                    {
                        return None;
                    }
                    state.connections.insert(uid, connection.parse().unwrap());
                }
                Some(state)
            },
        )
        .await
    }

    async fn drained(&self, workload: Workload) {
        eventually("no authorized participants after drain", async || {
            let records = Record::read(&self.client, &self.installation)
                .await
                .unwrap();
            let observation = Observation::current(&self.client).await.ok()?;
            for record in records.values() {
                let owner = match record.backend.state() {
                    State::Idle => continue,
                    State::Pending { owner, .. } | State::Active(owner) => owner,
                };
                if owner.namespace == workload.namespace
                    && !(observation.confirms(record)
                        && matches!(record.policy(), Some(Policy::Open(keys)) if keys.is_empty()))
                {
                    return None;
                }
            }
            Some(())
        })
        .await;
    }

    async fn job(&self) {
        let job = MANAGED[1];
        self.submit_managed("job").await;
        let first = eventually("authenticated first Job attempt", async || {
            let pods = self.workload_pods(job).await;
            let [pod] = pods.as_slice() else { return None };
            let keys = Members::from([(pod.uid()?, public_key(pod)?)]);
            let records = Record::read(&self.client, &self.installation)
                .await
                .unwrap();
            let observation = Observation::current(&self.client).await.ok()?;
            let record = records.values().find(
                |r| matches!(r.backend.state(), State::Active(owner) if owner.namespace == SECOND),
            )?;
            (record.policy() == Some(&Policy::Open(keys)) && observation.confirms(record))
                .then(|| pod.uid().unwrap())
        })
        .await;
        let failed = eventually("lone requester failure", async || {
            self.workload_pods(job)
                .await
                .into_iter()
                .find(|p| p.status.as_ref().and_then(|s| s.phase.as_deref()) == Some("Failed"))
        })
        .await;
        self.images(&failed);
        let old_key = public_key(&failed).unwrap();
        assert_eq!(
            failed.annotations()["batch.kubernetes.io/job-completion-index"],
            "0"
        );
        assert_eq!(failed.uid(), Some(first));
        let done = failed
            .status
            .as_ref()
            .unwrap()
            .container_statuses
            .as_ref()
            .unwrap()[0]
            .state
            .as_ref()
            .unwrap()
            .terminated
            .as_ref()
            .unwrap();
        assert_ne!(done.exit_code, 0);
        let elapsed = done.finished_at.as_ref().unwrap().0.as_second()
            - done.started_at.as_ref().unwrap().0.as_second();
        assert!(
            (30..120).contains(&elapsed),
            "unexpected requester duration {elapsed}s"
        );
        assert!(
            !self
                .logs(job, &failed.name_any())
                .await
                .contains("exchange ")
        );
        // On 1.37 a retained terminal Pod can repeatedly regain and lose its
        // reservation while the same claim is being allocated again. Only
        // the test administrator removes the already counted failed attempt.
        let jobs = self.client.namespaced_k::<batchv1::Job>(SECOND);
        eventually("Job accounting for the failed requester", async || {
            let current = jobs.get(job.name).await.unwrap();
            let parent = current.uid()?;
            assert!(
                failed
                    .owner_references()
                    .iter()
                    .any(|owner| { owner.controller == Some(true) && owner.uid == parent })
            );
            (current.status?.failed? > 0).then_some(())
        })
        .await;
        let params = api::DeleteParams::default().preconditions(api::Preconditions {
            uid: failed.uid(),
            ..default()
        });
        self.client
            .pods(SECOND)
            .delete(failed.metadata().name.as_deref().unwrap(), &params)
            .await
            .unwrap();
        eprintln!("first requester timed out, removed its failed Pod and admitting the responder");
        self.k(&[
            "-n",
            SECOND,
            "patch",
            "job/fabric-job",
            "--type=merge",
            "-p",
            r#"{"spec":{"parallelism":2}}"#,
        ])
        .await;
        self.k(&[
            "-n",
            SECOND,
            "wait",
            "job/fabric-job",
            "--for=condition=Complete",
            "--timeout=190s",
        ])
        .await;
        let pods = self.workload_pods(job).await;
        let completed = pods
            .iter()
            .find(|p| {
                p.annotations()["batch.kubernetes.io/job-completion-index"] == "0"
                    && p.status.as_ref().and_then(|s| s.phase.as_deref()) == Some("Succeeded")
            })
            .unwrap();
        self.images(completed);
        assert_ne!(completed.uid(), failed.uid());
        assert_ne!(public_key(completed).unwrap(), old_key);
        let logs = self.logs(job, &completed.name_any()).await;
        let fields = logs
            .lines()
            .next_back()
            .unwrap()
            .split_whitespace()
            .collect::<Vec<_>>();
        assert_eq!(fields.len(), 6);
        assert_eq!(&fields[..2], ["exchange", job.name]);
        assert_ne!(fields[4], completed.uid().unwrap());
        assert_ne!(
            fields[5],
            completed
                .spec
                .as_ref()
                .unwrap()
                .node_name
                .as_deref()
                .unwrap()
        );
        assert!(pods.iter().all(|p| matches!(
            p.status.as_ref().and_then(|s| s.phase.as_deref()),
            Some("Failed" | "Succeeded")
        )));
        self.drained(job).await;
        self.k(&[
            "-n",
            SECOND,
            "delete",
            "job/fabric-job",
            "--cascade=foreground",
        ])
        .await;
    }

    async fn managed(&self) {
        let original = self.install().await;
        self.managed_access().await;
        eprintln!("verified workload RBAC, starting one replica");
        self.submit_managed("stateful").await;
        let one = self.set_state(1).await;
        self.scale(2).await;
        let two = self.set_state(2).await;
        one.survives(&two, 0);
        self.scale(3).await;
        let three = self.set_state(3).await;
        two.survives(&three, 2);
        self.scale(2).await;
        let shrunk = self.set_state(2).await;
        assert_eq!(shrunk, two);
        eprintln!("verified scale 1 to 2 to 3 to 2, restarting controller");
        self.k(&["-n", SYSTEM, "rollout", "restart", "deployment/controller"])
            .await;
        assert_ne!(self.controller().await, original);
        assert_eq!(self.set_state(2).await, two);
        self.k(&["-n", FIRST, "delete", "pod/fabric-set-1", "--timeout=110s"])
            .await;
        let replaced = self.set_state(2).await;
        two.survives(&replaced, 1);
        let jobs = self.installation.workloads == Workloads::WithJob;
        eprintln!("replacement verified, indexed Job enabled {jobs}");
        if jobs {
            self.job().await;
            assert_eq!(self.set_state(2).await, replaced);
        }
        eprintln!("checking readiness expiry and drain");
        self.scale(1).await;
        self.set_state(1).await;
        self.scale(0).await;
        eventually("all replicas gone", async || {
            self.workload_pods(MANAGED[0])
                .await
                .is_empty()
                .then_some(())
        })
        .await;
        self.drained(MANAGED[0]).await;
        self.k(&[
            "-n",
            FIRST,
            "delete",
            "statefulset/fabric-set",
            "--cascade=foreground",
        ])
        .await;
        let slices = self.slices().await;
        assert_eq!(slices.len(), 1);
        self.retire(if jobs { &MANAGED } else { &MANAGED[..1] }, slices[0].uid())
            .await;
        println!(
            "verified managed {} with Job {jobs}, restart, scale, replacement, drain and withdrawal",
            self.mode
        );
    }
}

impl Active {
    fn survives(&self, next: &Self, survivors: usize) {
        assert_eq!(self.uid, next.uid);
        assert_eq!(self.epoch, next.epoch);
        assert_eq!(self.device, next.device);
        assert_eq!(self.ready_since, next.ready_since);
        assert_eq!(
            self.connections
                .iter()
                .filter(|(uid, id)| next.connections.get(*uid) == Some(id))
                .count(),
            survivors
        );
    }
}

#[tokio::test]
#[ignore = "requires an explicit disposable two-worker cluster and managed workload mode"]
async fn kubernetes() {
    time::timeout(Duration::from_secs(900), async {
        let cluster = Cluster::connect().await;
        assert_ne!(cluster.installation.workloads, Workloads::Fixed);
        cluster.managed().await;
    })
    .await
    .unwrap();
}
