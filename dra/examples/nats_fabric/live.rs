//! Destructive acceptance restricted to a new, explicitly selected disposable cluster.
use camino_tempfile::Utf8TempDir;
use kube::api;
use tokio::process::Command;
use tokio::time;

use super::*;
use participant::PAIRS;
use participant::Workload;

mod managed;

const DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/nats_fabric");

struct Cluster {
    context: String,
    client: kube::Client,
    image: String,
    mode: String,
    installation: Installation,
}

#[derive(Debug, PartialEq)]
struct Active {
    uid: String,
    device: String,
    epoch: String,
    ready_since: String,
    connections: BTreeMap<String, u64>,
}

impl Cluster {
    async fn connect() -> Self {
        let context = identity("FABRIC_TEST_CONTEXT").unwrap();
        let mode = identity("FABRIC_MODE").unwrap();
        let image = identity("FABRIC_IMAGE_ID").unwrap();
        assert!(
            context
                .strip_prefix("dra-fab-")
                .is_some_and(|s| s.len() == 10 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        );
        let path = identity("KUBECONFIG").unwrap();
        assert!(Utf8Path::new(&path).is_absolute() && !path.contains(':'));
        let operations = match mode.as_str() {
            "required" => NodeOperations::Required,
            "controller-only" => NodeOperations::SkipAll,
            _ => panic!("invalid mode"),
        };
        let config = kube::Config::from_kubeconfig(&kube::config::KubeConfigOptions {
            context: Some(context.clone()),
            ..default()
        })
        .await
        .unwrap();
        let cluster = Self {
            context,
            client: kube::Client::try_from(config).unwrap(),
            image,
            mode,
            installation: Installation::new(Workloads::configured().unwrap(), operations).unwrap(),
        };
        assert_eq!(
            cluster.k(&["config", "current-context"]).await,
            cluster.context
        );
        let nodes = cluster.client.nodes().list(&default()).await.unwrap().items;
        assert_eq!(nodes.len(), 3);
        let mut expected = BTreeSet::from([
            cluster.context.clone(),
            format!("{}-worker-1", cluster.context),
            format!("{}-worker-2", cluster.context),
        ]);
        for node in nodes {
            assert!(expected.remove(node.metadata().name.as_ref().unwrap()));
            let info = node.status.unwrap().node_info.unwrap();
            assert_eq!(info.architecture, "arm64");
            assert_eq!(info.kubelet_version, "v1.37.0");
        }
        for resource in [
            "namespace/fabric-system",
            "namespace/fabric-example",
            "namespace/fabric-second",
            "deviceclass/fabric.example.com",
            "clusterrole/fabric-example-publisher",
            "clusterrolebinding/fabric-example-publisher",
        ] {
            assert!(
                cluster
                    .k(&["get", resource, "--ignore-not-found", "-o", "name"])
                    .await
                    .is_empty()
            );
        }
        assert!(cluster.slices().await.is_empty());
        cluster
    }

    async fn k(&self, args: &[&str]) -> String {
        let output = Command::new("kubectl")
            .current_dir(DIR)
            .args(["--context", &self.context, "--request-timeout=130s"])
            .args(args)
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        let result = String::from_utf8(output.stdout).unwrap().trim().to_owned();
        assert!(
            output.status.success() || (args.starts_with(&["auth", "can-i"]) && result == "no"),
            "kubectl {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        result
    }

    async fn slices(&self) -> Vec<resourcev1::ResourceSlice> {
        self.client
            .resource_slices()
            .list(&api::ListParams::default().fields(&format!("spec.driver={DRIVER}")))
            .await
            .unwrap()
            .items
    }

    async fn create_manifest(&self, contents: &[u8]) {
        let dir = Utf8TempDir::new().unwrap();
        let path = dir.path().join("manifest.yaml");
        tokio::fs::write(&path, contents).await.unwrap();
        self.k(&["create", "-f", path.as_str()]).await;
    }

    async fn broker(&self) -> Observation {
        if self.installation.workloads == Workloads::Fixed {
            self.k(&["create", "-f", "broker.yaml"]).await;
        } else {
            let yaml = self
                .k(&[
                    "set",
                    "env",
                    "--local",
                    "-f",
                    "broker.yaml",
                    "-o",
                    "yaml",
                    &format!("FABRIC_WORKLOADS={}", identity("FABRIC_WORKLOADS").unwrap()),
                ])
                .await;
            self.create_manifest(yaml.as_bytes()).await;
        }
        self.k(&[
            "-n",
            SYSTEM,
            "wait",
            "pod/broker",
            "--for=condition=Ready",
            "--timeout=90s",
        ])
        .await;
        let pod = self.client.pods(SYSTEM).get(BROKER).await.unwrap();
        self.images(&pod);
        time::timeout(Duration::from_secs(40), async {
            loop {
                if let Ok(observation) = Observation::current(&self.client).await {
                    return observation;
                }
                time::sleep(TICK).await;
            }
        })
        .await
        .unwrap()
    }

    fn images(&self, pod: &corev1::Pod) {
        let status = pod.status.as_ref().unwrap();
        for container in status
            .container_statuses
            .as_ref()
            .unwrap()
            .iter()
            .chain(status.init_container_statuses.iter().flatten())
        {
            assert_eq!(container.image_id, self.image);
            assert_eq!(container.restart_count, 0);
        }
    }

    async fn controller(&self) -> String {
        self.k(&[
            "-n",
            SYSTEM,
            "rollout",
            "status",
            "deployment/controller",
            "--timeout=100s",
        ])
        .await;
        let pods = self
            .client
            .pods(SYSTEM)
            .list(
                &api::ListParams::default().fields("status.phase!=Failed,status.phase!=Succeeded"),
            )
            .await
            .unwrap()
            .items;
        assert_eq!(pods.len(), if self.mode == "required" { 4 } else { 2 });
        for pod in &pods {
            self.images(pod);
        }
        pods.iter()
            .find(|p| {
                p.labels()
                    .get("app")
                    .is_some_and(|s| s == "fabric-controller")
            })
            .unwrap()
            .uid()
            .unwrap()
    }

    async fn install(&self) -> String {
        let dir = Utf8TempDir::new().unwrap();
        let tls = dir.path().join("tls");
        assert!(
            Command::new("./tls.sh")
                .current_dir(DIR)
                .arg(&tls)
                .output()
                .await
                .unwrap()
                .status
                .success()
        );
        for n in [1, 2] {
            self.k(&[
                "label",
                "node",
                &format!("{}-worker-{n}", self.context),
                "fabric.example.com/island=a",
            ])
            .await;
        }
        let overlay = match self.installation.workloads {
            Workloads::Fixed => self.mode.clone(),
            Workloads::Stateful => format!("managed/stateful/{}", self.mode),
            Workloads::WithJob => format!("managed/with-job/{}", self.mode),
        };
        self.k(&["create", "-k", &overlay]).await;
        self.k(&["create", "-f", "records.yaml"]).await;
        self.k(&["create", "-f", "class.yaml"]).await;
        self.k(&[
            "-n",
            SYSTEM,
            "create",
            "secret",
            "tls",
            "fabric-server",
            &format!("--cert={tls}/tls.crt"),
            &format!("--key={tls}/tls.key"),
        ])
        .await;
        for ns in [FIRST, SECOND, SYSTEM] {
            if ns == SECOND && self.installation.workloads == Workloads::Stateful {
                continue;
            }
            self.k(&[
                "-n",
                ns,
                "create",
                "configmap",
                "fabric-ca",
                &format!("--from-file={tls}/ca.crt"),
            ])
            .await;
        }
        self.broker().await;
        if self.mode == "required" {
            self.k(&[
                "-n",
                SYSTEM,
                "rollout",
                "status",
                "daemonset/node",
                "--timeout=100s",
            ])
            .await;
        } else {
            assert!(
                self.k(&["-n", SYSTEM, "get", "daemonsets", "-o", "name"])
                    .await
                    .is_empty()
            );
        }
        self.k(&[
            "-n",
            SYSTEM,
            "scale",
            "deployment/controller",
            "--replicas=1",
        ])
        .await;
        self.controller().await
    }

    async fn submit(&self, pair: Workload) {
        let dir = Utf8TempDir::new().unwrap();
        let path = dir.path().join("workload.yaml");
        let rendered = Command::new("./workload.sh")
            .current_dir(DIR)
            .args([&self.mode, pair.name.strip_prefix("fabric-").unwrap()])
            .output()
            .await
            .unwrap();
        assert!(rendered.status.success());
        tokio::fs::write(&path, rendered.stdout).await.unwrap();
        self.k(&["apply", "-f", path.as_str()]).await;
    }

    async fn logs(&self, pair: Workload, name: &str) -> String {
        self.k(&[
            "-n",
            pair.namespace,
            "logs",
            name,
            "-c",
            "participant",
            "--tail=5",
        ])
        .await
    }

    async fn active(&self, pair: Workload) -> Active {
        self.k(&[
            "-n",
            pair.namespace,
            "wait",
            "pods",
            "-l",
            &format!("app={}", pair.name),
            "--for=condition=Ready",
            "--timeout=125s",
        ])
        .await;
        let claim = self
            .client
            .resource_claims(pair.namespace)
            .get(pair.claim)
            .await
            .unwrap();
        let device = claim.allocation_results().unwrap()[0].device.clone();
        let records = Record::read(&self.client, &self.installation)
            .await
            .unwrap();
        let record = &records[device.as_str()];
        assert!(record.backend.slot.ready(&claim, &record.backend).unwrap());
        assert!(
            Observation::current(&self.client)
                .await
                .unwrap()
                .confirms(record)
        );
        let Some(Policy::Open(keys)) = record.policy() else {
            panic!("missing account")
        };
        assert_eq!(keys.len(), 2);
        let ready_since = claim.device_statuses().unwrap()[0]
            .conditions
            .as_ref()
            .unwrap()
            .iter()
            .find(|c| c.type_ == "fabric.example.com/Ready")
            .unwrap()
            .last_transition_time
            .clone();
        let mut connections = BTreeMap::new();
        let mut workers = BTreeSet::new();
        let mut challenges = BTreeSet::new();
        for name in pair.names() {
            let pod = self.client.pods(pair.namespace).get(&name).await.unwrap();
            self.images(&pod);
            let uid = pod.uid().unwrap();
            assert!(keys.contains_key(&uid));
            assert!(workers.insert(pod.spec.unwrap().node_name.unwrap()));
            let logs = self.logs(pair, &name).await;
            let fields = logs
                .lines()
                .next_back()
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>();
            assert_eq!(&fields[..2], ["exchange", pair.name]);
            assert!(challenges.insert(fields[3].to_owned()));
            connections.insert(uid, fields[2].parse().unwrap());
        }
        Active {
            uid: claim.uid().unwrap(),
            device,
            epoch: record.backend.epoch().into(),
            ready_since: json::to_string(&ready_since).unwrap(),
            connections,
        }
    }

    async fn access(&self) {
        let check = async |account: &str, ns: &str, verb: &str, resource: &str, allowed: bool| {
            let identity = format!("--as=system:serviceaccount:{account}");
            let mut args = vec!["auth", "can-i", verb, resource, &identity];
            if ns.is_empty() {
                args.push("--all-namespaces");
            } else {
                args.extend(["-n", ns]);
            }
            if verb == "patch" {
                args.push("--subresource=status");
            }
            assert_eq!(
                self.k(&args).await,
                if allowed { "yes" } else { "no" },
                "{args:?}"
            );
        };
        let controller = "fabric-system:controller";
        let broker = "fabric-system:broker";
        check(
            controller,
            "",
            "list",
            "resourceclaims.resource.k8s.io",
            true,
        )
        .await;
        check(controller, "", "list", "pods", false).await;
        for ns in [FIRST, SECOND, "default"] {
            check(
                controller,
                ns,
                "patch",
                "resourceclaims.resource.k8s.io",
                ns != "default",
            )
            .await;
            check(
                "fabric-system:node",
                ns,
                "get",
                "resourceclaims.resource.k8s.io/fabric-a",
                ns != "default" && self.mode == "required",
            )
            .await;
        }
        check(
            broker,
            SYSTEM,
            "update",
            "configmaps/fabric-observation",
            true,
        )
        .await;
        check(broker, SYSTEM, "update", "configmaps/fabric-slot-0", false).await;
        check(
            controller,
            SYSTEM,
            "update",
            "configmaps/fabric-observation",
            false,
        )
        .await;
        for account in [
            controller,
            broker,
            "fabric-system:node",
            "fabric-example:fabric-a",
            "fabric-second:fabric-b",
            "fabric-second:fabric-c",
        ] {
            check(account, SYSTEM, "get", "secrets/fabric-server", false).await;
            check(account, FIRST, "delete", "pods/fabric-a-left", false).await;
        }
        for pair in PAIRS {
            let account = format!("{}:{}", pair.namespace, pair.name);
            check(
                &account,
                pair.namespace,
                "get",
                &format!("resourceclaims.resource.k8s.io/{}", pair.claim),
                true,
            )
            .await;
            check(
                &account,
                pair.namespace,
                "get",
                "resourceclaims.resource.k8s.io/unrelated",
                false,
            )
            .await;
            check(
                &account,
                pair.namespace,
                "list",
                "resourceclaims.resource.k8s.io",
                false,
            )
            .await;
        }
    }

    async fn delete_pair(&self, pair: Workload) {
        let [left, right] = pair.names();
        self.k(&[
            "-n",
            pair.namespace,
            "delete",
            "pod",
            &left,
            &right,
            "--timeout=90s",
        ])
        .await;
    }

    async fn exercise(&self) {
        eprintln!("installing {}", self.mode);
        let original = self.install().await;
        let [a, b, c] = PAIRS;
        self.submit(a).await;
        self.submit(b).await;
        eprintln!("waiting for cross-worker exchanges");
        let first = self.active(a).await;
        let peer = self.active(b).await;
        assert_ne!(first.device, peer.device);
        assert_ne!(first.uid, peer.uid);
        let inventory = self.slices().await;
        assert_eq!(inventory.len(), 1);
        k8s_openapi::k8s_if_ge_1_37! {
            let skip = inventory[0].spec.skip_node_operations.as_deref().unwrap_or_default();
            assert!(if self.mode == "required" { skip.is_empty() } else { skip == ["*"] });
        }
        self.submit(c).await;
        self.k(&[
            "-n",
            SECOND,
            "wait",
            "pods",
            "-l",
            "app=fabric-c",
            "--for=condition=PodScheduled=false",
            "--timeout=60s",
        ])
        .await;
        let waiting = self
            .client
            .resource_claims(SECOND)
            .get(c.claim)
            .await
            .unwrap();
        assert!(waiting.allocation().is_none());
        self.access().await;
        eprintln!("checking controller restart and saturated pool");
        self.k(&["-n", SYSTEM, "rollout", "restart", "deployment/controller"])
            .await;
        assert_ne!(self.controller().await, original);
        assert_eq!(self.active(a).await, first);
        assert_eq!(self.active(b).await, peer);
        let [left, right] = a.names();
        self.k(&["-n", FIRST, "delete", "pod", &right, "--wait=false"])
            .await;
        time::timeout(Duration::from_secs(70), async {
            loop {
                if self.logs(a, &right).await.contains("reconnect denied")
                    && self.logs(a, &left).await.contains("isolated fabric-a")
                {
                    break;
                }
                time::sleep(TICK).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(self.active(b).await, peer);
        self.k(&[
            "-n",
            FIRST,
            "wait",
            "--for=delete",
            "pod",
            &right,
            "--timeout=90s",
        ])
        .await;
        eprintln!("stale session denied, replacing participant");
        self.submit(a).await;
        let replaced = self.active(a).await;
        assert_eq!(replaced.epoch, first.epoch);
        assert_eq!(
            replaced
                .connections
                .iter()
                .filter(|(uid, id)| first.connections.get(*uid) == Some(id))
                .count(),
            1
        );
        assert_eq!(self.active(b).await, peer);
        assert!(
            self.client
                .resource_claims(SECOND)
                .get(c.claim)
                .await
                .unwrap()
                .allocation()
                .is_none()
        );
        self.delete_pair(a).await;
        let next = self.active(c).await;
        assert_eq!(Some(&next.uid), waiting.metadata().uid.as_ref());
        assert_eq!(first.device, next.device);
        assert_ne!(first.epoch, next.epoch);
        assert_eq!(self.active(b).await, peer);
        eprintln!("handoff verified, interrupting broker");
        let prior = Observation::current(&self.client).await.unwrap();
        self.k(&["-n", SYSTEM, "delete", "pod", BROKER, "--timeout=60s"])
            .await;
        assert!(controller::withdraw(self.client.clone()).await.is_err());
        assert_eq!(self.slices().await[0].uid(), inventory[0].uid());
        self.k(&[
            "-n",
            SECOND,
            "wait",
            "pods",
            "-l",
            "app=fabric-b",
            "--for=condition=Ready=false",
            "--timeout=45s",
        ])
        .await;
        assert_ne!(self.broker().await.instance, prior.instance);
        assert_eq!(self.active(b).await.epoch, peer.epoch);
        assert_eq!(self.active(c).await.epoch, next.epoch);
        eprintln!("broker recovered, checking guarded retirement");
        self.delete_pair(b).await;
        self.delete_pair(c).await;
        self.retire(&PAIRS, inventory[0].uid()).await;
        println!(
            "verified {}: cross-worker TLS, isolation, restart, denial, replacement, {} handoff, stable peer sessions, broker recovery and withdrawal",
            self.mode, first.device
        );
    }
    async fn retire(&self, workloads: &[Workload], uid: Option<String>) {
        self.k(&[
            "-n",
            SYSTEM,
            "delete",
            "deployment/controller",
            "--cascade=foreground",
            "--timeout=90s",
        ])
        .await;
        assert!(controller::withdraw(self.client.clone()).await.is_err());
        assert_eq!(self.slices().await[0].uid(), uid);
        for pair in workloads {
            self.k(&[
                "-n",
                pair.namespace,
                "delete",
                "resourceclaim",
                pair.claim,
                "--timeout=90s",
            ])
            .await;
        }
        controller::withdraw(self.client.clone()).await.unwrap();
        assert!(self.slices().await.is_empty());
        assert!(
            Record::read(&self.client, &self.installation)
                .await
                .unwrap()
                .values()
                .all(|r| r.backend.state() == &State::Idle)
        );
    }
}

#[tokio::test]
#[ignore = "requires a fresh explicit disposable two-worker Kubernetes 1.37 context"]
async fn kubernetes() {
    time::timeout(Duration::from_secs(600), async {
        let cluster = Cluster::connect().await;
        assert_eq!(cluster.installation.workloads, Workloads::Fixed);
        cluster.exercise().await;
    })
    .await
    .unwrap();
}
