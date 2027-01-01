//! Opt-in acceptance on a fresh disposable cluster. See multi/README.md.
use kube::api;
use serde::Serialize;
use tokio::process::Command;

use super::*;

mod tenants;

const SYSTEM: &str = "fabric-system";
const A: &str = "fabric-a";
const B: &str = "fabric-b";
const C: &str = "fabric-c";

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Acquisition {
    uid: String,
    device: String,
    epoch: String,
    backend_revision: String,
    ready_since: metav1::Time,
}

#[derive(Debug, PartialEq, Serialize)]
struct Workload {
    acquisition: Acquisition,
    pods: BTreeMap<String, String>,
}

struct Cluster {
    context: String,
    client: kube::Client,
    mode: String,
    deployment: Deployment,
    layout: Layout,
    workers: BTreeSet<String>,
}

impl Cluster {
    async fn kubectl(&self, args: &[&str]) -> String {
        let out = Command::new("kubectl")
            .current_dir(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/examples/shared_fabric/multi"
            ))
            .args(["--context", &self.context, "--request-timeout=135s"])
            .args(args)
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        assert!(
            out.status.success(),
            "kubectl {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    }

    fn uses_second_namespace(&self) -> bool {
        matches!(
            self.deployment,
            Deployment::MultiNamespace | Deployment::AllNamespaces
        )
    }

    fn namespace(&self, workload: &str) -> &'static str {
        if self.uses_second_namespace() && workload != A {
            OTHER_NAMESPACE
        } else {
            NAMESPACE
        }
    }

    fn claim_name<'a>(&self, workload: &'a str) -> &'a str {
        if self.uses_second_namespace() && workload == B {
            A
        } else {
            workload
        }
    }

    async fn submit(&self, suffix: &str) {
        let dir = Utf8TempDir::new().unwrap();
        let file = dir.path().join("workload.yaml");
        let rendered = Command::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/shared_fabric/multi/workload.sh"
        ))
        .args([&self.mode, suffix])
        .args(self.uses_second_namespace().then_some("--multi-namespace"))
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
        assert!(
            rendered.status.success(),
            "{}",
            String::from_utf8_lossy(&rendered.stderr)
        );
        tokio::fs::write(&file, rendered.stdout).await.unwrap();
        self.kubectl(&["apply", "-f", file.as_str()]).await;
    }

    async fn rollout(&self, namespace: &str, workload: &str) {
        self.kubectl(&[
            "-n",
            namespace,
            "rollout",
            "status",
            workload,
            "--timeout=120s",
        ])
        .await;
    }

    async fn pods(&self, namespace: &str, app: &str) -> Vec<corev1::Pod> {
        self.client
            .pods(namespace)
            .list(&api::ListParams::default().labels(&format!("app={app}")))
            .await
            .unwrap()
            .items
    }

    async fn driver(&self) -> String {
        self.rollout(SYSTEM, "deployment/controller").await;
        // A completed rollout can still list the previous terminal Pod.
        let pods = self
            .client
            .pods(SYSTEM)
            .list(
                &api::ListParams::default().fields("status.phase!=Failed,status.phase!=Succeeded"),
            )
            .await
            .unwrap()
            .items;
        let image = env::var("FABRIC_IMAGE_ID").unwrap();
        assert_eq!(pods.len(), if self.mode == "required" { 3 } else { 1 });
        for pod in &pods {
            let status = &pod
                .status
                .as_ref()
                .unwrap()
                .container_statuses
                .as_ref()
                .unwrap()[0];
            assert_eq!(status.image_id, image);
            assert!(status.ready && status.restart_count == 0);
        }
        let mut controllers = pods.iter().filter(|p| {
            p.labels()
                .get("app")
                .is_some_and(|app| app == "fabric-controller")
        });
        let uid = controllers.next().unwrap().uid().unwrap();
        assert!(controllers.next().is_none());
        uid
    }

    async fn slices(&self) -> Vec<resourcev1::ResourceSlice> {
        self.client
            .resource_slices()
            .list(&api::ListParams::default().fields(&format!("spec.driver={DRIVER}")))
            .await
            .unwrap()
            .items
    }

    async fn inventory(&self) -> (String, i64) {
        let slices = self.slices().await;
        let [slice] = slices.as_slice() else {
            panic!("expected one slice")
        };
        assert_eq!(
            slice.annotations()["k8s-device-plugin.rs/publisher-id"],
            "fabric-multi"
        );
        assert_eq!(slice.spec.pool.name, POOL);
        let devices = slice.spec.devices.as_ref().unwrap();
        assert!(
            devices
                .iter()
                .map(|d| d.name.as_str())
                .eq(PAIR.map(|b| b.device))
        );
        k8s_openapi::k8s_if_ge_1_37! {
            let policy = slice.spec.skip_node_operations.as_deref().unwrap_or_default();
            assert!(if self.mode == "required" { policy.is_empty() } else { policy == ["*"] });
        }
        (slice.uid().unwrap(), slice.spec.pool.generation)
    }

    async fn claim(&self, name: &str) -> resourcev1::ResourceClaim {
        self.client
            .resource_claims(self.namespace(name))
            .get(self.claim_name(name))
            .await
            .unwrap()
    }

    async fn active(&self, name: &str, count: usize) -> Workload {
        let claim = self.claim(name).await;
        let device = &claim.allocation_results().unwrap()[0].device;
        let slot = self.layout.pool.slot(device).unwrap();
        let binding = self.layout.bindings[device.as_str()];
        let map = self
            .client
            .config_maps(SYSTEM)
            .get(binding.name)
            .await
            .unwrap();
        let backend_revision = map.resource_version().unwrap();
        let backend = Backend::from_map(&self.client, binding, slot, map).unwrap();
        assert!(slot.ready(&claim, &backend).unwrap());
        let [status] = claim.device_statuses().unwrap() else {
            panic!("expected one status")
        };
        let ready = status
            .conditions
            .as_ref()
            .unwrap()
            .iter()
            .find(|c| c.type_ == READY)
            .unwrap();
        let acquisition = Acquisition {
            uid: claim.uid().unwrap(),
            device: device.clone(),
            epoch: backend.epoch().to_owned(),
            backend_revision,
            ready_since: ready.last_transition_time.clone(),
        };
        let mut pods = BTreeMap::new();
        let namespace = self.namespace(name);
        let claim_name = self.claim_name(name);
        let path = format!(
            "/var/run/kubernetes.io/dra-device-attributes/resourceclaims/{claim_name}/fabric/{DRIVER}-metadata.json"
        );
        for pod in self.pods(namespace, name).await {
            assert!(pod.metadata().deletion_timestamp.is_none());
            let status = &pod
                .status
                .as_ref()
                .unwrap()
                .container_statuses
                .as_ref()
                .unwrap()[0];
            assert!(status.ready && status.restart_count == 0);
            let node = pod.spec.as_ref().unwrap().node_name.as_ref().unwrap();
            assert!(self.workers.contains(node));
            assert!(pods.insert(node.clone(), pod.uid().unwrap()).is_none());
            let pod_name = pod.name_any();
            if self.mode == "required" {
                let contents = self
                    .kubectl(&["-n", namespace, "exec", &pod_name, "--", "cat", &path])
                    .await;
                let meta = json::from_str::<json::Value>(&contents).unwrap();
                assert_eq!(meta["metadata"]["uid"], acquisition.uid);
                assert_eq!(meta["metadata"]["name"], claim_name);
                let [request] = meta["requests"].as_array().unwrap().as_slice() else {
                    panic!("expected one request")
                };
                let [mounted] = request["devices"].as_array().unwrap().as_slice() else {
                    panic!("expected one device")
                };
                assert_eq!(request["name"], "fabric");
                assert_eq!(mounted["driver"], DRIVER);
                assert_eq!(mounted["pool"], POOL);
                assert_eq!(mounted["name"], *device);
            } else {
                self.kubectl(&[
                    "-n", namespace, "exec", &pod_name, "--", "test", "!", "-e", &path,
                ])
                .await;
            }
        }
        assert_eq!(pods.len(), count);
        let reserved = claim.status.unwrap().reserved_for.unwrap();
        assert_eq!(reserved.len(), count);
        assert_eq!(
            reserved.iter().map(|r| &r.uid).collect::<BTreeSet<_>>(),
            pods.values().collect()
        );
        Workload { acquisition, pods }
    }

    async fn waiting(&self) -> String {
        let claim = self.claim(C).await;
        assert!(
            claim.allocation().is_none() && claim.device_statuses().unwrap_or_default().is_empty()
        );
        let pods = self.pods(self.namespace(C), C).await;
        assert_eq!(pods.len(), 2);
        for pod in pods {
            assert!(pod.spec.unwrap().node_name.is_none());
            let conditions = pod.status.unwrap().conditions.unwrap();
            let pending = conditions
                .iter()
                .find(|c| c.type_ == "PodScheduled")
                .unwrap();
            assert_eq!(pending.reason.as_deref(), Some("Unschedulable"));
            let message = pending.message.as_deref().unwrap();
            assert!(
                message.contains("2 cannot allocate all claims"),
                "{message}"
            );
            eprintln!("C waiting: {message}");
        }
        claim.uid().unwrap()
    }

    async fn install(deployment: Deployment) -> Self {
        let mode = env::var("FABRIC_MODE").unwrap();
        let operations = match mode.as_str() {
            "required" => NodeOperations::Required,
            "controller-only" => NodeOperations::SkipAll,
            _ => panic!("unexpected mode"),
        };
        assert!(!env::var("FABRIC_IMAGE_ID").unwrap().is_empty());
        let (context, client, workers) = disposable::connect().await;
        let cluster = Self {
            client,
            context,
            mode,
            workers,
            deployment,
            layout: Layout::new(deployment, operations).unwrap(),
        };
        assert!(cluster.slices().await.is_empty());
        let mut resources = vec![
            "namespace/fabric-example",
            "namespace/fabric-system",
            "deviceclass/fabric.example.com",
            "clusterrole/fabric-example-publisher",
            "clusterrolebinding/fabric-example-publisher",
        ];
        if cluster.uses_second_namespace() {
            resources.push("namespace/fabric-second");
        }
        if deployment == Deployment::AllNamespaces {
            resources.extend([
                "clusterrole/fabric-attach",
                "clusterrolebinding/fabric-attach",
                "clusterrole/fabric-retirement",
                "clusterrolebinding/fabric-retirement",
                "validatingadmissionpolicy/fabric-retirement",
                "validatingadmissionpolicybinding/fabric-retirement",
            ]);
        }
        for resource in resources {
            assert!(
                cluster
                    .kubectl(&["get", resource, "--ignore-not-found", "-o", "name"])
                    .await
                    .is_empty(),
                "{resource} exists"
            );
        }
        for worker in &cluster.workers {
            cluster
                .kubectl(&["label", "node", worker, "fabric.example.com/island=a"])
                .await;
        }
        cluster
            .kubectl(&["create", "namespace", SYSTEM, "--save-config"])
            .await;
        cluster.kubectl(&["create", "-f", "backend.yaml"]).await;
        let overlay = if deployment == Deployment::AllNamespaces {
            format!("all-namespaces/{}", cluster.mode)
        } else if deployment == Deployment::MultiNamespace {
            format!("namespaces/{}", cluster.mode)
        } else {
            cluster.mode.clone()
        };
        cluster.kubectl(&["apply", "-k", &overlay]).await;
        if operations == NodeOperations::Required {
            cluster.rollout(SYSTEM, "daemonset/node").await;
        } else {
            assert!(
                cluster
                    .kubectl(&["-n", SYSTEM, "get", "daemonsets", "-o", "name"])
                    .await
                    .is_empty()
            );
        }
        cluster
    }

    async fn scale_a(&self, count: usize) {
        self.kubectl(&[
            "-n",
            NAMESPACE,
            "scale",
            "deployment/fabric-a",
            &format!("--replicas={count}"),
        ])
        .await;
        tokio::time::timeout(Duration::from_secs(120), async {
            loop {
                let claim = self.claim(A).await;
                let reserved = claim
                    .status
                    .as_ref()
                    .and_then(|s| s.reserved_for.as_ref())
                    .map_or(0, Vec::len);
                if self.pods(NAMESPACE, A).await.len() == count
                    && reserved == count
                    && claim.allocation().is_some() == (count > 0)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        })
        .await
        .unwrap();
    }

    async fn retire(&self, inventory: &(String, i64)) {
        for name in [A, B, C] {
            self.kubectl(&[
                "-n",
                self.namespace(name),
                "delete",
                "deployment",
                name,
                "--cascade=foreground",
                "--timeout=120s",
            ])
            .await;
        }
        self.kubectl(&[
            "-n",
            SYSTEM,
            "delete",
            "deployment/controller",
            "--cascade=foreground",
            "--timeout=120s",
        ])
        .await;
        assert!(self.pods(SYSTEM, "fabric-controller").await.is_empty());
        let error = withdraw(self.client.clone(), self.deployment)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("remove all fixture claims"));
        assert_eq!(&self.inventory().await, inventory);
        for name in [A, B, C] {
            self.kubectl(&[
                "-n",
                self.namespace(name),
                "delete",
                "resourceclaim",
                self.claim_name(name),
                "--timeout=120s",
            ])
            .await;
        }
        withdraw(self.client.clone(), self.deployment)
            .await
            .unwrap();
        assert!(self.slices().await.is_empty());
        for record in self.layout.verified(&self.client).await.unwrap().values() {
            assert_eq!(record.state(), &State::Idle);
        }
    }

    async fn exercise(&self) {
        let controller = self.driver().await;
        eprintln!("Starting two workloads");
        self.submit("a").await;
        self.submit("b").await;
        self.rollout(NAMESPACE, "deployment/fabric-a").await;
        self.rollout(self.namespace(B), "deployment/fabric-b").await;
        let inventory = self.inventory().await;
        let a = self.active(A, 2).await;
        let b = self.active(B, 2).await;
        assert_ne!(a.acquisition.device, b.acquisition.device);
        assert_ne!(a.acquisition.uid, b.acquisition.uid);
        eprintln!("A and B active: {a:?}, {b:?}");
        self.submit("c").await;
        self.kubectl(&[
            "-n",
            self.namespace(C),
            "wait",
            "pods",
            "-l",
            "app=fabric-c",
            "--for=condition=PodScheduled=false",
            "--timeout=60s",
        ])
        .await;
        let waiting = self.waiting().await;
        assert_eq!(self.active(B, 2).await, b);
        self.kubectl(&["-n", SYSTEM, "rollout", "restart", "deployment/controller"])
            .await;
        let restarted = self.driver().await;
        assert_ne!(controller, restarted);
        assert_eq!(self.inventory().await, inventory);
        assert_eq!(self.active(A, 2).await, a);
        assert_eq!(self.active(B, 2).await, b);
        assert_eq!(self.waiting().await, waiting);
        eprintln!("Scaling A to one");
        self.scale_a(1).await;
        let survivor = self.active(A, 1).await;
        assert_eq!(survivor.acquisition, a.acquisition);
        assert!(
            survivor
                .pods
                .iter()
                .all(|(node, uid)| a.pods.get(node) == Some(uid))
        );
        assert_eq!(self.waiting().await, waiting);
        assert_eq!(self.active(B, 2).await, b);
        eprintln!("Scaling A to zero");
        self.scale_a(0).await;
        self.rollout(self.namespace(C), "deployment/fabric-c").await;
        let released = self.claim(A).await;
        assert_eq!(released.uid().unwrap(), a.acquisition.uid);
        assert!(
            released.allocation().is_none()
                && released.device_statuses().unwrap_or_default().is_empty()
        );
        let c = self.active(C, 2).await;
        assert_eq!(c.acquisition.uid, waiting);
        assert_eq!(a.acquisition.device, c.acquisition.device);
        assert_ne!(a.acquisition.epoch, c.acquisition.epoch);
        assert_eq!(self.active(B, 2).await, b);
        assert_eq!(self.inventory().await, inventory);
        eprintln!("C reused A's device, draining");
        self.retire(&inventory).await;
        let report = json::json!({
            "mode": self.mode,
            "namespaces": [self.namespace(A), self.namespace(B), self.namespace(C)],
            "slice": inventory.0,
            "generation": inventory.1,
            "controllers": [controller, restarted],
            "a": a,
            "b": b,
            "survivor": survivor.pods,
            "c": c,
            "image": env::var("FABRIC_IMAGE_ID").unwrap()
        });
        println!("FABRIC_REPORT={report}");
    }
}

async fn run(deployment: Deployment) {
    tokio::time::timeout(Duration::from_secs(600), async {
        Cluster::install(deployment).await.exercise().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "creates and retires a pool on an explicitly selected disposable two-worker cluster"]
async fn multi_instance() {
    run(Deployment::Multi).await;
}

#[tokio::test]
#[ignore = "creates and retires a pool across two namespaces on a disposable two-worker cluster"]
async fn multi_namespace() {
    run(Deployment::MultiNamespace).await;
}
