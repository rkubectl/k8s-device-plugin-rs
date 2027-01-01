use super::*;

impl Cluster {
    async fn check_tenant_permissions(&self) {
        for (account, verb, status, allowed) in [
            ("controller", "list", false, true),
            ("controller", "patch", true, true),
            ("node", "get", false, self.mode == "required"),
            ("node", "list", false, false),
            ("node", "patch", true, false),
            ("retire", "list", false, true),
            ("retire", "patch", true, false),
            ("default", "patch", true, false),
        ] {
            let out = Command::new("kubectl")
                .args([
                    "--context",
                    &self.context,
                    "--request-timeout=10s",
                    "auth",
                    "can-i",
                    verb,
                    "resourceclaims.resource.k8s.io",
                    &format!("--as=system:serviceaccount:{SYSTEM}:{account}"),
                ])
                .args(if verb == "list" {
                    vec!["--all-namespaces"]
                } else {
                    vec!["-n", OTHER_NAMESPACE]
                })
                .args(status.then_some("--subresource=status"))
                .kill_on_drop(true)
                .output()
                .await
                .unwrap();
            assert_eq!(out.status.success(), allowed, "{account} {verb} {out:?}");
            assert_eq!(
                String::from_utf8(out.stdout).unwrap().trim(),
                if allowed { "yes" } else { "no" }
            );
        }
    }

    async fn barrier_revisions(&self) -> [String; 2] {
        let revision = async |kind: &str| {
            self.kubectl(&[
                "get",
                kind,
                "fabric-retirement",
                "-o",
                "jsonpath={.metadata.resourceVersion}",
            ])
            .await
        };
        [
            revision("validatingadmissionpolicy").await,
            revision("validatingadmissionpolicybinding").await,
        ]
    }

    async fn retire_tenants(&self) {
        let allocated = self.claim(A).await;
        self.kubectl(&[
            "-n",
            SYSTEM,
            "delete",
            "deployment/controller",
            "--cascade=foreground",
        ])
        .await;
        assert!(self.pods(SYSTEM, "fabric-controller").await.is_empty());
        for name in [A, B] {
            self.kubectl(&[
                "-n",
                self.namespace(name),
                "delete",
                "deployment",
                name,
                "--cascade=foreground",
            ])
            .await;
            tokio::time::timeout(Duration::from_secs(90), async {
                while self.claim(name).await.allocation().is_some() {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            })
            .await
            .unwrap();
        }

        // This cluster has exactly one API server. Replay an allocation as a dry run
        // so the controller's absence or an RBAC denial cannot look like exclusion.
        self.kubectl(&["create", "-f", "all-namespaces/barrier.yaml"])
            .await;
        let claims = self.client.resource_claims(NAMESPACE);
        let patch = api::Patch::Merge(json::json!({
            "status": {
                "allocation": allocated.allocation().unwrap()
            }
        }));
        let [policy, binding] = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let revisions = self.barrier_revisions().await;
                match claims
                    .patch_status(A, &api::PatchParams::default().dry_run(), &patch)
                    .await
                {
                    Err(kube::Error::Api(err))
                        if err.message.contains("fabric pool is retiring") =>
                    {
                        if revisions == self.barrier_revisions().await {
                            break revisions;
                        }
                    }
                    Err(err) => panic!("unexpected probe error: {err}"),
                    Ok(_) => {}
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
        .await
        .unwrap();

        // Deletion fences delayed requests for the old UIDs. No workload exists
        // to generate another claim. Keep an unrelated zero-request claim.
        for name in [A, B] {
            self.kubectl(&["-n", self.namespace(name), "delete", "resourceclaim", A])
                .await;
        }
        let mut unrelated = resourcev1::ResourceClaim::default();
        unrelated.metadata_mut().name = Some("unrelated".into());
        let unrelated = claims.create(&default(), &unrelated).await.unwrap();
        let remaining = self
            .client
            .all_resource_claims()
            .list(&default())
            .await
            .unwrap();
        assert!(
            remaining
                .metadata
                .continue_
                .as_deref()
                .is_none_or(str::is_empty)
        );
        assert_eq!(remaining.items.len(), 1);
        assert_eq!(remaining.items[0].uid(), unrelated.uid());
        assert!(
            self.layout
                .verified(&self.client)
                .await
                .unwrap()
                .values()
                .all(|record| matches!(record.state(), State::Active(_)))
        );
        self.kubectl(&[
            "-n",
            SYSTEM,
            "create",
            "configmap",
            "verified-barrier",
            &format!("--from-literal=POLICY_REVISION={policy}"),
            &format!("--from-literal=BINDING_REVISION={binding}"),
        ])
        .await;
        self.kubectl(&["create", "-f", "all-namespaces/retire.yaml"])
            .await;
        self.kubectl(&[
            "-n",
            SYSTEM,
            "wait",
            "job/retire",
            "--for=condition=complete",
            "--timeout=100s",
        ])
        .await;
        assert!(self.slices().await.is_empty());
        assert_eq!(self.barrier_revisions().await, [policy, binding]);
        assert_eq!(
            claims.get("unrelated").await.unwrap().uid(),
            unrelated.uid()
        );
        for record in self.layout.verified(&self.client).await.unwrap().values() {
            assert_eq!(record.state(), &State::Idle);
        }
    }

    async fn exercise_tenants(&self) {
        let controller = self.driver().await;
        self.submit("a").await;
        self.rollout(NAMESPACE, "deployment/fabric-a").await;
        let a = self.active(A, 2).await;
        let inventory = self.inventory().await;
        self.kubectl(&["create", "namespace", OTHER_NAMESPACE])
            .await;
        self.check_tenant_permissions().await;
        self.submit("b").await;
        self.rollout(OTHER_NAMESPACE, "deployment/fabric-b").await;
        let b = self.active(B, 2).await;
        assert_ne!(a.acquisition.uid, b.acquisition.uid);
        assert_ne!(a.acquisition.device, b.acquisition.device);

        self.kubectl(&["delete", "namespace", OTHER_NAMESPACE, "--timeout=120s"])
            .await;
        self.kubectl(&["create", "namespace", OTHER_NAMESPACE])
            .await;
        self.submit("b").await;
        self.rollout(OTHER_NAMESPACE, "deployment/fabric-b").await;
        let replacement = self.active(B, 2).await;
        assert_ne!(replacement.acquisition.uid, b.acquisition.uid);
        assert_eq!(replacement.acquisition.device, b.acquisition.device);
        assert_ne!(replacement.acquisition.epoch, b.acquisition.epoch);
        assert_eq!(self.driver().await, controller);
        assert_eq!(self.active(A, 2).await, a);
        assert_eq!(self.inventory().await, inventory);
        self.retire_tenants().await;
        let report = json::json!({
            "mode": self.mode,
            "controller": controller,
            "image": env::var("FABRIC_IMAGE_ID").unwrap(),
            "slice": inventory.0,
            "a": a,
            "b": b,
            "replacement": replacement,
            "remainingSlices": 0,
            "idleSlots": 2,
            "unrelatedClaims": 1
        });
        println!("FABRIC_REPORT={report}");
    }
}

#[tokio::test]
#[ignore = "requires a disposable two-worker cluster and installs a pool allocation barrier"]
async fn all_namespaces() {
    tokio::time::timeout(Duration::from_secs(600), async {
        Cluster::install(Deployment::AllNamespaces)
            .await
            .exercise_tenants()
            .await;
    })
    .await
    .unwrap();
}
