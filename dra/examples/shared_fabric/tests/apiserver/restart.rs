//! Restart at committed boundaries without racing the controller's poll timer.
use tokio::process;

use super::*;

pub(super) const EXECUTABLE: &str = "controller-test";
const ROLE: &str = "FABRIC_TEST_CONTROLLER_ROLE";
const EXIT_AFTER_PASS: i32 = 86;

#[tokio::test]
#[ignore = "child of the isolated Kubernetes 1.38 test"]
async fn one_pass() -> Result<()> {
    let mode = match env::var(ROLE)?.as_str() {
        "controller" => NodeOperations::Required,
        "controller-only" => NodeOperations::SkipAll,
        other => panic!("unexpected controller role {other}"),
    };
    let config = kube::config::Kubeconfig::read_from("fixture.conf")?;
    let config = kube::Config::from_custom_kubeconfig(config, &default()).await?;
    assert_eq!(config.cluster_url.scheme_str(), Some("https"));
    assert_eq!(config.cluster_url.host(), Some("127.0.0.1"));
    let client = kube::Client::try_from(config)?;
    let layout = Layout::new(Deployment::Single, mode)?;
    layout.verified(&client).await?;
    layout
        .pool
        .publisher(client.clone(), layout.writer, island())?
        .publish_once()
        .await?;
    layout.reconcile(&client).await?;
    // Skip destructors. A successful test harness exit would also be possible
    // with a misspelled filter, so the parent requires this specific code.
    std::process::exit(EXIT_AFTER_PASS)
}

pub(super) struct Controller<'a> {
    pub(super) dir: &'a Utf8Path,
    pub(super) mode: NodeOperations,
}

impl Controller<'_> {
    async fn pass(&self) -> Result<()> {
        let role = match self.mode {
            NodeOperations::Required => "controller",
            NodeOperations::SkipAll => "controller-only",
            other => panic!("untested node policy {other:?}"),
        };
        let status = process::Command::new(self.dir.join(EXECUTABLE))
            .args([
                "--ignored",
                "--exact",
                "tests::apiserver::restart::one_pass",
            ])
            .current_dir(self.dir)
            .env_clear()
            .env(ROLE, role)
            .kill_on_drop(true)
            .status()
            .await?;
        assert_eq!(
            status.code(),
            Some(EXIT_AFTER_PASS),
            "{role} exited with {status}"
        );
        Ok(())
    }

    pub(super) async fn acquire(
        &self,
        client: &kube::Client,
        fabric: &FabricSlot,
        pod: &resourcev1::ResourceClaimConsumerReference,
        allocated: &resourcev1::ResourceClaim,
    ) -> Result<String> {
        let claims = client.resource_claims(NAMESPACE);
        let maps = client.config_maps(backend::SYSTEM);
        let uid = allocated.uid().unwrap();
        let worker = Worker::new(client)?;
        assert_unbound_event(
            client,
            pod,
            "BindingConditionsPending",
            "waiting for binding conditions",
        )
        .await?;

        // Reservation is durable before the claim carries the epoch.
        self.pass().await?;
        let reserved = Backend::read(client, SINGLE, fabric).await?;
        let State::Pending { owner, revision } = reserved.state() else {
            panic!("missing pending reservation");
        };
        assert!(owner.matches(allocated));
        assert_eq!(
            Some(revision),
            allocated.metadata().resource_version.as_ref()
        );
        assert_eq!(
            claims.get("shared").await?.resource_version(),
            allocated.resource_version()
        );

        // A new process must mark that same acquisition without reserving again.
        self.pass().await?;
        assert_eq!(
            maps.get(SINGLE.name).await?.resource_version(),
            reserved.map.resource_version()
        );
        let pending = claims.get("shared").await?;
        assert_eq!(pending.uid(), allocated.uid());
        let [device] = pending.device_statuses().unwrap() else {
            panic!("expected one pending status");
        };
        assert_eq!(
            device.data.as_ref().unwrap().0,
            json::json!({
                "fabricID": uid,
                "allocationEpoch": reserved.epoch()
            })
        );
        let conditions = device.conditions.as_deref().unwrap();
        for name in [READY, FAILED] {
            assert!(
                conditions
                    .iter()
                    .any(|c| c.type_ == name && c.status == "False")
            );
        }
        let epoch = conflict_at_activation(client, fabric).await?;
        assert_eq!(epoch, reserved.epoch());
        worker
            .reject_prepare(&uid, "device unavailable: no ready fabric")
            .await?;

        // Activation alone cannot authorize a bind or a node attachment.
        self.pass().await?;
        let active = Backend::read(client, SINGLE, fabric).await?;
        assert!(matches!(active.state(), State::Active(current) if current == owner));
        assert_eq!(active.epoch(), epoch);
        assert_eq!(
            claims.get("shared").await?.resource_version(),
            pending.resource_version()
        );
        assert_unbound(client, pod).await?;
        worker
            .reject_prepare(&uid, "device unavailable: no ready fabric")
            .await?;

        // Recover publication, then prove the next startup is a no-op.
        self.pass().await?;
        let ready = claims.get("shared").await?;
        assert!(fabric.ready(&ready, &active)?);
        self.pass().await?;
        assert_eq!(
            claims.get("shared").await?.resource_version(),
            ready.resource_version()
        );
        assert_eq!(
            maps.get(SINGLE.name).await?.resource_version(),
            active.map.resource_version()
        );
        Ok(epoch)
    }
}
