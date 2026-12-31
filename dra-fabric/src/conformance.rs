//! Destructive, opt-in checks for one exclusive, disposable backend slot.
//!
//! Stop other writers and keep the slot out of Kubernetes inventory. Use
//! bounded calls and fresh authenticated reads, reopening clients to exercise
//! recovery. On failure inspect the fixture before reclaiming it. The suite
//! never attempts unconditional cleanup after a possibly committed operation.

use super::*;

/// Test hooks for one worker. Use the real conditional device operations.
/// No independent drain confirmation may be present during UID-only cleanup.
#[async_trait]
pub trait Node: Sync {
    /// Attach or recover the same endpoint and return its stable identity.
    async fn attach(&self, binding: &FabricAttachment) -> io::Result<String>;

    /// Independently inspect the local endpoint, including after revocation.
    /// Report duplicate or inconsistent endpoints as errors.
    async fn endpoint(&self, binding: &FabricAttachment) -> io::Result<Option<String>>;

    /// Replay cleanup with only the claim identity available to the kubelet.
    async fn unprepare(&self, owner: &Owner) -> io::Result<()>;

    /// Remove this exact generation with the fixture's verified drain evidence.
    /// Replaying an already completed removal must be safe.
    async fn detach(&self, binding: &FabricAttachment, endpoint: &str) -> io::Result<()>;
}

fn require(ok: bool, message: &'static str) -> io::Result<()> {
    if ok {
        Ok(())
    } else {
        Err(io::Error::other(message))
    }
}

fn rejected<T>(
    result: io::Result<T>,
    fenced: &impl Fn(&io::Error) -> bool,
    message: &'static str,
) -> io::Result<()> {
    match result {
        Err(error) if fenced(&error) => Ok(()),
        Err(error) => Err(error),
        Ok(_) => Err(io::Error::other(message)),
    }
}

async fn check_worker(
    worker: &dyn Node,
    binding: &FabricAttachment,
    previous: Option<(FabricAttachment, String)>,
    fenced: &impl Fn(&io::Error) -> bool,
) -> io::Result<String> {
    if let Some((old, _)) = &previous {
        // Try before installing the replacement. A busy endpoint alone must
        // not be what prevents an old request from succeeding.
        rejected(worker.attach(old).await, fenced, "accepted stale attach")?;
        require(
            worker.endpoint(old).await?.is_none(),
            "stale attach recreated endpoint",
        )?;
    }
    let handle = worker.attach(binding).await?;
    require(
        !handle.is_empty() && worker.endpoint(binding).await?.as_ref() == Some(&handle),
        "attach did not establish endpoint",
    )?;
    require(
        worker.attach(binding).await? == handle,
        "attach retry changed endpoint",
    )?;
    if let Some((old, old_handle)) = previous {
        if old.owner == binding.owner {
            rejected(
                worker.unprepare(&old.owner).await,
                fenced,
                "accepted ambiguous unprepare",
            )?;
        }
        // A stale removal can be acknowledged as already complete or fenced.
        if let Err(error) = worker.detach(&old, &old_handle).await
            && !fenced(&error)
        {
            return Err(error);
        }
    }
    require(
        worker.endpoint(binding).await?.as_ref() == Some(&handle),
        "replacement endpoint missing or changed",
    )?;
    Ok(handle)
}

/// Exercise cancellation, same-UID reacquisition and transfer to another UID.
///
/// Supply two distinct test owners permitted by the slot. Each call to
/// `read` must return a fresh, revision-bound snapshot of that exact device.
/// `fenced` must recognize only definitive stale or ambiguous operation
/// rejections. Timeouts and unavailable evidence must fail the check.
/// `probe` tests effective access for the supplied binding, independently of
/// the ownership record. Return an error if the result is unknown.
///
/// Pass a [`Node`] for required operations and `None` for controller-only
/// provisioning. See the [runnable fixture](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/dra-fabric/examples/conformance.rs).
///
/// # Errors
/// Fails before writing on invalid configuration or a busy slot. Stops at the
/// first unexpected result, changed ownership, failed probe or backend error.
/// Successful completion leaves the slot idle and test endpoints removed.
pub async fn check<S: FabricSnapshot>(
    slot: &FabricSlot,
    [first, second]: [&Owner; 2],
    read: impl AsyncFn() -> io::Result<S>,
    fenced: impl Fn(&io::Error) -> bool,
    probe: impl AsyncFn(&FabricAttachment) -> io::Result<bool>,
    node: Option<&dyn Node>,
) -> io::Result<()> {
    require(
        matches!(
            (slot.operations, node),
            (NodeOperations::Required, Some(_)) | (NodeOperations::SkipAll, None)
        ),
        "worker does not match slot policy",
    )?;
    require(first.uid != second.uid, "two distinct claim UIDs required")?;
    for owner in [first, second] {
        slot.validate_state(&State::Active(owner.clone()))?;
    }

    let idle = async || {
        let snapshot = read().await?;
        require(snapshot.state() == &State::Idle, "expected an idle slot")?;
        Ok::<_, io::Error>(snapshot)
    };
    idle().await?.release().await?;
    let mut delayed_reserve = Some(idle().await?);
    let mut retired = Vec::<FabricAttachment>::new();
    let check_retired = async |bindings: &[FabricAttachment]| {
        for old in bindings {
            require(!probe(old).await?, "retired binding regained access")?;
        }
        Ok::<_, io::Error>(())
    };
    let mut delayed_activate: Option<S> = None;
    let mut delayed_release: Option<S> = None;
    let mut cleanup = None;
    for (owner, revision) in [(first, "1"), (first, "2"), (first, "3"), (second, "4")] {
        let competing = idle().await?;
        idle()
            .await?
            .reserve(owner.clone(), revision.into())
            .await?;
        let pending = State::Pending {
            owner: owner.clone(),
            revision: revision.into(),
        };
        let snapshot = read().await?;
        slot.validate_snapshot(&snapshot)?;
        require(
            snapshot.state() == &pending,
            "reservation owner or revision changed",
        )?;
        let binding = FabricAttachment {
            driver: slot.driver.clone(),
            pool: slot.pool.clone(),
            device: slot.device.clone(),
            owner: owner.clone(),
            epoch: snapshot.epoch().into(),
        };
        require(
            retired.iter().all(|old| old.epoch != binding.epoch),
            "reused allocation epoch",
        )?;
        let observe = async |expected: &State| {
            let fresh = read().await?;
            require(
                fresh.state() == expected && fresh.epoch() == binding.epoch,
                "backend state or epoch changed",
            )?;
            Ok::<_, io::Error>(fresh)
        };
        let other = if owner == first { second } else { first };
        rejected(
            competing.reserve(other.clone(), "6".into()).await,
            &fenced,
            "accepted competing reservation",
        )?;
        observe(&pending).await?;
        if let Some(old) = delayed_activate.take() {
            rejected(old.activate().await, &fenced, "accepted stale activation")?;
        }
        let current = observe(&pending).await?;
        require(!probe(&binding).await?, "pending binding has access")?;
        for old in &retired {
            require(!probe(old).await?, "stale activation restored access")?;
        }
        delayed_activate = Some(snapshot);
        if let Some(delayed_reserve) = delayed_reserve.take() {
            // Cancel the first reservation. Even an Idle -> Idle round trip
            // must invalidate the original reserve operation.
            current.release().await?;
            idle().await?;
            rejected(
                delayed_reserve.reserve(second.clone(), "5".into()).await,
                &fenced,
                "accepted stale reservation",
            )?;
        } else {
            current.activate().await?;
            let active = State::Active(owner.clone());
            let snapshot = observe(&active).await?;
            if let Some(old) = delayed_release.take() {
                rejected(old.release().await, &fenced, "accepted stale release")?;
                observe(&active).await?;
            }
            if let Some(worker) = node {
                let handle = check_worker(worker, &binding, cleanup.take(), &fenced).await?;
                cleanup = Some((binding.clone(), handle));
            }
            require(probe(&binding).await?, "active binding has no access")?;
            check_retired(&retired).await?;
            delayed_release = Some(snapshot);
            observe(&active).await?.release().await?;
        }
        idle().await?;
        require(!probe(&binding).await?, "release left effective access")?;
        check_retired(&retired).await?;
        if let (Some(worker), Some((old, handle))) = (node, &cleanup) {
            for _ in 0..2 {
                worker.detach(old, handle).await?;
                require(
                    worker.endpoint(old).await?.is_none(),
                    "detach left an endpoint",
                )?;
            }
        }
        retired.push(binding);
    }
    idle().await?;
    check_retired(&retired).await
}
