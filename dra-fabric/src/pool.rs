use super::*;

pub(super) mod access;
#[cfg(test)]
mod retirement;

/// One fixed set of independent devices behind the same access policy.
/// Publish and retire the whole pool using a dedicated, stable writer ID.
#[derive(Clone, Debug)]
pub struct FabricPool {
    slots: BTreeMap<DeviceName, FabricSlot>,
}

impl From<FabricSlot> for FabricPool {
    fn from(slot: FabricSlot) -> Self {
        Self {
            slots: BTreeMap::from([(slot.device.clone(), slot)]),
        }
    }
}

impl FabricPool {
    /// Configure the exclusive devices Kubernetes can choose for a claim.
    ///
    /// # Errors
    /// Rejects an empty set, duplicate devices, an invalid namespace or an empty request.
    pub fn new(
        driver: DriverName,
        pool: PoolName,
        devices: impl IntoIterator<Item = DeviceName>,
        namespace: impl Into<String>,
        request: impl Into<String>,
        operations: NodeOperations,
    ) -> io::Result<Self> {
        Self::configured(
            driver,
            pool,
            devices,
            Namespaces::dedicated(namespace)?,
            request,
            operations,
        )
    }

    /// Serve valid claims from any namespace. Requires cluster-wide claim visibility,
    /// admission controls and guarded retirement under an allocation barrier.
    ///
    /// # Errors
    /// Rejects an empty set, duplicate devices or an empty request.
    pub fn for_all_namespaces(
        driver: DriverName,
        pool: PoolName,
        devices: impl IntoIterator<Item = DeviceName>,
        request: impl Into<String>,
        operations: NodeOperations,
    ) -> io::Result<Self> {
        Self::configured(driver, pool, devices, Namespaces::All, request, operations)
    }

    fn configured(
        driver: DriverName,
        pool: PoolName,
        devices: impl IntoIterator<Item = DeviceName>,
        namespaces: Namespaces,
        request: impl Into<String>,
        operations: NodeOperations,
    ) -> io::Result<Self> {
        let mut devices = devices.into_iter();
        let first = devices
            .next()
            .ok_or_else(|| io::Error::other("empty fabric pool"))?;
        let slot = FabricSlot::configured(driver, pool, first, namespaces, request, operations)?;
        let mut slots = BTreeMap::new();
        for device in devices {
            if device == slot.device || slots.contains_key(&device) {
                return Err(io::Error::other(format!(
                    "duplicate fabric device {device}"
                )));
            }
            slots.insert(
                device.clone(),
                FabricSlot {
                    device,
                    churn: default(),
                    ..slot.clone()
                },
            );
        }
        slots.insert(slot.device.clone(), slot);
        Ok(Self { slots })
    }

    #[expect(
        clippy::expect_used,
        reason = "both constructors require a slot and membership is immutable"
    )]
    fn first(&self) -> &FabricSlot {
        self.slots.values().next().expect("nonempty fabric pool")
    }

    /// Permit an additional dedicated workload namespace on every slot.
    /// Configure the same namespaces on the controller, nodes and retirement job.
    ///
    /// # Errors
    /// Rejects invalid or duplicate namespace names and all-namespace configurations.
    pub fn with_namespace(mut self, namespace: impl Into<String>) -> io::Result<Self> {
        let name = NamespaceName::try_from(namespace.into()).map_err(io::Error::other)?;
        for slot in self.slots.values_mut() {
            slot.add_namespace(name.clone())?;
        }
        Ok(self)
    }

    /// Device identities in stable publication order.
    pub fn devices(&self) -> impl Iterator<Item = &DeviceName> {
        self.slots.keys()
    }

    /// Resolve a scheduler-selected device for allocation and readiness checks.
    /// Use the pool for publication, reconciliation and withdrawal.
    #[must_use]
    pub fn slot(&self, device: &str) -> Option<&FabricSlot> {
        self.slots.get(device)
    }

    /// Create the sole publisher for the complete inventory, including occupied slots.
    ///
    /// # Errors
    /// Rejects invalid publication settings and unsupported node policies.
    pub fn publisher(
        &self,
        client: kube::Client,
        writer: impl Into<String>,
        access: ClusterAccess,
    ) -> kube::Result<ResourceSlicePublisher> {
        self.first()
            .publish_devices(client, writer, access, self.devices().cloned())
    }

    fn check_devices<T>(&self, records: &BTreeMap<DeviceName, T>) -> io::Result<()> {
        if !self.devices().eq(records.keys()) {
            return Err(io::Error::other(
                "backend devices do not match the fabric pool",
            ));
        }
        Ok(())
    }

    /// Reconcile one complete claim list against fresh per-device observations.
    /// Supply each device's read result, including errors. The backend must
    /// authenticate the device binding and bound the duration of its operations.
    /// Each slot makes at most one conditional change. Retry from fresh reads.
    ///
    /// # Errors
    /// Returns a list or configuration error before writes. Slot failures are
    /// reported together after attempting all independently safe transitions.
    pub async fn reconcile<S: FabricSnapshot>(
        &self,
        client: &kube::Client,
        mut observations: BTreeMap<DeviceName, io::Result<S>>,
    ) -> io::Result<()> {
        self.check_devices(&observations)?;
        // Freeze the ownership decision before consuming any snapshot. Even
        // a successful release must be observed again before a UID can move.
        let mut owners = BTreeMap::new();
        let mut complete = true;
        for (device, observed) in &mut observations {
            if let Ok(snapshot) = observed
                && let Err(error) = self.slots[device].validate_snapshot(snapshot)
            {
                *observed = Err(error);
            }
            match observed {
                Ok(snapshot) => match snapshot.state() {
                    State::Idle => {}
                    State::Active(owner) | State::Pending { owner, .. } => {
                        *owners.entry(owner.uid.clone()).or_insert(0) += 1;
                    }
                },
                Err(_) => complete = false,
            }
        }
        let claims = self.first().claims(client).await?;
        let mut failures = Vec::new();
        for (device, observed) in observations {
            let result = async {
                let snapshot = observed?;
                let can_activate = complete
                    && matches!(
                        snapshot.state(),
                        State::Pending { owner, .. } if owners.get(&owner.uid) == Some(&1)
                    );
                self.slots[&device]
                    .transition(client, snapshot, &claims, can_activate)
                    .await
            }
            .await;
            if let Err(error) = result {
                failures.push(format!("{device}: {error}"));
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(io::Error::other(failures.join("; ")))
        }
    }

    /// Check that no claims remain after stopping submissions and publication.
    ///
    /// # Errors
    /// Fails on an incomplete list, API error, a remaining claim in a
    /// configured namespace or an outside allocation in this pool.
    pub async fn ensure_drained(&self, client: &kube::Client) -> io::Result<()> {
        self.first().ensure_drained(client).await
    }

    /// Retire an all-namespace pool under continuous external allocation exclusion.
    ///
    /// Stop competing writers and drain consumers first. Supply the entire original
    /// pool and its dedicated writer ID. Empty publication removes every slice
    /// belonging to this driver and writer. For a standalone slot use `Self::from(slot)`.
    ///
    /// `check_barrier` must verify that new, pending and in-flight allocations
    /// cannot commit. Hold that protection through verified inventory removal,
    /// including cancellation and recovery. The claim lists cannot provide it.
    ///
    /// `read` must authenticate every record, reject replacement across reads
    /// and return Idle only after confirming effective revocation. Conditional
    /// release must compare the original backend identity and revision.
    ///
    /// # Errors
    /// Stops on incomplete evidence, any pool allocation, loss of exclusion or
    /// a failed operation. Earlier releases may have committed. Retry the whole
    /// procedure under exclusion with fresh evidence.
    pub async fn retire_all_namespaces<S: FabricSnapshot>(
        &self,
        client: &kube::Client,
        writer: impl Into<String>,
        mut check_barrier: impl AsyncFnMut() -> io::Result<()>,
        mut read: impl AsyncFnMut() -> io::Result<BTreeMap<DeviceName, S>>,
    ) -> io::Result<()> {
        let slot = self.first();
        if !matches!(slot.namespaces, Namespaces::All) {
            return Err(io::Error::other(
                "dedicated namespaces require a full drain",
            ));
        }
        let publisher = slot.retirement_publisher(client.clone(), writer)?;
        check_barrier().await?;
        let records = read().await?;
        self.check_devices(&records)?;
        for (device, snapshot) in &records {
            self.slots[device].validate_snapshot(snapshot)?;
        }
        slot.ensure_unallocated(client).await?;
        for snapshot in records.into_values() {
            check_barrier().await?;
            snapshot.release().await?;
        }

        let idle = read().await?;
        self.check_idle(&idle)?;
        slot.ensure_unallocated(client).await?;
        check_barrier().await?;
        publisher.publish_once().await.map_err(io::Error::other)
    }

    fn check_idle<S: FabricSnapshot>(&self, snapshots: &BTreeMap<DeviceName, S>) -> io::Result<()> {
        self.check_devices(snapshots)?;
        if snapshots.values().any(|s| s.state() != &State::Idle) {
            return Err(io::Error::other("fabric pool is no longer idle"));
        }
        Ok(())
    }

    /// Retire the writer's inventory after releasing all residual owners.
    /// Reread every backend before calling. The claim list is checked again.
    ///
    /// # Errors
    /// Refuses incomplete or non-idle inventory and propagates withdrawal failures.
    pub async fn withdraw<S: FabricSnapshot>(
        &self,
        client: kube::Client,
        writer: impl Into<String>,
        snapshots: &BTreeMap<DeviceName, S>,
    ) -> io::Result<()> {
        self.check_idle(snapshots)?;
        self.first().withdraw_inventory(client, writer).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool(names: &[&str]) -> io::Result<FabricPool> {
        FabricPool::new(
            "fabric.example.com".parse().unwrap(),
            "island".parse().unwrap(),
            names.iter().map(|n| n.parse().unwrap()),
            "work",
            "fabric",
            NodeOperations::Required,
        )
    }

    #[test]
    fn access_requires_the_exact_device_set_and_valid_uids() {
        let pool = pool(&["a", "b"]).unwrap();
        let mut slots = BTreeMap::from([("a".parse().unwrap(), MemberAccess::<u8>::Inactive)]);
        let plan = |slots: &BTreeMap<_, _>| pool.plan_access(slots, Admission::AllowAdditions);
        assert!(plan(&slots).is_err());
        slots.insert("b".parse().unwrap(), MemberAccess::Inactive);
        assert!(plan(&slots).unwrap().is_empty());
        slots.insert("c".parse().unwrap(), MemberAccess::Inactive);
        assert!(plan(&slots).is_err());
        slots.remove("c");
        let invalid = BTreeMap::from([(String::new(), 1)]);
        let empty = BTreeMap::new();
        for (eligible, current) in [(&invalid, &empty), (&empty, &invalid)] {
            slots.insert(
                "a".parse().unwrap(),
                MemberAccess::Confirmed { eligible, current },
            );
            assert!(plan(&slots).is_err());
        }
    }

    #[test]
    fn replacement_and_rotation_remove_before_pool_wide_additions() {
        let pool = pool(&["a", "b"]).unwrap();
        let a = "a".parse::<DeviceName>().unwrap();
        let b = "b".parse::<DeviceName>().unwrap();
        let old = BTreeMap::from([("old".into(), 1), ("rotate".into(), 2), ("stay".into(), 3)]);
        let retained = BTreeMap::from([("stay".into(), 3)]);
        let next = BTreeMap::from([("new".into(), 1), ("rotate".into(), 4), ("stay".into(), 3)]);
        let empty = BTreeMap::new();
        let peer = BTreeMap::from([("peer".into(), 5)]);
        let plan = |first, second, admission| {
            let slots = BTreeMap::from([
                (
                    b.clone(),
                    MemberAccess::Confirmed {
                        eligible: &peer,
                        current: second,
                    },
                ),
                (a.clone(), first),
            ]);
            pool.plan_access(&slots, admission).unwrap()
        };
        let confirmed = |current| MemberAccess::Confirmed {
            eligible: &next,
            current,
        };
        let allow = Admission::AllowAdditions;
        for mode in [allow, Admission::RemovalsOnly] {
            assert_eq!(
                plan(confirmed(&old), &empty, mode),
                BTreeMap::from([(a.clone(), retained.clone())])
            );
        }
        assert!(plan(MemberAccess::Awaiting { eligible: &next }, &empty, allow).is_empty());
        assert!(plan(confirmed(&retained), &empty, Admission::RemovalsOnly).is_empty());
        assert_eq!(
            plan(confirmed(&retained), &empty, allow),
            BTreeMap::from([(a.clone(), next.clone()), (b.clone(), peer.clone())])
        );
        assert!(plan(confirmed(&next), &peer, allow).is_empty());
        assert_eq!(
            plan(
                MemberAccess::Confirmed {
                    eligible: &empty,
                    current: &next
                },
                &peer,
                allow
            )[&a],
            empty
        );
    }

    #[test]
    fn duplicate_access_is_excluded_even_on_an_unconfirmed_peer() {
        let pool = pool(&["a", "b"]).unwrap();
        let a = "a".parse::<DeviceName>().unwrap();
        let current = BTreeMap::from([("one".into(), 1), ("two".into(), 2), ("stay".into(), 3)]);
        let mut eligible = current.clone();
        eligible.insert("another".into(), 1);
        let conflicting = BTreeMap::from([("peer".into(), 2)]);
        let empty = BTreeMap::new();
        let retained = BTreeMap::from([("stay".into(), 3)]);
        for peer in [
            MemberAccess::Awaiting {
                eligible: &conflicting,
            },
            MemberAccess::Confirmed {
                eligible: &conflicting,
                current: &empty,
            },
        ] {
            let slots = BTreeMap::from([
                (
                    a.clone(),
                    MemberAccess::Confirmed {
                        eligible: &eligible,
                        current: &current,
                    },
                ),
                ("b".parse().unwrap(), peer),
            ]);
            assert_eq!(
                pool.plan_access(&slots, Admission::AllowAdditions).unwrap(),
                BTreeMap::from([(a.clone(), retained.clone())])
            );
        }
    }

    #[test]
    fn namespaces_are_explicit_and_common_to_all_slots() {
        let original = pool(&["a", "b"]).unwrap();
        for invalid in ["", "*", "work", "other.team", "Other", "../work"] {
            assert!(original.clone().with_namespace(invalid).is_err());
        }
        let expanded = original.with_namespace("second").unwrap();
        for slot in expanded.slots.values() {
            assert!(slot.permits("work"));
            assert!(slot.permits("second"));
            assert!(!slot.permits("third"));
        }
    }

    #[test]
    fn cluster_scope_checks_names_and_preserves_owner_identity() {
        let pool = FabricPool::for_all_namespaces(
            "fabric.example.com".parse().unwrap(),
            "island".parse().unwrap(),
            ["a", "b"].map(|device| device.parse().unwrap()),
            "fabric",
            NodeOperations::Required,
        )
        .unwrap();
        assert!(pool.clone().with_namespace("team").is_err());
        let standalone = FabricSlot::for_all_namespaces(
            pool.first().driver.clone(),
            pool.first().pool.clone(),
            "c".parse().unwrap(),
            "fabric",
            NodeOperations::Required,
        )
        .unwrap();
        assert!(standalone.clone().with_namespace("team").is_err());
        let single = FabricPool::from(standalone);
        for slot in pool.slots.values().chain(single.slots.values()) {
            let raw = json::json!({
                "Active": {
                    "namespace": "team-1",
                    "name": "shared",
                    "uid": "original"
                }
            });
            let active = json::from_value::<State>(raw.clone()).unwrap();
            assert_eq!(json::to_value(&active).unwrap(), raw);
            slot.validate_state(&active).unwrap();
            assert!(active.validate("team-2").is_err());
            let State::Active(mut owner) = active else {
                unreachable!()
            };
            assert!(
                slot.validate_state(&State::Pending {
                    owner: owner.clone(),
                    revision: String::new(),
                })
                .is_err()
            );
            for invalid in ["", "*", "team.two", "Bad", "../invalid"] {
                assert!(!slot.permits(invalid));
                owner.namespace = invalid.into();
                assert!(slot.validate_state(&State::Active(owner.clone())).is_err());
            }
            owner.namespace = "team-2".into();
            owner.uid.clear();
            assert!(slot.validate_state(&State::Active(owner)).is_err());
        }
    }

    #[test]
    fn claim_churn_is_local_to_the_device() {
        let pool = pool(&["a", "b"]).unwrap();
        let a = pool.slot("a").unwrap();
        let b = pool.slot("b").unwrap();
        assert_eq!(a.churn.lock().invalidated("uid", "1"), None);
        assert_eq!(b.churn.lock().invalidated("uid", "2"), None);
        assert_eq!(a.churn.lock().invalidated("uid", "3"), Some(2));
    }

    #[test]
    fn devices_form_a_nonempty_ordered_set() {
        assert!(pool(&[]).is_err());
        assert!(pool(&["a", "b", "a"]).is_err());
        assert!(pool(&["a", "b", "b"]).is_err());
        let pool = pool(&["b", "a"]).unwrap();
        assert!(pool.devices().map(DeviceName::as_str).eq(["a", "b"]));
        assert_eq!(pool.slot("b").unwrap().device.as_str(), "b");
        assert!(pool.slot("c").is_none());
    }
}
