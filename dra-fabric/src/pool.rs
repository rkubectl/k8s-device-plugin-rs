use super::*;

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
        let mut devices = devices.into_iter();
        let first = devices
            .next()
            .ok_or_else(|| io::Error::other("empty fabric pool"))?;
        let slot = FabricSlot::new(driver, pool, first, namespace, request, operations)?;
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
    /// Rejects invalid or duplicate namespace names.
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
        self.check_devices(snapshots)?;
        if snapshots.values().any(|s| s.state() != &State::Idle) {
            return Err(io::Error::other("fabric pool is no longer idle"));
        }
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
