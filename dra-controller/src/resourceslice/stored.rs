//! Detect successful writes that lost scheduling constraints.

use tokio::time::Instant;

use super::*;

// Only the first failed write per pool needs to be remembered. Never use
// the lossy response as the backend's desired inventory.
pub(super) struct DroppedFields {
    name: String,
    desired: resourcev1::ResourceSliceSpec,
    stored: resourcev1::ResourceSlice,
    fields: String,
    checked: Instant,
}

impl DroppedFields {
    pub(super) fn detect(
        name: String,
        mut desired: resourcev1::ResourceSliceSpec,
        mut stored: resourcev1::ResourceSlice,
    ) -> Option<Self> {
        if desired == stored.spec {
            return None;
        }
        if let Some(devices) = desired.devices {
            desired.devices = Some(preserve_taint_times(devices, [&stored]));
        }
        desired = canonicalize_slice_spec(desired);
        stored.spec = canonicalize_slice_spec(stored.spec);
        if desired == stored.spec {
            return None;
        }
        let fields = changed_fields(&desired, &stored.spec);
        // Compare against the next inventory before assigning its generation.
        desired.pool.generation = 0;
        Some(Self {
            name,
            desired,
            stored,
            fields,
            checked: Instant::now(),
        })
    }

    pub(super) fn error(&self, pool: &PoolName) -> kube::Error {
        invalid_pool_error(
            pool,
            &format!(
                "failed because the API server dropped or changed {} on ResourceSlice {}",
                self.fields, self.name
            ),
        )
    }

    fn retry_target<'a>(
        &self,
        desired: &'a [(String, resourcev1::ResourceSlice)],
        existing: &'a BTreeMap<String, resourcev1::ResourceSlice>,
    ) -> Option<(&'a resourcev1::ResourceSlice, &'a resourcev1::ResourceSlice)> {
        let current = existing.get(&self.name)?;
        let (_, wanted) = desired.iter().find(|(name, _)| *name == self.name)?;
        if self.stored.metadata().uid != current.metadata().uid
            || self.stored.metadata().resource_version != current.metadata().resource_version
            || self.stored.spec != canonicalize_slice_spec(current.spec.clone())
            || self.desired != canonicalize_slice_spec(wanted.spec.clone())
        {
            return None;
        }
        Some((wanted, current))
    }
}

impl ResourceSlicePublisher {
    pub(super) async fn check_previous_write(
        &self,
        api: &api::Api<resourcev1::ResourceSlice>,
        pool: &PoolName,
        desired: &[(String, resourcev1::ResourceSlice)],
        existing: &BTreeMap<String, resourcev1::ResourceSlice>,
        generation: i64,
    ) -> kube::Result<()> {
        let (name, probe) = {
            let mut failures = self.dropped_fields.lock();
            let Some(failure) = failures.get_mut(pool) else {
                return Ok(());
            };
            let Some((wanted, current)) = failure.retry_target(desired, existing) else {
                failures.remove(pool);
                return Ok(());
            };
            if failure.checked.elapsed() < self.retry_max_delay {
                return Err(failure.error(pool));
            }
            failure.checked = Instant::now();
            let mut probe = wanted.clone();
            self.scope
                .prepare_replacement(&mut probe, current.metadata().clone())?;
            probe.spec.pool.generation = generation;
            (failure.name.clone(), probe)
        };

        // Feature gates can change without touching the stored object.
        // Test support without persisting another incomplete generation.
        let params = api::PostParams {
            dry_run: true,
            ..default()
        };
        let result = api.replace(&name, &params, &probe).await?;
        self.scope.verify_stored_owner(pool, &name, &result)?;
        if let Some(dropped) = DroppedFields::detect(name, probe.spec, result) {
            return Err(dropped.error(pool));
        }
        self.dropped_fields.lock().remove(pool);
        Ok(())
    }
}

fn changed_fields(
    desired: &resourcev1::ResourceSliceSpec,
    stored: &resourcev1::ResourceSliceSpec,
) -> String {
    let mut fields = BTreeSet::new();
    k8s_openapi::k8s_if_ge_1_37! {
        if desired.skip_node_operations != stored.skip_node_operations {
            fields.insert("spec.skipNodeOperations");
        }
    }
    if desired.node_selector != stored.node_selector {
        fields.insert("spec.nodeSelector");
    }
    if desired.all_nodes != stored.all_nodes {
        fields.insert("spec.allNodes");
    }
    if desired.shared_counters != stored.shared_counters {
        fields.insert("spec.sharedCounters");
    }
    let wanted = desired.devices.as_deref().unwrap_or_default();
    let actual = stored.devices.as_deref().unwrap_or_default();
    if wanted.len() != actual.len() {
        fields.insert("spec.devices");
    }
    for (want, got) in wanted.iter().zip(actual) {
        if want.name != got.name {
            fields.insert("spec.devices");
            continue;
        }
        for (changed, path) in [
            (want.attributes != got.attributes, "spec.devices.attributes"),
            (want.capacity != got.capacity, "spec.devices.capacity"),
            (want.taints != got.taints, "spec.devices.taints"),
            (
                want.consumes_counters != got.consumes_counters,
                "spec.devices.consumesCounters",
            ),
            (
                want.binding_conditions != got.binding_conditions,
                "spec.devices.bindingConditions",
            ),
            (
                want.binding_failure_conditions != got.binding_failure_conditions,
                "spec.devices.bindingFailureConditions",
            ),
            (
                want.binds_to_node != got.binds_to_node,
                "spec.devices.bindsToNode",
            ),
        ] {
            if changed {
                fields.insert(path);
            }
        }
    }
    if fields.is_empty() {
        fields.insert("spec");
    }
    fields.into_iter().collect::<Vec<_>>().join(", ")
}
