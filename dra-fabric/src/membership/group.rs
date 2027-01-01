//! Template claims reserved for a PodGroup instead of individual Pods.
use k8s_openapi::Resource as _;
use k8s_openapi::api::scheduling::v1beta1 as schedulingv1beta1;

use super::*;

/// Trusted identity of one workload replica and its template claim.
/// Pin the UID from the workload controller, including across retries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PodGroupPolicy<'a> {
    /// Namespace of the group, claim, parent and Pods.
    pub namespace: &'a str,
    /// Name of the standalone PodGroup.
    pub group: &'a str,
    /// Expected PodGroup UID.
    pub uid: &'a str,
    /// Local claim name shared by the PodGroup and each participating Pod.
    pub alias: &'a str,
    /// Required service account of every participant.
    pub service_account: &'a str,
    /// Allowed names or controller and index range.
    pub pods: PodSelection<'a>,
}

/// One group observation. Compare the entire value on a fresh read and
/// independently fence the backend revision before changing access.
#[derive(Debug, PartialEq)]
pub struct PodGroupMembership<T> {
    group: metav1::OwnerReference,
    claim: Owner,
    epoch: String,
    parent: Option<metav1::OwnerReference>,
    candidates: BTreeMap<String, PodCandidate>,
    members: BTreeMap<String, T>,
}

impl<T> PodGroupMembership<T> {
    /// Generated claim identity verified against the active allocation.
    #[must_use]
    pub fn claim(&self) -> &Owner {
        &self.claim
    }

    /// Planning evidence keyed by Pod UID. This includes unscheduled Pods.
    #[must_use]
    pub fn candidates(&self) -> &BTreeMap<String, PodCandidate> {
        &self.candidates
    }

    /// Bound, scheduled participants accepted by the projection, keyed by Pod UID.
    #[must_use]
    pub fn members(&self) -> &BTreeMap<String, T> {
        &self.members
    }
}

impl PodGroupPolicy<'_> {
    async fn read_group(
        self,
        client: &kube::Client,
    ) -> io::Result<Option<schedulingv1beta1::PodGroup>> {
        let version = schedulingv1beta1::PodGroup::API_VERSION;
        let discovery = client
            .list_api_group_resources(version)
            .await
            .map_err(io::Error::other)?;
        if discovery.group_version != version
            || !discovery.resources.iter().any(|r| {
                r.name == schedulingv1beta1::PodGroup::URL_PATH_SEGMENT
                    && r.kind == schedulingv1beta1::PodGroup::KIND
                    && r.namespaced
                    && r.verbs.iter().any(|v| v == "get")
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "PodGroup API unavailable",
            ));
        }
        client
            .namespaced_k::<schedulingv1beta1::PodGroup>(self.namespace)
            .get_opt(self.group)
            .await
            .map_err(io::Error::other)
    }

    fn template<'a>(self, group: &'a schedulingv1beta1::PodGroup, claim: &str) -> Option<&'a str> {
        let meta = group.metadata();
        if self.group.is_empty()
            || self.service_account.is_empty()
            || self.uid.is_empty()
            || self.alias.is_empty()
            || meta.namespace.as_deref() != Some(self.namespace)
            || meta.name.as_deref() != Some(self.group)
            || meta.uid.as_deref() != Some(self.uid)
            || meta.deletion_timestamp.is_some()
        {
            return None;
        }
        // Reject both repeated aliases and a second alias for this claim.
        let mut entries = group.spec.resource_claims.as_ref()?.iter().filter(|entry| {
            entry.name == self.alias || entry.resource_claim_name.as_deref() == Some(claim)
        });
        let entry = entries.next()?;
        if entries.next().is_some()
            || entry.name != self.alias
            || entry.resource_claim_name.is_some()
        {
            return None;
        }
        let mut statuses = group
            .status
            .as_ref()?
            .resource_claim_statuses
            .as_ref()?
            .iter()
            .filter(|status| {
                status.name == self.alias || status.resource_claim_name.as_deref() == Some(claim)
            });
        let status = statuses.next()?;
        if statuses.next().is_some()
            || status.name != self.alias
            || status.resource_claim_name.as_deref() != Some(claim)
        {
            return None;
        }
        entry
            .resource_claim_template_name
            .as_deref()
            .filter(|name| !name.is_empty())
    }

    fn reserved(self, claim: &resourcev1::ResourceClaim, group: &metav1::OwnerReference) -> bool {
        let Some([reservation]) = claim
            .status
            .as_ref()
            .and_then(|s| s.reserved_for.as_deref())
        else {
            return false;
        };
        controlled_by(claim.owner_references(), group)
            && claim
                .annotations()
                .get("resource.kubernetes.io/pod-claim-name")
                .map(String::as_str)
                == Some(self.alias)
            && reservation.api_group.as_deref() == Some(schedulingv1beta1::PodGroup::GROUP)
            && reservation.resource == schedulingv1beta1::PodGroup::URL_PATH_SEGMENT
            && reservation.name == self.group
            && reservation.uid == self.uid
    }

    /// Observe a generated fabric claim and its scheduling group with 1.37 bindings.
    ///
    /// Returns `None` unless the pinned group owns and reserves the active,
    /// Ready claim. Only scheduled Pods with all claim names resolved reach
    /// `project`. Keep it free of side effects and revalidate before granting.
    ///
    /// # Errors
    /// Discard the observation on discovery, read, incomplete list or slot
    /// validation errors. Enable GenericWorkload and DRAWorkloadResourceClaims.
    pub async fn observe<T>(
        self,
        client: &kube::Client,
        slot: &FabricSlot,
        snapshot: &impl FabricSnapshot,
        policy: PodClaimPolicy,
        project: impl Fn(&corev1::Pod, &BTreeMap<String, PodClaim>) -> Option<T>,
    ) -> io::Result<Option<PodGroupMembership<T>>> {
        slot.validate_snapshot(snapshot)?;
        let State::Active(owner) = snapshot.state() else {
            return Ok(None);
        };
        if owner.namespace != self.namespace {
            return Ok(None);
        }
        let Some(group) = self.read_group(client).await? else {
            return Ok(None);
        };
        let Some(template) = self.template(&group, &owner.name) else {
            return Ok(None);
        };
        let Some(claim) = client
            .resource_claims(self.namespace)
            .get_opt(&owner.name)
            .await
            .map_err(io::Error::other)?
        else {
            return Ok(None);
        };
        let controller = group
            .controller_owner_ref(&())
            .ok_or_else(|| io::Error::other("missing PodGroup UID"))?;
        if !self.reserved(&claim, &controller) || !slot.ready(&claim, snapshot)? {
            return Ok(None);
        }
        let parent = self.pods.parent(client, self.namespace).await?;
        if !matches!(self.pods, PodSelection::Named(_)) && parent.is_none() {
            return Ok(None);
        }
        let listed = client
            .pods(self.namespace)
            .list(&default())
            .await
            .map_err(io::Error::other)?;
        let selection = MembershipPolicy {
            namespace: self.namespace,
            claim: &owner.name,
            alias: self.alias,
            service_account: self.service_account,
            pods: self.pods,
        };
        let mut observation = PodGroupMembership {
            group: controller,
            claim: owner.clone(),
            epoch: snapshot.epoch().into(),
            parent,
            candidates: default(),
            members: default(),
        };
        observation.collect_pods(listed, selection, template, policy, project)?;
        Ok(Some(observation))
    }
}

impl<T> PodGroupMembership<T> {
    fn collect_pods(
        &mut self,
        listed: api::ObjectList<corev1::Pod>,
        selection: MembershipPolicy<'_>,
        template: &str,
        policy: PodClaimPolicy,
        project: impl Fn(&corev1::Pod, &BTreeMap<String, PodClaim>) -> Option<T>,
    ) -> io::Result<()> {
        if listed
            .metadata
            .continue_
            .is_some_and(|token| !token.is_empty())
            || listed
                .metadata
                .remaining_item_count
                .is_some_and(|remaining| remaining != 0)
        {
            return Err(io::Error::other("partial Pod list"));
        }
        let mut names = BTreeSet::new();
        let mut uids = BTreeSet::new();
        // Resolve competing attempts before invoking a projection. A waiting
        // attempt can invalidate a bound attempt at the same index.
        let mut attempts = BTreeMap::new();
        for pod in &listed.items {
            let Some(group) = pod.spec.as_ref().and_then(|s| s.scheduling_group.as_ref()) else {
                continue;
            };
            if group.pod_group_name.as_ref() != Some(&self.group.name) {
                continue;
            }
            let meta = pod.metadata();
            let (Some(name), Some(uid)) = (&meta.name, &meta.uid) else {
                return Err(io::Error::other("missing group Pod identity"));
            };
            if name.is_empty() || uid.is_empty() || !names.insert(name) || !uids.insert(uid) {
                return Err(io::Error::other("invalid or duplicate group Pod identity"));
            }
            let Some(index) = selection.pods.index(name) else {
                continue;
            };
            if !selection.eligible(pod)
                || self
                    .parent
                    .as_ref()
                    .is_some_and(|p| !selection.pods.controls(p, pod, index))
            {
                continue;
            }
            let Some(candidate) = selection
                .resolve_claims(pod, policy, Some(template))
                .and_then(|claims| PodCandidate::from_pod(pod, claims))
            else {
                continue;
            };
            attempts
                .entry(index)
                .and_modify(|a| *a = None)
                .or_insert(Some((uid, pod, candidate)));
        }
        for (uid, pod, candidate) in attempts.into_values().flatten() {
            let mut scheduled = pod
                .status
                .iter()
                .flat_map(|s| s.conditions.iter().flatten())
                .filter(|condition| condition.type_ == "PodScheduled");
            if matches!(candidate.binding, PodBinding::Bound { .. })
                && scheduled
                    .next()
                    .is_some_and(|condition| condition.status == "True")
                && scheduled.next().is_none()
                && candidate
                    .claims
                    .values()
                    .all(|claim| claim.name().is_some())
                && let Some(value) = project(pod, &candidate.claims)
            {
                self.members.insert(uid.clone(), value);
            }
            self.candidates.insert(uid.clone(), candidate);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
