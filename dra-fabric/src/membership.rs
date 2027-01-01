use k8s_openapi::api::apps::v1 as appsv1;
use k8s_openapi::api::batch::v1 as batchv1;
use k8s_openapi::api::core::v1 as corev1;
use kube::Resource as _;

use super::*;

k8s_openapi::k8s_if_ge_1_37! {
    pub(crate) mod group;
}

/// Allowed Pod names and, for managed Pods, the required live controller.
/// Limits are exclusive upper bounds on zero-based indexes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PodSelection<'a> {
    /// Exact names in policy order. No parent check.
    Named(&'a [&'a str]),
    /// Ordinal Pods of one apps/v1 StatefulSet.
    StatefulSet { name: &'a str, max_replicas: usize },
    /// Generated Pod names of one batch/v1 Indexed Job.
    IndexedJob { name: &'a str, completions: usize },
}

impl PodSelection<'_> {
    /// Maximum number of distinct indexes allowed by this selection.
    #[must_use]
    pub fn limit(self) -> usize {
        match self {
            Self::Named(names) => names.len(),
            Self::StatefulSet { max_replicas, .. } => max_replicas,
            Self::IndexedJob { completions, .. } => completions,
        }
    }

    /// Match a candidate name before reading the Pod. This alone proves no identity.
    #[must_use]
    pub fn index(self, name: &str) -> Option<usize> {
        let digits = match self {
            Self::Named(names) => return names.iter().position(|n| *n == name),
            Self::StatefulSet { name: set, .. } => name.strip_prefix(set)?.strip_prefix('-')?,
            Self::IndexedJob { name: job, .. } => {
                let suffix = name.strip_prefix(job)?.strip_prefix('-')?;
                let (index, random) = suffix.split_once('-')?;
                if random.is_empty()
                    || name.len() > 63
                    || !random
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                {
                    return None;
                }
                index
            }
        };
        let index = digits.parse::<usize>().ok()?;
        (index < self.limit() && digits == index.to_string()).then_some(index)
    }

    async fn parent(
        self,
        client: &kube::Client,
        namespace: &str,
    ) -> io::Result<Option<metav1::OwnerReference>> {
        let current = |meta: &metav1::ObjectMeta, name: &str| {
            meta.namespace.as_deref() == Some(namespace)
                && meta.name.as_deref() == Some(name)
                && meta.uid.as_deref().is_some_and(|uid| !uid.is_empty())
                && meta.deletion_timestamp.is_none()
        };
        Ok(match self {
            Self::Named(_) => None,
            Self::StatefulSet { name, .. } => client
                .namespaced_k::<appsv1::StatefulSet>(namespace)
                .get_opt(name)
                .await
                .map_err(io::Error::other)?
                .filter(|set| current(set.metadata(), name))
                .and_then(|set| set.controller_owner_ref(&())),
            Self::IndexedJob { name, .. } => client
                .namespaced_k::<batchv1::Job>(namespace)
                .get_opt(name)
                .await
                .map_err(io::Error::other)?
                .filter(|job| {
                    current(job.metadata(), name)
                        && job.status.as_ref().is_none_or(|status| {
                            status.completion_time.is_none()
                                && !status.conditions.iter().flatten().any(|c| {
                                    c.status == "True"
                                        && matches!(
                                            c.type_.as_str(),
                                            "Failed"
                                                | "Complete"
                                                | "FailureTarget"
                                                | "SuccessCriteriaMet"
                                        )
                                })
                        })
                })
                .and_then(|job| job.controller_owner_ref(&())),
        })
    }

    fn controls(self, parent: &metav1::OwnerReference, pod: &corev1::Pod, index: usize) -> bool {
        controlled_by(pod.owner_references(), parent)
            && (!matches!(self, Self::IndexedJob { .. })
                || pod
                    .annotations()
                    .get("batch.kubernetes.io/job-completion-index")
                    == Some(&index.to_string()))
    }
}

fn controlled_by(owners: &[metav1::OwnerReference], parent: &metav1::OwnerReference) -> bool {
    let mut controllers = owners.iter().filter(|r| r.controller == Some(true));
    let Some(owner) = controllers.next() else {
        return false;
    };
    controllers.next().is_none()
        && owner.uid == parent.uid
        && owner.kind == parent.kind
        && owner.api_version == parent.api_version
        && owner.name == parent.name
}

/// Trusted configuration for the consumers of one named claim.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MembershipPolicy<'a> {
    pub namespace: &'a str,
    pub claim: &'a str,
    /// Local name of the Pod's direct fabric ResourceClaim reference.
    pub alias: &'a str,
    pub service_account: &'a str,
    pub pods: PodSelection<'a>,
}

/// Which other ResourceClaims a fabric consumer may reference.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PodClaimPolicy {
    /// Require the fabric to be the Pod's only claim.
    #[default]
    FabricOnly,
    /// Permit other claims alongside one unambiguous fabric reference.
    AllowAdditional,
}

/// A namespaced claim reference from a Pod, keyed by its local alias.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PodClaim {
    /// A directly named ResourceClaim.
    Direct(String),
    /// A template and the generated claim name, when reported by Pod status.
    Template {
        template: String,
        claim: Option<String>,
    },
}

impl PodClaim {
    /// ResourceClaim name in the Pod's namespace, if known.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        match self {
            Self::Direct(name) => Some(name),
            Self::Template { claim, .. } => claim.as_deref(),
        }
    }
}

/// Pod binding observed independently of claim reservation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PodBinding {
    /// A Pending Pod without a node assignment.
    Unbound,
    /// The Pod has a nonempty `spec.nodeName`.
    Bound { node_name: String },
}

/// Evidence for planning endpoint setup. A candidate cannot authorize access.
#[derive(Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct PodCandidate {
    pub name: String,
    pub binding: PodBinding,
    /// Local aliases from this Pod, including the fabric reference.
    pub claims: BTreeMap<String, PodClaim>,
}

impl PodCandidate {
    fn from_pod(pod: &corev1::Pod, claims: BTreeMap<String, PodClaim>) -> Option<Self> {
        let binding = match pod.spec.as_ref()?.node_name.as_deref() {
            Some(node) if !node.is_empty() => PodBinding::Bound {
                node_name: node.into(),
            },
            _ if pod.status.as_ref()?.phase.as_deref() == Some("Pending") => PodBinding::Unbound,
            _ => return None,
        };
        Some(Self {
            name: pod.metadata().name.clone()?,
            binding,
            claims,
        })
    }
}

/// Reserved Pods for pre-binding planning, including parent and reservation
/// evidence in comparisons. Recheck the full observation before programming.
#[derive(Debug, PartialEq)]
pub struct PodCandidates(Membership<PodCandidate>);

impl PodCandidates {
    /// Planning evidence keyed by Pod UID. Use [`MembershipPolicy::observe`]
    /// or [`MembershipPolicy::observe_with_claims`] separately for access.
    #[must_use]
    pub fn pods(&self) -> &BTreeMap<String, PodCandidate> {
        self.0.members()
    }
}

/// One observation, including evidence for revalidation even when no Pod joined.
/// Compare observations under the same policy and check the backend revision
/// independently before writing access changes.
#[derive(Debug, PartialEq)]
pub struct Membership<T> {
    members: BTreeMap<String, T>,
    parent: Option<metav1::OwnerReference>,
    reserved: BTreeMap<String, Reservation>,
}

impl<T> Default for Membership<T> {
    fn default() -> Self {
        Self {
            members: default(),
            parent: None,
            reserved: default(),
        }
    }
}

impl<T> Membership<T> {
    /// Driver evidence for each eligible Pod, keyed by Pod UID.
    #[must_use]
    pub fn members(&self) -> &BTreeMap<String, T> {
        &self.members
    }
}

#[derive(Debug, PartialEq)]
struct Reservation {
    uid: String,
    index: usize,
}

impl MembershipPolicy<'_> {
    fn reservations(
        self,
        claim: &resourcev1::ResourceClaim,
    ) -> io::Result<BTreeMap<String, Reservation>> {
        let refs = claim
            .status
            .as_ref()
            .and_then(|s| s.reserved_for.as_deref())
            .unwrap_or_default();
        // Kubernetes v1.37 ResourceClaimStatus limits reservations to 256.
        if refs.len() > 256 {
            return Err(io::Error::other("too many fabric claim reservations"));
        }
        let mut names = BTreeMap::new();
        let mut uids = BTreeSet::new();
        let mut ambiguous = BTreeSet::new();
        for r in refs {
            if !r.api_group.as_deref().unwrap_or_default().is_empty()
                || r.resource != "pods"
                || r.uid.is_empty()
            {
                continue;
            }
            let Some(index) = self.pods.index(&r.name) else {
                continue;
            };
            if !uids.insert(&r.uid) {
                ambiguous.insert(&r.uid);
            }
            let candidate = Reservation {
                uid: r.uid.clone(),
                index,
            };
            if names.insert(r.name.clone(), candidate).is_some() {
                ambiguous.insert(&r.uid);
            }
        }
        names.retain(|_, r| !ambiguous.contains(&r.uid));
        Ok(names)
    }

    /// Check the candidate reservation only. A participant must separately
    /// verify its allocation, epoch and any required node preparation.
    ///
    /// # Errors
    /// Rejects an oversized reservation list.
    pub fn reserves(
        self,
        claim: &resourcev1::ResourceClaim,
        name: &str,
        uid: &str,
    ) -> io::Result<bool> {
        Ok(
            claim.metadata().namespace.as_deref() == Some(self.namespace)
                && claim.metadata().name.as_deref() == Some(self.claim)
                && self
                    .reservations(claim)?
                    .get(name)
                    .is_some_and(|r| r.uid == uid),
        )
    }

    fn is_fabric_reference(self, reference: &corev1::PodResourceClaim) -> bool {
        reference.name == self.alias
            && reference.resource_claim_name.as_deref() == Some(self.claim)
            && reference.resource_claim_template_name.is_none()
    }

    fn claims(
        self,
        pod: &corev1::Pod,
        policy: PodClaimPolicy,
    ) -> Option<BTreeMap<String, PodClaim>> {
        self.resolve_claims(pod, policy, None)
    }

    fn resolve_claims(
        self,
        pod: &corev1::Pod,
        policy: PodClaimPolicy,
        fabric_template: Option<&str>,
    ) -> Option<BTreeMap<String, PodClaim>> {
        let references = pod.spec.as_ref()?.resource_claims.as_deref()?;
        if policy == PodClaimPolicy::FabricOnly && references.len() != 1 {
            return None;
        }
        // Only template aliases may consume a generated name. Unmatched or
        // repeated status entries make the mapping ambiguous.
        let statuses = pod
            .status
            .as_ref()?
            .resource_claim_statuses
            .as_deref()
            .unwrap_or_default();
        let mut generated = BTreeMap::new();
        for status in statuses {
            if generated
                .insert(status.name.as_str(), status.resource_claim_name.as_ref())
                .is_some()
            {
                return None;
            }
        }
        let mut claims = BTreeMap::new();
        for reference in references {
            let alias = &reference.name;
            let claim = match (
                &reference.resource_claim_name,
                &reference.resource_claim_template_name,
            ) {
                (Some(name), None) if !name.is_empty() => PodClaim::Direct(name.clone()),
                (None, Some(template)) if !template.is_empty() => PodClaim::Template {
                    template: template.clone(),
                    claim: generated.remove(alias.as_str()).flatten().cloned(),
                },
                _ => return None,
            };
            if alias.is_empty()
                || claim.name() == Some("")
                || (alias != self.alias && claim.name() == Some(self.claim))
                || claims.insert(alias.clone(), claim).is_some()
            {
                return None;
            }
        }
        let fabric = claims.get(self.alias)?;
        let matches = match fabric {
            PodClaim::Direct(_) => fabric_template.is_none(),
            PodClaim::Template { template, .. } => fabric_template == Some(template.as_str()),
        };
        (matches && fabric.name() == Some(self.claim) && generated.is_empty()).then_some(claims)
    }

    fn eligible(self, pod: &corev1::Pod) -> bool {
        let meta = pod.metadata();
        let Some(spec) = &pod.spec else {
            return false;
        };
        meta.namespace.as_deref() == Some(self.namespace)
            && meta.deletion_timestamp.is_none()
            && matches!(
                pod.status.as_ref().and_then(|s| s.phase.as_deref()),
                Some("Pending" | "Running")
            )
            && spec.service_account_name.as_deref() == Some(self.service_account)
    }

    /// Read the active claim and project bound Pods with only the direct fabric claim.
    /// Return `None` from `project` to exclude a Pod. Keep it free of side effects,
    /// as another attempt for the same index or a later read error can invalidate it.
    ///
    /// # Errors
    /// Returns API errors, malformed allocation evidence and oversized reservation
    /// lists. Discard the whole observation on error and retry with fresh state.
    pub async fn observe<T>(
        self,
        client: &kube::Client,
        slot: &FabricSlot,
        snapshot: &impl FabricSnapshot,
        project: impl Fn(&corev1::Pod) -> Option<T>,
    ) -> io::Result<Membership<T>> {
        self.discover(client, slot, snapshot, |pod| {
            let spec = pod.spec.as_ref()?;
            let [reference] = spec.resource_claims.as_deref()? else {
                return None;
            };
            if spec.node_name.is_none_or_empty() || !self.is_fabric_reference(reference) {
                return None;
            }
            project(pod)
        })
        .await
    }

    /// Allow additional claims on bound members. The projection receives
    /// every claim keyed by local alias, including the direct fabric claim.
    /// Template references must have resolved names before projection.
    /// Retain any evidence needed for revalidation in the projected value.
    /// Keep the projection free of side effects as in [`Self::observe`].
    ///
    /// # Errors
    /// Propagates the same observation errors as [`Self::observe`].
    pub async fn observe_with_claims<T>(
        self,
        client: &kube::Client,
        slot: &FabricSlot,
        snapshot: &impl FabricSnapshot,
        project: impl Fn(&corev1::Pod, BTreeMap<String, PodClaim>) -> Option<T>,
    ) -> io::Result<Membership<T>> {
        self.discover(client, slot, snapshot, |pod| {
            if pod.spec.as_ref()?.node_name.is_none_or_empty() {
                return None;
            }
            let claims = self.claims(pod, PodClaimPolicy::AllowAdditional)?;
            if claims.values().any(|claim| claim.name().is_none()) {
                return None;
            }
            project(pod, claims)
        })
        .await
    }

    /// Observe reserved Pods before or after binding for endpoint planning.
    ///
    /// A template without a generated name stays visible as unresolved.
    /// Resolve and verify endpoint claims separately before programming.
    /// This observation never invokes an access projection.
    ///
    /// # Errors
    /// Propagates the same observation errors as [`Self::observe`].
    pub async fn observe_candidates(
        self,
        client: &kube::Client,
        slot: &FabricSlot,
        snapshot: &impl FabricSnapshot,
        policy: PodClaimPolicy,
    ) -> io::Result<PodCandidates> {
        self.discover(client, slot, snapshot, |pod| {
            PodCandidate::from_pod(pod, self.claims(pod, policy)?)
        })
        .await
        .map(PodCandidates)
    }

    async fn discover<T>(
        self,
        client: &kube::Client,
        slot: &FabricSlot,
        snapshot: &impl FabricSnapshot,
        project: impl Fn(&corev1::Pod) -> Option<T>,
    ) -> io::Result<Membership<T>> {
        slot.validate_snapshot(snapshot)?;
        let State::Active(owner) = snapshot.state() else {
            return Ok(default());
        };
        if owner.namespace != self.namespace || owner.name != self.claim {
            return Ok(default());
        }
        let Some(claim) = client
            .resource_claims(self.namespace)
            .get_opt(self.claim)
            .await
            .map_err(io::Error::other)?
        else {
            return Ok(default());
        };
        if !slot.ready(&claim, snapshot)? {
            return Ok(default());
        }
        let reserved = self.reservations(&claim)?;
        if reserved.is_empty() {
            return Ok(default());
        }
        let parent = self.pods.parent(client, self.namespace).await?;
        if !matches!(self.pods, PodSelection::Named(_)) && parent.is_none() {
            return Ok(Membership {
                reserved,
                ..default()
            });
        }
        let pods = client.pods(self.namespace);
        let mut accepted = BTreeMap::new();
        // Serialize reads and never enroll two attempts for the same index.
        for (name, candidate) in &reserved {
            let Some(pod) = pods.get_opt(name).await.map_err(io::Error::other)? else {
                continue;
            };
            if pod.metadata().name.as_ref() == Some(name)
                && pod.metadata().uid.as_ref() == Some(&candidate.uid)
                && self.eligible(&pod)
                && parent
                    .as_ref()
                    .is_none_or(|p| self.pods.controls(p, &pod, candidate.index))
                && let Some(value) = project(&pod)
            {
                accepted
                    .entry(candidate.index)
                    .and_modify(|a| *a = None)
                    .or_insert(Some((candidate.uid.clone(), value)));
            }
        }
        Ok(Membership {
            members: accepted.into_values().flatten().collect(),
            parent,
            reserved,
        })
    }
}

#[cfg(test)]
mod tests;
