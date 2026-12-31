use std::sync::Arc;

use k8s_openapi::api::resource::v1 as resourcev1;
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;
use kube::ResourceExt as _;
use serde::Deserialize;
use serde::Serialize;

use k8s_device_plugin_dra_controller::ClaimDeviceStatusKey;
use k8s_device_plugin_dra_controller::ClaimDeviceStatusPublisher;
use k8s_device_plugin_dra_controller::ResourceClaimExt as _;
use k8s_device_plugin_dra_controller::TimeExt as _;
use k8s_device_plugin_dra_core::AllocatedDevice;
use k8s_device_plugin_dra_core::ClaimRef;
use k8s_device_plugin_dra_core::ResolvedClaim;
use k8s_device_plugin_dra_fabric::MembershipPolicy;
use k8s_device_plugin_dra_fabric::Owner;
use k8s_device_plugin_dra_fabric::PodBinding;
use k8s_device_plugin_dra_fabric::PodCandidates;
use k8s_device_plugin_dra_fabric::PodClaim;
use k8s_device_plugin_dra_fabric::PodClaimPolicy;
use k8s_device_plugin_dra_fabric::PodSelection;

use super::*;
use backend::ROUTES;

const MEMBERS: MembershipPolicy<'_> = MembershipPolicy {
    namespace: NAMESPACE,
    alias: "fabric",
    claim: "shared",
    pods: PodSelection::Named(&["member-a", "member-b"]),
    service_account: "default",
};
const BUDGET_SECONDS: i64 = 20;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    pod: String,
    uid: String,
    claim: Owner,
    node: String,
    allocated: metav1::Time,
}

#[derive(Debug, PartialEq)]
struct Observation {
    endpoint: Endpoint,
    version: String,
    conditions: Vec<metav1::Condition>,
    devices: Vec<AllocatedDevice>,
}

fn generated(claims: &BTreeMap<String, PodClaim>) -> Option<&str> {
    let PodClaim::Template {
        template,
        claim: Some(name),
    } = claims.get("local")?
    else {
        return None;
    };
    (claims.len() == 2 && template == "local" && !name.is_empty()).then_some(name)
}

fn selected_node(allocation: &resourcev1::AllocationResult) -> Option<&str> {
    let [term] = allocation
        .node_selector
        .as_ref()?
        .node_selector_terms
        .as_slice()
    else {
        return None;
    };
    let [field] = term.match_fields.as_deref()? else {
        return None;
    };
    let [node] = field.values.as_deref()? else {
        return None;
    };
    (term.match_expressions.as_ref().is_none_or(Vec::is_empty)
        && field.key == "metadata.name"
        && field.operator == "In"
        && !node.is_empty())
    .then_some(node)
}

impl Observation {
    fn resolve(
        pod: &str,
        uid: &str,
        binding: &PodBinding,
        name: &str,
        claim: &resourcev1::ResourceClaim,
    ) -> Option<Self> {
        let owner = Owner::try_from(claim).ok()?;
        let version = claim.resource_version().filter(|v| !v.is_empty())?;
        let mut controllers = claim
            .owner_references()
            .iter()
            .filter(|r| r.controller == Some(true));
        let parent = controllers.next()?;
        let [reservation] = claim.status.as_ref()?.reserved_for.as_deref()? else {
            return None;
        };
        if owner.name != name
            || owner.namespace != NAMESPACE
            || claim.metadata().deletion_timestamp.is_some()
            || controllers.next().is_some()
            || parent.api_version != "v1"
            || parent.kind != "Pod"
            || parent.name != pod
            || parent.uid != uid
            || uid.is_empty()
            || reservation.resource != "pods"
            || !reservation
                .api_group
                .as_deref()
                .unwrap_or_default()
                .is_empty()
            || reservation.name != pod
            || reservation.uid != uid
        {
            return None;
        }
        let allocation = claim.allocation()?;
        let node = selected_node(allocation)?;
        if matches!(binding, PodBinding::Bound {node_name} if node_name != node) {
            return None;
        }
        let pool = local_pool(node);
        let devices = allocation.devices.as_ref()?;
        let results = devices.results.as_ref()?;
        if results.len() != 2 {
            return None;
        }
        for expected in ["nic", "accelerator"] {
            let result = results.iter().find(|r| r.request == expected)?;
            let conditions = result.binding_conditions.as_deref().unwrap_or_default();
            let failures = result
                .binding_failure_conditions
                .as_deref()
                .unwrap_or_default();
            let binding_matches = if expected == "nic" {
                conditions == [PROGRAMMED] && failures == [FAILED]
            } else {
                conditions.is_empty() && failures.is_empty()
            };
            if result.driver != DRIVER
                || result.pool != pool
                || result.device != expected
                || result.admin_access == Some(true)
                || result.share_id.is_some()
                || !NodeOperations::Required.matches(result)
                || !binding_matches
            {
                return None;
            }
        }
        let mut statuses = claim
            .device_statuses()
            .into_iter()
            .flatten()
            .filter(|s| s.driver == DRIVER && s.pool == pool && s.device == "nic");
        let mut conditions = Vec::new();
        if let Some(status) = statuses.next() {
            if statuses.next().is_some() || status.share_id.is_some() {
                return None;
            }
            conditions = status.conditions.clone().unwrap_or_default();
            let mut types = BTreeSet::new();
            if conditions.iter().any(|c| !types.insert(&c.type_)) {
                return None;
            }
        }
        // Match ClaimResolver's driver scope before applying request selectors.
        // Authorization compares the entire projection, including parameters.
        let configs = devices
            .config
            .iter()
            .flatten()
            .filter(|entry| {
                entry
                    .opaque
                    .as_ref()
                    .is_some_and(|opaque| opaque.driver == DRIVER)
            })
            .cloned()
            .map(Arc::new)
            .collect::<Vec<_>>();
        Some(Self {
            endpoint: Endpoint {
                pod: pod.into(),
                uid: uid.into(),
                claim: owner,
                node: node.into(),
                allocated: allocation.allocation_timestamp.clone()?,
            },
            devices: results
                .iter()
                .map(|result| {
                    AllocatedDevice::try_from(result)
                        .map(|device| device.with_opaque_configs(&configs))
                })
                .collect::<Result<_, _>>()
                .ok()?,
            version,
            conditions,
        })
    }

    fn signal(&self, kind: &str) -> Option<&str> {
        self.conditions
            .iter()
            .find(|c| c.type_ == kind && c.status == "True")
            .map(|c| c.message.as_str())
    }

    async fn report(&self, client: &kube::Client, kind: &str, message: &str) -> io::Result<()> {
        let claim = &self.endpoint.claim;
        let reference = ClaimRef {
            name: claim.name.clone(),
            namespace: claim.namespace.clone(),
            uid: claim.uid.clone(),
        };
        let key = ClaimDeviceStatusKey {
            device_name: "nic".parse().map_err(io::Error::other)?,
            pool_name: local_pool(&self.endpoint.node)
                .parse()
                .map_err(io::Error::other)?,
            share_id: None,
        };
        let condition = metav1::Condition {
            type_: kind.into(),
            status: "True".into(),
            message: message.into(),
            reason: match kind {
                PROGRAMMED => "PairConfirmed",
                _ if self.signal(PROGRAMMED).is_some() => "PairRevoked",
                _ => "PeerTimeout",
            }
            .into(),
            last_transition_time: metav1::Time::now(),
            observed_generation: None,
        };
        let publisher = ClaimDeviceStatusPublisher::new(
            client.clone(),
            DRIVER.parse().map_err(io::Error::other)?,
        );
        publisher
            .publish_conditions_at_version(
                &reference,
                &self.version,
                &key,
                &[condition],
                &[if kind == FAILED { PROGRAMMED } else { FAILED }],
            )
            .await
            .map_err(io::Error::other)?;
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
struct Evidence {
    candidates: PodCandidates,
    locals: Vec<Observation>,
}

impl Evidence {
    async fn read(client: &kube::Client, backend: &Backend<'_>) -> io::Result<Self> {
        let candidates = MEMBERS
            .observe_candidates(
                client,
                backend.slot,
                backend,
                PodClaimPolicy::AllowAdditional,
            )
            .await?;
        let mut locals = Vec::new();
        for (uid, candidate) in candidates.pods() {
            if let Some(name) = generated(&candidate.claims)
                && let Some(claim) = client
                    .resource_claims(NAMESPACE)
                    .get_opt(name)
                    .await
                    .map_err(io::Error::other)?
                && let Some(local) =
                    Observation::resolve(&candidate.name, uid, &candidate.binding, name, &claim)
            {
                locals.push(local);
            }
        }
        Ok(Self { candidates, locals })
    }

    fn pair(&self) -> Option<[&Observation; 2]> {
        let [a, b] = self.locals.as_slice() else {
            return None;
        };
        (a.endpoint.node != b.endpoint.node
            && a.endpoint.claim.uid != b.endpoint.claim.uid
            && a.endpoint.claim.name != b.endpoint.claim.name
            && a.signal(FAILED).is_none()
            && b.signal(FAILED).is_none())
        .then_some([a, b])
    }
}

// The simulated switch is the slot ConfigMap. A single conditional PUT
// installs both routes or neither, and a fresh GET confirms the exact pair.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Routes {
    owner: Owner,
    epoch: String,
    token: String,
    pair: [Endpoint; 2],
    versions: [String; 2],
}

impl Routes {
    fn new(backend: &Backend<'_>, pair: [&Observation; 2]) -> io::Result<Self> {
        let State::Active(owner) = backend.state() else {
            return Err(io::Error::other("inactive fabric"));
        };
        let epoch = backend.epoch().to_owned();
        let revision = backend
            .map
            .resource_version()
            .ok_or_else(|| io::Error::other("missing revision"))?;
        Ok(Self {
            owner: owner.clone(),
            token: format!("{epoch}/{revision}"),
            epoch,
            pair: pair.map(|local| local.endpoint.clone()),
            versions: pair.map(|local| local.version.clone()),
        })
    }

    fn current(&self, backend: &Backend<'_>, pair: [&Observation; 2]) -> bool {
        matches!(backend.state(), State::Active(owner) if owner == &self.owner)
            && self.epoch == backend.epoch()
            && !self.token.is_empty()
            && pair.iter().enumerate().all(|(i, local)| {
                local.endpoint == self.pair[i]
                    && match local.signal(PROGRAMMED) {
                        Some(token) => token == self.token,
                        None => local.version == self.versions[i],
                    }
            })
    }
}

fn routes(backend: &Backend<'_>) -> io::Result<Option<Routes>> {
    backend
        .map
        .data
        .as_ref()
        .and_then(|data| data.get(ROUTES))
        .map(|value| json::from_str(value).map_err(io::Error::other))
        .transpose()
}

async fn observe<'a>(
    client: &'a kube::Client,
    slot: &'a FabricSlot,
) -> io::Result<(Backend<'a>, Evidence)> {
    let backend = Backend::read(client, SINGLE, slot).await?;
    let evidence = Evidence::read(client, &backend).await?;
    Ok((backend, evidence))
}

async fn recheck(
    client: &kube::Client,
    backend: &Backend<'_>,
    evidence: &Evidence,
) -> io::Result<()> {
    let next = Evidence::read(client, backend).await?;
    let latest = Backend::read(client, SINGLE, backend.slot).await?;
    if &next != evidence || latest.map != backend.map {
        return Err(io::Error::other("endpoint evidence changed"));
    }
    Ok(())
}

// One conditional mutation per pass. Even a successful write must be
// observed again before another effect. Never retry with cached evidence.
pub(crate) async fn reconcile(client: &kube::Client, slot: &FabricSlot) -> io::Result<()> {
    let (mut backend, evidence) = observe(client, slot).await?;
    if backend
        .map
        .data
        .as_ref()
        .is_some_and(|data| data.contains_key(ROUTES))
    {
        // A partial or malformed readback cannot confirm either endpoint.
        // Remove the entire reserved extension before another setup attempt.
        if let Ok(Some(installed)) = routes(&backend)
            && let Some(pair) = evidence
                .pair()
                .filter(|pair| installed.current(&backend, *pair))
        {
            if let Some(local) = pair
                .into_iter()
                .find(|local| local.signal(PROGRAMMED).is_none())
            {
                recheck(client, &backend, &evidence).await?;
                local.report(client, PROGRAMMED, &installed.token).await?;
            }
            return Ok(());
        }
        recheck(client, &backend, &evidence).await?;
        backend.map.data.get_or_insert_default().remove(ROUTES);
    } else if let Some(stale) = evidence
        .locals
        .iter()
        .find(|local| local.signal(PROGRAMMED).is_some())
    {
        recheck(client, &backend, &evidence).await?;
        return stale.report(client, FAILED, "Previous pair revoked").await;
    } else if let Some(expired) = evidence.locals.iter().find(|local| {
        local.signal(FAILED).is_none()
            && metav1::Time::now().0.as_second() - local.endpoint.allocated.0.as_second()
                >= BUDGET_SECONDS
    }) {
        recheck(client, &backend, &evidence).await?;
        return expired
            .report(client, FAILED, "Endpoint setup timed out")
            .await;
    } else if let Some(pair) = evidence.pair() {
        let plan = Routes::new(&backend, pair)?;
        recheck(client, &backend, &evidence).await?;
        backend.map.data.get_or_insert_default().insert(
            ROUTES.into(),
            json::to_string(&plan).map_err(io::Error::other)?,
        );
    } else {
        return Ok(());
    }
    let state = backend.state().clone();
    backend.commit(state).await
}

// No traffic or credentials in this mock. Even metadata preparation needs
// independent bound membership, the confirmed pair and this node's allocation.
pub(crate) async fn authorize(
    client: &kube::Client,
    slot: &FabricSlot,
    node: &str,
    resolved: &ResolvedClaim,
) -> io::Result<()> {
    let denied = || io::Error::other("no confirmed local endpoint");
    let (backend, evidence) = observe(client, slot).await?;
    let installed = routes(&backend)?.ok_or_else(denied)?;
    let pair = evidence
        .pair()
        .filter(|pair| installed.current(&backend, *pair))
        .ok_or_else(denied)?;
    if pair
        .iter()
        .any(|local| local.signal(PROGRAMMED) != Some(&installed.token))
    {
        return Err(denied());
    }
    let bound = MEMBERS
        .observe_with_claims(client, slot, &backend, |pod, claims| {
            Some((
                pod.spec.as_ref()?.node_name.clone()?,
                generated(&claims)?.to_owned(),
            ))
        })
        .await?;
    let local = pair
        .iter()
        .find(|local| local.endpoint.node == node)
        .ok_or_else(denied)?;
    let endpoint = &local.endpoint;
    if !bound
        .members()
        .get(&endpoint.uid)
        .is_some_and(|(worker, name)| worker == node && name == &endpoint.claim.name)
        || resolved.claim.namespace != NAMESPACE
        || resolved.claim.uid != endpoint.claim.uid
        || resolved.claim.name != endpoint.claim.name
        || resolved.devices != local.devices
    {
        return Err(denied());
    }
    recheck(client, &backend, &evidence).await
}

#[cfg(test)]
mod tests;
