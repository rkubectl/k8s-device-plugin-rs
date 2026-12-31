# Design

## Context

The [fabric library](../../../dra-fabric/README.md#sharing-capacity-across-namespaces)
already lists ResourceClaims cluster-wide for multiple dedicated namespaces.
The same set determines who may own a slot and which namespaces must be
empty at retirement. Extending both rules to the entire cluster would make
unrelated workloads prevent withdrawal.

The [issue discussion](https://github.com/rkubectl/k8s-device-plugin-rs/issues/11#issuecomment-8235373833)
separates tenant eligibility from fencing. Kubernetes controls allocation.
The backend controls effective access. A claim list cannot fence either one.

## Goals / Non-Goals

Support new tenants without restarting a pool. Keep the existing one-writer
model, wire format, backend trait and schema choices. Preserve the distinction
between normal reconciliation and retiring the entire inventory.

Leave namespace selectors, PodGroup discovery, cross-namespace Pod references
and automatic admission policy installation out of scope. The standalone,
broker and endpoint examples retain their defaults.

## Decisions

### Make the namespace policy explicit

Add `FabricSlot::for_all_namespaces` and `FabricPool::for_all_namespaces`
with the same arguments as `new` except for the namespace. Share construction
and validation internally. Store a private policy on each slot, either a
nonempty fixed set or all namespaces. Build the whole pool from one policy.
Reject `with_namespace` on the latter. A wildcard string or empty set could
turn a configuration error into a cluster-wide grant.

Keep `State::validate(namespace)` compatible. Share the structural owner and
Pending revision checks with `FabricSlot::validate_state`. For all namespaces,
validate actual namespace syntax using `NamespaceName` wherever the fixed
set previously supplied that guarantee. Require exact metadata and never
fall back to the client's default namespace.

### Share occupancy and fencing across policies

Use `KubeClientExt` to retain the single-namespace list and select
`all_resource_claims()` for multiple or all namespaces. Reuse the complete
list check in `FabricSlot::claims` for reconciliation and retirement.
Reject partial or unclassifiable allocations before the first mutation.
Preserve the valid zero-request case on both schemas. Avoid per-namespace
discovery and caching, which could miss tenants during namespace churn.

Classify occupancy by driver, pool and device before checking whether the
holder qualifies. Keep unsupported holders blocking their slots. Preserve
the pool's frozen owner counts, conditional backend writes, Pending revision,
marker and Ready checks. A missing backend observation prevents activation
across the pool. A namespace reused with the same claim name has a new
claim UID. Reacquisition by the same UID still requires a new epoch.

Use the observed namespace and name for status writes with UID and
resourceVersion preconditions. Keep both worker claim reads around the
authenticated backend lookup and fence the actual attach by owner and epoch.
Keep Pod discovery local to the owning namespace and its explicit membership
policy. Namespace eligibility grants no credentials or network access.

### Require an external allocation barrier

Before retiring, stop submissions and drain consumers, including generated
claims and pending work. Stop publication, reconciliation and any competing
backend writers. Prevent new allocation commits for this driver and pool
and account for requests already in flight. Keep exclusion in force until
withdrawal is confirmed, including across errors and restarts.

For example, an operator can enforce admission on allocation writes to
ResourceClaim status across namespaces, covering every allocating identity
and allowing deallocation. Verify enforcement on every API server, then
drain earlier writes and resolve pending demand. Blocking claim creation
alone misses already submitted work. A class name alone cannot establish
which pool a selector or alternative request might match. If the deployment
cannot establish exclusion or account for pending work, refuse retirement.

The isolated fixture can instead quiesce all allocators on a disposable
control plane after draining workloads, verify their absence and completion
of outstanding writes, and keep them stopped through withdrawal. Never
stop a shared cluster's scheduler. Inject late allocations in controlled
API tests to exercise the independent checks even when exclusion fails.

### Give retirement one guarded entry point

Add a pool operation for all-namespace retirement. Use `FabricPool::from(slot)`
for a standalone slot. The existing `ensure_drained` and `withdraw` methods
must reject this scope on both types. This prevents accidental use of the
dedicated-namespace protocol without evidence of exclusion. Keep the
existing methods unchanged for fixed scopes.

The caller supplies the original dedicated writer ID, a fallible check of
the externally held barrier and a callback that reads the entire backend.
The check must consult current evidence, including pending work. The
caller owns continuous enforcement. A boolean flag, a successful check
from an earlier run or two empty lists cannot provide it. The reader must
authenticate each device, pin its durable record identity across reads and
confirm effective revocation before returning Idle. `FabricSnapshot`
exposes state and epoch, so only the backend can verify record continuity
and actual access.

1. Verify exclusion. Read and validate snapshots for exactly the configured
   devices. Reject missing, extra, replaced or inconsistent records.
2. List claims afresh across all namespaces. Reject any result for this
   driver and pool, even for unknown devices, unsupported allocations or
   terminating claims. Unrelated claims may remain. Recheck exclusion
   before each conditional release using the original snapshot.
3. Reread every backend and require the same records, confirmed revocation
   and all Idle. Repeat the complete claim list and pool check. Verify
   exclusion again before publishing empty inventory with the original
   writer. Require a writer dedicated solely to this pool because an empty
   publication applies to the writer's entire inventory.
4. On any failure, stop. Keep exclusion and inspect actual backend and
   ResourceSlice state. Retry from step 1 with fresh evidence. Do not
   restore revoked access or retry a stale snapshot after a lost response.

Normal reconciliation still releases departed holders under its existing
rules. Operators must stop it before using the retirement protocol.

## Risks / Trade-offs

- **Wider privileges** → Isolate the opt-in deployment. The controller
  needs cluster-wide claim list and status patch access, the retirement
  job needs list, and required workers need claim get across tenants.
  Keep backend credentials separate. Restrict who may request the class
  through RBAC, admission and quota. Do not grant tenants status writes.
- **Races across systems** → Kubernetes and backend writes have no shared
  transaction. The two checks detect observed changes. Continuous external
  exclusion and backend fencing cover the gaps between them.
- **Observation cost** → One full list per pass shares the existing
  multi-namespace cost. Bound requests and fail closed on incomplete data.

## Migration Plan

1. Exercise the policy in an isolated deployment first. Review permissions,
   quota, admission, backend isolation and the retirement procedure.
2. To switch policies, stop submissions and retire under the old rules.
   Deploy the same policy on controller, workers and retirement job before
   republishing. Verify stored inventory before resuming admission.
3. To roll back, retire under the all-namespace barrier first. Restore
   dedicated admission, configuration and narrower RBAC together. If
   retirement fails, preserve the old policy and access to its evidence.
