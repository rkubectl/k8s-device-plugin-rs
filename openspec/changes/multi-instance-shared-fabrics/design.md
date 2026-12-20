# Design

## Context

The [fabric library](../../../dra-fabric/src/lib.rs) projects a single
`FabricSlot` into a pool. The [cluster publisher](../../../dra-controller/src/resourceslice.rs)
treats a writer's snapshot as authoritative and can prune omitted inventory.
Starting a publisher per slot in the same pool would make their snapshots
compete. The [example](../../../dra/examples/shared_fabric/README.md) also
assumes one device, one backend ConfigMap and one shared claim.

## Goals / Non-Goals

Use Kubernetes allocation as the source of device selection. Preserve the
existing per-slot fencing protocol and the default single-slot deployment.
Assume a fixed set of independent devices behind one selector, one active
writer and a dedicated claim namespace enforced by admission. The sample
has two devices. The library should accept any nonempty set within the
existing publisher's limits.

No live resizing, mixed operation modes within a pool, hard-coded scheduler
ordering, collective barrier changes, hardware admission or traffic guarantees.
The operator must supply slots that can actually be active at the same time.

## Decisions

### Publish one stable set

Add a `FabricPool` in `dra-fabric` with common driver, pool, namespace,
request and node operation policy. Construct slots from validated device
names. Reject duplicates before collecting into a sorted map. Expose
lookup by device, never by position. Apply one access policy and one stable
writer ID to the complete inventory. Include both binding conditions on
every device. The existing publisher handles generation, splitting and
stored policy verification.

Keep the public `FabricSlot` and `FabricSnapshot` contracts intact. Share
the inventory projection and per-slot transition logic with the single-slot
path. Keep empty publication private to guarded retirement. A dedicated
writer owns only this pool. Per-slot publication or withdrawal would give
one slot authority over its peers. Removing occupied devices from inventory
would also interfere with scheduler accounting.

### Separate backend records

The opt-in example uses one precreated ConfigMap per device in
`fabric-system`. Bind each configured device to a distinct, fixed object
name. Validate the expected namespace, name, driver, pool, device, UID,
revision and record before accepting a snapshot. Select the write target
from that same binding. Never construct a Kubernetes object name from an
unchecked allocation. Restrict backend RBAC to the configured names, with
get and update for the controller and only get for required node plugins.

Reuse the version-one record, conditional replace and verified response
in [backend.rs](../../../dra/examples/shared_fabric/backend.rs). Each map
has its own UID and persistent counter, so equal counter values on different
slots have distinct epochs. A shared map would couple unrelated writes
through one resource version. Keep the public fabric ID equal to the claim
UID. The epoch identifies the acquisition and grants no access by itself.

### Reconcile from fresh observations

1. Read each configured backend once with bounded waits. Keep errors keyed
   by device. Then obtain one complete namespaced claim list through
   `KubeClientExt`. A failed or partial list, or missing allocation identity
   that makes occupancy ambiguous, invalidates the pass. Never treat an
   unreadable backend as Idle.
2. Reuse the existing holder checks for each configured device against that
   list. Require a single exclusive result for the expected request, policy
   and conditions. Conflicting holders or unsupported results block the
   devices they implicate. A terminating allocated claim remains an occupant.
   A claim with no allocation consumes no slot.
3. Reconcile each verified slot independently. Retain the backend-before-list
   order and at most one conditional change per slot per pass. Use claim
   revision preconditions for status and backend UID and revision for
   transitions. Continue other slots after a local failure. Retry from fresh
   reads after a conflict, timeout or lost response. Never refresh a stale
   operation's preconditions in place.
4. If a UID moves devices, conditionally revoke its old acquisition. Defer
   activation on the new device until a later pass proves no other backend
   owns that UID. If a missing observation prevents that proof, withhold new
   activation and preserve already verified owners. Use the original pass
   snapshot for this check so iteration order cannot bypass it. A failed
   activation with a known Pending record on A still permits B to progress.

The ConfigMaps and claims have no cross-object transaction. The single
writer, fresh observations and conditional writes provide recovery. The
design does not offer high availability with competing controllers.

### Select the worker endpoint from the allocation

Resolve the allocated pool and device against the configured set before
reading its backend. Reuse the [worker's](../../../dra/examples/shared_fabric/node.rs)
claim UID, readiness, epoch and final allocation checks for that exact slot.
The metadata adapter continues to own UID-local journals and CDI cleanup.
Kubelet unprepare carries only the UID, so it must never revoke global
ownership. A physical backend would also need to fence late operations.

For controller-only mode retain the existing preflight and require
`skipNodeOperations: ["*"]` on each stored device and allocation. Omit
the node service, its permissions and all CDI mounts. Use the same
mode for every device so a claim can request any slot safely.

### Demonstrate saturation and recovery

Use an opt-in example configuration for controller, node and withdrawal,
with the same two device bindings throughout. Keep the original manifests,
arguments, `fabric-slot` record and collective participants unchanged.
Give A, B and C separate named claims, each requesting one device from
the same class. Use two replicas per workload with anti-affinity scoped
to that workload's label. Global anti-affinity would exhaust the workers
before the slots. Derive each metadata path from its claim name.

Start A and B before submitting C. Record the actual allocation mapping,
both pairs of Pod UIDs, epochs, condition transition times and backend
revisions. Verify C has eligible workers but no allocatable device.
Restart the controller, remove one A replica, then the last one. Keep A's
claim object and verify C reuses the freed device while B stays unchanged.
Exercise failed activation and stale completions with deterministic Rust
mocks so live deployment needs no privileged failure switch.

Use the existing native cluster workflow and a documented, bounded
acceptance procedure. Keep new substantive checks in Rust. Leave the
Python replay runner and retained 1.37 image intact for `wtd6` and the
later `qr2n` migration. This milestone can run on Kubernetes 1.37.0.

## Risks / Trade-offs

- **Misconfigured capacity** → Document the independent-slot assumption.
  Shared card limits need separate accounting before real deployment.
- **Unverifiable ownership** → Surface the affected device and operation.
  Preserve the last known inventory. Never reset or recreate a live record.
- **Stale cleanup** → Stop submissions and publication before retirement.
  Check the entire claim namespace, release residual owners conditionally,
  reread all backends and repeat the drain check before a single withdrawal
  with the original writer. Any failed check leaves inventory for retry.

## Migration Plan

Existing deployments require no changes. Start the opt-in fixture in a fresh,
trusted cluster. Verify the full device set and policy before admitting
claims. To switch modes, change the slot set or roll back, drain all
consumers and claims, stop the publisher and complete guarded retirement.
Confirm zero owned slices and idle records before deploying the replacement.
Never run the two fixtures concurrently under the same writer.
