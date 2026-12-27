# Design

## Context

[Pod discovery](../../../dra-fabric/src/membership.rs) returns a comparable
`Membership<T>`. Its private fields include eligible reservations and parent
identity. Two observations can expose identical member maps and still differ.
The [NATS controller](../../../dra/examples/nats_fabric/controller.rs) already
compares both observations, checks record revisions and targets a specific
broker process. Its `membership` function also decides which keys to retain,
remove or grant across accounts. Only that decision belongs in the library.

## Goals / Non-Goals

Make one pass deterministic and independently testable with public types.
Keep the single-writer rule, current allocation state machine and backend
trust boundary. The library cannot authenticate a hardware response, prove
a remote session has stopped or make Kubernetes and device writes atomic.
The first version covers one exclusive access identity per Pod. Shared
node-level permissions and endpoint capacity need separate semantics.

## Decisions

### Plan across one configured pool

Add a synchronous method on `FabricPool` alongside allocation reconciliation.
Reuse its exact device-set check and ordered device keys. A per-slot method
would miss a duplicated credential on another device. A new async backend
trait would couple credential enrollment to the allocation lifecycle and
would duplicate the existing controller I/O.

The following API names are provisional.

- `FabricPool::plan_access` borrows a device map and takes an explicit
  admission mode (removals only or allow additions). The driver selects
  removals only if the allocation pass failed. Read errors abort observation.
- A slot is inactive, awaiting confirmation, or confirmed. Both active
  states carry the current `Membership<T>` so pending peers count in
  conflict detection. Only confirmed slots supply a trusted current grant
  map keyed by Pod UID. Inactive slots contribute no candidates. A pending
  full revocation takes precedence over this entire pass.
- Return a deterministic map of changed devices to complete target grant
  maps. Every nonempty result contains either reductions or additions.
  An empty result means no write this pass. It cannot certify convergence,
  readiness or safe withdrawal. The application retains all write fences.

Use an ordered, comparable public access identity for `T`. NATS uses a
public NKey. A hardware adapter uses a controller-verified endpoint ID
scoped to its hardware domain, for example a switch ID and port number.
Two Pods can share a node, so a node name alone is unsuitable. Backend
code validates evidence, limits and credentials before presenting it.
Keep private values out of the API, diagnostics and test output.

### Preserve the removal barrier

Count candidate identities across the whole pool. Exclude every occurrence
of a duplicate. For each confirmed device, retain only grants whose Pod UID
and identity both match the remaining candidates. Emit changed subsets
first. If any subset shrinks, finish the pass there. A direct swap in one
write would allow overlapping access on asynchronous devices.

With no reductions, allow additions only after a successful allocation pass
and confirmation of every active device. Emit only changed targets. A
departed UID's identity moving to a new UID requires a confirmed gap even
if the backend ultimately programs the same address.

| Observation | Confirmed access | Desired access | Decision |
| --- | --- | --- | --- |
| Replacement and peer join | A, B | A, C, D | Request A only |
| Removal submitted, B still connected | Unknown | A, C, D | Wait |
| B gone, current operation confirmed | A | A, C, D | Request A, C, D |
| Retry after lost reply, target confirmed | A, C, D | A, C, D | No write |

### Keep evidence and execution with the driver

Collect fresh records after allocation reconciliation. Preserve the
existing initial claim revision check, Pending marker, Ready epoch and
namespace checks. Use `MembershipPolicy::observe` under the same trusted
policy for each active slot. A successful empty observation can remove
access. An error cannot stand in for an empty observation.

Before applying a nonempty decision, reread the complete records, repeat
discovery and compare whole observations, record identities and revisions,
the backend instance and relevant confirmations. Discard a changed batch.
Issue at most one conditional access request per changed slot with the
original owner, epoch and revision. On conflict, timeout, cancellation or
partial success, stop and recompute from durable state. A second read
narrows the race window. Conditional enforcement at the backend remains
essential. Never use a successful submission as a removal acknowledgment.

### Exercise two independent adapters

Keep NATS `Record::issue`, exact operation confirmation, process replacement
handling, account withdrawal and session checks. An empty open account
keeps its allocation. Revoking the account is a separate operation.

Model a switch access list with independently observable requested and
effective port access. Delay removal acknowledgment until the old path
is disabled. Preserve effective state and outstanding requests across
controller reconstruction. Run the same replacement and failure cases
through both adapters. Use a compiled, copyable example and test fixtures
before adding any public conformance trait or framework.

## Risks / Trade-offs

- A slow device can hold up pool-wide additions. Preserve safe removals on
  confirmed peers, bound reads and retry without relaxing the barrier.
- A stale claim can change after revalidation. Keep the existing fencing
  checks, require conditional device operations and reconcile again.
- Mock acknowledgments can hide transport failures. Keep the NATS loopback
  suite and distinguish simulated endpoint tests from hardware qualification.

## Migration Plan

Introduce the planner and tests first. Move the NATS decision code behind
the same durable protocol and permissions, then run the second adapter and
external consumer checks. Rollback uses the previous controller against
unchanged records after stopping the new writer. Keep the writer identity,
pool configuration and node mode stable throughout.
