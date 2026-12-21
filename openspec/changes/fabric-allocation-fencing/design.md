# Design

## Context

The [example](../../../dra/examples/shared_fabric/main.rs) polls the trusted
`fabric-example` namespace and skips work once the UID appears ready.
[The earlier design](../shared-fabric-lifecycle/design.md) deliberately stores
everything on the claim. Both [tested servers](../../../docs/validation/c59t-2026-12-18.json)
clear device status on deallocation. A poll can miss that transition, even
when the next allocation has the same UID, slot and request. The stable API
makes allocationTimestamp optional and does not promise uniqueness.

## Goals / Non-Goals

Model a backend that survives controller Pod replacement and rejects obsolete
commands at the point where ownership changes. Keep one trusted controller,
one exclusive slot, one workload namespace and the existing binding policy.
Exercise failure recovery without physical devices or a new service.
Multiple active writers, hardware access revocation, credential distribution,
transport and exactly-once execution across two systems remain out of scope.

## Decisions

### Persist one record independently of the claim

Pre-create a dedicated ConfigMap in `fabric-system`. Its state is the entire
simulated backend. This survives controller rescheduling without a local
volume or a separate database. Claim status alone disappears at precisely
the point where delayed release becomes dangerous.

Use a versioned record with driver, pool, device, checked monotonic counter
and one of three states. Scope each epoch to the ConfigMap UID and counter.
Keep the counter when idle. Store the claim namespace, name and UID with
each occupied state. Treat epochs as public identifiers, never credentials.

| State | Meaning | Allowed next step |
| --- | --- | --- |
| Idle | No provisioned instance | Reserve a fresh epoch |
| Pending | Epoch reserved against a specific claim revision | Mark claim, then activate, or conditionally cancel |
| Active | This epoch owns the simulated device | Report readiness or conditionally release |

Every backend transition compares the expected state and owner and uses
the **original** backend UID and resourceVersion as write preconditions.
Discard work after a conflict, timeout or lost response. Reread both
objects before planning another transition. Never retry an old action
against a refreshed backend version. An idle record with a retained
counter prevents a delayed activation from recreating a released owner.
Missing, corrupt, unsupported or exhausted state blocks progress and needs
operator attention. Initialize only during explicit fixture installation.
Keep mutable data out of recurring declarative updates that could reset it.

Use a namespaced ConfigMap factory through `KubeClientExt`. The original
provided method preserved downstream implementations. The trait is now
sealed and `kube::Client` implements all factories directly. Restrict
controller get/update and node get to this named object via Role bindings
in `fabric-system`. Neither actor needs create, list or delete on ConfigMaps.
Only the controller changes claim status. Retain existing slice permissions.

### Order observations and commit ownership before readiness

1. Read the backend **before** taking a fresh complete claim list. Classify
   every allocation touching the slot before filtering for eligibility.
   A terminating holder is still a holder. Freeze on ambiguous ownership,
   incomplete reads, invalid identity, unsupported use of the slot or
   inconsistent markers. A terminating holder cannot start a new acquisition.
2. If the previous allocation is gone, cancel or release only its exact
   stored epoch. Reobserve before reserving a successor. An allocated
   claim with the same UID and cleared device status after activation
   requires a new epoch even when no idle poll occurred. A complete empty
   list can justify conditional release, never a blind delete by slot.
3. For an unmarked eligible allocation, reserve Pending and save the
   claim's initial opaque resourceVersion. Write the epoch into the exact
   device's status data with `fabricID` and `allocationEpoch`, Ready=False
   and Failed=False. Until the marker exists, resume only against that
   initial claim revision. If it changed without a marker, cancel the
   unactivated reservation and burn its counter. This can waste a counter
   on an unrelated write but cannot misidentify a new allocation.
4. Verify the stored marker, UID and allocation. A matching marker now
   survives reservation and metadata updates. Revalidate before the
   Pending-to-Active write, which represents provisioning. After activation,
   recheck the current claim and backend before setting Ready=True and
   Failed=False. A transient failure leaves the claim waiting. A lost
   response resumes from observed state. An already active matching
   allocation with a pending marker needs only the readiness write.
   A converged record requires no writes or transition-time changes.
5. For retirement, stop submissions, drain consumers, remove claims and
   stop the controller. The existing one-shot withdrawal checks the empty
   claim list, conditionally clears residual ownership, verifies idle and
   checks the list again before withdrawing inventory. Keep the backend
   available through withdrawal.

The [status publisher](../../../dra-controller/src/device_status.rs) currently rereads
on conflict and can merge an earlier report into a later allocation of
the same UID and slot. Use a single-attempt, revision-bound status write
for this example. Preserve unrelated devices, conditions and network data,
and patch only status.devices with UID and resourceVersion preconditions.
A conflict returns to reconciliation. Keep the general publisher's existing
retry contract intact. Use resourceVersion only for equality on its own
object. Neither timestamps nor claim generation serve as fences.

### Keep node authority local

Extend the [node check](../../../dra/examples/shared_fabric/node.rs) to
compare the ready claim's marker with the active backend owner. Recheck the
claim after the backend read and reject changed identity, allocation or
marker before returning prepared devices. Existing metadata preparation
runs after the hook succeeds. Keep CDI names, journal paths and mounted
UID unchanged. A failed worker retries independently. A worker never
activates or releases shared state.

## Risks / Trade-offs

- Cross-object races → claim and backend changes cannot be atomic together.
  Use one serialized reconciler, conditional writes on both objects and
  reobservation. A racing deallocation can leave temporary backend state,
  but stale claim writes fail and the next pass retires the obsolete epoch.
  An actual device must enforce the token at every privileged operation.
- Status tampering or backend reset → trust only the dedicated driver and
  administrator. Never adopt a conflicting marker or recreate a missing
  backend automatically. Restore using a drained fixture.
- UID-only unprepare → kubelet supplies no epoch on that RPC. Keep cleanup
  local and idempotent. The guarantee for same-UID reuse covers global
  operations. It cannot distinguish two same-UID local detach requests or
  revoke a mount already delivered to a container.
- API cost → the extra reads and writes serve one slot. Test bounded
  convergence within the scheduler's binding window and quiet steady state.

## Migration Plan

The old code compares status data exactly. Drain and retire the old fixture
before deploying the new controller, workers and RBAC together. Preserve
`maxSurge: 0`. Install the initial idle record before publishing. Roll back
only after drain, verified idle and withdrawal. Remove the dedicated state
with the retired fixture. Keep historical validation records unchanged.
