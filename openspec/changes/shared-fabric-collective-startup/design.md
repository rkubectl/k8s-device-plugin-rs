# Design

## Context

The [two-mode validation](../../../docs/validation/bs92-2026-12-19.json)
showed that a named claim can serve two workers. The controller establishes
the active epoch before binding. When required, kubelet then prepares the
device and mounts the claim identity. Waiting for this mount in the DRA
binding condition would deadlock. Pod readiness gates also allow the
application process to start before a custom condition becomes true.

## Goals / Non-Goals

Give the trusted example a startup barrier for a fixed pair on separate
nodes. Each application may start once its own check has observed both
participants successfully initialize for the current allocation.
Applications may start at different times. Exclude gang scheduling, ongoing
peer health, coordinated shutdown, arbitrary group size and hardware fencing.

## Decisions

### Use two ordinary init containers

Use two explicitly named Pods, `member-a` and `member-b`, in
`fabric-example` with `restartPolicy: Never`, required hostname
anti-affinity and the existing `shared` claim. Keep the original Deployment
as the independent-start example. Fixed names allow narrowly scoped reads
and make the expected membership explicit even before the second Pod exists.
Deriving group size from the current reservations would let the first Pod
start alone.

Run two commands from the example image as sequential init containers.
Use the downward API for namespace, Pod name, UID and node. Both the
first init container and the application request the device through
`resources.claims`. The second init container only reads API objects.

1. **Arrive.** Read the named claim and the simulated backend. Verify the
   Pod's own reservation, slot, requested operations and current ownership
   with [FabricSlot::ready](../../../dra-fabric/src/lib.rs). For local
   attachment also validate the CDI file's namespace, name, claim UID,
   request and device. In controller-only mode require the wildcard skip
   policy and use no local file. Recheck the allocation and epoch after
   local validation. Write one small versioned JSON value to the termination
   message file and exit successfully. Include the Pod UID, node, claim
   UID and backend epoch. Derive the epoch from the active backend, since
   the mounted UID can span successive allocations.
2. **Wait.** Poll both named Pods, the claim and backend with a bounded
   interval. Accept only the current successful terminated state of the
   expected arrival container, with a complete matching message. Ignore
   previous container states. Require both live Pod identities, distinct
   nodes, matching claim references and exactly those two Pod references
   in `status.reservedFor`. Verify API group, resource, name and UID.
   Reject deletion, terminal phases, unexpected participants and duplicate
   entries. Check the local Pod against the downward API. Recheck the
   current pair, reservations, allocation, active owner and epoch before
   exiting successfully. Discard an observation if these facts change.
   Ignore unrelated status updates. Never wait for the peer application
   or for the peer's wait container to finish.

Kubelet reports the first init container's termination through
`status.initContainerStatuses`. This gives the second init container
durable evidence without participant writes to a ConfigMap, Lease, claim
or Pod. Using a single blocking init container would hide its termination
message until after its peer needed it. Avoid a second status writer or
changes to the [existing backend](../../../dra/examples/shared_fabric/backend.rs).

### Confine permissions to the example

Use a dedicated participant service account with automatic token mounting
disabled. Project a short-lived API token, namespace and cluster CA into
the two init containers only. Grant namespaced `get` access limited by
`resourceNames` to the two Pods and the `shared` claim in `fabric-example`,
plus the simulated `fabric-slot` ConfigMap in `fabric-system`. Keep the
application free of API credentials. Never put credentials in messages.
The fixture assumes trusted Pod authors and a non-secret simulated backend.
Reading physical device credentials from application Pods is out of scope.

Use the existing claim and ConfigMap factories. Implement the namespaced
Pod factory alongside them on `kube::Client` in the sealed
[`KubeClientExt`](../../../dra-controller/src/ext.rs) trait. Include a usage
example and scope test. Keep participant logic in the example. A reusable
library API can wait until another workload demonstrates the same
membership semantics.

### Handle failures and replacement explicitly

Use a monotonic deadline of 120 seconds per running init command, including
API requests and sleeps. Retry missing peer evidence and transient errors
with fresh reads. Fail early on invalid local identity, stale local epoch,
malformed evidence or denied access. Report the failed check without
dumping raw API objects. Bound the external validation run separately for
scheduling, image pulls and kubelet preparation before the command runs.

If a peer is replaced while waiting, the new UID needs its own arrival.
A surviving Pod can reuse its own successful arrival within the same
epoch. After timeout or a changed local epoch, drain and recreate the
pair. A failed init cannot start the app. The existing controller remains
responsible for release and recovery. A restarted controller with unchanged
ownership requires no participant reset.

## Risks / Trade-offs

- **Racing changes** → Separate reads cannot provide atomic simultaneous
  startup. Revalidate identities and epoch at the decision point. A peer
  can leave immediately afterward. Applications needing continued
  membership must handle that themselves.
- **Partial status** → Missing, truncated or stale messages cannot establish
  arrival. Validate the real termination message and init-container CDI
  mount on two workers in each applicable mode.
- **Extra reads** → Poll only the four named objects during startup.
  Avoid cluster-wide watches and leave normal driver permissions unchanged.

## Migration Plan

Use a fresh isolated fixture with one driver mode. Create the class and
claim before either member. Run the collective checks in a separate
scenario, leaving the existing lifecycle and preserved 1.38 replay input
unchanged. Drain both Pods and remove participant RBAC before reverting
to the normal workload. Follow existing guarded withdrawal when retiring
the fixture. No backend migration is needed.
