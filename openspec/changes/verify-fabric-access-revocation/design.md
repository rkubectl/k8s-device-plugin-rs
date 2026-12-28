# Design

## Context

The [node simulator](../../../dra/examples/fabric_node/device.rs) keeps
local generation history and checks an active binding on prepare. The
[switch](../../../dra-fabric/examples/switch.rs) already distinguishes
requested and effective membership. The [proposal](proposal.md) addresses
a separate transition between exclusive allocations. See the
[requirements](specs/fabric-access-revocation/spec.md).

## Goals / Non-Goals

Exercise one device authority shared by both modes. Model transfer after
the normal controller has established authority. Keep the controller's
claim revision check, Pending marker, Ready epoch, membership barrier and
verified SkipAll policy unchanged. Exclude hardware qualification, a new
backend trait, storage changes and deployment changes.

## Decisions

### Separate admission from effective access

Replace the fixture's unconditional overwrite with a per-device lifecycle.
Only an open slot admits attachment. A conditional revoke request closes
admission while the old path may still work. A separate device completion
confirms that all access for that binding is disabled. Only a fresh
observation of that confirmed state permits a conditional replacement.
Retain epoch history to prevent reuse. The complete old binding and its
monotonic phase identify the operation. An epoch cannot recur on a slot.

Closing access on submission would hide delayed hardware effects. Waiting
for kubelet cleanup would block a safe transfer indefinitely after a node
disconnects. Instead, check a simulated access attempt using the device's
effective state and, for a local endpoint, its exact attached generation.
The driver must establish equivalent evidence from its own hardware.

### Preserve local ownership of cleanup

The device can disable an epoch without mutating workers' records or files.
A new UID can attach after confirmation while an old UID awaits cleanup.
Same-UID recovery retains the existing conflict and independent drain rules.
A revoked epoch cannot authorize destruction of a replacement. Exercise
this through the metadata service and two worker handles.

### Keep recovery on the device

Each controller pass reads the device again. Simulate dropped replies by
discarding the observation and using a fresh pass. Exercise controller-only
access directly without creating workers, metadata or fake node requests.
Run required operations on both schemas and SkipAll only on 1.37.

## Risks / Trade-offs

- A missing confirmation can stall transfer. Keep the slot unavailable
  and demonstrate recovery by rereading the exact device state.
- A simulated probe cannot qualify physical isolation. Record the limits
  alongside results. A real backend must attest removal across all paths.
- Retired epochs consume memory in this finite exercise. A production
  allocator needs durable uniqueness across device incarnations.

## Migration Plan

Update the standalone example and its tests together. Reverting the
example and documentation restores the previous demo without changing
any deployed state.
