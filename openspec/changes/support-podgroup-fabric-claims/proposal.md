# Proposal

## Why

Issue #13 needs a separate shared fabric for each workload replica.
Kubernetes can generate a claim for a PodGroup and reserve it for the group.
The direct Pod policy deliberately ignores these reservations.

## What Changes

Add opt-in discovery by namespace, PodGroup name and UID, and template
claim alias. Distinguish planning candidates from bound participants.
Check two independent groups under the gated Kubernetes control plane.

## Capabilities

### New Capabilities

- `podgroup-fabric-membership` covers template resolution, group reservation and member evidence.

### Modified Capabilities

None.

## Impact

Only callers selecting 1.37 bindings can opt in. They need scheduling API
discovery, PodGroup and claim reads and namespaced Pod list access.
Default profiles, direct Pod reservations and node preparation stay unchanged.
