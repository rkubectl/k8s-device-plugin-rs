# Proposal

## Why

A worker can program an endpoint and then lose the RPC response or fail
during CDI publication. The existing fabric examples validate the claim
and return metadata, so driver authors still need a working example of
recovering that earlier local effect.

## What Changes

- Add a standalone Rust example of a Required-mode worker using the public
  `ClaimPreparer` and `FabricPool::validate_attachment` APIs.
- Simulate a device whose local attachments survive worker restarts. Show
  how to recover interrupted attach and detach operations using durable
  evidence and conditional device operations.
- Exercise a failed CDI publication after a successful attach, repeated
  calls, cancellation, two independent workers and reuse of the same claim
  UID under a fresh epoch.
- Document the limits of UID-only unprepare and show how to refuse
  ambiguous cleanup while protecting replacement attachments.

## Capabilities

### New Capabilities

- `fabric-node-recovery` covers recovery of local endpoint effects across
  worker interruption, replay and allocation changes.

### Modified Capabilities

None. Preserve [attachment validation](../extract-fabric-node-attachment/specs/fabric-node-attachment/spec.md),
[allocation fencing](../fabric-allocation-fencing/specs/fabric-allocation-fencing/spec.md)
and [local cleanup](../shared-fabric-lifecycle/specs/shared-fabric-lifecycle/spec.md).

## Impact

Work is limited to a reference consumer, tests and integration guidance.
Keep the controller-only path independent of the node runtime. Preserve
both Kubernetes schemas, kubelet RPCs, CDI paths, metadata formats and
worker permissions. No new public backend trait or hardware dependency
is proposed. Bead `75fz` tracks the proposal.
