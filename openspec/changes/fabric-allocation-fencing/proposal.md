# Proposal

## Why

[Two-worker validation](../../../docs/validation/c59t-2026-12-18.json) showed that
Kubernetes can reassign a slot while the former claim still exists. A backend
that outlives the controller must also distinguish successive allocations of
one claim so a delayed operation cannot release the current fabric.

## What Changes

- Give the shared fabric example a durable, simulated single-slot backend
  independent of ResourceClaim status and controller Pod lifetime.
- Issue an allocation epoch for each acquisition. Keep the claim UID as the
  public fabric ID and keep the existing workload and CDI mount contract.
- Require current ownership for provisioning, readiness, new node attachments
  and release. Recover interrupted operations by reading durable state.
- Exercise missed deallocations, conflicting updates, provisioning failures,
  partial node attachment, stale teardown and restart on both supported schemas.

## Capabilities

### New Capabilities

- `fabric-allocation-fencing` protects a simulated slot against stale operations
  across allocations, retries and controller restarts.

### Modified Capabilities

None. This extends the unarchived shared-fabric example while preserving its
one-slot publication, UID-based identity and local detach requirements.

## Impact

The example gains a private controller-owned ConfigMap in `fabric-system`,
narrow RBAC and an additional device status field. The live validation
scripts and example documentation must understand the new ownership checks.
Use a clean, drained fixture for rollout. Keep fencing policy in the example
and preserve existing runtime callers. No hardware, new CRD, network traffic
or Kubernetes 1.38 dependency is required.
