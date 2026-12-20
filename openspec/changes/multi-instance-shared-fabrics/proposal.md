# Proposal

## Why

The shared fabric example makes a second workload wait even when the backend
could provide a second independent fabric. Workloads should be able to request
one fabric each and let the Kubernetes scheduler choose a free slot.

## What Changes

- Add an opt-in pool of fixed, independent slots on one island. Publish the
  complete pool through one writer and keep each slot exclusive to one named
  ResourceClaim. Multiple Pods can share that claim across workers.
- Fence ownership, activation, readiness and release separately for each
  allocation. Reuse a released slot without disturbing other workloads.
- Demonstrate two concurrent workloads and a third waiting for capacity in
  both node-attached and controller-only deployments. Exercise a failed
  activation, controller restart, slot reuse and guarded pool withdrawal.
- Keep the existing single-slot API, default manifests and collective startup
  example compatible. Keep physical card accounting, topology selection,
  dynamic membership and data-plane isolation separate.

## Capabilities

### New Capabilities

- `multi-instance-shared-fabrics` covers concurrent allocation, independent
  recovery and safe retirement of a pool of exclusive shared fabrics.

### Modified Capabilities

## Impact

Extend `dra-fabric` and the `shared_fabric` example, its test fixtures,
documentation and validation. Reuse the cluster ResourceSlice publisher,
Kubernetes DRA scheduling and the existing metadata adapter. The example
continues to use simulated backends in a dedicated, trusted namespace.
No new Kubernetes resource type, scheduler extension or node RPC is needed.
