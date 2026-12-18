# Publish DRA inventory accessible from multiple nodes

## Why

A preprovisioned fabric slot can be reachable from several nodes. The current
publisher ties both access and cleanup to one Node. Advertising a separate
copy on each node risks allocating the same slot twice.

## What Changes

- Let a caller publish one authoritative snapshot for a driver and a stable
  publisher identity, accessible on all nodes or on nodes matching one
  selector. Reuse the existing pool and device model.
- Keep ownership independent of reachability. Preserve generation, retry
  and guarded cleanup behavior across updates and restarts.
- Leave the node plugin's constructors, ownership, object names and readiness
  unchanged. Exercise both paths against a fake Kubernetes API.
- Define a separate scheduling experiment with one exclusive fake slot and
  one named claim shared by two Pods. See [design and validation](design.md).

## Capabilities

### New Capabilities

- `cluster-wide-resource-publication` covers safe publication and withdrawal
  of non-node-local ResourceSlices by a single writer.

### Modified Capabilities

None.

## Impact

The change would extend the DRA runtime publisher and its tests. It needs
cluster-scoped ResourceSlice permissions, with no Node lookup for this path.
The existing Kubernetes 1.36 and 1.37 schema targets remain in scope.
No new crate, controller service, CRD, feature gate or kubelet protocol change
is required for publication. Claim reconciliation and hardware programming
remain separate decisions.
