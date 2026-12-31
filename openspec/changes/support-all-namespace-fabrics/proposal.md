# Proposal

## Why

[Issue #11](https://github.com/rkubectl/k8s-device-plugin-rs/issues/11) asks
for a shared fabric that new namespaces can use without draining the pool
each time tenancy changes. A cluster-wide deployment cannot wait for every
namespace to be empty before it retires one pool.

## What Changes

- Add an explicit all-namespaces policy for a slot or pool. Retain the
  existing single-namespace and fixed-set constructors, permissions and
  dedicated-namespace drain rules.
- Observe occupancy across the cluster. Keep every claim, allocation,
  backend and worker identity check, including acquisition epochs.
- Allow unrelated claims to remain during all-namespace retirement.
  Require an external barrier against new and in-flight allocations,
  fresh pool-wide claim checks before release and withdrawal, confirmed
  revocation and a complete set of idle slots.
- Demonstrate the policy on the two-slot fixture with namespace churn,
  equal claim names, denied reads, late allocations and safe recovery.

## Capabilities

### New Capabilities

- `fabric-cluster-tenancy` covers explicit cluster-wide namespace eligibility
  and the retirement protocol for a fabric shared by changing tenants.

### Modified Capabilities

None. Existing deployments keep their dedicated-namespace policy.

## Impact

[Bead `c3yr` and the roadmap](../../../docs/plans/dra-next-adapters.md#independent-policy-work)
cover the fabric library, its consumers, isolated test permissions and
operator guidance. The existing broker and endpoint deployments keep their
configured namespaces. No protocol, persisted owner, schema or default RBAC
change is required. Namespace selectors and PodGroup discovery are separate work.
