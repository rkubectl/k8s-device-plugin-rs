# Proposal

## Why

The NATS example grants a fabric to two named Pods. A StatefulSet changes
size and a Job replaces failed Pods with new names. Both should be able to
share a named ResourceClaim without the operator maintaining a Pod roster.

## What Changes

- Add an opt-in example for one StatefulSet and one Indexed Job, each
  using its own pre-created claim and service account. Keep the fixed-pair
  installation and its permissions unchanged.
- Discover candidates from claim reservations and verify the current Pod,
  workload controller, allocation and public key before granting access.
  Revoke departed members before replacements join.
- Separate fabric provisioning from peer readiness and Job completion.
  Exercise scale, replacement, retry and drain in both node modes.
- Keep the cluster-wide claim list. Restrict additional reads to the
  dedicated workload namespaces. Make support for generated Pod names
  conditional on a separate, explicit RBAC opt-in.

## Capabilities

### New Capabilities

- `dynamic-fabric-membership` covers reservation-based enrollment and
  retirement for controller-managed Pods sharing a fabric.

### Modified Capabilities

None. The fixed pairs in [kubernetes-nats-fabric](../kubernetes-nats-fabric/proposal.md)
remain a separate installation.

## Impact

Changes stay in the [private example](../../../dra/examples/nats_fabric/README.md),
its overlays, tests and validation documentation. Reuse the two-slot pool,
broker supervisor, TLS and node plugin. No new CRD, published API, public
backend trait or runtime dependency is needed.
