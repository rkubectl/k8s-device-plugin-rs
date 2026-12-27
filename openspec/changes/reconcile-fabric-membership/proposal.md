# Proposal

## Why

Drivers can discover eligible Pods with `MembershipPolicy::observe`, but each
backend still has to decide which access to remove and when replacements
can join. A premature grant can give a departing Pod and its replacement
access to the same hardware endpoint.

## What Changes

- Add a deterministic, pool-wide decision API to `dra-fabric` for per-Pod
  access. Preserve unchanged grants, exclude conflicting identities and
  require confirmed removals before additions.
- Require current allocation and membership evidence before applying a
  decision. Recover after a failed write or restart by reading durable state.
- Migrate the NATS controller and exercise the same decisions with a
  simulated hardware backend that programs per-Pod endpoint access.
- Provide reusable conformance cases and a compiled external consumer
  example covering required node operations and controller-only allocation.

## Capabilities

### New Capabilities

- `fabric-member-access` governs changes to authorized participants during
  the lifetime of an active allocation.

### Modified Capabilities

None. Preserve [Pod discovery](../extract-fabric-membership/specs/fabric-consumer-discovery/spec.md),
[managed workload behavior](../dynamic-fabric-membership/specs/dynamic-fabric-membership/spec.md)
and the [NATS contract](../kubernetes-nats-fabric/specs/nats-fabric-membership/spec.md).

## Impact

This is an additive API for external controllers. Backends retain control of
authentication, conditional writes and confirmed revocation. The change
keeps the existing allocation fences, RBAC, wire formats and 1.36 and 1.37
schema choices. It adds no broker or kubelet dependency to `dra-fabric`.
Physical device integration, local endpoint cleanup and capacity scheduling
remain separate work. Bead `9ptj` tracks this proposal.
