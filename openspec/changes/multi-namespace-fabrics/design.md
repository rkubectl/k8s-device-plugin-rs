# Design

## Context

[FabricSlot](../../../dra-fabric/src/lib.rs) stores one namespace. Its owner
record already includes namespace, name and UID. [FabricPool](../../../dra-fabric/src/pool.rs)
reads snapshots before listing claims, counts owners by UID and defers reuse
until it observes a completed release. The current example checks a fixed
namespace during backend decoding and node preparation. The existing
single-namespace withdrawal requires an empty dedicated namespace.

## Goals / Non-Goals

Keep existing callers and permissions working. Share the same ownership
protocol and wire format in both modes. Add an opt-in demonstration on the
existing two-slot pool. Exclude dynamic policy reload, per-tenant quotas,
collective membership changes, broker integration and physical isolation.

## Decisions

### Configure one policy for the whole pool

Keep existing constructors. Offer an explicit opt-in for a fixed allowlist
of dedicated workload namespaces. Reject empty or malformed names, duplicates
and wildcard values at configuration time. Reuse one policy for allocation
checks, backend validation including withdrawal, readiness and node attach.
A stored owner outside policy requires operator intervention. Stop submissions,
drain and retire using the old policy before changing membership.

### Separate observation from authorization

Read the backend snapshots, then call `all_resource_claims()` once for the
whole pool. Per-namespace lists could miss other allocations or combine
inconsistent observations. Preserve `resource_claims(namespace)` for legacy
instances. Reject list errors, pagination and ambiguous device identity.
Identify occupied slots before authorizing the claim. Filtering out a
disallowed holder would make an occupied slot appear free. Block that slot,
report a conflict and preserve safe peer progress. Keep UID fencing across
slots and conditional backend updates unchanged.

Patch only the validated claim's exact namespace and name with its UID and
resourceVersion. Check the namespace on both node reads as well as the
requested UID, allocation, epoch and active backend owner. Never use the
client's default namespace as a fallback for a missing identity.

### Retire safely

After stopping new submissions and publication, require all permitted
dedicated namespaces to be empty, including unallocated and terminating
claims. Elsewhere reject any allocation for this driver and pool or any
unclassifiable allocation. Ignore demonstrably unrelated claims. Repeat
the check after conditional releases, identity checks and fresh idle reads.

### Deploy with limited permissions

Keep the existing overlays unchanged. Add opt-in overlays for two fixed
namespaces and reuse the multi-slot example. Add only a cluster-scoped
claim list grant for the controller. Bind status patches in each permitted
namespace and claim reads there for required workers only. Preserve the
driver-specific permission and named backend object grants. Controller-only
mode has no node service or node permissions.

## Risks / Trade-offs

- Cluster lists expose claim metadata and configuration to the trusted
  controller and scale with cluster size. Limit this permission to opt-in
  controllers. Failure to list must never fall back to a narrower view.
- The scheduler can allocate a slot before the controller sees the claim.
  Enforce DeviceClass eligibility through admission, including templates,
  aliases and alternate requests. Protect DeviceClass management. A controller
  alone cannot prevent capacity exhaustion by unauthorized submissions.
- Validate same-name claims and independent status routes with API mocks and
  render both overlays. Exercise saturation and handoff on isolated workers
  before making live or hardware claims. Preserve the separate 1.38 replay.
