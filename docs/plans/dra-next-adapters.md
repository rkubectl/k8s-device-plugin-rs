# Next DRA adapters

## Shared fabric and node-local endpoints (2026-12-30)

The [two-worker endpoint example](../../dra/examples/shared_fabric/endpoints/README.md) implements [#10](https://github.com/rkubectl/k8s-device-plugin-rs/issues/10).
Two Pods share an island and address block. Each also requests a local NIC
and accelerator. One controller must see both endpoints before binding.
The [proposal](../../openspec/changes/support-fabric-endpoint-claims/proposal.md),
[design](../../openspec/changes/support-fabric-endpoint-claims/design.md) and
[task list](../../openspec/changes/support-fabric-endpoint-claims/tasks.md)
track this milestone under Beads epic `8te9`. The existing dedicated
namespace policy is sufficient for the first deployment example.

### Delivery order

| Order | Work | Evidence needed |
|---|---|---|
| 1 | [#14](https://github.com/rkubectl/k8s-device-plugin-rs/issues/14) · `8te9.1` · Edit device conditions by type | A retry preserves another writer's new condition. Explicit removal, merged limits, allocation checks and old replacement semantics pass. |
| 2 | [#12](https://github.com/rkubectl/k8s-device-plugin-rs/issues/12) · `8te9.2` · Observe extra claims and unbound candidates | Resolve a generated local claim alongside one direct fabric reference. Keep unbound candidates out of access decisions and preserve strict defaults. |
| 3 | [#10](https://github.com/rkubectl/k8s-device-plugin-rs/issues/10) · `8te9.3` · Combine both APIs | Show both successful scheduling and bounded failure with a missing peer. Verify stale work, restart, teardown and reuse in the two-slot fixture. |
| 4 | [#11](https://github.com/rkubectl/k8s-device-plugin-rs/issues/11) · `c3yr` · Opt into all namespaces | Prove safe retirement under namespace churn and late allocations before offering the option. |
| 5 | [#13](https://github.com/rkubectl/k8s-device-plugin-rs/issues/13) · `gf2o` · Discover PodGroup reservations | Reuse the [gated workload fixture](../dra-workload-claims.md) after direct reservation discovery works. |

The [1.37 and 1.38 checks](../dra-design.md#shared-slot-with-per-pod-endpoints-on-kubernetes-1370) exercise #10 with the #12 and #14 APIs. Use the same driver with distinct cluster
and node pool names and a stable cluster writer. Keep the shared claim
exclusive to one slot. Use [binding conditions](../dra-binding-conditions.md)
on each NIC for collective programming, leaving slot readiness independent
of Pod arrival. Node preparation follows binding. Application-level
collective startup remains a separate, optional step.

### Release readiness on 2026-12-31

Recommend **0.11.4** for the first three items. Candidate
[`56ae042`](https://github.com/rkubectl/k8s-device-plugin-rs/commit/56ae04237fa460c8ac668b21ac6b82e14a61bd02)
passed [14 CI jobs](https://github.com/rkubectl/k8s-device-plugin-rs/actions/runs/52940602723)
and [both regular Kubernetes 1.38 checks](https://github.com/rkubectl/k8s-device-plugin-rs/actions/runs/52940602619).
See the [worker and control-plane evidence](../validation/8te9-2026-12-31.json)
and the [external consumer checks](../../dra/hack/check-consumer-schemas.sh).

Compared with 0.11.3, the controller adds by-type condition edits, a
revision-checked variant and a new non-exhaustive error. Fabric adds
explicit multi-claim and candidate observations. Existing method signatures,
bound-only defaults, single-device slot checks and status replacement
semantics remain intact. The runtime and facade re-export the new error.
The schema choices, Rust minimum, kubelet pin and workspace h2 override
stay unchanged. Consumers using the new APIs should require at least
0.11.4 once available.

A clean-clone package listing covered ten public crates and included the
endpoint source, manifests and tests. The patch dry run advances all ten
together, including six unchanged crates. No version, tag or registry
change was made. Run the tag-first release and verify the versioned
packages separately when authorized. Wider tenancy, PodGroup discovery,
full 1.38 worker replay and physical qualification remain separate.

### Independent policy work

- **All namespaces.** Plan a separate opt-in scope across controller,
  worker and retirement operations. Keep existing single and fixed-set
  defaults, RBAC and drain rules intact. Document cluster-wide read and
  status privileges, admission, quota and tenant isolation. Preserve full
  owner identity, epoch checks and occupancy before authorization. Stop new
  allocations and account for pending work before retirement. Require
  complete fresh observations before release and again before withdrawal,
  no allocations anywhere for the driver and pool, confirmed revocation
  and every slot idle. Unrelated claims may remain. Test late allocations,
  malformed lists, namespace recreation and equal claim names. A single
  empty result cannot prove quiescence. Defer dynamic label selection.
- **PodGroups.** Keep the default profiles unchanged. Discover the served
  API and required gates. Verify the group UID, generated claim mapping,
  owner and group reservation before considering member Pods. A group
  reference alone cannot prove scheduling or access rights. Bound discovery
  and document any broader RBAC. Test unscheduled members, replacement
  groups with reused names, per-replica isolation and garbage collection.

### Existing work to carry forward

- [v0.11.3](v0.11.3-release.md) supplies the conformance checks and recovery
  examples. Keep the [NATS checks](../../dra/examples/nats_fabric/README.md)
  added on main for actual TLS traffic, isolation, retired keys and lost
  confirmation with persistent ConfigMaps. Reuse the simulated switch for
  local attachment and interrupted recovery. Reassess a shared asynchronous
  conformance API only if another backend needs the same request, confirmation
  and enrollment steps.
- Keep the 1.36 and 1.37 consumer matrix and the 1.38 scheduler, claim,
  protocol and node RPC checks with 1.37 bindings. Full two-worker 1.38
  replay (`wtd6`) still needs a qualified native arm64 image and the
  [matched 1.37 baseline](../validation/rj24-2026-12-19.json). Retain the
  current runner through replay. Revisit the private Rust validation tool
  (`qr2n`) after parity evidence is available.
- Physical qualification (`d9zy`) needs a device model, control API,
  isolated test endpoints and a rollback procedure. Verify traffic and
  revocation independently of controller state across lost replies, an
  offline worker and reassignment. The consumer request supplies a topology
  but no test hardware.
- The advanced-adapter backlog (`qt7.6`) remains deferred. A NIC request
  alone does not specify a post-CNI update contract, capacity sharing or
  new attribute semantics.

## Earlier adapter roadmap (2026-11-06)

The original `qt7` framework baseline is complete: `qt7.1` through `qt7.5`
delivered the v1.36 contract and reproducible validation image, native baseline
acceptance, authoritative ResourceSlice reconciliation, liveness/lifecycle and
deployment guidance, and opt-in resource-health streaming. The advanced epic
`qt7.6` is now independent of that completed baseline.

The earlier nine selected advanced-adapter children are closed, including
container identity and scalar attributes. GitHub
[#2](https://github.com/rkubectl/k8s-device-plugin-rs/issues/2) now supplies a
concrete card/pair consumer for partitionable devices. Tasks `qt7.6.9` and
`ls9` completed its implementation and acceptance on native v1.36.1 and
v1.37.0, including unchanged polls, scheduler exclusion/release and CDI; see the
[shared-counter guide](../dra-shared-counters.md). Other capabilities remain
deferred until a consumer selects a concrete integration contract:

| Remaining capability | Consumer information needed |
|---|---|
| Consumable capacity | Partial-capacity reservation and release semantics. |
| Node-allocatable-resource mapping | Target node resource and consuming workload. |
| List-type and derived attributes | Inventory values and selection expressions requiring them. |
| Network/post-CNI and live metadata | Update lifecycle and container-facing consistency contract. |

Task `k8s-device-plugin-rs-mok` completed native multi-node readiness,
drain/recovery and immutable-image upgrade validation with the widget fixture
and RPC probe. The fresh v1.36.1 control plane and two workers passed with
distinct immutable images, `maxSurge: 0` and `rosetta=false`; failure/cleanup
tests and full CI passed. The owned cluster was deleted and the original
environment preserved. See the [run guide and dated evidence](../dra-multi-node.md#acceptance-2026-11-05).
This work is independent of the advanced-feature epic and enables no
additional DRA feature gates.

Successful widget acceptance establishes framework lifecycle evidence.
A hardware driver still needs representative deployment qualification for its
actual devices, mounts, credentials, admission policy and cleanup. The
[production deployment contract](../../dra/k8s/README.md#production-deployment-contract)
and its multi-node gates retain that boundary; closing `qt7` does not certify
a hardware deployment. The dated sections below preserve the earlier scope
and acceptance history.

## Selected adapter cycle (2026-10-23)

On 2026-10-23 the maintainer selected this sequence:

1. `qt7.6.3`: Device taints, including administrator DeviceTaintRules.
2. `qt7.6.4`: Device binding conditions.
3. `qt7.6.5`: Workload ResourceClaims.
4. `qt7.6.6`: Resource-pool status.

Reassess after those four. Keep the other advanced capabilities deferred.
The existing validation-only widget driver supplies reproducible consumers;
no hardware backend or production deployment is implied by those fixtures.

## Compatibility and evidence

Keep the default v1.36 baseline, existing ResourcePool implementations and
PoolDevice struct literals working. Add an optional complete inventory
snapshot to ResourcePool, with a default conversion from the existing
`devices()` method and correct Arc delegation. An inventory-device wrapper
carries opt-in metadata and leaves the v0.1.0 PoolDevice layout intact.
New extensible types use constructors/builders. The publisher reads one
complete snapshot per reconciliation.

The original planning session used exact source reads for the core trait,
Arc delegation, ResourceSlice publication/generation comparison, claim
resolution, status publication, and relevant tests because graph tools were
unavailable. Verify live API
discovery on the target profile as well as published Kubernetes documentation.
Taints and administrator rules are stable in v1.37; binding conditions remain
beta/default-on. Workload ResourceClaims are beta/default-off in v1.37, and
resource-pool status is alpha/default-off.
The original adapter cycle used the k8s-openapi 0.28 v1.36 schema. The
2026-11-04 upgrade to k8s-openapi 0.29 targets v1.37; keep explicit discovery
for optional APIs because generated types do not imply server availability.

## NUMA dependency review

The maintainer authorized standard NUMA attributes wherever a selected
capability depends on them. The selected generic paths use taint policies,
claim readiness conditions, PodGroup claim references, and pool-status
filters; none of the current widget fixtures requires NUMA co-placement.
The core already publishes qualified integer attributes, so a backend with
known locality can supply `resource.kubernetes.io/numaNode` through
`PoolDevice::attribute(..., AttributeValue::Int(node))`. Unknown locality
must remain absent, including a Linux sysfs value of -1; do not invent NUMA
node 0 for the fake widget. Scalar NUMA attributes need no gate. List-form
NUMA values require DRAListTypeAttributes and remain outside this cycle
unless an actual selected adapter needs them. Recheck this decision when
the binding controller and workload fixture are implemented.

Reference: [Kubernetes standard DRA device attributes](https://kubernetes.io/docs/reference/node/dra-standard-device-attributes/).

## 1. Device taints

Add pure core taint/effect types and inventory builders; publish them as
ResourceSlice devices. Preserve server-defaulted timeAdded values for
unchanged taints, normalize empty values/order, respect the 16-taint limit,
and split tainted slices at 64 devices. Taint addition/removal must advance
the pool generation exactly when required; repeated snapshots must converge.
Do not infer taints from health or implement a second eviction controller.

Extend the fake widget backend with explicit validation-only taint controls.
Test NoSchedule rejection, matching claim tolerations, NoExecute eviction,
cleanup, and unpreparation. Validate driver taints on v1.36 and both driver
and administrator taints on v1.37, where taints/rules are stable. Administrator
rules remain operator-owned and must not widen the driver's RBAC.

## 2. Device binding conditions

Publish opt-in binding and failure-condition names with inventory metadata.
Add an opt-in field-preserving operation to the existing UID/allocation-checked
ClaimDeviceStatusPublisher so a node preparer reporting data cannot erase
readiness conditions reported by a controller. Keep the existing complete-entry
publication behavior available. Report conditions from a separate
controller/monitor before Pod binding; reporting
only from NodePrepareResources would deadlock scheduling. Supply a small
validation controller and fixture proving allocation remains unbound until
readiness, successful binding/CDI afterward, and failure-condition handling.
Keep allocation/scheduling ownership in Kubernetes.

## 3. Workload ResourceClaims

Discover the served PodGroup/Workload API and required feature gates on an
isolated v1.37 validation profile. Add a workload/PodGroup shared-claim
example and live fixture. Verify multiple member Pods can use one claim,
UID-safe/idempotent preparation, and that removing one consumer does not
release devices while another still uses them. Confirm final cleanup and
unpreparation. Change the runtime only if this exercise reveals a real gap.

## 4. Resource-pool status

Provide an opt-in client/example for ResourcePoolStatusRequest, using API
discovery, bounded waiting, and explicit request cleanup. Kubernetes'
controller owns the result calculation; do not duplicate its accounting in
the driver. On a gated validation profile prove total/allocated/available
counts before, during, and after a widget claim, and report unsupported APIs
clearly. Keep alpha APIs out of default driver behavior.

## Validation and completion

Each child records focused unit/integration tests, strict Clippy/format
checks, live evidence where required, docs, and a synchronized Beads export
in its implementation commit. Preserve maxSurge: 0 and rosetta=false. Run
profiles serially and restore the default v1.36 profile after validation.
Gate-dependent tests use an isolated profile rather than changing the
standard matrix's feature configuration. Commit the selected plan before
implementation; close only children whose acceptance checks actually pass.

References verified on 2026-10-23:

- https://kubernetes.io/docs/reference/command-line-tools-reference/feature-gates/
- https://kubernetes.io/docs/concepts/resource-management/dynamic-resource-allocation/device-taints/

## Progress

- `qt7.6.3` completed on 2026-10-23. The [taint guide](../dra-device-taints.md#validation-evidence-2026-10-23)
  records passing native v1.36.1/v1.37.0 acceptance, administrator rules,
  full CI, and baseline restoration. The remaining children retain the
  selected order; no NUMA dependency has been introduced by the taint path.

- `qt7.6.4` completed on 2026-10-23. The [binding guide](../dra-binding-conditions.md#validation-evidence-2026-10-23)
  records successful native readiness/failure lifecycles on both profiles,
  cooperative status publication, full CI, and baseline restoration.
  Node pinning uses the allocation selector and does not require NUMA.

- `qt7.6.5` shared lifecycle acceptance passed on 2026-10-23. The
  [Workload guide](../dra-workload-claims.md) records the isolated gated
  profile and same-UID two-Pod lifecycle. No runtime change or NUMA
  dependency was needed for Basic scheduling.

- `qt7.6.6` completed on 2026-10-23. The [pool-status guide](../dra-pool-status.md)
  records native total/allocated/available snapshots, explicit query cleanup,
  a shared-claim regression, full CI and restoration of the sole baseline.
  The client performs on-demand discovery and has no default driver side effects.

## Reassessment after the selected cycle — 2026-10-23

All four selected children are closed. Taints and binding conditions passed
on the standard v1.36/v1.37 profiles; shared claims and pool status passed on
the isolated gated v1.37 profile. The original v1.36 baseline remains the
compatibility contract. These examples validate the generic integration
paths; real attachment, device discovery and hardware cleanup remain the
backend author's responsibility.

No selected adapter requires NUMA attributes: taints are policy, binding
uses readiness and node selectors, the shared-claim fixture uses Basic
scheduling, and pool queries filter driver/pool. The existing scalar integer
attribute API is sufficient for a backend that knows its NUMA node; unknown
or -1 locality must be omitted. Do not add invented topology to the widget.
A real NUMA-constrained consumer would justify a separate discovery/example
follow-up; it does not block the completed cycle.

The following table records the deferred scope at that checkpoint; the
current roadmap above accounts for later container-metadata completion and
the selected shared-counter work.
Keep further capability work deferred until a consumer selects it:

| Remaining capability | Consumer information needed before implementation |
|---|---|
| Partitionable devices and shared counters | A backend with an explicit partition/resource-sharing model and device lifecycle. |
| Consumable capacity | A backend/application requiring partial or shared device capacity and concrete reservation semantics. |
| Device metadata in containers | The metadata an application needs and its container-facing contract. |
| Node-allocatable-resource mapping | The node resource and workload that should use that mapping. |
| List-type and derived attributes | Real inventory values and selection expressions that scalar attributes cannot express. |

The pool client intentionally exposes the installed v1.36 typed count schema;
v1.37 partition/shareable summaries belong with the first two deferred
capabilities. No further adapter is selected automatically. The useful next
decision is a real backend/workload integration target, then selecting only
its required capability. `qt7.6` stays deferred to preserve this unfinished
scope rather than implying the entire advanced-feature roadmap is complete.


## Next selected design — 2026-10-23

The maintainer selected container metadata as the next capability and chose
identity plus driver-selected attributes for its first implementation.
[The separate design](dra-container-metadata.md) is tracked as `qt7.6.7`.
Implementation `qt7.6.8` completed on 2026-10-24; the
[metadata guide](../dra-container-metadata.md) records native acceptance,
compatible APIs and persistence/cleanup behavior. Network/post-CNI and live
updates remain deferred. The four-adapter cycle above remains complete.
