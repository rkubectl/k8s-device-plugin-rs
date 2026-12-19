# Separate inventory ownership from node access

## Context

[ResourceSlicePublisher](../../../dra-controller/src/resourceslice.rs) currently fetches
a Node owner, lists by driver and node, rechecks those fields locally and
reconciles a complete `ResourcePool::snapshot()`. The node also contributes
to slice names. [DraPlugin](../../../dra/src/lib.rs) couples initial publication
to node service readiness. Keep that contract. The new caller needs only
the publication operation and the [existing pool model](../../../dra-core/src/dra.rs).

## Goals / Non-Goals

Prove that a single writer can publish one pool accessible from multiple
nodes, recover after restart and withdraw only its own inventory. The
[acceptance scenarios](specs/cluster-wide-resource-publication/spec.md)
define success for this change.

Exclude claim watches, controller deployment, leader election, device sharing
between independent claims, per-device selectors, custom scheduling, hardware
programming and a new CRD. No claim of connectivity, isolation or fault
tolerance follows from a successful scheduling test.

## Decisions

### Who acts, and when

| Situation | Responsible actor | Readiness boundary |
| --- | --- | --- |
| Preprovisioned resource accessible from the selected nodes | Publisher advertises only usable slots. Scheduler selects one and records the allocation. | No external readiness condition. An access selector alone does not suppress kubelet operations. |
| Fabric must be carved after allocation | Future controller observes the claim UID and exact allocation, provisions idempotently and reports device binding success or failure. | Before Pod binding, wait only for global work that can finish without a bound Pod. Leave `bindsToNode` unset on the shared slot. |
| Card, keys or CDI devices need local setup | Kubelet calls the node driver after binding. Prepare and unprepare local endpoints idempotently. | Use a per-Pod endpoint claim when capacity is local. One node leaving cannot destroy the shared fabric. |

The first experiment assumes preprovisioned endpoints. Requiring all node
prepares before binding the first Pod would deadlock. A workload needing a
membership barrier must coordinate it after binding. For a future two-claim
driver, resolve authorized membership explicitly from workload and claim
identities. Claim order, a matching name or the contents of one prepare batch
cannot establish membership. The publisher never writes claim allocation.

### Reuse reconciliation with a separate publication scope

Add an opt-in standalone publication entry point in the existing DRA crate.
Give each writer a stable operator-supplied ID and one access choice across
its snapshot. One selector term or explicit `allNodes: true` suffices for
this experiment. Reject invalid term counts before mutation. Use distinct
pools and publisher IDs for different islands. A synthetic Node would tie
resource lifetime to an unrelated machine.

Keep node naming and owner repair intact. For cluster publication, derive
bounded deterministic names from a separate prefix, driver, writer ID, pool
and chunk index. Persist the writer ID in a dedicated annotation. Neither
the selector nor current membership belongs in the identity. Omit Node
ownership. A namespaced Deployment cannot own a cluster-scoped ResourceSlice.

List by driver through `KubeClientExt`. Recheck driver, writer marker,
non-node access and absence of conflicting ownership locally before mutation.
Inspect foreign objects for pool and name collisions before filtering them
out of cleanup. Kubernetes identifies a pool by driver and pool name alone.
A conflicting create must fail safely even when a different driver was
invisible to the list. Never adopt an unmarked object.

Reuse chunking, generation comparison, stored-field checks and retry policy.
Include access in comparisons and verify the returned scope and marker.
Keep resourceVersion on replace and UID plus resourceVersion on delete.
Finish the whole desired generation before pruning. Reject partial or failed
inventory reads at the caller boundary. An empty authoritative snapshot
withdraws everything owned by that writer.

## Smallest fake-fabric experiment

**Planned, unexecuted.** Stop at the first failed assertion and keep the
request trace or scheduling events. The stages answer different questions.

1. **Offline publication, required.** In the existing mock publisher tests,
   publish one exclusive `slot-0` in `island-a` with a selector for
   `fabric.example.com/island=a`. Return unrelated slices despite filters.
   Recreate the publisher, replay the snapshot, then withdraw it. Expect one
   create, zero replay writes, one conditional delete, no Node GET and no
   mutation of foreign inventory. Inject a stale version and a dropped
   selector in independent runs. Any overwrite, broadened access accepted
   as success, or unsafe cleanup rejects the design. Run under both
   `v1_36` and `v1_37` with stable `resource.k8s.io/v1`.
2. **Placement, separate follow-up.** Use a disposable control plane, two
   workers A and B, isolated kubeconfig, fresh namespace and unique driver,
   DeviceClass and pool. Initially only A matches. Use one named namespaced
   ResourceClaim for the slot and two consumers constrained by hostname
   selectors to A and B. Never set Pod `nodeName`, which bypasses scheduling.
   Bind A first. Confirm B is unschedulable for the access constraint, then
   add B to the island. Both must bind to different nodes using the same
   claim UID and driver/pool/device tuple. A third Pod requesting its own
   exclusive claim must remain unscheduled for lack of a slot. Check events
   and allocation state within a bounded timeout. Unexplained Pending is
   inconclusive. Wrong-island placement, failure to share after B qualifies,
   or a second allocation disproves the model. Capture objects and events,
   remove consumers then claims, withdraw inventory and discard the fixture.
3. **Plugin-free startup, optional follow-up.** Placement alone can be
   observed on 1.36/1.37 even if kubelet subsequently lacks a plugin.
   For a Running assertion use an isolated 1.38 fixture that explicitly
   publishes [`skipNodeOperations: ["*"]`](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/api/resource/v1/types.go#L232-L251)
   and verify the stored field and node support. This requires a separate
   fixture or later publisher support. Do not edit a reconciled slice behind
   its writer. Require both Pods Ready without driver registration.
   `DRAOptionalNodeOperations` is beta and default-on in 1.38, alpha and
   opt-in in 1.37. No stage depends on Job, PodGroup, topology-aware
   scheduling or binding-condition gates. A named claim avoids them.

### Local feasibility checked 2026-12-18

- **Published.** [Kubernetes v1.38.0](https://github.com/kubernetes/kubernetes/releases/tag/v1.38.0)
  shipped December 16. The latest [kind v0.33.0 release](https://github.com/kubernetes-sigs/kind/releases/tag/v0.33.0)
  lists images through v1.37.0. [Docker Hub](https://hub.docker.com/v2/repositories/kindest/node/tags/v1.38.0)
  returned tag not found (404), the v1.38 tag search was empty and the
  v1.37.0 control returned an arm64 manifest. No official v1.38.0 digest
  was available to pin.
- **Cached.** Apple Container 1.8.0 (Homebrew, matching CLI and server)
  held arm64 `kindest/node` indexes for v1.36.1 (`3489c7674813`), v1.36.4
  (`099e049362a1`) and v1.37.0 (`a1ed56cfb0e7`). These are abbreviated
  identifiers for comparison only. No 1.38 image was identified there.
- **Standalone kind.** Homebrew kind v0.33.0 on darwin/arm64 auto-selected
  Podman with `KIND_EXPERIMENTAL_PROVIDER` unset. Its socket was unavailable
  and no Podman machine was listed. That image store could not be inspected.
  Apple Container is outside [kind's providers](https://github.com/kubernetes-sigs/kind/blob/v0.33.0/pkg/cluster/provider.go#L117-L129).
  The upstream custom build route is `kind build node-image v1.38.0 --arch arm64 --image local/k8s-node:v1.38.0`
  followed by kind's explicit `--image` selection. Its [builder uses Docker](https://github.com/kubernetes-sigs/kind/blob/v0.33.0/pkg/build/nodeimage/buildcontext.go#L79-L105),
  absent here. This would be a local build without an official release digest.
- **Native lane.** Use the existing [native helper](../../../dra/README.md#verified-local-apple-container-runs)
  for the later placement test on a supported pin. Installed
  `container cluster-versioned` (alias `k8s-versioned`, 1.8.0-k8s-versioned,
  `7b8465d`) lists the three cached versions and defaults to v1.36.4.
  A custom `--node-image` at creation falls outside the helper's validated
  restart contract. Wait for an official pin and helper qualification for
  native 1.38. No cluster or image build was run. Existing native smoke
  evidence covers earlier drivers only.

## Risks / Trade-offs

- An annotation identifies inventory but cannot authorize writers. Limit
  ResourceSlice write permissions to trusted actors and ensure one active
  writer per identity and disjoint pools. This change offers no fencing.
- A crashed writer leaves advertised inventory. Restart with the same ID.
  On retirement, stop new consumers, drain allocations, publish a verified
  empty snapshot and confirm removal before retiring credentials.
- Server-side changes can reach the scheduler before response checks detect
  them. Test stored fields in isolation before enabling a production policy.

## Migration Plan

Existing node drivers require no changes. Roll out with a fresh driver and
pool. Roll back by retiring that inventory as above. Never convert node-owned
slices in place or reuse a live pool for an incompatible access domain.
