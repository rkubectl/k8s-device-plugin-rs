# Dynamic Resource Allocation (DRA) support — design

Status: **v1.36 framework baseline complete** (`qt7`). The compatibility
target is Kubernetes v1.36 using stable `resource.k8s.io/v1` with the default DRA
configuration. Live baseline validation completed on Kubernetes v1.36.1
linux/arm64 through the checked-in smoke path. The native v1.36.1/v1.37.0 profiles also passed the guarded matrix with
opt-in device-taint and binding-condition fixtures on 2026-10-23. See
[cluster validation](#cluster-validation) for the exact exercised path and
remaining production boundaries.

The completed baseline epic is separate from the standalone, deferred
`qt7.6` advanced-feature roadmap. Task `k8s-device-plugin-rs-mok` now tracks
multi-node drain/recovery and immutable-image upgrade validation with the
widget fixture. The [current roadmap](plans/dra-next-adapters.md) distinguishes
that framework validation from hardware-specific production qualification.

## Background

The framework currently implements the classic [Device Plugin
API](https://kubernetes.io/docs/concepts/extend-kubernetes/compute-storage-net/device-plugins/)
(`core`/`proto`/`lib`, see root [README.md](../README.md)). That work is
essentially complete (epic `o99`, only validation — `o99.12` — still open).

[Dynamic Resource Allocation](https://kubernetes.io/docs/concepts/scheduling-eviction/dynamic-resource-allocation/)
(DRA) is Kubernetes' newer resource-scheduling model: instead of a plugin
answering kubelet's `Allocate` call synchronously, a driver publishes its
devices as `ResourceSlice` API objects, the **scheduler** decides which
devices satisfy a pod's `ResourceClaim`s, and kubelet calls the driver's
`NodePrepareResources` RPC with a claim reference for the driver to resolve
and turn into container-visible devices (CDI names, mounts, etc.).

This is exploratory, post-POC scope — see project memory: the customer POC on
the classic Device Plugin API takes priority, and this design deliberately
does not gold-plate DRA support before that ships.

### Compatibility baseline

The supported compatibility target for this work is Kubernetes **v1.36** with
the stable `resource.k8s.io/v1` DRA API and default DRA feature configuration.
This is deliberately narrower than every capability exposed by a newer
cluster: Phase 1 uses the core ResourceSlice/ResourceClaim allocation and
kubelet prepare/unprepare path only. It does not rely on extended-resource
integration, device taints, device-health reporting, partitionable devices,
consumable capacity, or other optional DRA APIs. Driver-owned
`ResourceClaim.status.devices` reporting is an explicit exception: it is beta
and default-on in v1.36, then GA in v1.37; a v1.36 operator that disables
`DRAResourceClaimDeviceStatus` must not enable the publisher.

The v1.36 target is both a documented contract and a completed live-cluster
test result. On 2026-09-01, Kubernetes v1.36.1 on linux/arm64 completed the
checked-in ResourceSlice-to-CDI smoke path under Apple Container with Rosetta
disabled. Beads task `k8s-device-plugin-rs-qt7.2` records that evidence.

### Reference material

This design leans on the official KEP and its two companion Go
implementations rather than inventing the shape from scratch:

- [KEP-4381: DRA with structured parameters](https://github.com/kubernetes/enhancements/tree/master/keps/sig-node/4381-dra-structured-parameters)
  — the design doc itself, plus `components.png`/`kubelet.png` diagrams of
  how the scheduler, kubelet, API server, and drivers interact.
- [`k8s.io/dynamic-resource-allocation`](https://github.com/kubernetes/kubernetes/tree/master/staging/src/k8s.io/dynamic-resource-allocation)
  — the official (no-compatibility-guarantee) Go helper library for driver
  authors. Two packages map directly onto this design:
  - [`kubeletplugin`](https://github.com/kubernetes/kubernetes/tree/master/staging/src/k8s.io/dynamic-resource-allocation/kubeletplugin) —
    `noderegistrar.go` (pluginwatcher registration) + `registrationserver.go`
    + `draplugin.go` (the `NodePrepareResources`/`NodeUnprepareResources`
    harness). This is the direct analog of our proposed
    `DraRegistrationServer` + `DraPluginService` + `DraPlugin::run()`.
  - [`resourceslice`](https://github.com/kubernetes/kubernetes/tree/master/staging/src/k8s.io/dynamic-resource-allocation/resourceslice) —
    `resourceslicecontroller.go` + `tracker/` is the analog of our
    `ResourceSlicePublisher`, but production-grade: workqueue-based,
    per-pool sync delay, and a mutation cache to absorb informer lag. Our
    reconciler adopts its desired-state, generation/count, and safe-delete
    model; an informer-backed workqueue and mutation cache remain future
    production scalability work (see [Phasing](#phasing)).
- [`kubernetes-sigs/dra-example-driver`](https://github.com/kubernetes-sigs/dra-example-driver)
  — reference driver built on the helper library. It ships **three**
  binaries: `dra-example-kubeletplugin` (the node-local DRA driver — what
  our `dra` crate's Phase 1 corresponds to), `dra-example-controller` (an
  *optional* extension point for the `BindingConditions` plugin, not core
  allocation — structured parameters put allocation in the scheduler, so no
  driver-side allocation controller is required), and `dra-example-webhook`
  (a validating admission webhook, out of scope here). Phase 1 only needs
  the kubeletplugin equivalent.

## Why this isn't just "a new proto to compile"

The Device Plugin API is self-contained: plugin ↔ kubelet, one gRPC service,
one registration call. DRA pulls in a materially different subsystem:

| Concern | Device Plugin API (today) | DRA |
|---|---|---|
| Registration | Plugin is the gRPC **client**; calls kubelet's `Registration.Register` on `/var/lib/kubelet/device-plugins/kubelet.sock` | Inverted: plugin **serves** `Registration` (`GetInfo`/`NotifyRegistrationStatus`) on a socket under `/var/lib/kubelet/plugins_registry/`; kubelet's pluginwatcher connects to it |
| Main service | `DevicePlugin` (`ListAndWatch`, `Allocate`, ...) served on `/var/lib/kubelet/device-plugins/` | `DRAPlugin` (`NodePrepareResources`/`NodeUnprepareResources`) served on `/var/lib/kubelet/plugins/<driver-name>/`, endpoint advertised via `GetInfo` |
| Inventory publishing | Pushed to kubelet directly over the socket (`ListAndWatch` stream) | Published as `ResourceSlice` objects on the **API server** — requires a real Kubernetes client, not just a kubelet socket |
| Allocation decision | Made by the plugin itself (`allocate`/`preferred_allocation`), called synchronously by kubelet | Made by the **scheduler**, written into `ResourceClaim.status.allocation`. The plugin's `NodePrepareResources` only receives a claim reference (namespace/uid/name) and must read the claim back from the API server to see what was allocated |
| Health | Polled via `ListAndWatch` diffing (already built) | Optional `DRAResourceHealth.NodeWatchResources` stream, compiled in DRA and activated explicitly by the backend |

So DRA needs a Kubernetes API client (list/watch `ResourceClaim`, create/
update/delete `ResourceSlice`) in addition to the kubelet-facing gRPC
plumbing — a different dependency footprint than `lib` has today (`tonic`/
`tokio` only, no `kube`/`k8s-openapi`).

## Non-goals (for this phase)

- Supporting DRA API versions other than `v1` (no `v1beta1` compatibility
  shim for pre-1.34 clusters).
- Enabling Kubernetes resource-health feature gates on older clusters; the
  runtime protocol is compiled in DRA and activated explicitly by a backend.

These are explicitly future phases, not rejected — see [Phasing](#phasing).

## Proposed crate shape

This original proposal is superseded by the split: DRA contracts now live in
`dra-core`, while classic core retains shared health and socket primitives.
The `dra-controller` crate owns ResourceSlice publication, claim and pool
status and typed Kubernetes API access. The node runtime re-exports these
APIs, owns kubelet registration, preparation and CDI, and uses the same
publisher for node-local inventory.
The runtime compiles protocol health support and activates it per backend.
The following layout and protocol notes record the initial design.

Keep the existing `core`/`proto`/`lib` separation intact for classic
device-plugin users; don't force `kube`/`k8s-openapi` onto them. Add a new
workspace crate, `dra`, that relates to `core`/`proto` the same way `lib`
does today:

```
core   — extend with DRA-facing pure types/traits (no gRPC, no k8s client)
proto  — add a `dra` module, gated behind a `dra` cargo feature, compiling
         dra/v1/api.proto and pluginregistration/v1/api.proto; the additive
         `dra-health` feature compiles dra-health/v1{,alpha1}/api.proto
dra    — new crate: the DRA runtime (registration server, DRAPlugin service,
         ResourceSlice publisher, ResourceClaim resolver). Depends on core,
         proto (dra feature), tonic, kube, k8s-openapi.
```

`lib` and its consumers (including `example/`) are untouched by this work.

The `proto/kubelet` submodule already vendors the relevant `.proto` files
(`dra/v1`, `dra/v1beta1`, `dra-health/v1alpha1`, `pluginregistration/v1{,beta1,alpha1}`)
even though `build.rs` only compiles device-plugin `v1beta1` today. Only
`dra/v1/api.proto` and `pluginregistration/v1/api.proto` are compiled for
this phase; the rest stay vendored but unused until a later phase needs them.

## `core` additions

Mirror the existing `DeviceDiscovery`/`DeviceAllocator`/`K8sDevicePlugin`
pattern, shaped for claims instead of raw device-ID lists:

```rust
/// A device this driver can offer, with the attributes/capacity used for
/// CEL-based selection in DeviceClasses/claims — richer than the classic
/// plugin's `Device` (id + health + paths).
pub struct PoolDevice {
    pub name: String,
    pub attributes: BTreeMap<String, AttributeValue>, // string/int/bool/version
    pub capacity: BTreeMap<String, Quantity>,
    pub health: Health, // reuses core::Health
}

#[async_trait]
pub trait ResourcePool: Send + Sync {
    /// Devices this driver currently offers, keyed by pool name.
    async fn devices(&self) -> BTreeMap<String, Vec<PoolDevice>>;
}

/// What NodePrepareResources needs resolved for one already-allocated claim.
pub struct ResolvedClaim {
    pub claim: ClaimRef,               // namespace/uid/name
    pub devices: Vec<AllocatedDevice>, // identity, request name, allocation policy and config
}

#[async_trait]
pub trait ClaimPreparer: Send + Sync {
    /// Prepares every claim needed by a pod in one batch — matching the
    /// batch shape of the wire-level `NodePrepareResourcesRequest` and the
    /// upstream Go helper's `PrepareResourceClaims(claims)` (see reference
    /// material above), rather than one claim per call.
    ///
    /// Must be idempotent: kubelet may call this again for an
    /// already-prepared claim, e.g. after the driver restarts.
    async fn prepare(
        &self,
        claims: &[ResolvedClaim],
    ) -> BTreeMap<ClaimRef, Result<Vec<PreparedDevice>, PrepareError>>;

    async fn unprepare(&self, claim: &ClaimRef) -> Result<(), PrepareError>;
}

pub trait DraDriver: ResourcePool + ClaimPreparer {
    fn driver_name(&self) -> &str;
}
```

`PreparedDevice` plays the role `ContainerAllocation` plays today. DRA
expects CDI device names as the primary artifact back from
`NodePrepareResources`, rather than the raw host-device-path list the
classic `Allocate` RPC uses. Per upstream guidance, a driver should also
defensively verify a device isn't already in use by some *other* claim
before handing it out — the scheduler avoids double-booking, but the driver
is the last line of defense if something upstream went wrong. If a backend
generates CDI spec files on the fly, `unprepare` must remove them, and
regenerated specs must use a fresh unique ID rather than reusing one — some
container runtimes cache CDI specs and won't reliably reload a reused ID.

## `dra` crate runtime components

- **`DraRegistrationServer`** — serves `pluginregistration::v1::Registration`
  on `/var/lib/kubelet/plugins_registry/<driver-name>-reg.sock`. `GetInfo`
  reports `type: "DRAPlugin"`, the real plugin socket as `endpoint`, and
  `supported_versions: ["v1.DRAPlugin"]`, adding
  `"v1.DRAResourceHealth"` and `"v1alpha1.DRAResourceHealth"` only for a backend
  that opts into health reporting. Kubelet v1.37+ selects v1; v1.36 uses v1alpha1.
  The AF_UNIX path-length problem this socket
  name has to fit in is the same one `lib`'s `sanitize_socket_name` already
  solves for the classic plugin (truncate + disambiguating hash within the
  108-byte `sun_path` budget) — reuse that approach rather than
  re-deriving it. Upstream's `kubeletplugin.RollingUpdateRegistrarSocketFile`
  extends the same idea further by folding in the driver pod's UID so an
  old and new driver pod can hold distinct registration sockets during a
  rolling update; not needed for Phase 1's single-replica DaemonSet
  deployment, but worth keeping in mind for Phase 2+ if rolling updates
  become a requirement.
- **`DraPluginService`** — serves `dra::v1::DRAPlugin` on
  `/var/lib/kubelet/plugins/<driver-name>/plugin.sock`. `NodePrepareResources`
  reads the referenced `ResourceClaim` through a bounded, retrying
  `kube::Api` resolver, builds a `ResolvedClaim`, and calls
  `ClaimPreparer::prepare`. `DraPlugin::with_max_concurrent_resolves` sets the
  per-RPC read bound (default 16, minimum 1), and `with_claim_retry_policy`
  sets transient read attempts and delay (default 3 and 50 ms; attempts minimum
  1, zero delay allowed). From the same UID-checked claim read, the resolver
  selects opaque configuration by driver and allocated request. Matching
  entries retain their source and order on `AllocatedDevice::opaque_configs()`.
  The backend owns schema validation and precedence. See the
  [driver guide](../dra/README.md#opaque-device-configuration) for matching rules
  and [the live fixture](../dra/README.md#opaque-configuration-smoke).
- **`ResourceSlicePublisher`** reconciles the complete `ResourcePool::snapshot()`.
  Node plugins own inventory by driver and Node. The standalone
  [cluster publisher](../dra/README.md#cluster-wide-publication) lists by
  driver and checks its stable writer annotation and ownership locally.
  Access can cover all nodes or one selector and stays independent of
  ownership. See the [two-worker scheduling test](#shared-fabric-slot-on-kubernetes-1370).
  Pools are split at 128 devices per slice;
  all slices for a changed pool receive one new generation and the same total
  count. An explicitly empty pool has one slice with both devices and shared
  counters omitted. Omitting the pool removes its slices. Desired slices are
  created or updated before stale ones are deleted.
  Stable bounded names include an identity hash and explicit chunk index; legacy
  names migrate create-before-delete. Pool ownership is checked before updates,
  and stale deletes carry the listed UID and resourceVersion as preconditions.
  The serialized poll loop uses `DraPlugin::with_poll_interval(Duration)`
  (default 30 seconds, minimum one millisecond) after success or when every
  failure is a local validation error or Kubernetes `Invalid` response.
  Only a successful reconciliation establishes initial readiness.
  `DraPlugin::publish_trigger()` gives backends a cloneable handle that wakes
  the same loop after they update inventory. The loop keeps at most one pending
  request. Any retryable failure, including a stale deletion conflict,
  triggers backoff even if another pool failed validation first. Pending
  notifications coalesce into that retry. `publish_once()` still returns
  the first error.
  `with_publisher_retry_backoff` configures failure delays (default base 1 s,
  maximum 30 s, base minimum 1 ms, maximum at least base). A cycle with no
  retryable failures resets the delay.
  The opt-in [shared-counter adapter](dra-shared-counters.md) adds coherent
  pool counter sets and device consumption. Counter slices contain at most
  eight sets and never devices; consuming devices use 64-device chunks. Both
  slice kinds participate in generation/count comparison and stale cleanup.
  Default snapshot conversion preserves existing backends and counter-free
  publication.
- **`DraPlugin::run()`** — lifecycle harness analogous to today's
  `DevicePlugin::run()`: bind the DRA service before exposing registration,
  spawn both gRPC servers, recreate the registration
  socket if kubelet's pluginwatcher rescans, drive the slice publisher off
  the same discovery source used by `ResourcePool`. Shared socket startup
  serializes contending plugin instances, refuses to replace an active socket,
  and recovers a stale socket only after a refused connection proves it is no
  longer serving.
- **`DraResourceHealthService`** — the shared plugin socket serves
  `DRAResourceHealth.NodeWatchResources` and declines watches by default. A backend opts in by implementing
  `ResourceHealthReporter` and constructing with
  `DraPlugin::with_resource_health`; it sends bounded, source-scoped snapshots
  through a channel. The service forwards every buffered final report, then
  ends a completed or failed monitor with `Unavailable` so kubelet reconnects.
  `ResourcePool` and `PoolDevice::health` are never treated as this stream's
  source of truth.
  Both health API versions use that same bounded forwarding and cancellation
  path, with explicit typed wire conversions and no driver API changes.
- **`ClaimDeviceStatusPublisher`** — an explicit backend-owned publisher for
  allocated-device configuration and diagnostics. It validates a claim UID and
  each driver/pool/device/share allocation key before merging the caller's
  status entries into the current list. A resource-version precondition and
  bounded conflict retries preserve omitted and other drivers' entries under
  concurrent updates. Each retry revalidates identity and allocation. The
  explicit `remove` operation filters only this driver's exact pool/device/share
  keys, with the same UID and resourceVersion checks and conflict retries.
  Removal does not require a current allocation, permitting stale-status cleanup.
  Complete `publish` entries clear unspecified fields; `publish_fields` retains
  unspecified fields and can clear conditions with an explicit empty list.
  `publish_conditions` lets cooperating writers set or remove disjoint condition
  types on one allocated device. It remerges those types after each conflict
  and checks the final eight-condition limit before writing.
  The backend may call the publisher from preparation or a separate monitor.
  Publication is independent of `ResourcePool` and resource-health streaming. On
  Kubernetes v1.36 it relies on the default-on beta
  `DRAResourceClaimDeviceStatus` gate and node-aware synthetic authorization;
  it is GA in v1.37.

## Phasing

1. **Phase 1 (implemented)** — registration server + `DRAPlugin` service +
   a DRA API `v1` `ResourceSlicePublisher`. Enough to demo structured-parameter allocation
   end-to-end for the POC.
2. **Phase 2 (implemented)** — authoritative `ResourceSlice`
   splitting/reconciliation for pools exceeding the per-slice device limit,
   bounded publisher backoff, and bounded/retrying `ResourceClaim`
   resolution. The current poller serializes full snapshots; an informer
   workqueue and mutation cache are intentionally deferred until device scale
   or API-server load demonstrates that they are needed.
3. **Phase 3 (implemented, opt-in)** — `DRAResourceHealth` streaming with
   independent backend reports, bounded forwarding, and reconnect behavior.
4. **Phase 4 (partially implemented)** — driver-owned ResourceClaim device
   status publishing with allocation validation, idempotent conditional merge
   patches, and v1.36 node-aware RBAC. Kubernetes v1.37 extended-resource allocation
   is covered by a separate fixture: it maps a `DeviceClass` to an extended
   resource and proves the generated-claim CDI path without a workload-authored
   `ResourceClaim`. The [extended-resource guide](dra-extended-resources.md)
   documents the driver implementation, consumer manifests, operational
   inspection, and classic/DRA migration boundary. Remaining Phase 4 scope is
   `v1beta1` compatibility (only if a target cluster needs pre-1.34 support)
   and a deployable `dra-example` crate mirroring `example/`.
   The selected advanced-adapter cycle now includes completed opt-in
   [device taints](dra-device-taints.md) and
   [binding conditions](dra-binding-conditions.md), with native acceptance
   on both pinned profiles. Preparation hooks can read each device's recorded
   allocation-time tolerations through `AllocatedDevice::tolerations()`.
   [Workload ResourceClaims](dra-workload-claims.md)
   also passed the shared lifecycle on an isolated gated v1.37 profile.
   [Resource-pool status](dra-pool-status.md) now supplies an opt-in client and
   verified controller snapshots on that profile. The four selected adapters
   and remaining deferred scope are recorded in [the tracked plan](plans/dra-next-adapters.md).
   The implemented [container-metadata adapter](dra-container-metadata.md)
   supplies opt-in read-only identity and scalar attributes, preserving current
   preparation APIs and default behavior. Network/post-CNI and live metadata
   remain consumer-driven follow-ups.

## Deployment note: no rolling updates in Phase 1

Per `kubeletplugin` package docs, kubelet historically does not support
rolling updates of node plugins: the DaemonSet must run with `maxSurge: 0`
so the old driver pod fully terminates (unregistering) before the new one
starts, causing a short gap where pods depending on this driver's claims
can't start or finish cleanup. Kubernetes 1.33+ adds a "seamless upgrade"
path that avoids this, but a driver can't tell in advance whether the node's
kubelet supports it. For Phase 1, document `maxSurge: 0` as a hard
requirement; revisit seamless upgrades only if the target cluster is
confirmed to run 1.33+.

## Production deployment and lifecycle gates

The checked-in DaemonSet is a validation fixture, not a generic production
chart. A driver deployment must supply a dedicated service account, immutable
image reference, hardware-specific node selection and host mounts, the least
Linux privilege compatible with its device interface, and resource limits. The
runtime requires `get` on `ResourceClaim` and `Node`, plus
`get/list/create/update/patch/delete` on `ResourceSlice`; it does not need
cluster-wide claim listing or watching. Drivers that opt into
`ResourceClaim.status.devices` additionally require `patch` on
`resourceclaims/status` and `associated-node:patch` on the synthetic
`resourceclaims/driver` subresource with a `resourceNames` restriction to their
driver name. The publisher reads and rereads `resourceclaims` itself using
the `get` permission above. The associated-node check requires a node-local,
pod-bound service-account token; the broader `arbitrary-node:patch` permission
is not needed for a node-local driver. A cluster-scoped role remains necessary
because slices are cluster-scoped and claims may belong to workloads in any
namespace. RBAC cannot restrict a shared DaemonSet service account to only the
local node's slices, so a cluster-owned Validating Admission Policy or
equivalent admission control must enforce the expected driver name and Node
owner reference for slice mutations.

The runtime exposes [`DraPluginLivenessProbe`](../dra/src/health.rs), which
checks both node-local sockets with real gRPC calls: `Registration.GetInfo`
must advertise the expected driver name, `v1.DRAPlugin` service and plugin
endpoint, and `DRAPlugin.NodePrepareResources`
must accept an empty, non-mutating batch. The example image executes that probe
for startup, liveness, and readiness. A task exit in the registration server,
DRA service, or publisher already makes `DraPlugin::run()` abort and reap the
other tasks before returning an error, allowing the DaemonSet's restart policy
to recover. Socket-file existence alone is not a valid liveness signal, and a
successful probe must be paired with a `ResourceSlice` check for inventory
readiness.

Before a production release, validate the real driver on multiple eligible
nodes: every ready DaemonSet pod must answer the probe and own a local slice;
drain and uncordon a maintenance node while a different node retains a
consumer; and perform an immutable-image upgrade while a consumer remains
prepared. Never remove or drain a node with an in-use driver until kubelet's
`dra_resource_claims_in_use` metric establishes zero claims in use and driver
logs show unprepare completion. In v1.36.1 the per-driver series disappears
after its last prepared claim; the isolated multi-node runner requires the
explicit `driver_name="<any>"` aggregate zero instead. See the
[multi-node guide](dra-multi-node.md) for collector semantics and evidence.
Retain `maxSurge: 0` for all of these gates. A
target kubelet's seamless-upgrade behavior must be demonstrated with the real
driver before allowing a surge rollout.

## Shared fabric deployment modes

The [fabric library](../dra-fabric/README.md) depends on the controller
and core crates. Both modes use the same slot, named claim, pending and
active epochs, binding conditions and guarded release. The controller
can provision an island before binding. It cannot assume that every
participant has a final node assignment at this point. The node runtime
can subsequently verify membership and prepare a local endpoint.

A selector describes an eligible island. It cannot express arbitrary
pairwise reachability, reserve per-worker card capacity or ensure balanced
placement. For disjoint islands give each writer a unique pool and
selector. Overlapping capacity needs explicit accounting before it can
be advertised safely.

The [collective startup example](../dra/examples/shared_fabric/collective/README.md)
adds an opt-in barrier after binding in either mode. Two named Pods on
different workers use init containers to verify both arrivals against
the current Pod UIDs, claim reservations and allocation epoch. Replacing
a Pod requires a fresh arrival. A missing peer causes a timeout with the
application still stopped. A readiness gate alone cannot prevent process
startup, and waiting for node preparation before binding would deadlock.
The barrier belongs to the example. The single-slot driver and default
workload still allow independent startup.

## Cluster validation

### All-namespace fabric retirement

[Issue #11](https://github.com/rkubectl/k8s-device-plugin-rs/issues/11)
adds opt-in constructors for slots and pools and a guarded pool retirement
operation. The [operator guide](../dra-fabric/README.md#changing-tenants)
covers the wider RBAC and the continuous allocation barrier. Existing
single-namespace and fixed-set configurations retain their claim scope
and full dedicated-namespace drain.

The [two-slot test](../dra/examples/shared_fabric/multi/all-namespaces/README.md)
uses equal claim names in two namespaces. It creates the second namespace
after the first tenant is active. Recreating the second namespace must
preserve the first tenant's acquisition and change the second claim UID
and epoch. For retirement the operator stops the controller, drains both
workloads, confirms admission rejects a dry-run allocation and deletes
the old claims. The Job checks both admission object revisions before
each release and withdrawal. It must leave a zero-request claim untouched.

On 2027-01-01 both modes passed on separate native arm64 Kubernetes
1.37.0 clusters with two workers and Rosetta disabled. Each replacement
reused its device at a fresh epoch. Both simulated records ended Idle,
the writer's inventory disappeared and the unrelated claim survived.
The host profiles, builder, image inventory and context were restored.
See the [recorded acquisitions and image hashes](validation/c3yr-2027-01-01.json).
Mock API tests injected late allocations, failed reads and lost replies.
The simulation cannot establish physical isolation or multi-server
admission propagation.

[Implementation 5da6438](https://github.com/rkubectl/k8s-device-plugin-rs/commit/5da6438a6524ec74a2949defd5ed146481fba8f9)
passed [14 CI jobs](https://github.com/rkubectl/k8s-device-plugin-rs/actions/runs/53125810992)
and [both Kubernetes 1.38 checks](https://github.com/rkubectl/k8s-device-plugin-rs/actions/runs/53125811027).
The regular 1.38.0 control-plane suite also passed locally with 1.37
bindings and synthetic Nodes. Full 1.38 worker replay remains separate.
The 1.36 and 1.37 consumer checks, public example, Clippy, formatting,
strict OpenSpec validation and clean 0.11.6 release preview passed.
The new APIs are additive. Applications using them need a release
containing this change.

### Shared slot with per-Pod endpoints on Kubernetes 1.37.0

On 2026-12-31 the [endpoint fixture](../dra/examples/shared_fabric/endpoints/README.md)
ran twice on isolated native arm64 clusters. See the [versioned evidence](validation/8te9-2026-12-31.json)
for source hashes, image, claims, Pod UIDs, nodes, epochs and files.

- **Scheduler and kubelets on 1.37.0.** In each run the slot became Ready
  with one Pod unbound. Its NIC timed out, Kubernetes removed the reservation
  and allocation, and the same generated claim UID retried. After submitting
  the second Pod both consumers ran on different workers with a common
  programming token. Both received local NIC and accelerator metadata.
  Only the required-slot run mounted shared metadata. The other enabled
  DRAOptionalNodeOperations and skipped the slot alone.
- **Teardown.** Occupied withdrawal failed. Removing A revoked the pair
  while B stayed Ready in the original epoch. Removing B left no worker
  CDI files or journals and an idle backend. Guarded cluster withdrawal
  preserved both node pools. The private profiles were deleted. Existing
  profiles and the builder stayed native with Rosetta disabled and returned
  to their stopped states. The host context and image inventory matched.
- **Control plane on 1.38.0.** With 1.37 bindings the weekly fixture runs
  separate API server, scheduler, controller manager and etcd processes.
  It also interrupts confirmation and status publication, verifies the first
  success alone cannot authorize preparation and tests stale work after
  same-UID slot reacquisition. Its Nodes are synthetic.
- **Simulations and traffic.** The ConfigMap simulates an atomic switch.
  The independent switch and worker recovery tests check peer isolation,
  stale completion, offline cleanup and effective revocation. NATS 2.15.4
  passed TLS handoff on both schemas and persistent recovery on 1.38 envtest.
  These checks do not qualify hardware or establish traffic isolation for
  the endpoint example. Full 1.38 worker replay remains separate.

### Shared fabric modes on Kubernetes 1.37.0

On 2026-12-19 the [two-worker runner](../dra/examples/shared_fabric/README.md#repeatable-two-worker-test)
used the same arm64 image from `db936e4` in two fresh clusters. The default
cluster required node preparation and mounted claim metadata on both
workers. The second cluster enabled the alpha `DRAOptionalNodeOperations`
gate on the API server, scheduler, controller manager and both worker
kubelets. The controller published `skipNodeOperations: ["*"]`. Kubernetes
preserved that policy in the slice and allocation. Both Pods became Ready
on distinct workers with one shared claim and no registered fabric plugin.

This verifies the simulated lifecycle with 1.37 bindings. The default
1.37 server still drops the optional policy. The earlier `rj24` image
remains the separate baseline for Kubernetes 1.38 replay.
See [environment, image digests and lifecycle evidence](validation/bs92-2026-12-19.json).

### Shared fabric slot on Kubernetes 1.37.0

On 2026-12-18 a standalone publisher built from `87def02` advertised one
exclusive `island-a/slot-0` through `ResourceSlicePublisher::for_cluster`.
The disposable native arm64 cluster used two workers, a separate kubeconfig
and no shared image store. A second publication left the ResourceSlice UID,
resourceVersion and contents unchanged.

1. Only worker 1 matched `fabric.example.com/island=a`. Two Pods referenced
   the same named ResourceClaim and targeted different workers through
   hostname selectors. The scheduler bound A and reported the claim
   unavailable on B's worker.
2. Adding the island label to worker 2 let the original B bind. The claim's
   allocation stayed unchanged and `reservedFor` contained both Pod UIDs.
3. A third Pod targeting worker 1 with a separate claim could not allocate
   the slot. After both consumers were deleted, the same waiting Pod bound
   with the same slot. The original claim still existed with its allocation
   cleared. A fabric controller must account for reassignment before claim
   deletion and guard against stale teardown.

This proved placement and exclusion. All three scheduled Pods failed node
preparation as expected because the fake driver had no registered kubelet
plugin. The test did not exercise connectivity, hardware isolation or
Kubernetes 1.38 plugin-free startup. After removing the consumers and claims,
the publisher withdrew its slice. Fixture and profile removal left the
original inventories and host configuration unchanged.
See [recorded assertions and events](validation/9rsd-2026-12-18.json).

### Shared fabric attachment on Kubernetes 1.37.0

On 2026-12-18 the [shared fabric example](../dra/examples/shared_fabric/README.md)
from `c71a39f` passed a separate two-worker run with a controller, registered
node plugins and the checked-in RBAC. Both workers used the same OCI image
imported directly into their private containerd stores. The offline build
used locked dependencies, Rust 1.98.1 and native arm64 Linux GNU binaries.
This run did not validate the musl Dockerfile, physical card programming,
network connectivity, isolation or plugin-free startup.

1. After publication, scale the controller to zero and wait for its Pod
   to exit. Submit the workload. Kubernetes reserved the slot for both Pods
   and reported `BindingConditionsPending` on both. Restoring the controller
   set the readiness condition. Both Pods reached Ready on distinct workers
   and read the claim UID from their CDI mounts.
2. Restart the controller Deployment and node DaemonSet. All three driver
   Pods were replaced. Participant UIDs, claim and slice resource versions,
   and both workers' CDI and journal hashes stayed unchanged. The controller
   refused an explicit withdrawal while the claim existed.
3. Create another claim and a single consumer without anti-affinity.
   Allocation failed on both workers. Scale the original Deployment to one.
   Only the departing worker removed its files. The remaining Pod could
   still read its ID, and the competing claim stayed unallocated.
4. Scale to zero. The same waiting Pod reached Ready with a new ID on the
   same slot. The old claim still existed with allocation and device status
   cleared. Deleting it left the replacement's claim, mount and files intact.
5. Drain the replacement, remove the claims and class, then stop the
   controller. A one-shot Pod running `withdraw` under the controller
   service account removed the slice. Both workers had removed their
   attachments. The initial host inventory and configuration matched after
   cleanup. See [recorded evidence](validation/5gmb-2026-12-18.json).

### Node-local widget validation

The Phase 1 fixture was validated on single-node Kubernetes **v1.36.1** and
**v1.37.0 linux/arm64** clusters, with the default kubelet configuration (no
additional DRA feature-gate overrides). The local Apple Container validation
profiles use a separately installed `k8s-versioned` helper, which selects a
pinned `kindest/node` image, passes that version into kubeadm, persists the
kind restart configuration, and sets Rosetta to false. `dra-validation`
(v1.36.1) and `dra-validation-137` (v1.37.0) are started on demand rather than
run together. This is a local validation mechanism, not a repository
dependency. In both environments, the API server exposed the stable
`resource.k8s.io/v1` `DeviceClass`, `ResourceClaim`, and `ResourceSlice`
resources.

The checked-in [`dra/hack/e2e-smoke.sh`](../dra/hack/e2e-smoke.sh) creates a
`DeviceClass`, allocates one `widget-0` device through a `ResourceClaim`, and
starts a consumer that asserts the CDI-provided `DRA_E2E_DEVICE=widget-0`
marker. The live run confirmed exactly one `ResourceSlice` for
`dra.example.com` / `widget-pool`, successful pluginwatcher registration,
`NodePrepareResources`, container startup, and `NodeUnprepareResources` after
consumer deletion. The v1.36.1 run reported `DRA_E2E_DEVICE=widget-0` and
deleted the consumer successfully.

Kubernetes v1.37 additionally completed
[`dra/hack/e2e-extended-resource.sh`](../dra/hack/e2e-extended-resource.sh):
the fixture mapped the DeviceClass to `dra.example.com/widget`, requested that
resource directly in a Pod container, observed the scheduler-generated
ResourceClaim reach the same CDI path, and verified its cleanup after Pod
deletion. This optional v1.37 capability is not part of the v1.36 baseline.

For that Apple Container run, the host's existing 19 GiB `target/` directory
made `container build` stall while it prepared the context despite the
repository `.dockerignore`; `cargo clean` made the same build complete in 125
seconds. The versioned helper adds the `docker.io/library/...` CRI alias when
it imports a short local image name, so kubelet can resolve the driver image
on current containerd. These are host-tooling details, not DRA runtime
failures.

With `maxSurge: 0`, a DaemonSet restart fully terminated the old driver before
starting its replacement. The replacement re-registered in about two seconds;
the already-running consumer remained healthy and kubelet did **not** reissue
`NodePrepareResources` for its in-use claim during the observation window.
The replacement did receive `NodeUnprepareResources` when that consumer was
deleted. Backends must therefore keep `prepare` idempotent for a potential
future retry, but should not rely on restart to replay preparation.

Kubelet's grpc-go Unix-socket client sends the percent-encoded registry socket
path as the HTTP/2 `:authority`. Upstream `h2` rejects that malformed authority
before Tonic can dispatch the RPC, so this workspace pins a narrow
[`rkubectl/h2`](https://github.com/rkubectl/h2) fork: it drops only UDS-shaped
invalid authorities and preserves normal `PROTOCOL_ERROR` handling for other
malformed values. The override is required for real kubelet interoperability,
not for Tonic-to-Tonic tests.

On 2026-10-10, the v0.4.20 fork passed separate library/doc and
integration suites, strict library Clippy, and workspace CI. A native ARM64
image passed real kubelet registration, RPC liveness, ResourceSlice publication,
claim preparation, CDI injection, and unpreparation on Kubernetes v1.36.1 and
v1.37.0. The v1.37.0 extended-resource fixture also passed generated-claim
cleanup. Both profiles had `rosetta=false`; validation restored v1.36.1 as the
sole running cluster. The matrix used guarded `k8s-versioned` restarts through
its `CONTAINER` override to repair kubeconfig endpoints after VM IP changes.

Cargo patches apply only at the workspace/application root. Building this
repository uses the override automatically; an application consuming the DRA
crate from Git or crates.io must repeat the exact pinned `[patch.crates-io]`
entry from the root `Cargo.toml`. The [crate guide](../dra/README.md) is the
authoritative copy-and-paste instruction. This is a release constraint, not a
hidden implementation detail.

### h2 fork status (2026-11-25)

The annotated snapshot tag
[`v0.4.21+20261125`](https://github.com/rkubectl/h2/tree/v0.4.21%2B20261125)
and `uds-authority-compat-0.4.21` branch point to
`8597ebebcca08e91ec42b6de14b221c59e25de7f`. They carry the existing authority
patch and regression tests on top of upstream `d1a9b403a6fc180c47e720274ad8f819d5187716`.
`Cargo.lock` records the exact fork commit.

Snapshot tags use `v<upstream-version>+<YYYYMMDD>`, with `.1`, `.2`, and so
on for additional snapshots on the same date. Create annotated tags recording
the upstream base, fork commit, and validation evidence. Never move or reuse a
published tag. The date identifies the snapshot tag, while validation dates
remain explicit in the annotation and documentation.

- [Upstream v0.4.21](https://github.com/hyperium/h2/releases/tag/v0.4.21)
  was published on 2026-11-24. [PR #487](https://github.com/hyperium/h2/pull/487)
  remains open. The existing kubelet authority regression received
  `PROTOCOL_ERROR` against stock v0.4.21 and passed on the fork.
- The complete pluginwatcher `dial` function in
  [Kubernetes v1.36.1](https://github.com/kubernetes/kubernetes/blob/v1.36.1/pkg/kubelet/pluginmanager/operationexecutor/operation_generator.go#L191-L209),
  [v1.37.0](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/kubelet/pluginmanager/operationexecutor/operation_generator.go#L191-L209),
  and [v1.37.2](https://github.com/kubernetes/kubernetes/blob/v1.37.2/pkg/kubelet/pluginmanager/operationexecutor/operation_generator.go#L191-L209)
  still passes a bare socket path to `grpc.DialContext` with a custom Unix
  dialer, without an explicit authority or Unix-scheme target.

The fork passed its separate library and integration test suites, doctests,
formatting, and strict library Clippy. Workspace tests passed with the v1.36
schema and default features, and with the v1.37 schema and all features. A
separate application compiled against the published DRA v0.7.1 crate with the
new tag in its root manifest, so existing applications can adopt the snapshot
without a DRA crate release.

The checked-in DRA matrix used the same linux/arm64 image on Kubernetes v1.36.1
and v1.37.0 with `rosetta=false`. Both kubelets registered the driver and
passed RPC liveness, ResourceSlice publication, ordinary and FirstAvailable
claim preparation, CDI injection, and claim unpreparation. Resource health
negotiated `v1alpha1` on v1.36.1 and `v1` on v1.37.0 and reached Pod status.
The v1.37.0 extended-resource fixture also passed generated-claim cleanup.
The Container profiles and builder returned to their original stopped states.
The separate `kind` CLI was unavailable because its Podman service was down.

Cleanup task `k8s-device-plugin-rs-9uf.14` remains deferred. Removal requires a
compatible released h2 fix or a released kubelet pluginwatcher fix applicable
to the supported cluster baseline, followed by a smoke test without the patch
that proves registration, claim preparation/CDI injection, and unpreparation.

### Kubernetes v1.36.4 validation (2026-11-25)

The serial matrix moved to v1.36.4 for the 1.36 line and ran on a freshly
provisioned `dra-validation-1364` profile. The retained v1.37.0 profile and
the fresh profile ran the same linux/arm64 driver image with `rosetta=false`.
Both passed kubelet registration, RPC liveness, ResourceSlice publication,
and ordinary and FirstAvailable claim preparation, CDI injection, and
unpreparation. v1.37.0 also passed DRA extended-resource allocation and
generated-claim cleanup. Prior profile states and the host kubeconfig context
were preserved. For deployment patch selection, see the
[upstream fix guide](kubernetes-patch-versions.md).

### Guarded matrix validation (2026-10-23)

Task `k8s-device-plugin-rs-m4z` moved every matrix start and restoration to
`container k8s-versioned start --name`, including already-running profiles.
The installed helper was `1.6.0-k8s-versioned` (`9a1b26b`) with Container
CLI/server 1.6.0. The helper owns guest/host kubeconfig recovery, kube-proxy
reconciliation, and stable node/DNS readiness. The matrix now preserves
failure codes, reports failed restoration, refuses concurrent restoration
when stopping v1.37 fails, and prints driver logs before stopping profiles.
Twelve VM-free orchestration/failure tests passed and run in CI.

The accepted live run used a fixed copy of the checked-in matrix (SHA-256
`4b4e55e6ae16849704d2459d629a84b1299328c49cb2ff6e7544a891bb4ff500`)
and the freshly built native linux/arm64 fixture. Both Pods' image IDs matched
the fresh image config digest
`sha256:dc36d7836b501c069acd900f0da933d11f26b073fdac26f76141dc30698d5ab1`.
Build/import use the canonical
`docker.io/library/k8s-device-plugin-dra-example:latest` reference, avoiding
ambiguity with a separately stored older short-name image.

The v1.36.1 profile moved from `192.168.64.23` to `.24`; v1.37.0 moved
from `.22` to `.25`. Both completed real kubelet registration, RPC liveness,
ResourceSlice publication, claim preparation, CDI injection, and unpreparation.
The v1.37 extended-resource fixture also completed generated-claim cleanup.
Captured driver logs contain prepare/unprepare events for all three claims.
The matrix exited successfully and restored v1.36.1 at `.26`, Ready with a
passing driver RPC probe, as the only running VM after stopping the build
helper. All seven profiles, including both validation targets, reported
`rosetta=false`. No Rosetta or feature-gate changes were needed.

An earlier exploratory run was discarded: the host had distinct old short-name
and fresh canonical image entries, and editing the executing shell script
caused a trailing command error. Its cleanup restored the baseline; the
accepted rerun above used a fixed script snapshot and verified Pod digests.
See the [implementation plan](plans/m4z-guarded-restarts.md) for the checked
failure and restoration contract. This run also supplies fresh kubelet
validation for the v0.1.0 dependency/protox changes and retained h2 snapshot.

## Open risks / things to verify against a real cluster before Phase 1 is "done"

- RBAC scope needed for the `ResourceSlice`/`ResourceClaim` API client
  (namespaced vs. cluster-scoped, field selectors for node-local claims).
  Upstream's `kubeletplugin` docs recommend scoping `ResourceClaim`/
  `ResourceSlice` access to the local node via a Validating Admission Policy
  — see [`dra-example-driver`'s Helm templates](https://github.com/kubernetes-sigs/dra-example-driver/tree/main/deployments/helm/dra-example-driver/templates)
  for a concrete VAP example to adapt.

### Third-review acceptance (2026-10-25)

Beads epic `k8s-device-plugin-rs-ly1` records the third-review fixes and each
finding's proof. The completed source passed 213 all-feature tests, 208 default
feature tests, strict Clippy in both configurations, formatting, strict rustdoc,
and the doctest suite. The packaged protocol crate verified with `dra-health`
from its 14-file allowlist. The matrix tooling passed 28 orchestration tests and
five profile-configuration tests.

The native linux/arm64 validation image used config digest
`sha256:6d43c8c1ff80bb3463413b6aced5a61f0689c4ed68cccfde731b4d10ebad10a4`.
Both v1.36.1 and v1.37.0 passed the ordinary CDI lifecycle, an explicit
FirstAvailable request selection with metadata disabled, and negotiated
resource-health reporting through to `Healthy` allocated-resource status in
the consumer Pod. The v1.37.0 run also passed extended-resource consumption.
Health reporting was enabled only for its fixture and then removed. The
validation retained the h2 pin, `maxSurge: 0`, native arm64 and `rosetta=false`.
The matrix exited successfully and restored v1.36.1 as the sole running
cluster, Ready with a passing driver RPC probe and no health override. The
build helper was stopped; every profile remained arm64 with `rosetta=false`.

### UTF-8 path migration acceptance (2026-10-25)

Beads task `k8s-device-plugin-rs-lc9` migrates protocol-facing owned paths to
Camino and temporary fixtures to camino-tempfile. Standard OS paths remain at
filesystem boundaries; descriptor-relative no-follow operations and persisted
journal/spec bytes are preserved. The migration passed 214 all-feature tests,
209 default tests, strict Clippy in both configurations, strict rustdoc and
three doctests. A native linux/arm64 Rust 1.98 builder additionally passed the
raw-byte Unix socket and canonicalized metadata-alias regressions, which require
a Linux filesystem accepting non-UTF-8 filenames.

The image config digest
`sha256:1ec3af57d7a385e43d8d44a23dae6a03c1a0cd8532cef95b95d3ae845f7f5355`
passed real kubelet registration/liveness, baseline CDI and non-metadata
FirstAvailable on native Kubernetes v1.36.1. The full metadata fixture passed
direct/reused/template/FirstAvailable claim isolation and cleanup, restart
behavior, writer-failure isolation, retry and metadata inode preservation.
Acceptance exited successfully and restored the default one-device backend
without a metadata override; its real RPC liveness probe passed. Only the
v1.36.1 baseline remained running, the builder was stopped, and every profile
retained arm64 with `rosetta=false`.

### Kubernetes client/schema upgrade (2026-11-04)

Beads task `k8s-device-plugin-rs-348` upgrades to `kube` 5.0.0 and
`k8s-openapi` 0.29.0. The existing `latest` schema feature now selects v1.37;
the supported cluster baseline remains v1.36. The matching kubelet source pin
is `kubernetes-1.37.2` (`98912ce841e56c346b0e9a086eee5ee6c2764832`), whose
four compiled protocol files and LICENSE are byte-identical to the previous
v1.36.5 pin. The h2 compatibility snapshot remains unchanged.

Metadata projection handles the newly optional `ResourceClaim.spec` as an
empty request set while continuing to reject undeclared allocations. The
pool-status client exposes the updated Kubernetes types, including optional
partition/shareable summaries; this does not add driver support for those
capabilities. Published v0.2.0 consumers still use `kube` 4; Git/path consumers
of this upgrade need a matching `kube` 5 client.

Local validation on native arm64 Rust 1.99.1 passed 199 workspace tests,
118 DRA resource-health/example tests, both strict Clippy configurations,
formatting, strict all-feature rustdoc, three doctests, 28 matrix tests and
five profile tests. All three protocol feature combinations regenerated in
a fresh target directory without invoking external protoc. The native
linux/arm64 release image also built on the declared Rust 1.98 minimum.

The image config digest
`sha256:bcd420c64befca4b841e3654dc141620e1024c2e27643099dd7caa2f9b053ce6`
matched the running driver Pod on fresh v1.36.1 and v1.37.0 profiles.
`validate-k8s-versions.sh` passed with `DRA_E2E_RESOURCE_HEALTH=1` and
`DRA_E2E_METADATA=1`: registration/liveness, ordinary CDI, non-metadata
FirstAvailable, negotiated Healthy Pod status, metadata request isolation,
restart, writer-failure isolation, retry and cleanup all passed on both
versions. The v1.37 extended-resource lifecycle also passed. The run retained
`maxSurge: 0`, native arm64 and `rosetta=false`, and used a temporary
kubeconfig without changing the user's selected context. The matrix and
outer cleanup exited 0; both `dra-upgrade-348-136` / `dra-upgrade-348-137`
profiles and the builder were left stopped, matching the initial no-running-VM
state.

### Consumer-selected schemas (2026-11-04)

Task `k8s-device-plugin-rs-xyl` removes the library's `k8s-openapi/latest`
selection after v0.3.0. Consumers select exactly one of `v1_36` and `v1_37`
on `k8s-openapi` 0.29, alongside `kube` 5. Development/CI and example builds
select their schema explicitly; this setting is absent from normalized
package manifests. The [DRA guide](../dra/README.md#kubernetes-schema-selection)
documents the application and maintainer contracts.

The independent consumer check first reproduced the simultaneous-v1.36/v1.37
feature error, then passed both selections with and without resource health.
All-target/all-feature workspace tests passed 215 tests per schema, including
metadata wire values, absent-spec validation and journal recovery. Strict
Clippy and three doctests passed under each schema; the local CI gate and
strict rustdoc also passed. Classic-only consumers still need no schema.

The DRA Docker override built the native linux/arm64 Rust 1.98 image with
schema 1.36 and resource health, config digest
`sha256:c67e90f4013b99dcc40ff983ab57dad8320b9176c3ffa2f1d7c95881697a3531`.
The builder was returned to stopped with `rosetta=false`. This change selects
generated API types and preserves existing wire/artifact assertions; no new
live cluster run or protocol-source change was needed.

### Multi-node lifecycle acceptance (2026-11-05)

Task `k8s-device-plugin-rs-mok` passed concurrent allocation/CDI/metadata
isolation, safe drain/uncordon and an immutable-image upgrade with a prepared
consumer on native v1.36.1 with two workers. The runner keeps `maxSurge: 0`,
verifies imported/running image identities and observes container termination
before replacement startup. Final unprepare and owned-cluster cleanup passed;
existing stopped profiles and the selected context were preserved. Full CI
and 14 VM-free orchestration/failure tests passed. See the
[run guide and evidence](dra-multi-node.md#acceptance-2026-11-05) for the exact
scope, metric semantics and image/source identities. Hardware-specific
production deployment qualification remains separate.
