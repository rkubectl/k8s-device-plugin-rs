# k8s-device-plugin-dra

`k8s-device-plugin-dra` is the Dynamic Resource Allocation (DRA) runtime for
this workspace. A DRA driver publishes the devices present on each node as
Kubernetes `ResourceSlice` objects, then serves kubelet's
`NodePrepareResources` and `NodeUnprepareResources` RPCs for the claims
allocated to that node. A [standalone publisher](#cluster-wide-publication)
can also advertise inventory accessible from multiple nodes.

## Status and scope

Phase 1 is ready for a driver backend to integrate and validate against a
real cluster. Its compatibility target is Kubernetes v1.36 using the stable
`resource.k8s.io/v1` API with the default DRA configuration; its core path does
not require optional DRA feature gates. Live validation of that baseline completed
on Kubernetes v1.36.1 on linux/arm64. The validation environment used Apple
Container with Rosetta disabled and a `kindest/node` v1.36.1 image; the
checked-in smoke test completed the ResourceSlice-to-CDI lifecycle. Both native v1.36.1 and v1.37.0 profiles passed the guarded serial matrix
on 2026-10-23, including the opt-in device-taint and binding-condition fixtures. It
authoritatively reconciles each local pool into one or more `ResourceSlice`s,
pluginwatcher registration, and claim preparation/unpreparation.

It is not yet a turnkey production driver: resource health is opt-in,
pre-v1.34 API compatibility is absent, and it has no hardware-specific
production deployment.
Extended-resource allocation is additionally supported on Kubernetes v1.37,
where it is stable. Explicit device-taint and binding-condition adapters are
also available and remain opt-in, keeping the core v1.36 baseline independent
of those capabilities. The checked-in DaemonSet is a validation fixture, not a
deployment template. See the
[DRA design](../docs/dra-design.md) for the complete boundary and roadmap, and
[the extended-resource guide](../docs/dra-extended-resources.md) for a complete
driver-author and workload-consumer walkthrough.

## Backend contract migration

DRA contract imports previously provided by `k8s-device-plugin-core` now
come from `k8s-device-plugin-dra-core`. The DRA-enabled facade re-exports
them at its root and as `dra_core`. Parse the six checked DRA identity types
before passing them to constructors or populating domain fields and maps.
Each has its own parse error; `DriverIdentityMismatch` is the runtime error for
a configured/backend mismatch. Wire and journal values remain plain strings.
DRA device names now reject empty, uppercase, dotted, underscored, non-ASCII,
or over-63-byte values that earlier constructors accepted unchecked. The
validation example no longer trims whitespace from configured device names;
remove such whitespace when migrating. Node and pool subdomain components may
exceed 63 bytes within their total limit, matching Kubernetes subdomain rules.
Health support no longer needs a Cargo feature; activation still requires
`DraPlugin::with_resource_health`.

Replace `AllocatedDevice` struct literals with
`AllocatedDevice::new(pool_name, device_name, request_name)`. The constructor
starts with an empty toleration list. Use `with_tolerations` when constructing
an allocation snapshot with recorded tolerations. Add `..` to
`AllocatedDevice` destructuring patterns that named every field.
`AllocatedDevice` and `ResolvedClaim` implement `PartialEq` and drop `Eq`
because they carry Kubernetes' generated `DeviceToleration` values.

To restore from listed claims, select your driver's allocation results and call
`AllocatedDevice::try_from(result)?` for each result. The same conversion serves
the resolver. Pass an owned result to move its fields, or borrow it to retain
the original. The conversion checks pool and device names and rejects share IDs.

## Kubernetes schema selection

Applications choose exactly one schema in their own manifest:

```toml
k8s-openapi = { version = "0.29", features = ["v1_36"] }
kube = "5.2"
```

The supported choices are `v1_36` and `v1_37`; older schemas do not contain
all of this runtime's typed APIs. The DRA runtime and test helpers enable no
schema feature themselves. All dependencies in an application must agree on
one schema: Cargo features are additive, so two different selections conflict.
The selected Kubernetes schema does not change the `k8s-openapi` crate series
required by `kube` 5, and selecting a schema does not enable server feature gates.
v0.3.0 forces `latest`; upgrading to v0.4 requires the application's explicit
schema selection shown above, including for applications that keep `v1_37`.

Repository `mise` tasks explicitly select schema 1.37 for development. For
direct Cargo commands, including the examples below, set
`K8S_OPENAPI_ENABLED_VERSION=1.37` (or `1.36`) in the command's environment.
`mise run dra-check-consumer-schemas` checks independent applications choosing
both schemas without that environment variable, including the health APIs. CI tests and lints both schemas. DRA Dockerfiles explicitly default to
1.37; pass `--build-arg K8S_OPENAPI_VERSION=1.36` to build against 1.36.

## Compatibility and dependency override

See [choosing a Kubernetes patch version for DRA](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/docs/kubernetes-patch-versions.md)
for upstream fixes that affect allocation, prepare retries, claim status, and
device taints.

Kubelet currently sends a percent-encoded Unix-socket path in the HTTP/2
`:authority` header during pluginwatcher registration. Upstream `h2` rejects
that header before Tonic can dispatch the request. Until upstream `h2` releases
a fix or kubelet fixes its DRA client, this workspace pins a narrow compatibility
fork.

Building this repository's workspace uses the override automatically. If an
application depends on `k8s-device-plugin-dra` from Git or crates.io, Cargo does
**not** propagate the override: the application's top-level `Cargo.toml` must
repeat the following block, then regenerate its lockfile (for example with
`cargo update -p h2`). CI must also be able to fetch Git dependencies.

```toml
[patch.crates-io]
h2 = { git = "https://github.com/rkubectl/h2", tag = "v0.4.21+20261125" }
```

The fork is based on upstream `h2` v0.4.21. Its
[maintenance notes](https://github.com/rkubectl/h2/blob/v0.4.21%2B20261125/UDS-COMPAT.md)
record the patch provenance and regression checks.

The annotated tag `v0.4.21+20261125` identifies the upstream base plus our
fork snapshot date. It resolves to commit
`8597ebebcca08e91ec42b6de14b221c59e25de7f`, which Cargo records
in `Cargo.lock`. Published snapshot tags must never be moved or reused. A
second snapshot on the same date uses `.1`, then `.2`, and so on. The crate's
internal version is `0.4.21`.

As of **2026-11-25**, [h2 PR #487](https://github.com/hyperium/h2/pull/487)
remains open, and stock h2 v0.4.21 still rejects the kubelet-style registration
request. See the [upstream audit](../docs/dra-design.md#h2-fork-status-2026-11-25)
for source references and the removal gate.

The exact pin in the [workspace Cargo manifest](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/Cargo.toml)
is authoritative. Do not change it independently; the deferred upstream-cleanup
task removes this override once either upstream route is released.

## Implementation and automation contract

This is the compact integration contract for both driver authors and automated
changes:

1. Implement `ResourcePool` to return the complete current device snapshot,
   and `ClaimPreparer` to prepare and release allocations. Together they form
   `DraDriver`.
2. Use one stable driver name everywhere: `DraDriver::driver_name()`,
   `DraPlugin::new`, the DaemonSet `DRIVER_NAME`, and its mounted kubelet plugin
   directory must describe the same driver.
3. Make `ClaimPreparer::prepare` idempotent. It receives a batch and must
   return exactly one result for every input claim; never assume a restart will
   replay preparation.
4. Return the real CDI device IDs or other preparation artifacts required by
   the workload. The minimal driver uses only a harmless environment marker;
   it does not provide hardware.
5. Give the driver Kubernetes API permissions to read claims, publish its
   slices, and read its node. Keep the base role minimal and use a
   cluster-owned admission policy to constrain slice mutations to the driver
   and local node; the fixture's cluster-wide role is deliberately broad.
6. Validate changes with the commands below before treating an integration as
   ready.

Parse driver and node identities before constructing DRA runtime objects.
Driver names are lowercase DNS subdomains limited to 63 bytes. Node names
are DNS subdomains limited to 253 bytes. Kubernetes preserves case in
`spec.driver`, so changing the spelling can select a different driver.
`with_device_metadata` requires a name starting with a letter because the
driver name also serves as the CDI vendor. See [driver name
compatibility](../docs/dra-driver-names.md).

`DraPlugin` checks that its name agrees with
`DraDriver::driver_name()`. Standalone resolvers and publishers require the same
validated driver identity. Custom-path liveness probes also require the
expected driver name and verify both that name and the advertised DRA service.

The `DraPlugin` builders expose claim-read and publisher policies without
changing the defaults. For example:

```rust
use std::time::Duration;

use k8s_device_plugin_dra::DraPlugin;

fn configure(plugin: DraPlugin) -> DraPlugin {
    plugin
        .with_max_concurrent_resolves(8)
        .with_claim_retry_policy(4, Duration::from_millis(100))
        .with_publisher_retry_backoff(Duration::from_secs(2), Duration::from_secs(20))
        .with_poll_interval(Duration::from_secs(30))
}
```

The concurrency limit defaults to 16 API reads per kubelet RPC, not globally;
zero clamps to one. Claim reads default to three attempts with a 50 ms delay;
zero attempts clamps to one and zero delay is allowed. Only transient errors
are retried. Publisher backoff defaults to a one-second base and a
30-second maximum. The base is clamped to at least one millisecond and the
maximum to at least the base. Builders can be combined with metadata and
health activation.

If the only failures are local validation errors or Kubernetes `Invalid`
responses, the publisher waits for the next poll or inventory notification.
It still reports the error and keeps initial readiness pending. A retryable
failure in any pool or during cleanup takes precedence and triggers exponential
backoff. A cycle without retryable failures resets the delay.

With `KubeClientExt` in scope, `client.resource_claims(&claim_ref)`,
`client.resource_claims("default")` and `client.resource_claims(Some(namespace))`
return a namespaced API handle. Passing a claim reference selects only its
namespace. The resolver checks the claim UID separately.

`client.resource_claims(None)` now selects the client's configured default
namespace, just like `client.pods(None)` and `client.config_maps(None)`.
For lists or watches across all namespaces, switch to
`client.all_resource_claims()` and grant the corresponding cluster-wide RBAC.
All namespaced factories accept `impl NamespaceArg`. Pass `&namespace` to
reuse a `String`, or pass it by value when you no longer need it.
For an `Option<String>`, pass `namespace.as_deref()`.

`KubeClientExt` is sealed and its generic factories require a concrete
receiver. Use `&kube::Client` in place of `&dyn KubeClientExt`. If you
previously implemented the trait on a wrapper, call the factories on the
wrapped client.

`ClaimResolver::new(client, driver_name)` exposes only that driver's allocations
to the preparer. Allocation request references retain `/subrequest` suffixes;
prepared responses normalize them to deduplicated top-level request names for
kubelet. An empty request-name list means all requests, bounded by the device's
actual allocation when container metadata is enabled. Local
allocations with share IDs are rejected before preparation: shared/consumable
device preparation is not yet supported, including the metadata path.

`AllocatedDevice::tolerations()` exposes the tolerations recorded for that
allocation result to both preparation hooks. `AllocatedDevice::admin_access()`
reports whether Kubernetes granted administrative access for that allocation.
An omitted or false `adminAccess` field yields `false`. See
[device taints](../docs/dra-device-taints.md#preparation-time-policy).

Starting in v0.10.0, a pool present in `ResourcePool::snapshot()` with no
devices or shared counters advertises one empty ResourceSlice. The default
snapshot preserves pool keys even when `devices()` returns an empty vector
for a pool. **To remove a pool, omit its key** from the returned map.
A pool with only counters keeps its counter slices.

When a pool empties, the publisher updates the first slice before deleting
surplus slices. Adding devices again advances the same pool's generation.
Repeated empty snapshots leave the generation unchanged.

Pool names may contain slash-separated DNS subdomains, up to 253 bytes total.
Node-local ResourceSlice names follow `<index>-<driver>-<node>-<hash>`, for example
`00000-dra.example.com-worker-01-14008a39d2bec005` when the pool is also
`worker-01`. The hexadecimal index starts at zero and uses at least five
digits. It widens for the entire pool when needed so names sort in numeric
order. The publisher truncates only the driver/node text to fit 63 bytes.
The stable 64-bit hash covers the complete driver, node and pool names.

When upgrading from the old `slice-` names or rolling back to v0.8.2, the
publisher creates the new generation before deleting old slices with
UID/resourceVersion preconditions. The scheduler may briefly see both
generations. If cleanup fails and the highest generation still matches
the complete desired inventory, the publisher retries cleanup without
advancing the generation. Select slices by `spec.driver` and `spec.nodeName`
and check `spec.pool.name` instead of parsing or storing generated object names.
The publisher refuses to replace a slice belonging to a different pool.
Zero polling and publisher retry intervals are clamped to one millisecond.

The publisher checks the spec returned by each create or replace. If the
API server drops or changes scheduling constraints, `publish_once()` returns
an error naming the pool, slice and affected fields. The failure blocks
initial readiness and stale cleanup for that pool. Other pools continue
to reconcile. Kubernetes may already expose the incomplete slice to the
scheduler, so verify feature gates before enabling a policy.

While the affected slice and its desired spec remain unchanged, the
publisher skips writes to that pool. On the first reconciliation after
the maximum retry delay, it probes support with a dry-run replacement.
A successful probe allows the real write in the same reconciliation.
A changed desired spec or a new version of the affected slice allows an
earlier retry.

`PoolDevice::health` is informational backend state and does not exclude devices
from DRA publication or scheduling. Omit unavailable devices from inventory or
use explicit device taints; allocated-device health uses the independent
reporter below.

### Cluster-wide publication

For a standalone controller, depend on
[`k8s-device-plugin-dra-controller`](../dra-controller/README.md) and
`k8s-device-plugin-dra-core`. This crate re-exports the controller types
for existing applications and drivers that also need the node runtime.

Use `ResourceSlicePublisher::for_cluster` when one logical device is reachable
from several nodes. The caller supplies an existing `ResourcePool` backend.
For a preprovisioned slot reachable throughout the cluster, publish one copy
of the device in one pool.

```rust
use k8s_device_plugin_dra::ClusterAccess;
use k8s_device_plugin_dra::ResourceSlicePublisher;
use k8s_device_plugin_dra_core::DriverName;
use k8s_device_plugin_dra_core::ResourcePool;

async fn publish(
    client: kube::Client,
    driver: DriverName,
    inventory: impl ResourcePool + 'static,
) -> kube::Result<()> {
    let publisher = ResourceSlicePublisher::for_cluster(
        client,
        driver,
        "fabric-a",
        ClusterAccess::AllNodes,
        inventory,
    )?;
    publisher.publish_once().await
}
```

For a subset of nodes, pass `ClusterAccess::NodeSelector(selector)` with
a `k8s_openapi::api::core::v1::NodeSelector` containing exactly one term.
The same access applies to every pool and slice in this snapshot. Changing
access advances the pool generation while retaining names. Use separate
publisher IDs and disjoint pool names for different access domains.

- Run one active writer per driver and stable, nonblank publisher ID.
  Serialize calls to `publish_once()` or use `spawn()` for polling and retries.
  Reuse the ID across restarts. It is visible in logs and the
  `k8s-device-plugin.rs/publisher-id` annotation. Keep secrets out of it.
- Reserve each pool name across **all** publishers of that driver, including
  node plugins. A conflicting pool or name blocks that pool. A writer never
  adopts unmarked slices. If admission strips the marker, investigate the
  stored object and correct the policy before retrying.
- Grant the publisher cluster-scoped `list`, `create`, `update` and `delete`
  on `resource.k8s.io` ResourceSlices. Publication alone needs no Node or
  claim reads. Restrict write access to trusted principals. The annotation
  identifies inventory and provides no authorization or leader election.
- Publish only complete snapshots. Retain the last good inventory on failed
  discovery. An omitted pool is withdrawn and an empty map withdraws every
  pool owned by this writer. No Node owns these slices, so stopping the
  process leaves inventory advertised. To retire a writer, stop new use,
  drain allocations, reconcile an empty map and verify removal before
  retiring its credentials.

The default policy requires a separately registered node service. An
explicit [skip-all policy](../dra-controller/README.md#optional-kubelet-operations)
supports centrally provisioned resources on capable clusters. Use [binding conditions](../docs/dra-binding-conditions.md) only
for provisioning that can finish before Pod binding. Waiting for the node
preparer there would deadlock.

The [shared fabric example](examples/shared_fabric/README.md) uses
[`dra-fabric`](../dra-fabric/README.md) for both deployment modes.
By default it pairs a controller with a node service. Two Pods on different workers reference
one named claim. The controller stores a separate allocation epoch in a
dedicated ConfigMap and claim device status before binding. Nodes read the
claim and that named ConfigMap to verify ownership before exposing the
claim UID through read-only CDI metadata. Unprepare is local and UID-only.
The example includes an isolated deployment, restart and reassignment
tests, and a guarded withdrawal command.

### Migrating attribute and capacity keys for v0.10.0

Kubernetes supplies the driver's domain for unqualified keys in
`PoolDevice::attributes` and `PoolDevice::capacity`. For a driver named
`driver.example.com`, publish `model` and `memory` instead of
`driver.example.com/model` and `driver.example.com/memory`. Keep keys from
other domains, such as `vendor.example.com/model`, fully qualified.

Before upgrading, check both maps on every device. If both spellings exist,
choose the intended value and keep only the short key. Publishing both can
make CEL lookups ambiguous. Keep the domain in CEL expressions such as
`device.attributes["driver.example.com"].model`.

Following the [upstream controller default](https://github.com/kubernetes/dynamic-resource-allocation/blob/18169cc43abcc8cb7c5e91ffdc3b4fcd5e5adb1d/resourceslice/resourceslicecontroller.go#L348-L355),
the publisher rejects a key prefixed with its own driver name even if that
key appears alone. The local `Invalid` error identifies the pool, device,
offending key and suggested replacement. Existing slices for that pool stay
intact, and other pools continue to reconcile. After correcting the snapshot,
request reconciliation or wait for the next poll.

### Opaque device configuration

In `ClaimPreparer::prepare` or `prepare_with_metadata`, call
`opaque_configs()` on each `AllocatedDevice` to read its allocation-time
configuration. The resolver selects opaque entries for the local driver from
`ResourceClaim.status.allocation.devices.config`. Entries with omitted or empty
`requests` apply to every allocated device. A selector such as `widget` also
matches `widget/configured`, and a selector such as `widget/configured` matches
that subrequest exactly. Devices without a recorded request receive only
unscoped entries.

Each entry retains its `FromClass` or `FromClaim` source, request selectors,
and raw `opaque.parameters` in the order Kubernetes recorded the entries.
The backend defines the parameter schema, validates values, and decides how to
combine sources. The [minimal driver](examples/minimal_driver.rs) decodes a
typed widget profile and prefers the last claim profile, falling back to the
last class profile. It returns a supplemental CDI device ID for the selected
profile and reports an invalid profile as a per-claim preparation error.

### ResourceClaim device status

`ClaimDeviceStatusPublisher` is an explicit backend API for durable,
per-allocation observability. It is separate from both `ResourcePool`
inventory and optional resource-health streaming: create it with the same
Kubernetes client and driver name as `DraPlugin`, then call `publish` from
preparation or a backend monitor whenever a device's configured state changes.
Each `ClaimDeviceStatus` owns its optional JSON `data` value; the publisher
serializes it when it sends the status subresource request and rejects data
larger than Kubernetes' 10 KiB limit.

The publisher validates the `ClaimRef` UID and the exact
`pool`/`device`/`shareID` against the current allocation before sending an
update. Publication only changes entries for its own driver, never removes
omitted entries, and returns `Unchanged` without a write when the supplied entries are
already current. A JSON merge patch retains the current list and replaces or
adds only the supplied entries, using `metadata.resourceVersion` as a
precondition so concurrent updates cannot be overwritten. A conflict triggers
a fresh read and full UID/allocation revalidation, up to three patch attempts;
an exhausted conflict is returned to the caller. `with_field_manager` controls
update attribution, not server-side apply ownership. Do not mix SSA and this
publisher for the same status entries. Omitted entries are not a deletion
request. To withdraw status, call `remove(&claim, keys)` with
`ClaimDeviceStatusKey { pool_name, device_name, share_id }` values. The
publisher supplies its own driver identity, preserving other drivers and
unnamed keys. Duplicate or absent keys are harmless; empty input avoids an
API request. Removal checks the claim UID and uses the same conditional patch
and conflict retries, but allows cleanup after allocation has been cleared.

`publish` completely replaces each supplied entry: `None` clears conditions,
data or network data. `publish_fields` retains fields supplied as `None` and
can clear conditions with `Some(vec![])`; it cannot independently clear data
or network data. Use a complete `publish` entry to clear those fields. JSON
null is not a separate field-deletion operation.

When writers own different condition types on one device, use
`publish_conditions(&claim, &key, &[condition], &["example.com/Failed"])`
to set a complete condition and remove a type in one patch. Each retry
merges the edit into the latest list, preserving other types, data and
network data. The eight-condition limit applies after merging. Assign
each type to one writer and avoid whole-list updates on a shared entry.

Treat authorization failures as configuration errors instead of retrying
them. Publication and removal need three rules in the `resource.k8s.io`
API group:

- `get` on `resourceclaims`, for the initial read, UID check and conflict rereads.
- `patch` on `resourceclaims/status`, for conditional status updates.
- `associated-node:patch` on the synthetic `resourceclaims/driver` subresource,
  restricted with `resourceNames: [<driver name>]`.

Bind the role to the driver's service account and use a node-local, pod-bound
service-account token so Kubernetes can enforce the associated-node check.
The broader `arbitrary-node:patch` permission is not needed for a node-local
driver. See the [deployment contract](k8s/README.md#production-deployment-contract)
for the full runtime role and the separate ResourceSlice isolation requirements.

The API is available in Kubernetes v1.36 and v1.37 using
`resource.k8s.io/v1`. In v1.36, `DRAResourceClaimDeviceStatus` is beta and
enabled by default, so cluster operators that explicitly disable it should not
enable this reporting path. It is GA in v1.37. The validation example publishes
`{"phase":"prepared"}` during `NodePrepareResources`, and the smoke script
asserts that value after the consumer starts.

### Optional resource-health reporting

The kubelet `dra-health/v1` and `v1alpha1` protocols are compiled into the DRA
runtime. A backend can implement
`ResourceHealthReporter` and use `DraPlugin::with_resource_health(...)`
instead of `DraPlugin::new(...)`. The health service shares the normal DRA
plugin socket; it streams snapshots to kubelet through
`DRAResourceHealth.NodeWatchResources`.

`ResourceHealthReporter` is deliberately separate from `ResourcePool` and
`PoolDevice::health`: inventory snapshots determine what is allocatable,
whereas reports describe the current state of devices already allocated to
workloads. A reporter receives a bounded channel and must stop when that
channel closes. Each report may cover one source's subset of devices, and the
source must resend it before its per-device timeout expires. Returning from a
watch ends that RPC with `Unavailable`, allowing kubelet to reconnect and
start a fresh monitor session. Only a backend that calls `with_resource_health`
advertises both `v1.DRAResourceHealth` and `v1alpha1.DRAResourceHealth` in
registration. Kubelet v1.37 and later prefer v1; v1.36 uses v1alpha1. Both
versions share the same reporter and cancellation lifecycle. Kubelet does not
open health watches for a backend that does not opt in.

Disconnecting kubelet cancels and reaps the reporter even if it is idle.
Reporters must be cancellation-safe: keep cleanup in owned guards and avoid
detached background work that outlives the watch future.

The DRA resource-health protocol is optional on the Kubernetes side as well.
For the v1.36 baseline, `ResourceHealthStatus` is beta and enabled by default;
clusters that disable it will not call the service.

## Customer quickstart

Start with the workspace [getting-started guide](../docs/getting-started.md)
when choosing between the classic and DRA runtimes, adding the facade crate to
an application, or following a first deployment. This guide is the DRA-specific
contract for the backend, Kubernetes API access, and validation.

Implement `ResourcePool` to report the pool/device snapshot and
`ClaimPreparer` to prepare or release allocated devices. `DraDriver` ties the
two traits together. Then create `DraPlugin` with a Kubernetes client, the
driver name, and the local node name, and call `.run()`:

```rust
let client = kube::Client::try_default().await?;
let node_name = std::env::var("NODE_NAME")?.parse()?;
let driver_name = "dra.example.com".parse()?;
let plugin = DraPlugin::new(client, driver_name, node_name, driver)?;
plugin.run().await
```

Chain `.with_poll_interval(std::time::Duration::from_secs(5))` on the plugin
to change the 30-second polling interval after success or invalid inventory.
Intervals below one millisecond are clamped to one millisecond. Transient
failures use the separate retry backoff.

### Publish on inventory changes

For backends that detect changes such as hot-plug or maintenance events, get a
publish trigger before calling `run()` and pass it to the backend's event
handler:

```rust
let trigger = plugin.publish_trigger();
let on_inventory_changed = move || trigger.request_reconcile();
```

Register `on_inventory_changed` with the backend and call it after the new
state is visible to `ResourcePool::snapshot()`. For example, call it after
adding a `NoSchedule` taint to a device that needs inspection, then again after
removing the taint when the device is ready. Drivers with several event sources
can clone the trigger.

The trigger wakes the existing publisher. At most one request waits for the
next reconciliation, and periodic polling and failure backoff still apply.
The request returns immediately. The API server write and the scheduler's
observation of the new inventory happen asynchronously. Check current device
readiness in `ClaimPreparer::prepare` before handing the device to a workload.
See [preparation-time policy](../docs/dra-device-taints.md#preparation-time-policy).

### Monitor ResourceSlice publication

Set `RUST_LOG=info,k8s_device_plugin_dra::resourceslice=debug` in the
example driver to see one `ResourceSlice publication` event per completed
reconciliation. The same tracing target covers direct `publish_once()`
calls and background polls. Counts span all pools in the publication snapshot
and reset on each attempt.

```text
ResourceSlice publication driver="dra.example.com" node="worker-01" created=2 updated=0 deleted=0 failures=0 unchanged=false
```

- `created`, `updated` and `deleted` count individual writes accepted by
  Kubernetes. Dry-run probes and deletes that return 404 contribute zero.
- `failures` counts failed pools and failed stale deletions. A failed node
  lookup or slice list counts as one failure. If Kubernetes accepts a
  write but drops a constraint, the event records both the write and the
  pool failure.
- `unchanged=true` means the attempt succeeded without any accepted writes.

Group events by `driver` and `node` or, for cluster inventory, `driver` and
`writer`. After inventory stabilizes, expect
`unchanged=true` on subsequent polls. Repeated updates or create/delete
cycles with stable inventory indicate churn. Compare slice generations
and owner references, and check the accompanying warnings for failed
pools or cleanup conflicts.

### Minimal driver example

[`examples/minimal_driver.rs`](examples/minimal_driver.rs) is the complete,
copyable DRA deployment example. It covers a stable inventory, idempotent
claim preparation, CDI output, a status publisher, kube client construction,
and structured logging. It implements a static `widget-0` device with a
harmless CDI environment marker instead of hardware backing, so it is suitable
for repeatable cluster validation. Replace its static inventory and CDI writer
with the hardware backend, but retain its claim identity, allocation, and
idempotence checks. Cargo compiles and tests it directly:

```bash
cargo test -p k8s-device-plugin-dra --example minimal_driver
```

For a topology-aware accelerator backend, see
[`examples/accelerator_pair_driver.rs`](examples/accelerator_pair_driver.rs)
and its self-contained
[Deployment and StatefulSet manifests](examples/accelerator-pairs/README.md).
It models a valid hardware-linked pair as one allocatable DRA device, which is
the safe representation when independently selecting two cards cannot prove
their direct interconnect.

The example reads these environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `DRIVER_NAME` | `dra.example.com` | DRA driver name and kubelet plugin-directory component. |
| `POOL_NAME` | `widget-pool` when run directly | Resource pool advertised by the `ResourceSlice`. The DaemonSet uses the node name so each replica has its own pool. |
| `DEVICE_NAMES` | `widget-0` | Comma-separated static device names. |
| `NODE_NAME` | *(required)* | Kubernetes node that owns the published `ResourceSlice`. |
| `DRA_EXAMPLE_DEVICE_METADATA` | `0` | Set `1` to expose validation identity/attributes through read-only CDI files. |
| `DRA_EXAMPLE_SHARED_COUNTERS` | `0` | Set `1` to replace `DEVICE_NAMES` with four fake cards and two overlapping pair views. |
| `DRA_EXAMPLE_BINDING_CONDITIONS` | `0` | Set `1` to require simulated external attachment readiness before binding. |
| `DRA_EXAMPLE_TAINT_EFFECT` | *(unset)* | Optional fake-device maintenance policy: `None`, `NoSchedule`, or `NoExecute`. |
| `RUST_LOG` | *(unset)* | Standard `tracing-subscriber` filter, for example `info`. |

For explicit inventory policy, see [device taints](../docs/dra-device-taints.md):
`ResourcePool::inventory()` adds opt-in `InventoryDevice` metadata while
preserving existing backends and `PoolDevice` struct literals.

For overlapping card and pair devices, see
[partitionable devices and shared counters](../docs/dra-shared-counters.md).
Override `ResourcePool::snapshot()` to return coherent `PoolInventory` devices
and counter sets. Existing backends retain their inventory defaults. The
validation driver selects its fake card/pair pool with
`DRA_EXAMPLE_SHARED_COUNTERS=1`; the optional matrix fixture uses
`DRA_E2E_SHARED_COUNTERS=1`.

For asynchronous setup before Pod binding, see [device binding conditions](../docs/dra-binding-conditions.md)
and the separate validation controller. Node preparers can use
`ClaimDeviceStatusPublisher::publish_fields()` to preserve controller-owned
conditions while reporting data.

For controller-calculated pool snapshots, see [resource-pool status](../docs/dra-pool-status.md)
and the explicit `PoolStatusClient`/`pool_status` example. The alpha API is
discovered on demand and does not change the node-driver lifecycle.

For standard read-only identity and attributes inside consuming containers,
see [container device metadata](../docs/dra-container-metadata.md). Enable
`DeviceMetadataOptions::v1beta1()` explicitly and override
`ClaimPreparer::prepare_with_metadata` to select backend attributes. Wrap each
`PreparedDevice` in `PreparedDeviceWithMetadata` to attach those attributes.

For the opt-in resource-health protocol, see the standalone
[`examples/resource_health_reporter.rs`](examples/resource_health_reporter.rs)
contract example. It demonstrates source-scoped snapshots and clean shutdown
when kubelet closes the report channel:

```bash
cargo run -p k8s-device-plugin-dra --example resource_health_reporter
```

`DraPlugin::run()` creates and serves sockets below
`/var/lib/kubelet/plugins_registry/` and
`/var/lib/kubelet/plugins/<driver-name>/`. It also needs Kubernetes API access
to look up the local `Node`, publish its `ResourceSlice`, and resolve claims;
unlike a classic device plugin, it cannot run meaningfully without a
Kubernetes client configuration and `NODE_NAME`. Both DRA sockets refuse to
replace an actively-serving instance and recover only a stale socket left by a
terminated instance.

### Validation checklist

```sh
cargo test --locked -p k8s-device-plugin-dra-controller -p k8s-device-plugin-dra-fabric -p k8s-device-plugin-dra --all-targets
container build -f dra/Dockerfile -t k8s-device-plugin-dra-example .
kubectl apply -k dra/k8s
KUBE_CONTEXT=<context> dra/hack/e2e-smoke.sh
```

The smoke test proves registration, `ResourceClaim` allocation,
`NodePrepareResources`, CDI attachment, `ResourceClaim.status.devices`
publication, and `NodeUnprepareResources`. It does not by itself validate
production RBAC boundaries, multi-node behavior, or upgrade availability; the production gates are in the
[manifest guide](k8s/README.md#production-deployment-contract).

On Apple Container 1.3.1, a large local `target/` directory may be walked
while the build context is prepared despite this repository's `.dockerignore`.
If the build stalls before `load build context`, run `cargo clean` and retry;
this is a local builder-context issue, not a Rust or Dockerfile failure.

## Cluster validation deployment

[`k8s/`](k8s/README.md) provides a small validation-only DaemonSet, RBAC, and
Kustomization for `minimal_driver`. Build the image from the repository root,
make it available to the target cluster, then apply it:

```bash
container build -f dra/Dockerfile -t k8s-device-plugin-dra-example .
kubectl apply -k dra/k8s
```

The target cluster must expose `resource.k8s.io/v1` with DRA enabled. The
DaemonSet explicitly uses `maxSurge: 0`: Phase 1 cannot assume kubelet support
for seamless DRA-plugin upgrades, so an update may leave a brief gap while the
old node plugin terminates before the new one starts. The RBAC is intentionally
broad for this validation fixture and is not production guidance; see the
[manifest README](k8s/README.md) for production RBAC, real-RPC liveness, and
multi-node maintenance requirements.

### End-to-end smoke test

With the DaemonSet ready, run the checked-in consumer fixture:

```sh
KUBE_CONTEXT=<context> dra/hack/e2e-smoke.sh
```

The script creates a `DeviceClass`, `ResourceClaim`, and one consumer pod. It
asserts that containerd applied `DRA_E2E_DEVICE=widget-0` from the fixture's
CDI specification, then deletes the consumer. Inspect the DaemonSet log for
`preparing DRA claim` and `unpreparing DRA claim` to see the corresponding
kubelet RPCs. The script removes all of its fixture objects on exit.

#### Opaque configuration smoke

With the same DaemonSet ready, run:

```sh
KUBE_CONTEXT=<context> dra/hack/e2e-opaque-config.sh
```

The [fixture](hack/e2e-opaque-config.yaml) sets a `batch` class profile and an
`interactive` claim profile scoped to the `widget` request. Kubernetes selects
`widget/configured` from `firstAvailable`. The consumer checks the ordinary
device marker and `DRA_E2E_PROFILE_widget_0=interactive` before reporting
success. The serial matrix runs this check on both supported Kubernetes
versions.

#### Kubernetes v1.37 extended-resource smoke

Kubernetes v1.37 makes DRA extended-resource allocation stable. A
`DeviceClass` can map its matching DRA devices to an ordinary extended resource
name, so a workload can request it in `resources.limits` without naming a
`ResourceClaim` itself:

```sh
KUBE_CONTEXT=<v1.37-context> dra/hack/e2e-extended-resource.sh
```

The fixture maps `dra.example.com/widget`, requests one unit from its consumer
container, verifies the CDI marker, discovers the scheduler-generated claim,
asserts its driver-owned prepared status, and waits for that claim to be
deleted with the consumer. This is v1.37-only validation: v1.36 exposes the
field as beta, while the supported baseline deliberately remains independent
of it. For production-oriented manifests, generated-claim inspection, the
classic/DRA node boundary, and a migration sequence, read
[Consume DRA devices as extended resources](../docs/dra-extended-resources.md).

#### Verified local Apple Container runs

The local native-arm64 Apple Container helper `cluster-versioned`, also
available as `k8s-versioned`, pins `kindest/node` images for Kubernetes v1.36.4
and v1.37.0. It passes the selected version to kubeadm, persists the kind
restart configuration, and provisions with Rosetta disabled. The original
v1.36.1 image stays in its restart allowlist for saved profiles. For helper
installation and validation, see the [Container fork guide](https://github.com/rkubectl/container/blob/k8s-versioned/docs/k8s-versioned.md).

The two on-demand validation profiles are intentionally not run together:

```sh
# Switch to the v1.36.4 validation profile.
container stop dra-validation-137
container k8s-versioned start --name dra-validation-1364

# Switch to the v1.37.0 validation profile.
container stop dra-validation-1364
container k8s-versioned start --name dra-validation-137
```

After building the image, load it into the selected profile and run the DRA
lifecycle smoke test:

```sh
container k8s-versioned load-image --name <cluster> k8s-device-plugin-dra-example
kubectl --context <cluster> apply -k dra/k8s
KUBE_CONTEXT=<cluster> dra/hack/e2e-smoke.sh
```

`load-image` adds the canonical `docker.io/library/...` CRI alias for a short
local image name. A passing smoke run reports `DRA_E2E_DEVICE=widget-0` and
deletes the consumer.

#### Serial local validation matrix

Run both local profiles without keeping them running together:

```sh
mise run dra-validate-k8s
```

Create the v1.36.4 profile under a new name when upgrading the matrix:

```sh
container k8s-versioned create --name dra-validation-1364 --kubernetes-version v1.36.4
container k8s-versioned stop --name dra-validation-1364
```

Create `dra-validation-137` with `--kubernetes-version v1.37.0` if needed.
`DRA_E2E_V136_CLUSTER` and `DRA_E2E_V137_CLUSTER` select existing profiles at
the same exact patch versions.

The task builds the linux/arm64 fixture image once using the canonical
`docker.io/library/k8s-device-plugin-dra-example:latest` reference for both
build and import, avoiding a stale short-name alias in the host store. It
starts each profile in
turn, imports the image, applies and restarts the validation DaemonSet, waits
for rollout, and runs the standard fixtures, including opaque configuration.
The v1.37 profile also runs the extended-resource fixture. The matrix verifies
each server's patch version and that Rosetta is disabled. Apple Container can
assign a fresh guest IP on restart. Every start, including an already-running VM and
baseline restoration, goes through `container k8s-versioned start --name`.
The maintained helper validates the native profile, repairs the guest
`admin.conf` endpoint, reconciles kube-proxy's endpoint, waits for stable node
and DNS readiness, and refreshes the host kubeconfig before returning.

The matrix prints driver logs before stopping a profile, including on smoke
failure, so prepare/unprepare events remain available in the run output.
After preflight, success or failure triggers restoration of the profiles'
original running or stopped states. An initially running profile is restarted
and its server version verified; if both were stopped, both remain stopped.
If stopping v1.37 fails, restoration does not start v1.36 concurrently. A
restoration failure makes an otherwise successful run fail; an earlier error
keeps its original exit code. Preflight failures leave cluster state alone.

This is an opt-in local integration gate. Its VM-free orchestration and
failure-path tests run in CI and via `mise run dra-test-matrix`; the live
matrix is not part of `mise run ci`. Set `DRA_E2E_TAINTS=1` to include the
opt-in [device-taint fixture](../docs/dra-device-taints.md) on both profiles,
including administrator-rule checks on v1.37. Set `DRA_E2E_BINDING=1` to include
the [binding-condition fixture](../docs/dra-binding-conditions.md). For gated
v1.37 PodGroup sharing, see [Workload ResourceClaims](../docs/dra-workload-claims.md)
and `DRA_E2E_WORKLOAD=1` with the isolated advanced profile. Its configuration
transforms are tested with `mise run dra-test-profile-config`.
Use `DRA_E2E_POOL_STATUS=1` on that profile for the
[resource-pool count fixture](../docs/dra-pool-status.md).
Use `DRA_E2E_METADATA=1` for the native
[metadata fixture](../docs/dra-container-metadata.md), with
`DRA_E2E_METADATA_SHARED=1` on the advanced v1.37 profile to include shared claims.
Set `DRA_E2E_SKIP_BUILD=1` only when the
current local `docker.io/library/k8s-device-plugin-dra-example:latest` image
has already been built.

#### Isolated multi-node lifecycle validation

Use [`hack/validate-multi-node.sh`](hack/validate-multi-node.sh) for concurrent
per-node claims, safe maintenance and an immutable-image rollout with an active
consumer on a fresh native v1.36.1 control plane and two workers. It owns and
deletes only that new cluster and uses a temporary kubeconfig. See the
[multi-node guide](../docs/dra-multi-node.md) for image inputs, safety gates,
evidence and the hardware-qualification boundary. VM-free failure tests run
in CI through `mise run dra-test-multi-node`; live acceptance is separate.

### Allocation and resource-health acceptance

The serial matrix runs `hack/e2e-first-available.sh` and
`hack/e2e-shared-claim.sh` on both native profiles. The first checks that the
scheduler skips an unavailable alternative, selects the highest-priority
available one, and delivers CDI to a container that names the top-level
request. It requires metadata to be disabled. The second checks CDI for two Pods
using one standalone `ResourceClaim` and verifies that kubelet calls unprepare
after the final consumer exits.

Set `DRA_E2E_RESOURCE_HEALTH=1` when running `hack/validate-k8s-versions.sh`
to follow a device through `Healthy`, `Unhealthy`, `Unknown`, and recovery
to `Healthy` in the same running Pod. The fixture temporarily enables health
reporting and updates a projected annotation on the driver Pod for the
allocated device. It checks kubelet's negotiated health protocol and restores
the default deployment after the test. Existing metadata or health overrides
cause the fixture to stop before applying changes.

These scenarios adapt assertions from the
[upstream DRA example driver's e2e tests](https://github.com/kubernetes-sigs/dra-example-driver/blob/d4591dafc4b475bac2f77ef13dfbd29be205b6cc/test/e2e/e2e_test.go)
to the Rust widget backend and its CDI marker.

`DRA_EXAMPLE_RESOURCE_HEALTH=1` is a validation-backend option;
a real driver must implement its own hardware monitor. The matrix's
`DRA_E2E_IMAGE` selects the exact image loaded and deployed on each profile.

### UTF-8 path API migration

Configured metadata directories, plugin socket paths and custom-path liveness
probes now use `camino::Utf8Path`/`Utf8PathBuf`. String arguments remain accepted
by the existing builders; OS paths require an explicit fallible Camino conversion.
`DraRegistrationServer::socket_path()` returns `&Utf8Path`. Metadata still checks
absolute paths, parent traversal and NUL bytes, and its descriptor-relative
filesystem operations, journal/spec bytes and create-only publication are
unchanged. Canonicalized OS paths remain standard paths inside the store so an
administrator's UTF-8 alias can resolve to an ordinary filesystem target.
