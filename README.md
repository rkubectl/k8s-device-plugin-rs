# k8s-device-plugin-rs

A Rust framework for writing Kubernetes [device plugins](https://kubernetes.io/docs/concepts/extend-kubernetes/compute-storage-net/device-plugins/) — the gRPC protocol kubelet uses to discover, health-check, and allocate custom hardware (GPUs, FPGAs, NICs, and similar) to pods.

You implement one trait describing *your* device backend; the framework handles kubelet registration, the retry/re-registration lifecycle, and the `DevicePlugin` gRPC service itself.

The runtimes support Unix platforms and target Linux kubelet deployments;
macOS supports local development and testing. Windows runtime support is not
implemented. The protocol crate's Windows path constants describe kubelet
paths and do not imply Windows support for the server runtimes.

Allocation and configured runtime paths use Camino UTF-8 path types. Existing
callers using standard OS paths should follow the
[path API migration notes](core/README.md); string arguments remain supported.

## Architecture

| Crate | Role |
|---|---|
| `k8s-device-plugin` | Unified, feature-gated entrypoint. Re-exports the common classic and DRA APIs at the crate root and exposes the focused crates as `core`, `dra_core`, `device_plugin`, `dra`, and `proto` modules. |
| `core` | Backend-facing abstractions: `DeviceDiscovery`, `DeviceAllocator`, `K8sDevicePlugin`, and the `Device`/`DevicePermissions`/`AllocationError` types. No gRPC or async runtime specifics — this is what a backend implements against. |
| [`quantity`](quantity/README.md) | Standalone `k8s-quantity` library for exact Kubernetes quantities, unit parsing, normalization and numeric equality. DRA core re-exports its public types. |
| `proto` | Generated bindings for the `v1beta1` device-plugin gRPC protocol (via `tonic`/`prost`), plus the vendored `k8s.io/kubelet` proto submodule. |
| `lib` | The framework itself: `DevicePlugin` (registration + lifecycle) and `DevicePluginService` (the gRPC service adapter that drives a `K8sDevicePlugin` backend). |
| `test` | Shared test-only helpers (mock kubelet registration server, mock device-plugin client) used by `lib`'s integration tests. |
| `dra-core` | Transport-independent DRA backend contracts, inventory, quantities, validation and resource-health reporting. |
| [`dra-controller`](dra-controller/README.md) | Kubernetes inventory publication, claim access and status updates without a kubelet runtime. |
| [`dra-fabric`](dra-fabric/README.md) | Shared fabric allocation, fencing and readiness with optional node attachment. |
| `dra` | Node runtime for registration and kubelet claim preparation. Re-exports the controller APIs. See the [crate guide](dra/README.md) and [Phase 1 design](docs/dra-design.md). |
| `example` | A complete, deployable plugin built on `StaticDevicePlugin`, with a `Dockerfile` and K8s manifests — see [Deploying a real plugin](#deploying-a-real-plugin). |

## Quickstart

`k8s-device-plugin` is the recommended application dependency. Its default
features include the classic device-plugin and DRA runtimes; use the focused
crates directly when an application needs a narrower dependency surface.

### The fast path: a fixed device list

If your devices are known up front and don't need custom discovery or allocation logic, `StaticDevicePlugin` needs no trait implementation at all — just a `Vec<Device>`. It re-checks that each device's host path still exists on disk before every `Allocate` call, so unplugged hardware fails cleanly instead of handing kubelet a stale path:

```rust
use k8s_device_plugin::{Device, DevicePlugin, DevicePluginService, StaticDevicePlugin};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let devices = vec![Device::rdwr("widget-0".parse()?, "/dev/widget0")];

    let service = DevicePluginService::new(StaticDevicePlugin::new(devices));
    let plugin = DevicePlugin::new("example.com/widget".parse()?, service);
    plugin.run().await?;
    Ok(())
}
```

That's the whole plugin. Reach for a custom backend (below) once you need dynamic discovery, the optional hooks, or allocation logic beyond "does this path exist."

### Custom backends

Implement `DeviceDiscovery` and `DeviceAllocator` for your backend type, then opt into `K8sDevicePlugin` (a marker trait with optional, default-implemented hooks — see below):

```rust
use k8s_device_plugin::{
    AllocationError, ContainerAllocation, Device, DeviceId, DeviceAllocator, DeviceDiscovery,
    DevicePlugin, DevicePluginService, K8sDevicePlugin,
};

struct MyBackend { /* ... */ }

#[tonic::async_trait]
impl DeviceDiscovery for MyBackend {
    async fn discover(&self) -> Vec<Device> {
        // Return every device this backend currently knows about, with health.
        vec![]
    }
}

#[tonic::async_trait]
impl DeviceAllocator for MyBackend {
    async fn allocate(&self, device_ids: &[DeviceId]) -> Result<ContainerAllocation, AllocationError> {
        // Resolve device_ids to the host/container paths + permissions to mount.
        Ok(ContainerAllocation::default())
    }
}

impl K8sDevicePlugin for MyBackend {}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let service = DevicePluginService::new(MyBackend { /* ... */ });
    let plugin = DevicePlugin::new("example.com/my-device".parse()?, service);
    plugin.run().await?;
    Ok(())
}
```

`plugin.run()` registers with kubelet, serves the gRPC service over a Unix socket under `/var/lib/kubelet/device-plugins/`, re-registers automatically if kubelet restarts, and re-polls `discover()` on an interval (default 5s, override with `DevicePluginService::with_poll_interval`) so `ListAndWatch` reports health/inventory changes as they happen. Startup refuses to replace a socket that is actively serving another plugin instance, while recovering a stale socket left by a terminated instance.

A complete, runnable version of this — including the optional hooks below — lives in [`lib/examples/example_plugin.rs`](lib/examples/example_plugin.rs):

```bash
cargo run --example example_plugin
```

This needs a reachable kubelet device-plugin registration socket to actually register (e.g. inside a kind/minikube node, or as a DaemonSet); outside that environment it fails fast with a clear I/O error instead of hanging.

### Optional hooks

`K8sDevicePlugin` provides two optional, default-implemented hooks beyond discovery and allocation. Override the hook *and* its matching availability flag together — the framework reports the flags to kubelet via `GetDevicePluginOptions`:

```rust
impl K8sDevicePlugin for MyBackend {
    fn pre_start_required(&self) -> bool {
        true
    }

    async fn pre_start_container(&self, device_ids: &[DeviceId]) -> Result<(), AllocationError> {
        // e.g. reset the device before kubelet starts the container.
        Ok(())
    }

    fn preferred_allocation_available(&self) -> bool {
        true
    }

    async fn preferred_allocation(
        &self,
        available_device_ids: &[DeviceId],
        must_include_device_ids: &[DeviceId],
        size: usize,
    ) -> Result<Vec<DeviceId>, AllocationError> {
        // Choose `size` device IDs from `available_device_ids`, including
        // every ID in `must_include_device_ids`.
        Ok(vec![])
    }
}
```

Leave both hooks at their defaults (`false` / no-op / unavailable) if your device doesn't need a pre-start step or non-arbitrary allocation choice.

### Allocation artifacts beyond device paths

`ContainerAllocation` isn't limited to `device_paths` (`/dev` nodes) — it also carries `mounts` (extra host bind-mounts, e.g. shared libraries), `envs` (environment variables, e.g. a `*_VISIBLE_DEVICES`-style variable), `annotations`, and `cdi_devices` (fully qualified [CDI](https://github.com/container-orchestrated-devices/container-device-interface) device names). All four default to empty, so use `..default()` with a private helper when you only need a subset:

```rust
use std::collections::BTreeMap;

fn default<T: Default>() -> T {
    T::default()
}

Ok(ContainerAllocation {
    device_paths,
    envs: BTreeMap::from([("MY_VISIBLE_DEVICES".to_string(), device_ids.join(","))]),
    ..default()
})
```

## Deploying a real plugin

[`example/`](example/) is a complete, deployable device plugin built on `StaticDevicePlugin` — its own workspace crate with a `Dockerfile` (multi-stage, distroless static runtime) and a minimal K8s manifest set (`Namespace` + `DaemonSet` + `kustomization.yaml`) under `example/k8s/`. It's configured entirely through env vars (`RESOURCE_NAME`, `DEVICE_PATHS`), so forking it means editing the DaemonSet YAML, not the source. See [`example/README.md`](example/README.md) for the build/push/deploy walkthrough.

## Dynamic Resource Allocation

[`dra/`](dra/README.md) provides the equivalent runtime for Kubernetes
Dynamic Resource Allocation (DRA): it publishes `ResourceSlice`s to the
Kubernetes API and serves kubelet's `NodePrepareResources`/
`NodeUnprepareResources` RPCs. It has different deployment and RBAC
requirements from classic device plugins. The [getting-started guide](docs/getting-started.md)
chooses the right runtime and leads through the first DRA deployment; the
[DRA crate guide](dra/README.md) is the integration contract, and the
[Phase 1 design](docs/dra-design.md) records supported scope, the compatibility
override required by downstream consumers, and the roadmap.

On Kubernetes v1.37+, DRA can additionally expose its selected devices through
ordinary container extended-resource limits. The [extended-resource guide](docs/dra-extended-resources.md)
shows both sides: adapting the runnable Rust DRA driver and consuming it from a
Pod without hand-authoring a `ResourceClaim`.

For overlapping device views such as individual cards and complete hardware
pairs, [shared counters](docs/dra-shared-counters.md) let the scheduler enforce
their common capacity on Kubernetes v1.36 and v1.37.

## Observability

The framework emits structured [`tracing`](https://docs.rs/tracing) events and spans — never raw `println!`/`eprintln!` — covering the registration lifecycle and every RPC handler. It doesn't install a subscriber itself (see `obs-library-facade`); your binary chooses one. The example plugin installs a plain formatting subscriber filtered by `RUST_LOG`:

```bash
RUST_LOG=info cargo run --example example_plugin
```

Because RPC handlers are wrapped in `#[tracing::instrument]` spans, any subscriber `Layer` you attach (a Prometheus exporter, `tracing-opentelemetry`, etc.) gets call counts and latencies for `Allocate`, `ListAndWatch`, `PreStartContainer`, and `GetPreferredAllocation` for free, without the framework needing its own metrics API.

[`lib/examples/example_plugin_with_metrics.rs`](lib/examples/example_plugin_with_metrics.rs) shows this concretely: a small, framework-independent `RpcMetricsLayer` turns those spans into a Prometheus `IntCounterVec` and `HistogramVec`, served over a real `/metrics` endpoint:

```bash
cargo run --example example_plugin_with_metrics
# then, while it's running: curl http://127.0.0.1:9184/metrics
```

## Local validation

This repo uses [`mise`](https://mise.jdx.dev/) to mirror the CI checklist locally:

```bash
mise run ci     # fmt --check, clippy -D warnings, test (via cargo-nextest)
```

Or individually: `mise run fmt`, `mise run clippy`, `mise run test`.

These development tasks explicitly select Kubernetes schema 1.37. Direct
Cargo commands that build DRA need `K8S_OPENAPI_ENABLED_VERSION=1.37` (or
`1.36`). Application dependencies select their schema through `k8s-openapi`
features instead; see the [DRA schema contract](dra/README.md#kubernetes-schema-selection).
`mise run dra-check-consumer-schemas` compiles independent consumers under both
schemas, including the health APIs. Runtime tests exercise explicit health
activation, ordinary-plugin behavior and watch cancellation.

Protocol bindings are compiled with the Rust `protox` compiler; no external
`protoc` installation is required. Git checkouts still need the
`proto/kubelet` submodule. Run `mise run proto-check-no-protoc` to verify all
protocol feature combinations with external compiler use explicitly blocked.

## Issue tracking

Work is tracked locally with [beads_rust](https://github.com/Dicklesworthstone/beads_rust) (`br`/`brr`) — see `AGENTS.md` for the workflow. The local Beads database is ignored, while the shared `.beads/issues.jsonl` export is tracked with the work it describes.
