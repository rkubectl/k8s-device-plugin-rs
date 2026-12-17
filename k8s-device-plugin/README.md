# k8s-device-plugin

`k8s-device-plugin` is the unified entrypoint for this workspace's Kubernetes
device-plugin and Dynamic Resource Allocation (DRA) runtimes. It has no
runtime logic of its own: it re-exports the focused crates so applications can
start with one dependency and later opt into a narrower dependency surface.

The default feature set includes the classic device-plugin runtime, DRA, and
the generated protocol bindings. Disable defaults and select only what an
application needs:

```toml
[dependencies]
k8s-device-plugin = { version = "0.10.0", default-features = false, features = ["device-plugin"] }
```

The common types are available at the crate root:

```rust
use k8s_device_plugin::{DevicePlugin, DevicePluginService, StaticDevicePlugin};
```

The common DRA runtime types are also available at the crate root, including
`DraPlugin`, `ClaimDeviceStatusPublisher`, and `DraPluginLivenessProbe`. The
full focused APIs remain available as modules: `core`, `dra_core`, `device_plugin`, `dra`,
and `proto`. The individual `k8s-device-plugin-*` crates remain supported for
applications that prefer explicit, minimal dependencies.

DRA health support is compiled with the runtime. Backends explicitly activate
reporting with `DraPlugin::with_resource_health`.

For DRA, the application selects exactly one `k8s-openapi` schema feature:
`v1_36` or `v1_37`. The library leaves this choice to the application.
For example:

```toml
[dependencies]
k8s-device-plugin = { version = "0.10.0", default-features = false, features = ["dra"] }
k8s-openapi = { version = "0.29", features = ["v1_37"] }
```

Classic-only consumers do not need `k8s-openapi`. See the getting-started
guide for the v0.4 migration requirements and dependency override.

Start with the workspace [getting-started guide](../docs/getting-started.md)
to choose between the classic and DRA runtimes and find runnable examples.

## DRA contract migration

DRA backend contracts moved from `k8s-device-plugin-core` to
`k8s-device-plugin-dra-core`. With the facade's `dra` feature, they remain
available at its root and through `dra_core`. Each checked identity has its
own parse error; the runtime exposes `DriverIdentityMismatch`, while
`ValidationError` remains classic.
The former `resource-health` Cargo feature has been removed. Construct with
`DraPlugin::with_resource_health` to activate reporting. Domain identity fields are typed; wire values remain strings.

## Classic identity migration

Parse `DeviceId` before constructing devices or passing IDs to allocation and
hook APIs. IDs remain nonempty strings of at most 63 UTF-8 bytes and need not
be DNS names. Parse `ExtendedResourceName` before calling the now-infallible
`DevicePlugin::new`. Path validation and the string values sent to kubelet are
unchanged. See the [classic core guide](../core/README.md).
