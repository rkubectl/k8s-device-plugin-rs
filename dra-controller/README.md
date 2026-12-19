# Kubernetes DRA controllers

Use `k8s-device-plugin-dra-controller` with `k8s-device-plugin-dra-core`
and select one Kubernetes schema in the application (`k8s-openapi` 0.29
with `v1_36` or `v1_37`). This crate needs no kubelet socket, gRPC server
or generated kubelet bindings.

```rust
use k8s_device_plugin_dra_controller::ClusterAccess;
use k8s_device_plugin_dra_controller::ResourceSlicePublisher;
use k8s_device_plugin_dra_core::DriverName;
use k8s_device_plugin_dra_core::ResourcePool;

async fn publish(
    client: kube::Client,
    driver: DriverName,
    inventory: impl ResourcePool + 'static,
) -> kube::Result<()> {
    let publisher = ResourceSlicePublisher::for_cluster(
        client, driver, "island-a", ClusterAccess::AllNodes, inventory,
    )?;
    publisher.publish_once().await
}
```

Use one active writer per stable publisher ID and disjoint pools per
driver. Use `run(None)` for polling and retries within a cancellable task.
Dropping the future stops polling. Stop submissions, drain claims and
publish an empty snapshot before retiring the writer. A present empty
pool still advertises a slice.

Use [`KubeClientExt`] for scoped claim queries, [`ResourceClaimExt`] for
schema-independent allocation access and [`ClaimDeviceStatusPublisher`]
for driver-owned status. Binding conditions must be satisfiable before
Pod binding. Waiting for node preparation at that point deadlocks.
