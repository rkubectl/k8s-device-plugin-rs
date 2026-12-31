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

With [`KubeClientExt`] in scope, `client.resource_claims(None)` selects
the client's configured default namespace. Use
`client.resource_claims("team-a")` for a specific namespace and
`client.all_resource_claims()` to list or watch across all namespaces.

All namespaced factories accept [`NamespaceArg`]. They borrow the namespace
only while creating the API handle, so you can reuse a string or move it
into the last call.

```rust
use k8s_device_plugin_dra_controller::KubeClientExt as _;

fn select(client: &kube::Client, namespace: String) {
    let pods = client.pods(&namespace);
    let maps = client.config_maps(&namespace);
    let claims = client.resource_claims(namespace);
    assert_eq!(pods.namespace(), claims.namespace());
    assert_eq!(maps.namespace(), claims.namespace());
}
```

## Sharing device conditions

When two writers report on the same allocated NIC, agree on one owner per
condition type. For example, the controller owns `fabric.example.com/Programmed`
and `fabric.example.com/Failed`. The node plugin owns `Ready` and link status.
Both use [`ClaimDeviceStatusPublisher`] with the same
driver and device key. Each call supplies complete conditions to set and
type names to remove.

```rust
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;

use k8s_device_plugin_dra_controller::ClaimDeviceConditionError;
use k8s_device_plugin_dra_controller::ClaimDeviceStatusKey;
use k8s_device_plugin_dra_controller::ClaimDeviceStatusPublisher;
use k8s_device_plugin_dra_core::ClaimRef;

async fn report(
    controller: &ClaimDeviceStatusPublisher,
    node: &ClaimDeviceStatusPublisher,
    claim: &ClaimRef,
    nic: &ClaimDeviceStatusKey,
    planned_version: &str,
    programmed: metav1::Condition,
    ready: metav1::Condition,
    link: metav1::Condition,
) -> Result<(), ClaimDeviceConditionError> {
    // The controller confirms programming before binding and clears a stale failure.
    controller
        .publish_conditions_at_version(
            claim, planned_version, nic, &[programmed], &["fabric.example.com/Failed"],
        )
        .await?;
    // The node reports after binding and can repeat this independently.
    node.publish_conditions(claim, nic, &[ready, link], &[]).await?;
    Ok(())
}
```

For a collective plan, pass the resource version from the validated endpoint
claim. [`ClaimDeviceStatusPublisher::publish_conditions_at_version`] checks it
on every read. On `RevisionChanged`, reobserve both claims and the effective
switch state before making a new decision. The same UID and NIC can recur
after unreserve. These checks cannot make writes to separate claims atomic.

For independent updates, [`ClaimDeviceStatusPublisher::publish_conditions`]
reapplies the edit to fresh status after a conflict. It
preserves other types, data and network data. The merged list may contain
at most eight conditions. Repeating an identical edit skips the patch, so
keep transition times stable until the condition status changes.

Use `publish_fields` for an independently owned data field with conditions
omitted. Supplying conditions to that method replaces the entire list.
Use `publish` only when one writer owns the complete device entry.

## Optional kubelet operations

Cluster publishers default to [`NodeOperations::Required`]. Opt in with
`publisher.with_node_operations(NodeOperations::SkipAll)?` only when the
workload needs no local attachment. Use 1.37 bindings and verify
`DRAOptionalNodeOperations` support across the API server, scheduler and
eligible kubelets. The default 1.37 feature configuration drops this field.

Each changed slice is checked with a server dry run before the actual
skip-all write. The publisher also checks the write response. A dry run
cannot guarantee the outcome of the following write or prove worker
support. Check [`NodeOperations::matches`] against every allocation result
for the driver before provisioning. Drain and withdraw before changing
modes. The scheduler copies the policy at allocation time.
