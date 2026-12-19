# Shared fabric allocation

Use one [`FabricSlot`] for one exclusive device shared through a named
ResourceClaim in a dedicated namespace. The library publishes the slot,
checks the scheduler's allocation and coordinates ownership and readiness.
The application supplies a durable backend and, when needed, a node plugin.

```rust
use k8s_device_plugin_dra_controller::ClusterAccess;
use k8s_device_plugin_dra_fabric::FabricSlot;
use k8s_device_plugin_dra_fabric::FabricSnapshot;
use k8s_device_plugin_dra_fabric::NodeOperations;

async fn publish(client: kube::Client) -> Result<FabricSlot, Box<dyn std::error::Error>> {
    let slot = FabricSlot::new(
        "fabric.example.com".parse()?,
        "island-a".parse()?,
        "slot-0".parse()?,
        "fabric-example",
        "fabric",
        NodeOperations::Required,
    )?;
    let publisher = slot.publisher(client, "island-a-writer", ClusterAccess::AllNodes)?;
    publisher.publish_once().await?;
    Ok(slot)
}

async fn reconcile_once(
    client: &kube::Client,
    slot: &FabricSlot,
    snapshot: impl FabricSnapshot,
) -> std::io::Result<()> {
    slot.reconcile(client, snapshot).await
}
```

Choose `NodeOperations::Required` for local validation or setup. Verify
the requested UID, check [`FabricSlot::ready`] against a fresh backend
snapshot and recheck the claim before attachment. Local detach must never
release the shared slot. For a centrally provisioned fabric, use
`NodeOperations::SkipAll` with 1.37 bindings and end-to-end support for
`DRAOptionalNodeOperations`. No node plugin or CDI mount is needed in this
mode. Both modes require binding conditions and claim device status.

## Backend contract

* Run one active writer with a stable dedicated ID. Enforce the namespace
  boundary through admission. An allocation outside the watched namespace
  would be invisible to the controller.
* Read a fresh [`FabricSnapshot`] before each reconciliation. Each pass
  makes at most one conditional change. Poll again after success or error.
  Concurrent writes and lost responses require fresh reads.
* Reserve from Idle with a unique epoch. The controller writes a Pending
  marker on the observed claim revision before activation. Persist Active
  only after provisioning succeeds. The controller then reports Ready.
  An epoch is a public fencing token. The backend must reject stale writes
  and revoke access before reuse. A UID alone can span multiple allocations.
* Stop submissions and the publisher before retirement. Check
  [`FabricSlot::ensure_drained`], release any remaining owner, reread the
  backend and call [`FabricSlot::withdraw`] with the original writer ID.
  A missing backend or inconsistent marker requires investigation.

The example in `dra/examples/shared_fabric` uses a ConfigMap to simulate
atomic backend updates. It provides no hardware or traffic isolation.
