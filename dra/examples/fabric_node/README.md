# Recovering local fabric endpoints

Use this example for a `NodeOperations::Required` pool. A controller-only
`SkipAll` pool needs no worker. Run the device exercise and the service
tests from the repository root without a cluster, broker or hardware.

```sh
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo run --locked -p k8s-device-plugin-dra --example fabric_node
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo test --locked -p k8s-device-plugin-dra --example fabric_node
```

## Try it in your own application

Create a Rust 2024 binary outside the workspace with Rust 1.98 or newer.
Copy [main.rs](main.rs) and [device.rs](device.rs) into `src/`. Omit the
two lines declaring `#[cfg(test)] mod tests;` if you want to run your own
tests without the repository's [service fixtures](tests/service.rs).
Add these dependencies to `Cargo.toml` and run `cargo run`. The application
selects one schema. You can substitute `v1_36` for `v1_37` here.

```toml
[dependencies]
async-trait = "0.1"
k8s-device-plugin-dra-core = "0.11.2"
k8s-device-plugin-dra-fabric = "0.11.2"
k8s-openapi = { version = "0.29", features = ["v1_37"] }
kube = "5.2"
parking_lot = "0.13"
tokio = { version = "1", features = ["macros", "rt"] }
```

The binary simulates reattachment, transfer and safe cleanup. On 1.37 it
also transfers access in a separate simulation with no workers. To integrate the hook,
use the controller's pool configuration, a read-only claim client and
a node-scoped device handle. Supply `worker(client, pool, local)` to
`DraPluginService::new` as in the service tests. For a real kubelet, follow
the [runtime setup and dependency override](../../README.md#compatibility-and-dependency-override).
Keep the controller's allocation fences, readiness checks and removal
barrier. The worker never changes shared ownership, membership or readiness.

## Transferring an allocation

The controller must establish that an allocation can be released before
starting this sequence. The example begins at that point. Each call to
`revoke_once` reads the device again, including after a lost reply.

| Observed allocation | Existing path | New attachments | Controller action |
| --- | --- | --- | --- |
| Open | Usable | Allowed after validation | Request revocation of this exact binding |
| Revoking | Still usable | Rejected | Wait for the device |
| Disabled | Blocked | Rejected | Use this confirmation to conditionally activate a fresh epoch |

The simulator separates submission from the device disabling the path.
Its access probes check the effective grant and, for a local endpoint,
the exact attached handle. A missing record or changed binding fails the
controller pass. A delayed completion cannot disable another allocation.
The simulator remembers used epochs per slot. Real devices need an
equivalent uniqueness guarantee across restarts and replacement.

For a real backend, report successful `FabricSnapshot::release` and Idle
only after confirming all paths have stopped. Preserve the normal Pending
and Ready sequence for the new owner. The simulator collapses acquisition
into one conditional step to isolate the transfer check. The controller-only
exercise assumes the cluster has already verified optional node operations.

## Device guarantees

Each prepare calls `FabricPool::validate_attachment`, which reads the
claim, the device's active binding and the claim again. The worker can
then register an intent. The device checks the binding again atomically
with the local effect and verifies the result before returning it. The
node, driver, pool, device, claim namespace, name, UID and allocation
epoch identify the binding. The node and UID also scope a monotonically
increasing local generation. Each generation moves forward through phases.
The generation and phase fence commands, including delayed callbacks.

| Device observation | Retry behavior |
| --- | --- |
| No prior work or confirmed empty | Allocate a fresh generation after validation. Retain the last generation on removal. |
| Matching attach intent | Resume the conditional command. A timeout leaves the outcome unknown. |
| Matching attached endpoint | Confirm current ownership and return the same identity without another effect. |
| Drained or detaching | Finish cleanup before a new prepare can succeed. |
| Unavailable history, invalid revision or conflicting binding | Return a claim error and preserve evidence. |

The simulator holds the authoritative endpoint and its history in memory
outside the worker. Rebuilding the worker preserves them. Exiting the
process loses them. A real device must persist and authenticate this state,
make effects conditional, and prevent old access from crossing an ownership
change. If it cannot retain intent, use a durable driver journal and a way
to query or fence outstanding effects. Never treat lost history as a new
device. The runtime's metadata journal can be absent after a successful
attach because the driver hook runs first.

## When cleanup must wait

An offline worker can retain an attached record and CDI files after the
device cuts access. The replacement can use another UID while cleanup
waits. For the same UID the worker first has to retire the old record.
Global revocation never supplies local drain authority. Conversely, one
worker removing its own endpoint cannot confirm global revocation.

Unprepare carries only a claim reference. The first binding can retire
conditionally. Once that UID has been attached again, even within the
same epoch, the worker cannot tell which generation the caller intended.
Only the independent simulated endpoint owner can mark the exact current
handle drained. This fences pending work and prevents prepares from
reviving a retiring handle. An old drain, changed reservations or a failed
claim read cannot authorize removal. Without equivalent trusted evidence,
return a claim error so the runtime retains metadata and CDI files. Retry
after drain and report success only on confirmed local absence.

Use one active worker process per node. The metadata runtime serializes
operations by UID through publication and cleanup within that process.
Device commands can outlive an RPC, so they still need their own checks.
The tests drop futures on either side of the effect, rebuild workers,
deliver stale commands and obstruct CDI publication in a temporary
directory. They exercise the protocol without proving physical isolation
or crash durability.
