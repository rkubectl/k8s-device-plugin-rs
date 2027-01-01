# Shared fabric allocation

Use one [`FabricSlot`] for one exclusive device shared through a named
ResourceClaim in a dedicated namespace. The library publishes the slot,
checks the scheduler's allocation and coordinates ownership and readiness.
The application supplies a durable backend and, when needed, a node plugin.

```rust
use k8s_device_plugin_dra_controller::ClusterAccess;
use k8s_device_plugin_dra_controller::NodeOperations;
use k8s_device_plugin_dra_fabric::FabricSlot;
use k8s_device_plugin_dra_fabric::FabricSnapshot;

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

Choose `NodeOperations::Required` for local validation or setup and use
[`FabricPool::validate_attachment`] before attaching a worker endpoint.
For a centrally provisioned fabric, use
`NodeOperations::SkipAll` with 1.37 bindings and end-to-end support for
`DRAOptionalNodeOperations`. No node plugin or CDI mount is needed in this
mode. Both modes require binding conditions and claim device status.

## Build a driver

The [standalone example](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/dra-fabric/examples/consumer.rs)
implements [`FabricSnapshot`] and `ClaimPreparer` using only public APIs.
From the repository root run

```sh
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo run --locked -p k8s-device-plugin-dra-fabric --example consumer
```

The executable exercises same-UID reacquisition and a delayed release in
memory. It needs no Kubernetes credentials. Its controller and worker
functions show where to connect your client. Never deploy the in-memory
store across processes or reuse its epochs after restart. For a deployment
with durable conditional writes, registration, CDI and guarded withdrawal,
see the [two-worker example](https://github.com/rkubectl/k8s-device-plugin-rs/tree/main/dra/examples/shared_fabric).

For a separate application, copy `consumer.rs` to `src/main.rs` and use
these dependencies with Rust 1.98 or newer. Select the schema in the
application. Use `v1_36` only for required operations.

```toml
[dependencies]
async-trait = "0.1"
k8s-device-plugin-dra-controller = "0.11"
k8s-device-plugin-dra-core = "0.11"
k8s-device-plugin-dra-fabric = "0.11"
k8s-openapi = { version = "0.29", features = ["v1_37"] }
kube = "5.2"
parking_lot = "0.13"
tokio = { version = "1", features = ["macros", "rt"] }
```

**Controller.** Use one serialized writer. Choose the mode at installation.
For `SkipAll`, verify the feature gate across the control plane and eligible
kubelets. Require a successful publication before reconciling claims. The
publisher checks the server dry run and stored policy. The slot checks the
scheduler's copy on every allocation. Drain and withdraw before changing
modes. Finish global provisioning before binding without waiting for Pods
or workers. Discover participating Pods separately after binding.

**Worker.** For `Required`, add `k8s-device-plugin-dra` 0.11, follow the
[node registration and h2 instructions](https://github.com/rkubectl/k8s-device-plugin-rs/tree/main/dra#compatibility-and-dependency-override)
and supply your `ClaimPreparer` to `DraPluginService`. A single slot also
works as `FabricPool::from(slot)`. Within prepare, read the active record
for `slot.device()` through a bounded, authenticated, read-only lookup.

```rust
use std::io;

use k8s_device_plugin_dra_core::PrepareError;
use k8s_device_plugin_dra_core::ResolvedClaim;
use k8s_device_plugin_dra_fabric::FabricAttachment;
use k8s_device_plugin_dra_fabric::FabricPool;

async fn check(
    pool: &FabricPool,
    client: &kube::Client,
    claim: &ResolvedClaim,
    read_device: impl AsyncFnOnce(&str) -> io::Result<FabricAttachment>,
) -> Result<FabricAttachment, PrepareError> {
    pool.validate_attachment(client, claim, |slot| read_device(slot.device().as_str())).await
}
```

Return the backend's actual driver, pool, device, owner and epoch. Never
construct this evidence from the requested claim. An inactive, missing or
untrusted record must return an error. The library checks the requested
claim identity and allocation, reads the backend once and checks the claim
again. Changes to reservations alone are allowed.

A successful check is a point-in-time observation. The hardware must
conditionally attach only to that owner and epoch. Make repeated prepare
idempotent and recover local work after cancellation, restart or CDI failure.
Unprepare has no epoch. Remove only local artifacts and never release the
shared device. A UID alone cannot distinguish successive allocations.
The [recoverable node example](https://github.com/rkubectl/k8s-device-plugin-rs/tree/main/dra/examples/fabric_node)
shows how to replay a local effect after a lost reply or failed CDI write
and how to preserve a replacement endpoint until its owner confirms drain.

## Check a backend before deployment

The opt-in `conformance` feature adds a destructive test for **one disposable
slot**. Keep it out of inventory, isolate its traffic and stop other writers.
Run the [in-memory example](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/dra-fabric/examples/conformance.rs)
without cluster credentials from this checkout.

```sh
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo run --locked -p k8s-device-plugin-dra-fabric --features conformance --example conformance
```

Starting with 0.11.3, enable the suite in your driver's test dependencies.
Keep the Kubernetes schema selection in the application.

```toml
[dev-dependencies]
k8s-device-plugin-dra-fabric = { version = "0.11.3", features = ["conformance"] }
```

Adapt `Device::run` in the example to call `conformance::check` with two
test owners with distinct UIDs. Return a fresh authenticated
[`FabricSnapshot`] on each read. Reopen your backend client between reads
to exercise recovery. Classify only explicit stale or ambiguous operation
errors as rejections. Probe effective access for the exact binding through
an independent path. Bound each operation and propagate inconclusive results.

Pass `None` for controller-only operation on 1.37. For required operations
on either supported schema, implement `conformance::Node` on a test fixture.
Inspect the actual local endpoint on retries. Supply verified drain evidence
only for generation-specific detach. The suite attempts delayed cleanup
and ambiguous UID-only unprepare after a replacement attaches.

The suite checks cancellation, fresh epochs, stale writes and revocation
before reuse. It stops on failure and leaves evidence for inspection. Check
ownership and effective access before recovering a failed fixture. A passing
simulation cannot establish physical isolation, crash durability or Kubernetes
feature support. Test those separately on the target system.

## Independent slots in one pool

Use [`FabricPool`] when several named claims can run concurrently on one
island. Each claim requests one device. Kubernetes chooses the device and
all Pods referencing that claim share it. Publish the complete fixed set
through one writer, including occupied slots. Each slot must have independent
capacity and a separate durable record.

```rust
use k8s_device_plugin_dra_controller::ClusterAccess;
use k8s_device_plugin_dra_controller::NodeOperations;
use k8s_device_plugin_dra_fabric::FabricPool;

async fn publish(client: kube::Client) -> Result<FabricPool, Box<dyn std::error::Error>> {
    let pool = FabricPool::new(
        "fabric.example.com".parse()?,
        "island-a".parse()?,
        ["slot-0".parse()?, "slot-1".parse()?],
        "fabric-example",
        "fabric",
        NodeOperations::Required,
    )?;
    pool.publisher(client, "island-a-writer", ClusterAccess::AllNodes)?
        .publish_once().await?;
    Ok(pool)
}
```

For each pass, read every configured record with a bounded timeout. Verify
its device binding and retain each result, including errors, keyed by device.
Pass this map to [`FabricPool::reconcile`]. It lists claims once after the
reads and attempts at most one change per slot. Unreadable records prevent
new activation because they could still own the same UID. A transfer waits
for a fresh observation of release even if the release succeeded this pass.
Retry the entire pass with fresh observations.

Use [`FabricPool::slot`] for worker checks only. Never publish or withdraw
one member separately. Stop submissions and the sole writer, verify every
record, then call [`FabricPool::ensure_drained`]. Conditionally release any
remaining owners. Reread all records, rejecting replacements, and pass the
complete idle set and original writer ID to [`FabricPool::withdraw`]. It
checks for remaining claims again before removing the writer's inventory.

## Sharing capacity across namespaces

By default the controller lists claims only in the constructor's namespace.
Opt in with [`FabricPool::with_namespace`] or [`FabricSlot::with_namespace`].
Use the same fixed set on the controller, workers and retirement job.
Each Pod still references a claim in its own namespace. Equal claim names
in two namespaces identify separate allocations.

```rust
use k8s_device_plugin_dra_fabric::FabricPool;

fn share(pool: FabricPool) -> std::io::Result<FabricPool> {
    pool.with_namespace("fabric-second")
}
```

With multiple namespaces the controller needs cluster-wide `list` on
ResourceClaims. This exposes the full objects to the controller. It lists
once per pass and checks occupancy before authorization. An allocation
outside the permitted set blocks that slot without granting access or
evicting its owner. Grant `patch` on `resourceclaims/status` through a
Role in each permitted namespace. Grant local workers `get` there only
when node operations are required. Use [`FabricSlot::validate_state`] when
reading durable records before a release.

Enforce eligibility at admission. The scheduler can allocate capacity
before the controller sees a claim. Keep the namespaces dedicated, stop
submissions and drain **all** of them under the old policy before changing
membership. An outside allocation for this pool also prevents withdrawal.

### Changing tenants

For a shared cluster, explicitly opt into [`FabricPool::for_all_namespaces`]
or [`FabricSlot::for_all_namespaces`]. A new namespace can claim a slot
without restarting the driver. Configure the entire pool identically on
the controller, workers and retirement job. A wildcard namespace is invalid.
The [consumer example](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/dra-fabric/examples/consumer.rs) shows standalone construction
and two-slot retirement.

```rust
use std::io;

use k8s_device_plugin_dra_controller::NodeOperations;
use k8s_device_plugin_dra_fabric::FabricPool;

fn shared_pool() -> io::Result<FabricPool> {
    FabricPool::for_all_namespaces(
        "fabric.example.com".parse().map_err(io::Error::other)?,
        "island-a".parse().map_err(io::Error::other)?,
        [
            "slot-0".parse().map_err(io::Error::other)?,
            "slot-1".parse().map_err(io::Error::other)?,
        ],
        "fabric",
        NodeOperations::Required,
    )
}
```

The controller sees full claim objects cluster-wide and needs status patch
access across tenants, including the driver-specific grant. Required workers
need claim get across tenants. Limit these permissions to trusted accounts.
Use admission, RBAC and per-class quota to control access before scheduling.
Restrict who can change classes, backend records and claim status. Keep Pod
membership and credentials local to the verified owning tenant. An eligible
namespace alone cannot establish membership. Use the claim namespace, name,
UID and allocation epoch even when a namespace is deleted and recreated.

#### Retirement across namespaces

Use [`FabricPool::retire_all_namespaces`] with the **entire original pool**
and its dedicated writer ID. Convert a standalone slot with `FabricPool::from`.
Never retire just one member of a larger pool or reuse a writer across pools.
Empty publication withdraws all inventory of this driver and writer.
The dedicated drain and withdrawal methods reject this scope.

1. Stop submissions and competing writers. Drain consumers. Prevent new
   allocations for this driver and pool across all namespaces. Account for
   generated claims, alternatives, pending requests and in-flight writes.
   Verify the protection continuously, including across restarts. If pending
   work could still commit, return an error from the barrier check.
2. Supply an authenticated reader of the exact backend set. Pin durable
   identities across both reads. Reject missing or replaced records and
   confirm access is revoked before returning Idle. The library checks a
   fresh complete claim list before conditional releases and again after
   the idle read. Any pool allocation blocks progress, even for unknown
   devices. Unrelated claims may remain.
3. Confirm the inventory is gone before lifting exclusion. A timeout or
   lost reply may follow a successful mutation. Keep the barrier, inspect
   actual access, records and slices, and retry from fresh evidence. Never
   restore an old grant. Two empty lists cannot prevent concurrent writes.

When switching policies in either direction, retire under the **old**
policy before changing permissions and reconfiguring every participant.
Reopen admission only after verifying the new publication. See the
[isolated two-worker fixture](https://github.com/rkubectl/k8s-device-plugin-rs/tree/main/dra/examples/shared_fabric/multi/all-namespaces)
for a tested example of allocation exclusion.

## Discovering the Pods sharing a slot

Use [`MembershipPolicy::observe`] when the backend needs to know which
Pods can participate. For example, a controller can map each eligible
Pod UID to the worker that needs connectivity.

```rust
use k8s_device_plugin_dra_fabric::FabricSlot;
use k8s_device_plugin_dra_fabric::FabricSnapshot;
use k8s_device_plugin_dra_fabric::Membership;
use k8s_device_plugin_dra_fabric::MembershipPolicy;
use k8s_device_plugin_dra_fabric::PodSelection;

async fn workers(
    client: &kube::Client,
    slot: &FabricSlot,
    snapshot: &impl FabricSnapshot,
) -> std::io::Result<Membership<String>> {
    let policy = MembershipPolicy {
        namespace: "fabric-example",
        claim: "shared-bus",
        alias: "fabric",
        service_account: "trainer",
        pods: PodSelection::StatefulSet { name: "training", max_replicas: 8 },
    };
    policy.observe(client, slot, snapshot, |pod| {
        pod.spec.as_ref()?.node_name.clone()
    }).await
}
```

Configure the policy from trusted deployment settings. The controller gets
the named claim and checks its UID, allocation, node policy and Ready epoch.
It considers up to 256 reservations and gets only matching core Pods by
name. Each must be bound, Pending or Running, have the reserved UID and
service account, and reference the named claim directly as its only Pod
claim. A deleting Pod, duplicate reservation name or duplicate UID excludes
the affected candidate.

* [`PodSelection::Named`] uses exact names without a parent check.
* [`PodSelection::StatefulSet`] requires a current controlling StatefulSet
  and a zero-based ordinal below the configured limit.
* [`PodSelection::IndexedJob`] requires a live controlling Job and matching
  completion index annotation. Use short Job names that leave room for
  `-<index>-<suffix>` within 63 bytes. Two accepted attempts for one index
  exclude each other.

Grant namespaced `get` for the claim, selected Pods and any configured
parent. RBAC can restrict exact names using `resourceNames`. Generated Job
Pod names require broader Pod GET access, so isolate that workload in a
dedicated namespace. Discovery needs no Pod list, watch, write or Secret access.

Use the callback to inspect application evidence and return `None` to
exclude a Pod. Read [`Membership::members`] for the resulting UID map.
Before changing access, repeat the observation under the same policy and
compare the **whole** [`Membership`], including its parent and reservations.
Discard the decision on a read error or change. Independently fence the
backend owner, epoch and revision. The caller handles authentication and
confirmed revocation before granting replacements. Membership changes alone
leave an active allocation intact, even when the last Pod departs.

### Claims generated for a PodGroup

With the 1.37 Rust schema, use `PodGroupPolicy::observe` for a fabric
generated from a PodGroup's ResourceClaimTemplate. The
[consumer example](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/dra-fabric/examples/consumer.rs)
shows `replica_workers`. Keep the expected group name, UID, namespace,
claim alias, service account and Pod selection in trusted configuration.
Each group can use the same template and alias. Kubernetes generates
a separate claim per group.

Enable `GenericWorkload`, `DRAWorkloadResourceClaims` and the
`scheduling.k8s.io/v1beta1` API as described in the
[workload guide](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/docs/dra-workload-claims.md).
Allow API discovery, namespaced `get` on PodGroups, ResourceClaims and any
selected parent, and `list` on Pods. Listing exposes all Pods in that
namespace. Restrict who may join the group, use its service account,
set node assignments and change status or ownership. Direct Pod policies
continue to ignore group reservations and need no extra permissions.

The group's status must resolve the selected template alias to the active
slot's claim. The claim must have the matching controller, alias annotation
and a single reservation for the pinned group UID. Missing, deleting or
replaced groups and inconsistent ownership yield no membership. Discard
the entire observation on any error, including a partial Pod list.

- `candidates()` includes planning evidence for Pending Pods without a
  node. Every candidate must reference this group, match the template
  and alias, and report the same generated claim in its own status.
- Only bound Pods with a unique true `PodScheduled` condition reach the
  projection for `members()`. With `PodClaimPolicy::AllowAdditional`,
  every additional template name must also be resolved before projection.
  Verify each endpoint allocation separately.
- Compare the complete observation again before programming access.
  Fence writes by backend owner, epoch and revision. On group replacement,
  revoke previous access and obtain the new UID from the workload controller.
  Never follow a replacement by name alone.

### Planning local endpoints before binding

Use [`MembershipPolicy::observe_candidates`] when a controller must program
a NIC before the scheduler can bind a Pod. Select [`PodClaimPolicy::FabricOnly`]
for one direct fabric claim or [`PodClaimPolicy::AllowAdditional`] to allow
other claims, such as a per-Pod NIC and accelerator from a template.
The fabric claim itself still requires exactly one exclusive device.

```rust
use k8s_device_plugin_dra_fabric::FabricSlot;
use k8s_device_plugin_dra_fabric::FabricSnapshot;
use k8s_device_plugin_dra_fabric::MembershipPolicy;
use k8s_device_plugin_dra_fabric::PodBinding;
use k8s_device_plugin_dra_fabric::PodCandidates;
use k8s_device_plugin_dra_fabric::PodClaim;
use k8s_device_plugin_dra_fabric::PodClaimPolicy;

async fn inspect(
    policy: MembershipPolicy<'_>,
    client: &kube::Client,
    slot: &FabricSlot,
    snapshot: &impl FabricSnapshot,
) -> std::io::Result<PodCandidates> {
    let observed = policy
        .observe_candidates(client, slot, snapshot, PodClaimPolicy::AllowAdditional)
        .await?;
    for (uid, pod) in observed.pods() {
        if let PodBinding::Unbound = pod.binding {
            match pod.claims.get("local").and_then(PodClaim::name) {
                Some(name) => println!("Pod {uid} needs allocation checks for {name}"),
                None => println!("Pod {uid} has no resolved local claim yet"),
            }
        }
    }
    Ok(observed)
}
```

The controller reads the same reserved Pods and parent as ordinary
discovery. It joins template aliases to `status.resourceClaimStatuses`
in that Pod read. Duplicate aliases, conflicting generated names or a second
reference to the fabric exclude the Pod. A Pending Pod without a node is
[`PodBinding::Unbound`]. A missing generated name leaves setup pending.
Grant the controller namespaced `get` on the endpoint claims it must verify.
Check the claim UID, template ownership, reservation, devices and locality
before programming. A pool name alone cannot establish the chosen node.

Compare the complete [`PodCandidates`] again before acting, including
parent and reservation evidence. Recheck endpoint claims and fence the
backend owner, epoch and revision independently. Discard stale plans and
retry read errors. Reservations alone never authorize credentials, attachment
or traffic.

For **bound** Pods with extra claims, use
[`MembershipPolicy::observe_with_claims`]. Its callback receives the Pod
and all claims keyed by local alias only after template names resolve.
Keep the evidence you need in the callback result. The
[consumer example](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/dra-fabric/examples/consumer.rs)
shows both reads. Existing [`MembershipPolicy::observe`] callers keep the
single-claim, bound-only policy.

## Planning member access

Use [`FabricPool::plan_access`] after allocation reconciliation and fresh
backend reads. Present every configured slot. Mark slots outside enrollment
inactive and give outstanding operations their current eligible candidates
as [`MemberAccess::Awaiting`]. Even an unconfirmed peer can present a
conflicting identity. Abort the pass on failed reads.

```rust
use std::collections::BTreeMap;

use k8s_device_plugin_dra_controller::NodeOperations;
use k8s_device_plugin_dra_fabric::Admission;
use k8s_device_plugin_dra_fabric::FabricPool;
use k8s_device_plugin_dra_fabric::FabricSlot;
use k8s_device_plugin_dra_fabric::MemberAccess;

let slot = FabricSlot::new(
    "fabric.example.com".parse()?, "island-a".parse()?, "slot-0".parse()?,
    "fabric-example", "fabric", NodeOperations::Required,
)?;
let device = slot.device().clone();
let pool = FabricPool::from(slot);
// Public, exclusive endpoint identities keyed by Pod UID.
let current = BTreeMap::from([("old".into(), 7u16)]);
let eligible = BTreeMap::from([("new".into(), 7u16)]);
let slots = BTreeMap::from([(device.clone(), MemberAccess::Confirmed {
    eligible: &eligible, current: &current,
})]);
let changes = pool.plan_access(&slots, Admission::AllowAdditions)?;
assert!(changes[&device].is_empty()); // Remove the old grant first.
# Ok::<(), Box<dyn std::error::Error>>(())
```

In a controller, borrow `eligible` from `Membership::members()`. Validate
each public identity against trusted backend data. An endpoint identifier
must distinguish participants even on the same worker. Supply `current`
only after the backend proves that the exact request took effect, including
termination of removed access. Select `Admission::RemovalsOnly` if allocation
reconciliation failed. A pending full revocation takes priority over planning.

Each changed device gets a complete target map. Recheck the entire membership,
record set and backend confirmations before conditionally submitting targets.
Discard the plan on any mismatch, timeout or conflict. Recompute after
confirmation before adding replacements anywhere in the pool. An empty
decision can mean the backend is still working. Always follow the separate
drain and withdrawal protocol.

### Try the simulated switch

The [switch example](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/dra-fabric/examples/switch.rs)
starts with two active allocations on one switch. Two Pods share a worker
through separate ports. A replacement needs port 7 while another slot wants
to admit a peer. Both wait until the switch disables the old path. The
switch retains requests across simulated controller restarts. A real driver
needs authenticated, durable device state and proof of effective removal.

The planner is available starting with 0.11.2. From the repository root,
copy the example into a separate application with Rust 1.98 or newer.
It needs no broker, cluster credentials, kubelet or physical device.

```sh
app=$(mktemp -d)
mkdir "$app/src"
cp dra-fabric/examples/switch.rs "$app/src/main.rs"
cat > "$app/Cargo.toml" <<EOF
[package]
name = "switch-demo"
version = "0.1.0"
edition = "2024"

[dependencies]
k8s-device-plugin-dra-controller = "0.11.2"
k8s-device-plugin-dra-core = "0.11.2"
k8s-device-plugin-dra-fabric = "0.11.2"
k8s-openapi = { version = "0.29", features = ["v1_37"] }
EOF
cargo run --manifest-path "$app/Cargo.toml"
cargo test --manifest-path "$app/Cargo.toml"
```

Expect a successful replacement in both `Required` and `SkipAll` modes.
Select `v1_36` for required operations alone. Running the simulation with
`SkipAll` does not verify optional node operations on a cluster.

Use these cases when adapting the [NATS example](https://github.com/rkubectl/k8s-device-plugin-rs/tree/main/dra/examples/nats_fabric)
or the switch to another backend.

| Case | NATS | Simulated switch |
| --- | --- | --- |
| Duplicate identity | Remove the conflicting NKey until unique | Exclude both candidates for the same port |
| Replacement | Close departed sessions and deny reconnects before reuse | Wait for effective port removal |
| Last departure | Keep the empty account Ready | Keep the owner and epoch with no ports |
| Interrupted batch | Reread persisted intents after a lost reply | Resume only the other slot after restart |
| Stale acknowledgment | Match the broker process and exact request | Reject an earlier revision or allocation epoch even for the same UID |

Run the protocol and switch tests together from the checkout with
`K8S_OPENAPI_ENABLED_VERSION=1.37 cargo test --locked -p k8s-device-plugin-dra -p k8s-device-plugin-dra-fabric --example nats_fabric --example switch`.
The NATS guide covers the separate opt-in broker and Kubernetes checks.

## Backend contract

* Run one active writer with a stable dedicated ID. Enforce the namespace
  boundary through admission. In single-namespace mode an allocation
  elsewhere would be invisible to the controller.
* Read a fresh [`FabricSnapshot`] before each reconciliation. Each pass
  makes at most one conditional change per slot. Poll again after success or error.
  Concurrent writes and lost responses require fresh reads.
* Reserve from Idle with a unique epoch. The controller writes a Pending
  marker on the observed claim revision before activation. Persist Active
  only after provisioning succeeds. The controller then reports Ready.
  An epoch is a public fencing token. The backend must reject stale writes
  and revoke access before reuse. A UID alone can span multiple allocations.
* For dedicated namespaces, stop submissions and the publisher before retirement. Check
  [`FabricSlot::ensure_drained`], release any remaining owner, reread the
  backend and call [`FabricSlot::withdraw`] with the original writer ID.
  A missing backend or inconsistent marker requires investigation.

The example in `dra/examples/shared_fabric` uses a ConfigMap to simulate
atomic backend updates. It provides no hardware or traffic isolation.

## Pending markers under contention

The Pending patch requires the original claim UID and resourceVersion.
After a conflict or a lost response, reconcile from fresh observations.
A matching marker survives changes to
`status.reservedFor`. Without a marker, a changed revision invalidates the
reservation even if the new allocation looks identical. Deallocation and
reacquisition between reads can reuse the UID, device and timestamp.

Keep the slot or pool across polls and enable WARN events in your tracing
subscriber. For a given device and claim UID, the controller logs
`Claim revision repeatedly changed before Pending was recorded` after
2, 4, 8 and subsequent powers of two invalidated epochs. Reobserving the
same epoch counts once. A marker, departure, termination, different holder
or process restart clears this in-memory history. No diagnostic state
participates in an ownership decision.

Watch the affected claim and compare reserved UIDs with Pod phases.
Check for other claim writers too. On affected Kubernetes versions,
retained terminal Pods can repeatedly regain a reservation. Use a
controller manager containing [Kubernetes fix #141276](https://github.com/kubernetes/kubernetes/pull/141276).
