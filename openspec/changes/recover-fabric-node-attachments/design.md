# Design

## Context

The [shared worker](../../../dra/examples/shared_fabric/node.rs) calls
[`validate_attachment`](../../../dra-fabric/src/attachment.rs) and returns
device identity. In the [metadata path](../../../dra/src/service.rs)
the driver hook runs before metadata publication. Unprepare runs before
metadata cleanup and an error prevents that cleanup. The
[metadata journal](../../../dra/src/metadata/store.rs) records files for
replay. An endpoint may already exist before that journal is created.

See the [proposal](proposal.md) and [recovery requirements](specs/fabric-node-recovery/spec.md).

## Goals / Non-Goals

Demonstrate a recoverable worker using existing public APIs. Keep
shared backend access read-only and separate from node-local programming.
Retain the initial claim revision check, Pending marker, Ready epoch,
namespace policy, removal barrier and verified SkipAll behavior.

Exclude production storage, real hardware qualification, a new public
driver trait, changes to kubelet messages and automatic cluster-wide
garbage collection. Exercise restart by replacing the entire worker and
keeping only independently held device and control-plane state.

## Decisions

### Use the simulated device as the durable authority

Add a small example under `dra/examples/fabric_node/`. Model a device that can
query a worker's endpoints by full claim identity and atomically retain
operation intent, effect and revision across worker reconstruction.
Use an independent fixture to change shared ownership. Give the worker
only read access to that ownership and narrowly scoped local operations.
Keep the worker source independent of Tonic. Test the metadata boundary
in the example's test module using the same worker. The DRA crate already
has the fabric library as a development dependency. This placement avoids
a reverse dependency or source imports across package boundaries. Copy
the worker into a separate consumer to check its minimal dependencies.

A worker-only cache would lose uncertain operations. A second filesystem
journal would require platform-specific durability and cross-process
locking without proving that a hardware operation took effect. Document
the assumption that the device retains authoritative state. Hardware
without that property needs a durable driver journal and a way to
query or fence effects before implementing this contract.

### Bind work to a particular local attachment

Identify a binding by worker, driver, pool, device, namespace, claim
name, UID and allocation epoch. Use a unique local attachment identifier
and a conditional revision for operations. A worker can detach and
reattach even during one allocation epoch. Retain a generation after
removal so a delayed command cannot match a newly empty slot.

| Observation | Action on retry |
| --- | --- |
| Empty, authorized | Conditionally register one attach intent |
| Matching intent | Inspect the effect and complete or resume that operation |
| Matching confirmed endpoint | Revalidate and return the same prepared identity |
| Detach outstanding | Resolve its outcome before admitting another attachment |
| Replaced, malformed or unreadable state | Return a per-claim error and preserve evidence |

Validate with the existing claim, backend, claim sequence on each prepare.
Have the device check current ownership and local revision atomically when
applying an effect. Recheck before returning recovered work. If a reply is
lost, reread the device. A timeout leaves the result unknown. A pending
attach must be completed or invalidated before detach can succeed.

### Treat a new unprepare request separately from a delayed completion

The [hook](../../../dra-core/src/dra.rs) receives a claim reference without
an epoch or local handle. Conditional operations protect a previously
identified target. They cannot identify the intended generation of an
incoming request after reuse. Selecting the newest matching UID would
permit a stale request to detach a replacement.

For the first unambiguous binding, use the local record and a conditional
detach. Preserve reuse history across restarts. After reuse, require an
independent, current indication that the particular local handle can be
retired. Model this as a trusted simulated endpoint owner marking that
handle drained, with a revision checked again at detach. Only the fixture
can set this evidence. A stale drain indication, a reservation change or
a claim GET failure cannot establish permission. Without evidence return
a retryable claim error before the runtime cleans metadata. A verified
absence with prior work fenced permits idempotent success.

This is a simulated device capability, outside the kubelet protocol.
Real drivers must document their equivalent authority or withhold
ambiguous cleanup. Use one active worker process per node. Reuse the
runtime's UID serialization through metadata publication and cleanup.
Do not assume it covers outliving device operations or multiple processes.

### Prove the boundary with failure injection

Use controlled pauses around device effects and drop the waiting future.
Reconstruct the worker and deliver late completions explicitly. Count
effective operations separately from attempts. Follow the existing
[metadata tests](../../../dra/src/metadata/tests.rs) by obstructing a CDI
file in a private temporary directory, then retry after removing only the
test obstruction. Check the endpoint count, stable response, metadata
contents, peer state and shared state after each failure.

## Risks / Trade-offs

- Ambiguous cleanup can delay teardown. Return an actionable error and
  demonstrate recovery after independent drain confirmation.
- A real device may lose its history. Reject unknown generations and
  require explicit recovery before reuse.
- Metadata is scoped to a UID. Preserve immutable files and refuse a
  conflicting publication until legitimate cleanup completes.
- Simulation cannot prove physical isolation. Report the tested failure
  sequences and the hardware guarantees still required.

## Migration Plan

Ship the example and tests independently of deployed workers. No stored
format, manifest or RBAC change is needed. Existing drivers continue to
use the same hooks. Remove the example to roll back the demonstration.
