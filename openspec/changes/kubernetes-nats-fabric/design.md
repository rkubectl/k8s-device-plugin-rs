# Design

## Context

The [local NATS test](../../../dra/examples/shared_fabric/tests/pool/namespaces/nats.rs)
opens both participant connections during activation. On Kubernetes that
would deadlock. Pods need the DRA binding condition before their init
containers can start. The [collective example](../../../dra/examples/shared_fabric/collective.rs)
already checks a reservation after binding and gets a public arrival message
from kubelet. The [two-slot example](../../../dra/examples/shared_fabric/multi/namespaces/README.md)
already isolates owners by namespace, name, UID and epoch.

## Goals / Non-Goals

Keep the [fabric contract](../../../dra-fabric/README.md) transport-independent.
Use one trusted controller, one broker and two fixed pairs plus a waiting
pair in an isolated cluster. Require continuity across a controller restart.
A broker restart may interrupt traffic. Exclude broker clustering, automatic
failover, arbitrary membership, JetStream, RDMA, credential escrow and
untrusted Pod authors.

## Decisions

### Keep the integration private

Place the opt-in code beside `shared_fabric` as a private Rust example,
using example-only dependencies. Enable the official client's NKey feature
for the example and use the established NKeys library. Keep NATS out of
the published runtime dependency graph. Reuse the pool, namespace policy,
publisher, claim status and typed Kubernetes factories. Avoid a public
broker abstraction or a second implementation of allocation fencing.

Use a separate installation with the existing two slots, writer identity,
driver name and dedicated namespaces. Never run it alongside the simulated
controller. Reuse the required-mode node binary and its read-only verification
of `slot.json`. Retain `maxSurge: 0`. Controller-only omits workers and their
permissions and verifies the wildcard skip policy before reconciling.

### Separate ownership from membership

The controller implements the private backend through `FabricSnapshot`.
Keep the existing versioned `slot.json` wire format in each pre-created
ConfigMap so worker validation remains compatible. Put broker intent in a
separate versioned data key in the same object. One conditional replacement
can then preserve the relationship between owner, epoch and requested broker
change. Check object UID and resourceVersion on every write. Reject missing,
replaced, malformed or inconsistent records.

Use the following sequence. Each durable step must be recoverable from a
fresh observation after a conflict, process exit or lost response.

| Phase | Required evidence and action |
| --- | --- |
| Reserve | Use the existing Pending owner, claim revision and ConfigMap UID plus counter epoch. No participant access. |
| Activate | After the Pending marker matches, request an empty account for the exact claim UID and epoch. Retain Pending until the broker confirms that request. Then persist Active. |
| Bind | Let normal pool reconciliation publish Ready for the verified activation. No Pod or node prerequisite. |
| Enroll | After binding, confirm each current reservation and public key. Change membership without changing the epoch or rewriting Ready. |
| Revoke | Persist a removal request with no grants. Block further enrollment for that epoch. Complete removal even for a partially activated account. Retain the owner until confirmed, then persist Idle with the counter preserved. |

Use a unique operation ID per desired change, stable across retries.
Check the complete tuple of slot object UID, device, owner, epoch, operation
ID and desired membership against the broker observation. A stale response
cannot satisfy a new request. Reconcile outstanding removals before normal
allocation or enrollment. Never replay a delayed command with a newer
resourceVersion. A replacement allocation must wait for a fresh Idle read.
Kubernetes can schedule another claim before backend cleanup completes.
Withhold its Ready condition and all grants until cleanup succeeds.

### Run the broker independently

Run a pinned `nats-server` as a child of a small Rust supervisor in a
separate singleton Pod in `fabric-system`. This keeps sessions alive when
the controller Pod is replaced. A broker sidecar in the controller Pod
would lose them. Use a ClusterIP Service for TLS clients only. Mount a
fixture-specific server certificate and key from a pre-created TLS Secret.
Distribute only the CA certificate to participants. Check the Service DNS
name and chain, require TLS and authenticated clients, disable anonymous
access, and expose no monitoring port through the Service.

The supervisor reads the two named intent records and is the sole writer
of one pre-created observation ConfigMap. Serialize changes and render
the complete set of accounts on each reload, preserving unchanged users
and denying imports and exports. Restrict users to fixture requests and
reply inboxes. Keep the empty configuration authenticated. Use an atomic
file replacement and signal only the supervised process. A signal or a
file write alone cannot establish success.

Include a fresh supervisor-only probe NKey in an isolated control account
with each changed configuration. Keep the seed in the supervisor process.
Verify that the pinned server accepts that key over TLS before acknowledging
the revision. Confirm the account set and enumerate all live connections
through loopback monitoring. Verify every removed session is gone, including
on key-only changes. Reject stale, partial or ambiguous evidence. Test these
assumptions with the pinned server before integrating the controller.

Tie an acknowledgment to the current broker Pod UID, process identity and
exact requested operation. Generate a new process identity on every start.
Use a fresh challenge for operations requiring new confirmation, including
withdrawal. Re-read the source revisions before acknowledging. A conflict
requires fresh reconciliation. Never republish an earlier grant after
acknowledging its removal.

Start a replacement broker closed to all participants. Publish the new
process identity in the observation. Ignore intent targeting a previous
instance. Require the controller to recheck the active claim, epoch and
current Pods before targeting the new instance with grants. Stop serving
if the supervisor cannot establish a consistent
configuration. Keep one broker instance throughout normal operation and
require confirmed termination of an old instance before replacing it.
An unchanged controller restart must cause no broker reload.

### Give the Pod custody of its key

Use two explicitly named Pods per claim with required hostname anti-affinity,
a dedicated service account and automatic token mounting disabled. The init
container receives a short-lived projected API token, CA and downward API
identity. It reads the named claim, verifies the Pod reservation, device,
policy and Ready epoch, and rechecks after local setup. Required mode also
checks the mounted CDI identity. Controller-only needs no mount.

Generate a fresh user NKey inside the Pod. Place its private seed in a
restricted file in a memory-backed `emptyDir` shared only by the init and
application containers. Mount it read-only in the application. Keep the
application free of API credentials. Record only the public key, Pod UID,
claim UID and epoch in a bounded versioned successful termination message.
Use the standard NATS challenge and response to prove key possession over
verified TLS. This avoids distributing a password through a workload Secret
and avoids a custom credential service or cluster-wide TokenReview grant.

Use the controller's one complete cluster claim list for pool reconciliation.
Grant additions require a successful pass and fresh named reads of the Pod,
claim and backend. Verify the expected namespace, exact names and UIDs,
service account, claim reference, scheduled node, current successful init
result, exact Pod reservation, allocation and active Ready epoch. Reject
deleting or terminal objects, duplicate keys, stale messages and mismatched
observations. Recheck before committing. Remove departed members before
admitting replacements. A terminating allocated claim retains its owner
and receives no new grants. Continue removals independently of additions.

Application readiness follows a bounded authenticated cross-worker exchange.
Start responders before waiting for replies. Keep responding during the
test. Never put application startup or enrollment in the DRA binding path.

### Scope permissions and acceptance

- Keep the existing cluster claim list, slice publication and driver-specific
  patch grants. Restrict claim status patches to the two workload Roles.
  Give the controller named Pod and claim GET there, named slot GET and
  update, and read access to the named observation and broker Pod.
- The broker reads only the named intent ConfigMaps and reads and updates
  its observation. Participants get only their own named claim through
  per-pair Roles. Keep existing worker reads. Use `KubeClientExt` throughout.
  No component needs Secret API access, Pod writes or cluster-wide Pod reads.
- Use the [Rust acceptance pattern](../../../dra/examples/shared_fabric/tests/live.rs)
  with separate opt-in tests and fresh two-worker clusters. Reuse A and B's
  same-name claims and waiting C. Run distinct message challenges, remove
  one responder to prove isolation, and check both directions. Record
  per-Pod and per-connection identities before and after restart and handoff.
  Use a controlled terminating participant to test live disconnection and
  a rejected reconnect while its key is still local. Test same-UID reuse
  separately with a real broker and retained test client. Never export seeds.

## Risks / Trade-offs

- Trusted Pod authors can select images, service accounts and volumes → use
  dedicated namespaces and the existing DeviceClass admission prerequisites.
  A termination message alone cannot attest arbitrary third-party workloads.
- Kubernetes and NATS have no shared transaction → serialize broker changes,
  retain intent, compare exact acknowledgments and withhold reuse on doubt.
  Membership changes take effect after observation. A controller outage
  can delay revocation. This fixture makes no hard revocation-time guarantee.
- Broker observation can expose identities → confine monitoring to loopback,
  keep acknowledgments free of private data and redact diagnostics.
- DRA bindings and Kubernetes status can change between reads → enforce
  reservation and epoch checks independently of names and recheck on retry.

## Migration Plan

Use fresh records and names in a disposable installation. Provision TLS
material and the broker first, then the matching controller, optional node
service and workloads. Pin the same images across both mode tests. Preserve
the existing Kubernetes 1.38 replay baseline.

To retire, block submissions, drain participants with the broker and workers
running, stop publication and use the NATS-aware withdrawal path. Verify a
complete drain, conditionally revoke all residual accounts and confirm no
remaining sessions. Reread the same slot objects, verify Idle and repeat
the drain check before removing slices. Retain records and broker on
failure. Remove RBAC, certificates and the broker only after success.
For rollback reinstall the original example with clean records. Never
use its simulated withdrawal command against a broker-backed installation.
