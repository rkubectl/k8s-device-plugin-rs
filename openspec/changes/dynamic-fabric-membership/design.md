# Design

## Context

[Pair](../../../dra/examples/nats_fabric/participant.rs) currently determines
Pod names, service accounts, claim names and peer subjects. The
[controller](../../../dra/examples/nats_fabric/controller.rs) already checks
two observations around a change, removes old grants first and guards each
record write. The [protocol](../../../dra/examples/nats_fabric/protocol.rs)
limits an open account to two keys. The [existing design](../kubernetes-nats-fabric/design.md)
explains why account activation must precede scheduling.

## Goals / Non-Goals

Exercise changing consumers on a stable allocation with standard Kubernetes
resources. Preserve the old example, worker wire format and two independent
accounts. This is a trusted fixture with one controller and one broker.
Exclude arbitrary owner chains, admission enforcement, general gang scheduling,
broker HA and any public backend abstraction.

## Decisions

### Configure the workload, discover the Pods

Use a separate installation. Bind each allowed namespace and claim name to
one workload kind, name and service account in the example. Use a StatefulSet
in `fabric-example` and an optional Indexed Job in `fabric-second`, with
the same claim name in each. Each Pod template references its namespace's
pre-created claim directly. A separate claim per Pod would allocate separate
fabrics. Labels are useful for scheduling and diagnostics only.

Keep the pool's single cluster-wide claim list and per-namespace status
patches. For an active owner, get its named claim and verify the exact UID,
device, node policy and Ready epoch. Use only core `pods` reservations with
a valid name and UID from that claim. Kubernetes 1.37's
`resource.k8s.io/v1.ResourceClaimStatus` documents at most 256 reservations.
Reject oversized input before issuing Pod reads. Deduplicate names and bound
concurrent reads. Never construct an API request from an unchecked path.

| Installation | Controller reads in the workload namespace |
| --- | --- |
| Existing pairs | Existing named claim and named Pods only |
| StatefulSet | Named claim, named `apps/v1` StatefulSet and ordinal Pods 0 through 2 by exact name |
| Optional Job | Named claim, named `batch/v1` Job and Pod GET in the dedicated Job namespace |

Keep the StatefulSet ordinal range in the example and its Role. Filter names
outside that range before GET. Kubernetes RBAC cannot express a Job Pod
prefix in `resourceNames`. Keep the Job, its binding and the controller's
Job discovery disabled together unless the operator opts into the separate
Job overlay. When disabled, omit the second namespace from the dynamic
pool's allowlist and omit its claim status RoleBinding as well. The pool
still needs the cluster claim list to detect conflicting allocations.
A service account with the Job Role can read any known Pod name in
that namespace, even though the controller only requests reserved names.
Grant no Pod list, watch, write or Secret access. Preserve the single named
broker Pod read in `fabric-system`. Init gets only its named claim.

### Validate a candidate against live objects

Use `KubeClientExt` factories for namespaced reads, including
`namespaced_k` for the typed workload object. Fetch the configured parent
once per observation. Require a live parent and exactly one controlling
owner reference matching its API version, kind, name and current UID.
Reject deleting or finished parents. A same-name replacement fences old
Pods. Verify namespace, exact Pod name and reserved UID, scheduled node,
service account, direct claim reference, phase and successful init arrival
using the existing checks. Validate the ordinal or Job completion index
against the configured workload. Exclude competing candidates for one
identity and suppress repeated public keys across both slots.

Keep Pod UID as the membership key. Names and completion indexes can recur.
Use the existing bounded public arrival, TLS and Pod-local seed. StatefulSet
Pods use `Always`, so a failed init can leave a seed in the memory volume.
Replace a partial seed safely on init retry and preserve the successful
seed across application-only restarts. Expose the projected token only to
init. Retain CDI verification in required mode and skip it only for a
verified controller-only allocation.

### Preserve the existing grant protocol

Keep the same UID-to-key map, slot data and observation format. Enforce
the selected installation's size limit when reading and writing intent,
including at the broker and during withdrawal. Allow two keys per fixed
pair or Job and three per StatefulSet. Never truncate to fit. Check the exact active
claim, parent UID, reservations, eligible arrivals, slot revisions and
broker instance again before committing a change. On conflict, changed
evidence or read error discard the proposed change and retry from fresh
reads. A confirmed absence removes eligibility. A timeout cannot prove
absence.

Use the confirmed intersection of existing and eligible grants first.
Wait for proof of removed sessions closing before admitting new keys.
An unsuccessful pool pass forbids additions. Unchanged survivors retain
their sessions. Empty membership leaves an allocated account open with
zero keys. Only actual deallocation or deletion and confirmed revocation
allow reuse under a fresh epoch. Continue using the guarded withdrawal
path. Never infer release from replicas, Job completion or an empty roster.

### Use Kubernetes workload semantics for progress

For the StatefulSet use a governing headless Service, `Parallel` Pod
management and hostname topology spread across the two eligible workers.
Ordered startup would block the second Pod behind the first Pod's readiness.
Required pair anti-affinity would block the third. Start a responder before
sending requests on a shared `fabric.*` subject. Suppress replies to
requests from the same worker so a local response cannot win the race
against a remote peer. Require a fresh challenge reply from a distinct
UID on a different worker. Supply node identity through the downward API. Keep serving while
waiting. A lone member may enroll but remains application-unready. Expire
readiness on lost replies without changing the claim Ready condition.

For the optional Job use two indexes, parallelism two, distinct workers,
`restartPolicy: Never`, bounded retries and an active deadline. Index 1
responds while index 0 performs a finite challenge exchange. Use Indexed
Job `successPolicy.rules[].succeededIndexes` set to `"0"` so Kubernetes
terminates the responder after the requester succeeds. This avoids waiting
for a final reply from a peer that has exited. A failed or missing responder
cannot count as success. Require fresh enrollment on retry. Use the same
subject in both workloads and validate the workload identity and nonce on
each reply. Only public evidence belongs in logs.

## Risks / Trade-offs

- A Pod author can spoof metadata or choose a privileged service account.
  Use dedicated namespaces, trusted templates and the existing admission
  prerequisites. Owner references alone cannot authenticate arbitrary authors.
- Repeated GETs cost more than a watch at scale. Bound this example to
  three ordinals and two Job indexes. Test malformed and high fan-out inputs.
- Kubernetes and NATS cannot update atomically. An API or controller
  outage can delay revocation. Keep exact confirmations and retry without
  claiming immediate revocation or an availability guarantee.

## Migration Plan

Install on a fresh two-worker cluster with matching broker, controller
and participant images. Choose the node mode separately from Job access.
Keep the existing installation in its own cluster. For rollback stop new
work, delete workload controllers and wait for their Pods to drain while
the fabric services still run. Stop the fabric controller, delete the claims
and run NATS withdrawal. Retain the broker and records on any failure.
Verify Idle slots and zero slices before removing RBAC, TLS and the cluster.
Reinstall fixed pairs with fresh records.
