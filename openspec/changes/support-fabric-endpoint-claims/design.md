# Design

## Context

The [proposal](proposal.md) combines two public APIs with a consumer proof.
In [1.37.2](https://github.com/kubernetes/kubernetes/blob/v1.37.2/pkg/scheduler/framework/plugins/dynamicresources/dynamicresources.go#L1683-L1728)
and [1.38.0](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/scheduler/framework/plugins/dynamicresources/dynamicresources.go#L1943-L1985)
the scheduler processes one Pod's claims before waiting on its devices. The
writes are separate. Another Pod can be delayed, retried or never scheduled.
A node plugin runs too late to unblock this wait.

## Goals / Non-Goals

Keep Kubernetes in charge of scheduling. Provide reusable observation and
status operations. Keep topology, expected participants, device identity,
programming, credentials and recovery policy in the driver. This needs no
new workload API, general gang scheduler or public broker abstraction.

## Decisions

### Cooperate inside the publisher

Extend the [publisher](../../../dra-controller/src/device_status.rs) with a
separate operation for upserting typed conditions and explicitly removing
types on a device key. Keep whole-entry and whole-field replacement intact.
Use the existing conditional update path. Recompute against fresh status
on each conflict, revalidate the exact allocation, replace matching types in
place, append new ones deterministically, and enforce the final limit after
removals. Reject ambiguous edits before patching. A caller-side merge can
replay stale values, and changing the existing method would break callers
that clear a whole list. Writers must agree on disjoint types.

### Separate candidates from access

Reuse [membership](../../../dra-fabric/src/membership.rs) validation and its
bounded reservation reads. Allow additional claims independently of binding
state. Keep the existing bound observation strict by default and expose
planning evidence separately, including an explicit binding state. Project
claim references and generated names from the same Pod read where available.
Reject duplicate aliases or a second reference resolving to the fabric.
A missing generated name leaves setup pending. The caller must still fetch
the actual endpoint claim. Keep the shared claim's single-device allocation
rule even when the Pod references multiple claims.

### Prove the split with two Pods

1. Publish a cluster slot and node-local pools under one driver with distinct
   pool names, one stable cluster writer and one node publisher per node.
   Use distinct class selectors. Each Pod names the same fabric claim and a
   template that requests a NIC and accelerator with a matching locality
   attribute. Let Kubernetes choose the devices.
2. Confirm the previous owner's revocation and establish the slot's new
   epoch before reporting slot Ready. Do not wait for members or attachment.
   Keep NIC binding and failure conditions separate from ongoing link state.
3. For each expected Pod UID, resolve the template alias through Pod status.
   Check namespaced claim UID, controlling owner, reservation, current
   allocation, device requests and node evidence. Use unambiguous allocation
   or inventory evidence for locality while the Pod is unbound. A pool
   name alone cannot establish node identity.
4. Re-read membership, endpoint evidence and backend revision before
   programming. Fence a complete pair by owner, epoch and exact endpoint
   identities. Reconstruct after a lost reply and require effective
   confirmation before publishing either NIC success. Only grant workload
   access after the separate bound checks and any required local preparation.
5. Start with the existing simulated switch and recovery cases. Use the
   scheduler fixture to test actual reservations and binding, then the
   native two-worker path for kubelet preparation. Exercise required node
   operations and, with the 1.37 gate, skipping the slot only. NICs still
   require node operations. Keep NATS as independent traffic evidence.

## Risks / Trade-offs

- **A missing peer can hold the first Pod.** Bound the wait within the
  scheduler's binding budget. Exercise slow arrival, unschedulable peer,
  failure, unreserve and a fresh retry. Create both Pods independently.
  Ordered startup that waits for Pod one to run can deadlock this design.
- **Two status writes cannot be atomic.** Program the complete pair first.
  Recheck before each write. For plan-dependent success, require the
  observed endpoint claim version or an equivalent incarnation check on
  every attempt. On conflict, refresh the plan before retrying. A matching
  UID and device tuple alone can recur. Fault-inject between writes and
  reconcile any live peer safely. Never promise simultaneous Pod starts.
- **State can change after a read.** Retain backend fencing, reconcile stale
  setup and confirm removal before reuse. Test a delayed old operation,
  offline worker and same-UID reacquisition. Preserve the independent slot.
  A local attachment journal alone cannot prove traffic isolation.

## Migration Plan

Ship the APIs as opt-ins with examples and no changes to existing policy
defaults. Switch cooperating writers together before relying on preservation
by type. Keep the original workload and NATS checks running. To roll back a
deployment, stop submissions, drain the pair, verify revoked access and idle
records, then restore the prior policy and writers. Keep the existing
withdrawal protocol throughout.
