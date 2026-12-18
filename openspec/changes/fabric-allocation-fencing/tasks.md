# Tasks

## 1. Durable simulated backend

- [x] 1.1 Implement the private slot record and Idle, Pending and Active transitions in the shared fabric example. Test counter retention, exhaustion, corrupt state, replay and stale activation or release across UID and same-UID transfers.
- [x] 1.2 Add the namespaced ConfigMap factory, conditional store operations and one-time initialization instructions. Verify exact API paths, object UID and resourceVersion preconditions, rejected replacement objects, lost responses and no implicit recreation. Check compatibility with existing KubeClientExt callers and implementors.
- [x] 1.3 Add named-object permissions and document clean install and rollback. Render the fixture and verify controller get/update, worker get only, no broad ConfigMap grants and no reset of a live record on manifest reapplication.

## 2. Controller reconciliation

- [x] 2.1 Classify all holders from a complete claim snapshot after reading the backend. Test partial lists, malformed or conflicting holders, terminating allocations and a stale empty observation. Assert no unsafe mutation.
- [x] 2.2 Reserve, mark, activate and report readiness using revision-bound writes. Test each crash boundary, transient failure, preserved unrelated fields, stored marker verification and zero writes on steady replay. Verify a conflict cannot rebase a stale report onto a new allocation.
- [x] 2.3 Reconcile release and reacquisition independently of claim deletion. Test same UID and slot with missing or identical timestamps, changed reservations, late callbacks and interrupted withdrawal. Verify inventory survives failed release and removal requires confirmed idle. Document the controller's recovery contract.

## 3. Worker attachment

- [x] 3.1 Check active ownership and revalidate the claim before returning prepared devices. Use two independent temporary stores to verify failed second-worker preparation, successful retry, restart and stale detach without shared writes or damage to the surviving mount.
- [x] 3.2 Update the DRA and example guides with the read permission, public UID and epoch distinction, and UID-only unprepare limits. Check the documented workload and CDI paths against the unchanged fixture.

## 4. End-to-end acceptance

- [x] 4.1 Extend the shared fabric runner and VM-free tests to compare claim and backend epochs, verify stability across restarts, stale-owner rejection, same-UID reacquisition and idle withdrawal. Confirm negative cases fail and run `mise run dra-test-multi-node`.
- [x] 4.2 Run locked DRA and DRA core tests including the example and strict Clippy on schemas 1.36 and 1.37. Run formatting and strict OpenSpec validation. Record commands and outcomes in Beads.
- [x] 4.3 Repeat isolated native two-worker acceptance on v1.36.4 and v1.37.0. Record sanitized lifecycle evidence, named-object access checks and before/after host inventory. Confirm temporary profiles and credentials are removed and existing profiles stay unchanged.
