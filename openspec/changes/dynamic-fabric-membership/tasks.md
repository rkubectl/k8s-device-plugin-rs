# Tasks

## 1. Reservation and identity checks

- [ ] 1.1 Add private workload selection beside the existing pair configuration. Test namespace, named claim, account and owner matching, including rejection of unconfigured workloads and disabled Job access.
- [ ] 1.2 Read the current named parent and reserved Pod candidates through the typed client factories. Use mock API tests to assert one cluster claim list, bounded namespaced GETs, no Pod list or watch, and rejection of malformed, duplicate, stale and oversized inputs.
- [ ] 1.3 Verify the live controlling UID, Pod identity, ordinal or index, reservation, exact allocation, successful arrival and epoch. Test recreated parents, terminal Pods, conflicting indexes, failed init and forbidden reads. Document the trust assumptions and read permissions.

## 2. Safe changes to active accounts

- [ ] 2.1 Support three keys in the dynamic installation while retaining the fixed-pair limit. Test matching controller and broker limits, duplicate keys across slots, malformed records and compatibility with existing records.
- [ ] 2.2 Revalidate membership before conditional writes and confirm removals before additions. Test changed reservations, stale confirmations, conflicts and broker replacement with mocks. Verify three-to-two shrink, denied reconnect and uninterrupted survivors with the pinned NATS server.
- [ ] 2.3 Document and test empty membership on an allocated claim, deallocation and subsequent same-UID acquisition. Verify unchanged Ready timestamps during churn, a new epoch on reacquisition and blocked reuse during revocation.

## 3. StatefulSet workload

- [ ] 3.1 Reuse init and key custody for managed Pods. Test both node policies, partial init retry and application restart. Verify the application cannot mount the API token or write the seed.
- [ ] 3.2 Implement cross-worker challenge and response for multiple members. Test lone replicas, stale and self replies, same-worker responses, cross-account isolation, readiness expiry and recovery with three members.
- [ ] 3.3 Add and document both StatefulSet overlays with a headless Service, parallel management, topology spread, one named claim and ordinal-scoped RBAC. Render both modes, verify named GETs and denials, and compare the unchanged fixed-pair overlays.

## 4. Optional Indexed Job

- [ ] 4.1 Isolate the Job namespace, Role, controller access and workload in a separate opt-in overlay. Document the namespace-wide Pod GET exposure. Verify the default installation denies it and the opt-in grants no Pod list, watch, Pod writes, unrelated Job reads or Secret access.
- [ ] 4.2 Add the finite requester and responder with bounded retries, deadline and requester-index success policy. Test replacement with a fresh UID and key, successful termination of the responder, timeout without a peer and removal of all terminal members.

## 5. Integration evidence

- [ ] 5.1 Extend the guarded Rust acceptance test to verify one-to-two startup, two-to-three-to-two scaling, ordinal replacement, controller restart, scale to zero and guarded withdrawal. Check exact key sets, session IDs and allocation evidence at each stable step.
- [ ] 5.2 Exercise Job retry, completion and denial outside its namespace alongside the StatefulSet. Verify cross-worker exchanges on shared subjects, isolation and no surviving Job credentials after drain.
- [ ] 5.3 Run the fixed and dynamic examples with the release image on separate disposable native two-worker Kubernetes 1.37 clusters in both node modes. Record redacted results, image identity, RBAC checks and host restoration. Run formatting, both Clippy passes, the example tests and strict OpenSpec validation.
