# Tasks

## 1. Pool-wide access decisions

- [x] 1.1 Add the synchronous planner to `dra-fabric` and reuse the exact pool device check. Test missing and extra devices, inactive slots, empty candidate sets and deterministic no-op results.
- [x] 1.2 Compute retained grants and removal-only targets before additions. Test UID replacement, a changed identity under the same UID, conflicts within and across slots, delayed confirmation and safe removals when admission is blocked.
- [x] 1.3 Document the distinction between eligibility, requested access and confirmed access in the crate README. Compile a public API example as a doctest and check that an empty decision cannot be mistaken for permission to withdraw.

## 2. NATS adoption

- [x] 2.1 Replace the NATS controller's duplicate filtering and grant selection with the planner. Verify unchanged wire records, stable surviving sessions, empty-account readiness and revocation precedence in the protocol tests.
- [x] 2.2 Preserve full membership and record revalidation before writes. Inject changed reservations, parent UID, peer revision, broker restart, incomplete reads and a lost response. Assert no stale write or grant and recovery from fresh confirmations.
- [x] 2.3 Document the adapter boundary and rerun the NATS 2.15.4 loopback tests. Verify departed keys cannot reconnect, sessions close and account reuse waits for confirmation.

## 3. Simulated hardware and conformance

- [x] 3.1 Add a public-API-only simulated switch consumer with distinct requested and effective grants. Test two Pods sharing a worker with distinct endpoint identities and delayed hardware removal before replacement.
- [x] 3.2 Exercise both adapters with the same documented conformance cases. Check duplicate identities, last departure, interrupted multi-slot writes, restart with outstanding requests, stale acknowledgments and same-UID reacquisition with a fresh epoch.
- [x] 3.3 Publish copyable setup and verification instructions alongside the example. Run it outside the workspace with application-selected schemas and check that it needs no broker, kubelet or physical device.

## 4. Integration checks

- [x] 4.1 Run workspace all-target tests, doctests and both strict Clippy passes with the 1.36 and 1.37 schemas. Run the independent consumer checks, formatting and strict OpenSpec validation.
- [x] 4.2 Run the guarded disposable Kubernetes 1.37 NATS lifecycle in required and verified controller-only modes. Record binding, membership churn, restart, revocation and withdrawal results and distinguish simulated tests from hardware evidence.
