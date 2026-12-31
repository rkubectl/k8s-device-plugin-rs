# Tasks

## 1. Condition ownership · 8te9.1 · #14

- [x] 1.1 Add a by-type edit operation to the existing publisher. Test insert, replace, removal, absent types, no-op convergence, duplicate or overlapping edits, preserved fields and the merged eight-condition limit.
- [x] 1.2 Test competing controller and node writes through a 409, changed UID, lost allocation, overflow on retry and exhausted conflicts. Verify existing replacement and clear semantics.
- [x] 1.3 Document disjoint type ownership and show a compiling two-writer example. Run the controller tests and example on 1.36 and 1.37.

## 2. Candidate discovery · 8te9.2 · #12

- [x] 2.1 Add opt-in extra references with exactly one direct fabric match. Test default exclusion, conflicting aliases and duplicate targets, generated local claims and rejection of multi-device fabric allocations.
- [x] 2.2 Expose planning evidence separately. Test unbound-to-bound transitions, missing template resolution, stale UID, parent or index ambiguity, service account, termination, bounded reads and changed reservations. Verify unbound evidence never enters the grant path.
- [x] 2.3 Document read permissions, revalidation and projection of claim references. Run an isolated consumer on both schemas and verify the default NATS membership tests.

## 3. Reference driver · 8te9.3 · #10

- [x] 3.1 Document the two-claim topology, same-driver pool and writer rules, and backend responsibilities. Test independent publication and cleanup and rejection of colliding inventory.
- [x] 3.2 Add two Pods and per-Pod templates with a matching NIC and accelerator. Test claim resolution and owner, reservation, device and node evidence with missing, ambiguous and replaced endpoints.
- [x] 3.3 Program a fenced pair in the simulator. Test partial confirmation, lost replies, a changed plan during status conflict, failure between the two writes and same-UID reacquisition. Verify no premature success or stale access.
- [x] 3.4 Exercise required-node and controller-only slot modes with local NIC preparation. Verify offline-worker recovery, independent peer isolation and confirmed revocation. Document the fixture and limits.

## 4. Integration evidence · 8te9.3 · #10

- [x] 4.1 Use the real scheduler to verify slot Ready before both NICs, delayed arrival, both NIC conditions before successful completion, timeout, unreserve and retry. Record 1.37 results and run the 1.38 compatibility path with 1.37 bindings.
- [x] 4.2 On an isolated native arm64 1.37 two-worker cluster with Rosetta disabled, verify actual preparation, teardown, no stale grants, guarded withdrawal and host restoration. Record versioned evidence separately from simulated and control-plane results.
- [ ] 4.3 Check formatting, both Clippy passes, schema and isolated consumer tests, strict OpenSpec validation, real NATS TLS handoff and persistent recovery, and green CI on the candidate commit. Record compatibility and remaining limits before a release decision.
