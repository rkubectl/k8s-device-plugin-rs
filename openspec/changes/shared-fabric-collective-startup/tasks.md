# Tasks

## 1. Read-only participant checks

- [ ] 1.1 Add a provided namespaced Pod factory to `KubeClientExt`. Document a Pod GET, test the exact request path and check independent consumers on both supported schemas.
- [ ] 1.2 Implement the example's arrival command with downward API identity, reservation and active epoch checks. Test the termination message, wrong claim and slot, missing or mismatched CDI metadata, and the controller-only path with no file access.
- [ ] 1.3 Implement the wait command. Use mock API sequences to verify a delayed peer, a valid pair, extra or duplicate reservations, same-node placement, malformed or previous termination messages, failed and terminating Pods, same-name replacement, and changes between final reads.
- [ ] 1.4 Apply a 120-second deadline per command and document retry and recovery behavior. Use paused time to test missing arrivals and stalled requests. Reject stale epochs, recreated claims and permission failures. Assert the commands issue only GET requests.

## 2. Opt-in workload

- [ ] 2.1 Supply two named Pods with sequential arrival and wait init containers for both modes. Render both fixtures and verify anti-affinity, shared claim references, mode-specific arguments and unchanged default workloads.
- [ ] 2.2 Scope RBAC to the four named objects. Test that credentials reach only the init containers, positive named reads succeed and unrelated reads, lists and writes are denied. Document trust assumptions, deployment, timeout and drain steps.

## 3. Acceptance

- [ ] 3.1 Extend the isolated runner with a separate collective scenario and bounded waits. Add VM-free tests rejecting early app startup, mismatched participant evidence and leaked credentials. Preserve existing cleanup guards and default invocation.
- [ ] 3.2 On fresh native 1.37 clusters, test both node attachment and gated controller-only operation. Delay the second Pod, confirm the first has arrived with no app start, restart the controller, then verify both arrivals precede application startup using Pod identities and observed status. Verify CDI identity or absence according to mode.
- [ ] 3.3 Exercise peer absence through timeout and successful retry after drain. Verify a fresh epoch, no stale admission, guarded withdrawal, zero remaining slices and unchanged host inventories. Record evidence and the limits of the simulation.
- [ ] 3.4 Run the existing shared fabric tests on schemas 1.36 and 1.37, the VM-free runner tests, formatting, Clippy and strict OpenSpec validation. Record results in Beads and verify the retained 1.38 replay archive still matches its baseline.
