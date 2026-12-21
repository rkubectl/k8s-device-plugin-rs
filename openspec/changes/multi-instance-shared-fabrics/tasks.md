# Tasks

## 1. Pool inventory

- [x] 1.1 Add a validated fixed pool to `dra-fabric` with common settings and lookup by device. Test empty, duplicate, unknown and reordered devices. Compile a public usage example and the unchanged single-slot example.
- [x] 1.2 Share the inventory projection with the single-slot path. Mock the publisher to verify both devices, selector, binding conditions, stable slice identity and generation across restarts. Verify unsupported or stripped skip policy fails closed on the relevant schemas.

## 2. Ownership and retirement

- [x] 2.1 Reuse the per-slot transition logic over one complete claim list obtained after backend observations. Test read order, at most one conditional change per slot, partial lists, ambiguous results, conflicting holders, terminating claims and unrelated allocations.
- [x] 2.2 Enforce independent progress and cross-slot UID fencing. Exercise failed activation, bounded backend failures, lost responses, stale writes, restart and same-UID moves in both iteration orders. Assert that no new activation precedes verified revocation and a healthy peer keeps its epoch and readiness time.
- [x] 2.3 Add guarded pool withdrawal and document writer ownership, snapshot freshness and drain order in the library guide. Test remaining claims, missing snapshots, mismatched device sets, stale release and successful withdrawal with foreign slices preserved.

## 3. Opt-in example

- [x] 3.1 Bind two slots to distinct precreated ConfigMaps and configure the controller and withdrawal command consistently. Mock both API paths and verify swapped records, aliasing and stale revisions cannot mutate ownership. Verify the original single-slot record still loads.
- [x] 3.2 Route worker preparation through the actual allocation and recheck the selected backend and claim. Test both slots in one batch, swapped or stale evidence, independent failure, correct CDI identity and UID-local cleanup. Verify controller-only allocations require wildcard skip and no node service.
- [x] 3.3 Render both deployment modes and three independent two-replica workloads. Verify named backend permissions, one count-one request per claim, no slot pinning, per-workload anti-affinity and claim-specific mounts only where required. Keep existing single-slot and collective fixtures working.
- [x] 3.4 Document setup, saturation, release, withdrawal and rollback with bounded checks in the example guide. Verify the commands against rendered objects and cover the allocation mapping and peer stability assertions in Rust. Keep `wtd6` and `qr2n` independent.

## 4. Integrated acceptance

- [x] 4.1 Run the DRA library and example suites on schemas 1.36 and 1.37, independent consumer checks, `mise run ci` and strict OpenSpec validation. Record results and verify the retained 1.38 replay archive still matches its baseline.
- [x] 4.2 On separate native arm64 Kubernetes 1.37.0 two-worker clusters with Rosetta disabled, run the node-attached and gated controller-only scenarios. Record both active pairs, mode-specific metadata, C waiting for capacity, a controller restart, A scaling from two to one to zero, and C acquiring A's freed device with a fresh epoch while B remains unchanged.
- [x] 4.3 Verify withdrawal refuses an incomplete drain, then retire both slots, confirm zero owned slices and compare host inventories and kubeconfig with the initial state. Commit dated evidence and record the simulation limits and verification results in Beads.
