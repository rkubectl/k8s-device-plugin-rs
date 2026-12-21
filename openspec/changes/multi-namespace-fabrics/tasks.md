# Tasks

## 1. Fabric ownership

- [x] 1.1 Add a validated namespace policy to slots and pools with existing single-namespace defaults. Test invalid configuration, stored owners, readiness and both node policies.
- [x] 1.2 List all claims once per multi-namespace pass. Route conditional status patches to the exact authorized claim. Test same-name owners, UID reuse, stale epochs, denied occupancy, incomplete lists and independent peer progress.
- [x] 1.3 Guard release and withdrawal against pending, allocated, terminating, late and unauthorized claims. Verify unrelated namespaces cannot block retirement with unrelated devices.

## 2. Example and verification

- [x] 2.1 Apply the policy consistently in the example controller, backend, node and withdrawal paths. Test cross-namespace identity mismatches and node rechecks.
- [x] 2.2 Add opt-in manifests for both modes with scoped permissions. Document admission prerequisites, same-name workloads, saturation, reassignment, drain and rollback. Check rendered RBAC and workload references.
- [x] 2.3 Exercise the two-slot lifecycle across namespaces, including a waiting third claim and an unaffected peer. Verify the 1.36 and 1.37 schemas, public usage, independent consumers, formatting, strict Clippy and OpenSpec. Record verification limits.
