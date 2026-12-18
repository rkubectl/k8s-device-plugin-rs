# Implementation tasks

## 1. Publication scope and compatibility

- [ ] 1.1 Separate node-specific naming, lookup and owner repair from shared pool reconciliation. Verify existing node naming, migration, Node UID repair and initial readiness tests still pass.
- [ ] 1.2 Add the standalone publisher with a stable nonempty writer ID and either all-node or single-term selector access. Document snapshot scope and caller responsibility. Assert wire exclusivity, consistent access across chunks, no Node lookup, and zero mutations for invalid inputs.

## 2. Reconciliation and withdrawal

- [ ] 2.1 Persist and recheck writer identity. Test broad lists, foreign pools, missing markers, name collisions and node publishers using the same driver. Assert unrelated inventory stays untouched and independent pools progress.
- [ ] 2.2 Verify access and marker on stored writes. Test restart without writes, changed access with a coherent generation, partial failures, dropped fields and completion before cleanup.
- [ ] 2.3 Guard replacement and withdrawal against concurrent changes. Test recreation and version conflicts, empty versus omitted pools and fresh ownership checks on retry. Document permissions, single-writer operation and retirement in the DRA guide.

## 3. Offline acceptance

- [ ] 3.1 Run the [one-slot mock experiment](design.md#smallest-fake-fabric-experiment) and the DRA regression suite for both supported schemas. Record the request counts and conflict outcomes in Beads. Keep scheduling and plugin-free startup as independent follow-ups.
