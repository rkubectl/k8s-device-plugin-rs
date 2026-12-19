## Why

Centrally managed fabrics and fabrics with local attachment need one allocation lifecycle and distinct node policies.

## What Changes

- Implement opt-in cluster publication and test schema and server behavior.
- Implement shared ownership and readiness for both modes, extract reusable fabric logic and keep simulation local.
- Verify both modes with mocks and render deployment instructions. Document live prerequisites, collective readiness and topology limits.

## Capabilities

### New Capabilities

- `shared-fabric-modes` — Both modes SHALL preserve ownership fencing and readiness. Controller-only operation SHALL explicitly request skipped operations and reject missing support.

### Modified Capabilities

None.

## Impact

DRA libraries, workspace dependency graph, validation and examples.
