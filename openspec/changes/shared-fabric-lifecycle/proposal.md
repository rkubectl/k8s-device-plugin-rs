# Shared fabric lifecycle

## Why

Two workers shared a single exclusive allocation in experiment 9rsd.
Kubernetes reassigned the slot before the first claim disappeared. A driver
needs to establish readiness before binding and keep local detach independent
of slot ownership.

## What Changes

- Add a runnable Rust example with a controller and a node mode for a single
  simulated fabric. Reuse the existing cluster publisher and stable DRA APIs.
- Demonstrate two consumers of a named claim, UID-scoped attachment,
  reassignment and restart using the real service and temporary CDI stores.

## Capabilities

### New Capabilities

- `shared-fabric-lifecycle` covers simulated global provisioning and per-node attachment.

### Modified Capabilities

None.

## Impact

The example requires device binding conditions, device status and CDI.
It does not program cards or change the default driver deployment.
