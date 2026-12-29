# Proposal

## Why

Rebuilding the example worker preserves device history only while the simulator
stays alive. A process exit can lose an in-flight command or the generation
that protects a replacement from stale cleanup.

## What Changes

Persist the private device simulator. Exercise lost replies and actual process
termination before and after each effect. Make missing or corrupt state an
error that requires operator intervention.

## Capabilities

### New Capabilities

- `fabric-process-recovery` covers resuming conditional device operations across process exits.

### Modified Capabilities

None.

## Impact

Only the fabric_node example, its tests, development dependencies and isolated
consumer check change. No changes to public APIs, cluster permissions, wire
protocols, allocation checks or supported Kubernetes schemas.
