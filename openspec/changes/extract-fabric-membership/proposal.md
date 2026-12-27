# Proposal

## Why

A fabric driver needs to identify current consumers without adopting the
NATS example's credentials, transport or deployment.

## What Changes

Expose reservation-based Pod membership in dra-fabric. Use it for the
existing fixed pairs, StatefulSet and opt-in Indexed Job. Preserve the
[example contract](../dynamic-fabric-membership/specs/dynamic-fabric-membership/spec.md).

## Capabilities

### New Capabilities

- `fabric-consumer-discovery` covers reusable scoped reads and comparable
  membership observations for one active fabric slot.

### Modified Capabilities

None.

## Impact

Add a Rust API, tests and documentation. Keep the existing dependencies,
allocation protocol, broker records, manifests and RBAC. Tracked by Beads n5x0.
