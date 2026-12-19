## Why

A cluster publisher and allocation controller should build independently of kubelet gRPC. Existing DRA applications need the same public imports and behavior.

## What Changes

- Extract API factories, publication and status code with tests and preserve node runtime compatibility.
- Verify independent dependencies, schema selection and downstream imports. Document crate ownership.

## Capabilities

### New Capabilities

- `dra-controller` — Controller applications SHALL be able to publish inventory and access claims and status without a dependency on kubelet protocols. Existing runtime imports SHALL remain usable.

### Modified Capabilities

None.

## Impact

DRA libraries, workspace dependency graph, validation and examples.
