# Proposal

## Why

A shared fabric can be ready for scheduling while a second worker is still preparing its endpoint. A workload that needs both endpoints before starting needs a separate check after binding.

## What Changes

- Add an opt-in two-Pod example for both fabric modes. Each application waits for both participants to finish their local checks for the same allocation.
- Reject stale arrivals after Pod replacement, claim recreation or reuse of the same claim UID. Bound the wait and surface failures.
- Show a delayed second participant, a failed attempt and a successful retry on distinct workers. Keep the existing independent-start workload available.

## Capabilities

### New Capabilities

- `shared-fabric-collective-startup` covers application startup after all expected participants have arrived for the current fabric epoch.

### Modified Capabilities

None.

## Impact

The shared fabric example, its validation runner, documentation and namespaced Kubernetes client factories change. The existing controller, backend record, binding conditions and node RPCs retain their contracts. The example tests startup coordination with simulated devices. Hardware connectivity and continuous membership remain out of scope.
