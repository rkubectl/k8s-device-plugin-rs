## ADDED Requirements

### Requirement: Shared fabric modes

Both modes SHALL preserve ownership fencing and readiness. Controller-only operation SHALL explicitly request skipped operations and reject missing support.

#### Scenario: Controller only

- **WHEN** the cluster retains skipNodeOperations ["*"] on the slice and allocation
- **THEN** the controller can activate a shared slot without a node plugin or a local mount

#### Scenario: Unsupported mode

- **WHEN** the schema cannot encode the request or the server removes it
- **THEN** the controller reports an error without silently using the default path

#### Scenario: Local attachment

- **WHEN** node operations are required
- **THEN** an independent worker checks the current allocation and active epoch before exposing metadata and a stale release cannot revoke a replacement
