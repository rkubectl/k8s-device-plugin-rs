## ADDED Requirements

### Requirement: Dra controller

Controller applications SHALL be able to publish inventory and access claims and status without a dependency on kubelet protocols. Existing runtime imports SHALL remain usable.

#### Scenario: Independent consumer

- **WHEN** a controller builds using either supported schema
- **THEN** its production dependencies exclude tonic and the workspace protocol and node runtime crates

#### Scenario: Node compatibility

- **WHEN** a node plugin starts through the existing API
- **THEN** initial readiness still requires successful publication and its trigger and retry behavior remain intact
