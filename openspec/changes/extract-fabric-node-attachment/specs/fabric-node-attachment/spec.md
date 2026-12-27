# Spec Delta

## Purpose

Allow independent node drivers to check current fabric ownership before
attaching a device with read-only access to the backend.

## ADDED Requirements

### Requirement: Verify attachment before local effects

The library SHALL accept only one permitted, non-admin Required allocation
and MUST verify the current claim, selected backend and claim again in order.

#### Scenario: Active endpoint

- **WHEN** the requested identity, allocation, device policy and Ready marker agree with the active backend across both claim reads
- **THEN** the worker receives the selected device, owner and epoch for fenced local work

#### Scenario: Changed or incomplete evidence

- **WHEN** any read fails or the binding, owner, epoch, readiness or allocation is inconsistent
- **THEN** preparation fails without returning a local device or changing shared ownership

#### Scenario: Controller-only operation

- **WHEN** the pool uses SkipAll
- **THEN** attachment is refused before any reads and the controller can run without a node runtime

### Requirement: Independent integration

External Rust drivers SHALL be able to implement the backend and worker
using public APIs with an application-selected Kubernetes schema.

#### Scenario: Separate application

- **WHEN** a consumer builds against the supported schemas
- **THEN** controller code requires no kubelet transport and local cleanup has no shared release operation
