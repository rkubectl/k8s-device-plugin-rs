# Spec Delta

## Purpose

Show how a fabric backend prevents an existing path from reaching a replacement allocation, even when a worker remains offline.

## ADDED Requirements

### Requirement: Observable revocation before transfer

The reference device SHALL refuse replacement until it confirms effective removal for the exact current allocation. Requesting revocation MUST stop new attachments immediately. Observations of existing access SHALL reflect the device effect independently of that request and local cleanup.

#### Scenario: Delayed device effect

- **WHEN** revocation is pending and the old path is still usable
- **THEN** a replacement and any new attach fail, including after controller reconstruction
- **AND** after confirmed removal neither allocation has access until the replacement is activated

#### Scenario: Lost reply or stale operation

- **WHEN** the controller loses the device response and resumes from fresh state
- **THEN** it can complete a confirmed transfer without reopening the old path
- **AND** stale requests, acknowledgments, replacements and retired epochs cannot affect a later owner

### Requirement: Access isolation in each deployment mode

The reference backend MUST fence paths in required and controller-only modes without depending on worker availability. Same-UID reacquisition SHALL use a fresh epoch. Local removal MUST retain its independent authorization checks.

#### Scenario: Worker unavailable during transfer

- **WHEN** an attached worker goes offline during transfer to a different UID
- **THEN** its old endpoint loses access even while local records and files persist
- **AND** delayed cleanup and stale commands leave replacement access and unrelated slots intact

#### Scenario: Same claim acquires a new epoch

- **WHEN** the same claim reacquires a device after confirmed revocation
- **THEN** the old handle remains unusable and ambiguous local cleanup preserves the replacement until independently drained

#### Scenario: Controller-only transfer

- **WHEN** all node operations are skipped
- **THEN** the device enforces the same exclusion before replacement without a worker or CDI operation
