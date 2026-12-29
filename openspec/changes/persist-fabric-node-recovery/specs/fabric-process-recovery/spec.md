# Spec Delta

## Purpose

Allow an example worker to recover the exact local endpoint after an abrupt process exit, even if no metadata journal was published.

## ADDED Requirements

### Requirement: Persistent conditional endpoint commands

The simulated device SHALL durably retain attachment intent, exact binding, generation, observed effect and grant history. Each retry MUST recheck authority and resume only the exact outstanding command.

#### Scenario: Exit during preparation

- **WHEN** the process exits after intent, effect or confirmation and a new worker retries a valid prepare
- **THEN** it recovers one endpoint with one effect and the original generation
- **AND** a revoked binding cannot be completed or returned as ready

#### Scenario: Exit during removal

- **WHEN** the process exits after detach intent, effect or confirmation
- **THEN** retry establishes local absence while preserving the peer and generation history
- **AND** stale commands and ambiguous unprepare cannot retire a reused UID without current independent drain evidence

### Requirement: Trustworthy history

The example MUST distinguish provisioning from reopening, serialize conflicting writes and reject unavailable, malformed, inconsistent or checksum-invalid history before acting.

#### Scenario: Missing or damaged evidence

- **WHEN** a worker or controller cannot read trustworthy state
- **THEN** it fails the operation without replacing history, authorizing access or reporting successful cleanup

#### Scenario: Independent device handles

- **WHEN** two handles operate on the same device directory
- **THEN** each conditional change checks the latest committed state under exclusion and a stale revision cannot overwrite a newer one
