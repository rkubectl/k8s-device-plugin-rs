# Spec Delta

## Purpose

Make stalled acquisitions visible without authorizing obsolete allocations.

## ADDED Requirements

### Requirement: Preserve allocation identity during contention

The controller MUST retain the initial claim revision until it observes a
matching Pending marker. It MUST recheck ownership before activation.

#### Scenario: Reservation changes before marking

- **WHEN** the observed revision changes and the marker is absent
- **THEN** the controller cancels the obsolete reservation and cannot reuse its epoch, even for the same UID and device

#### Scenario: Reservation changes after marking

- **WHEN** only consumer reservations change after a matching marker exists
- **THEN** the controller keeps the epoch and continues normal activation checks

### Requirement: Diagnose repeated invalidation

The controller SHALL warn when successive unmarked epochs for one slot and
claim are invalidated by revision changes.

#### Scenario: Repeated conflicts

- **WHEN** two different epochs are invalidated for the same unmarked claim on a slot
- **THEN** a warning identifies the slot, claim and count and suggests inspecting reservations
- **AND** repeated reads of one epoch do not increment the count
- **AND** later warnings occur at powers of two without extra Kubernetes writes

#### Scenario: Progress

- **WHEN** the controller observes a valid marker, a different holder, termination or departure
- **THEN** the prior sequence no longer contributes to the next warning
