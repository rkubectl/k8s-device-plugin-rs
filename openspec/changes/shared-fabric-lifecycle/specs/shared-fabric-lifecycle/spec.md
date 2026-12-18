# Shared fabric lifecycle

## Purpose

Let a workload attach a simulated fabric from multiple eligible nodes without
giving any one node authority over the shared instance.

## ADDED Requirements

### Requirement: Allocation-scoped readiness
The controller SHALL advertise one exclusive island slot with a readiness
condition that does not pin the claim to one node. It MUST report readiness
only for the matching allocated device and claim UID.

#### Scenario: Controller restarts
- **WHEN** the controller sees its ready allocation again
- **THEN** it leaves the status and transition time unchanged

#### Scenario: Slot transfers before deletion
- **WHEN** the old claim loses allocation and another UID receives the slot
- **THEN** the controller reports the new UID independently of the old claim
- **AND** a stale report cannot overwrite a replacement claim

### Requirement: Local attachment
Each node MUST validate the resolved allocation and controller readiness before
exposing the claim identity through CDI. Detach MUST only affect local artifacts
of that UID.

#### Scenario: Two workers and a late detach
- **WHEN** both workers prepare the same claim and one detaches
- **THEN** the other worker retains its attachment
- **AND** repeated detach of the first UID cannot delete a subsequent UID's attachment

#### Scenario: Invalid or unready claim
- **WHEN** preparation encounters an unsupported allocation or missing readiness
- **THEN** it returns a claim error and creates no attachment for that claim
