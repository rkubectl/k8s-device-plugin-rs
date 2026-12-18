# Fabric allocation fencing

## Purpose

Protect the current simulated fabric owner when Kubernetes reuses an exclusive
slot and earlier operations finish late or are retried after a crash.

## ADDED Requirements

### Requirement: Durable ownership per allocation
The backend SHALL distinguish each acquisition by slot, claim UID and a unique
allocation epoch. An epoch MUST survive controller restarts and ordinary
updates to a continuously owned claim. The public fabric ID SHALL remain the
claim UID.

#### Scenario: Same UID reacquires between observations
- **WHEN** a claim loses and regains the same slot between polls with its device status cleared
- **THEN** the next acquisition receives a fresh epoch even if allocation timestamps are identical or absent
- **AND** the previous epoch cannot authorize operations on the new acquisition

#### Scenario: An existing owner gains a second consumer
- **WHEN** reservations or annotations change while the allocation and epoch remain current
- **THEN** the epoch, readiness transition time and backend ownership remain unchanged

### Requirement: Conditional slot transitions
The backend MUST reject stale provisioning, replacement and release operations.
At most one epoch SHALL be active. The controller MUST withhold destructive
changes when it cannot establish the current allocation from complete,
unambiguous observations.

#### Scenario: Late completion after transfer
- **WHEN** an earlier activation or release arrives after another epoch acquired the slot
- **THEN** the operation leaves the new owner and its readiness intact
- **AND** this holds for both different UIDs and successive epochs of the same UID

#### Scenario: Unsafe reconciliation input
- **WHEN** the claim list is partial, two owners conflict, a slot allocation is malformed, or backend state cannot be verified
- **THEN** the controller issues no release or new readiness report on that evidence

#### Scenario: Deletion requested during use
- **WHEN** the current claim is terminating but still holds its allocation
- **THEN** the controller retains its ownership and grants no new attachment

### Requirement: Recoverable provisioning and readiness
The controller MUST publish readiness only for the exact allocation whose
backend activation succeeded. After interruption it SHALL reconcile from
persistent state without relying on previous in-memory observations.

#### Scenario: Transient provisioning failure
- **WHEN** activation fails before committing
- **THEN** the claim remains unready and a retry can complete the pending acquisition

#### Scenario: Crash or lost response
- **WHEN** the controller restarts or loses a write response after reservation, marking the claim, activation or publication
- **THEN** it resumes the same verified acquisition without duplicating activation
- **AND** a fully converged owner requires no status or backend write

#### Scenario: Allocation changes during a status update
- **WHEN** an earlier status report conflicts with a newer revision of the same claim
- **THEN** the old report cannot mark a later allocation ready
- **AND** reconciliation checks ownership again before computing any new report

### Requirement: Independent worker attachment
Each worker MUST verify the current ready claim and active backend epoch
before granting a new attachment. Workers SHALL have no backend write authority.
Unprepare MUST remain local to the worker and claim UID.

#### Scenario: Partial attachment and recovery
- **WHEN** one worker attaches and another sees an unavailable backend or mismatched epoch
- **THEN** the second worker returns a claim error without installing new files
- **AND** the first worker retains its mount and global ownership is unchanged
- **AND** the second worker can retry when the same active epoch is verified

#### Scenario: Delayed local cleanup
- **WHEN** a worker unprepares an earlier claim UID after a different UID acquires the slot
- **THEN** the new UID's files and the backend owner remain intact

### Requirement: Guarded retirement
The controller SHALL release an obsolete epoch independently of claim deletion.
Withdrawal MUST require an empty workload claim list and verified idle backend
before slice removal.

#### Scenario: Drained claim survives
- **WHEN** the allocation is cleared and the old claim still exists
- **THEN** the obsolete epoch can be released and the slot can serve a waiting claim
- **AND** deleting the old claim later cannot revoke the new owner

#### Scenario: Withdrawal after a controller crash
- **WHEN** all claims are gone but the backend still records an acquisition
- **THEN** withdrawal conditionally releases that acquisition and verifies idle state before removing inventory
- **AND** a failed or conflicting release leaves inventory intact for retry
