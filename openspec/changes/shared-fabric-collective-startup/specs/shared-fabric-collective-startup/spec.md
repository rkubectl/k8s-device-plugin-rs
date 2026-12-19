# Shared fabric collective startup

## Purpose

Allow two participants on different workers to defer application startup until both have verified the same shared fabric allocation.

## ADDED Requirements

### Requirement: Coordination after binding

The example SHALL offer an opt-in startup barrier after binding. Fabric provisioning, node preparation and ordinary workloads MUST remain independent of peer arrivals.

#### Scenario: Delayed second participant
- **WHEN** only the first participant exists and can use the fabric
- **THEN** its Pod can bind, complete its local checks and wait without starting the application
- **AND** the claim remains ready for the second participant

#### Scenario: Independent startup
- **WHEN** the existing workload runs without the barrier
- **THEN** each eligible consumer can start without a peer or additional permissions

### Requirement: Local evidence for both modes

Each participant MUST complete a local check against its current ready allocation and active backend epoch before its arrival can count.

#### Scenario: Local attachment required
- **WHEN** the mounted identity is absent or belongs to another claim or device
- **THEN** that participant cannot contribute a successful arrival even if the controller reports readiness

#### Scenario: Controller-only fabric
- **WHEN** the allocation skips all node operations and both participants verify the current fabric
- **THEN** both applications can start without a node plugin or a metadata mount

### Requirement: Current membership

Before starting, each participant SHALL observe successful arrivals from exactly the two expected, non-terminating Pods on distinct workers. The participants MUST match the current claim reservations, Pod UIDs, claim UID and allocation epoch.

#### Scenario: Both members arrive
- **WHEN** both local checks succeed for the current pair and allocation
- **THEN** each waiting application can start without waiting for the peer application to become Ready

#### Scenario: Member replacement
- **WHEN** a peer is replaced under the same name before the waiting participant confirms membership
- **THEN** the old Pod's arrival cannot satisfy the new pair
- **AND** the replacement must complete its own check

#### Scenario: Allocation changes
- **WHEN** the claim is recreated or the same claim UID acquires a new epoch
- **THEN** an arrival for the earlier allocation cannot authorize startup

#### Scenario: Invalid membership
- **WHEN** observations include a duplicate, extra reservation, failed peer, terminating Pod, wrong worker placement or incomplete identity
- **THEN** the waiting application remains blocked or the attempt fails

### Requirement: Bounded read-only startup

Once running, the startup checks MUST fail closed within a documented time limit if they cannot verify the pair. Participants MUST have no authority to change shared ownership or publish readiness.

#### Scenario: Missing peer or unavailable API
- **WHEN** the startup deadline expires without sufficient evidence
- **THEN** the waiting attempt fails visibly without launching the application or writing shared state
- **AND** a fresh attempt can succeed after normal cleanup and revalidation

#### Scenario: Restart during the wait
- **WHEN** the controller restarts while one arrival is recorded and the same allocation stays active
- **THEN** the pair can still start once both current arrivals are verified
