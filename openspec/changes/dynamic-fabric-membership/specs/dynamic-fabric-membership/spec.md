# Spec Delta

## Purpose

Allow Pods in a StatefulSet or an opt-in Indexed Job to join and leave a
shared DRA fabric as Kubernetes changes the workload's consumers.

## ADDED Requirements

### Requirement: Reservation discovery with scoped reads
The controller SHALL use one cluster-wide claim list per pool pass and
consider only Pod reservations of the configured named claim in each
allowed namespace. It MUST restrict claim status writes to those namespaces.

#### Scenario: StatefulSet discovery
- **WHEN** the dynamic example runs without the Job option
- **THEN** the controller can get the named StatefulSet and its three permitted ordinal Pod names
- **AND** it cannot get arbitrary workload Pods or discover Job Pods

#### Scenario: Generated names
- **WHEN** the operator enables the Job option
- **THEN** the additional Pod GET permission applies only in the dedicated Job namespace
- **AND** the controller gets only reserved candidate names there and reads only the configured Job
- **AND** neither installation grants Pod list, watch, mutation or Secret access

#### Scenario: Existing installation
- **WHEN** the original fixed-pair example is installed
- **THEN** its named Pod permissions, two-member limit and enrollment behavior remain unchanged

### Requirement: Current consumer identity
The fabric SHALL grant access only to a bound, live Pod with a matching
reservation, service account, direct claim reference, current controlling
workload UID and successful public arrival for the active claim UID and
epoch. Each Pod MUST prove possession of its key over authenticated TLS.

#### Scenario: Both node modes
- **WHEN** a reserved Pod initializes against a Ready allocation
- **THEN** required mode verifies matching CDI metadata and controller-only mode verifies the skip policy without a node plugin
- **AND** only init can read the named claim and the application has no API token
- **AND** the private key stays inside that Pod

#### Scenario: Stale or ambiguous evidence
- **WHEN** a Pod or parent is terminating, terminal, replaced or missing, the reservation UID differs, the index is ambiguous, or a key is duplicated
- **THEN** the affected identities receive no new access and confirmed departures are revoked
- **AND** an incomplete read or changed observation cannot authorize a grant

### Requirement: Membership changes preserve acquisition identity
The fabric MUST confirm removal of departed keys and their sessions
before granting access to replacements. Membership changes alone SHALL
preserve the claim owner, allocation epoch, Ready transition time and
surviving connections.

#### Scenario: StatefulSet scales and replaces an ordinal
- **WHEN** the StatefulSet scales from two to three replicas, returns to two and replaces a Pod under the same name
- **THEN** each confirmed grant set contains exactly the current eligible Pod UIDs and keys
- **AND** the old key cannot reconnect and the replacement requires a fresh key
- **AND** a controller restart leaves confirmed survivors connected

#### Scenario: Delayed broker confirmation
- **WHEN** the broker is unavailable or evidence refers to an older process, operation, record, owner, epoch or member set
- **THEN** the controller withholds dependent additions and slot reuse until a matching confirmation arrives

#### Scenario: Scale to zero
- **WHEN** the last consumer departs but the claim stays allocated
- **THEN** the account has zero authorized participants and the allocation keeps its epoch
- **AND** after actual deallocation, reuse requires confirmed revocation and a new epoch even for the same claim UID

### Requirement: Workload progress is separate from binding
The fabric SHALL allow binding after empty-account activation. StatefulSet
application readiness MUST require a recent exchange with another Pod on
another worker within the same account. Job success MUST require a finite
cross-worker exchange.

#### Scenario: Lone replica
- **WHEN** only one replica is enrolled
- **THEN** the claim can be Ready while the application remains unready
- **AND** adding a second replica permits both to become ready without a startup deadlock

#### Scenario: Same subjects in separate namespaces
- **WHEN** two workloads use the same claim name and messaging subject in different namespaces
- **THEN** neither can satisfy the other's challenge and self-replies cannot establish readiness
- **AND** losing all remote peers causes application readiness to expire

#### Scenario: Indexed Job retry and completion
- **WHEN** a Job attempt fails before the requester receives a valid response
- **THEN** a retry must enroll under its new Pod UID and key even if it reuses the completion index
- **AND** a valid response lets the Job complete and retire its responder without waiting for an exited peer
- **AND** missing replies result in bounded failure and completed or failed Pods lose access
