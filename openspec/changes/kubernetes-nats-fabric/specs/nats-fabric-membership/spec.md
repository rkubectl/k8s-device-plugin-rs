# Spec Delta

## Purpose

Give Pods on different Kubernetes workers a private Core NATS messaging
account for the lifetime of one DRA fabric acquisition.

## ADDED Requirements

### Requirement: Account readiness before binding
The opt-in example SHALL provision one isolated account per slot, claim UID
and acquisition epoch. It MUST confirm provisioning before reporting the
allocation Ready. Binding MUST be independent of participant startup.

#### Scenario: New allocation
- **WHEN** an eligible named claim acquires a slot and no Pod has started
- **THEN** the broker can confirm an account with no enrolled participants
- **AND** the controller can report Ready without waiting for Pod binding or node preparation

#### Scenario: Unconfirmed operation
- **WHEN** the broker is unavailable or the confirmation refers to a previous request, broker instance or epoch
- **THEN** the controller withholds new readiness and slot reuse until it has fresh matching evidence

### Requirement: Per-Pod enrollment
The example SHALL authorize only the current reserved Pod in a permitted
namespace for its exact ready allocation. Each participant MUST prove
possession of its own private key. Enrollment MUST work with required node
operations and with controller-only allocation.

#### Scenario: Bound participants
- **WHEN** a current participant presents its public identity after binding
- **THEN** the controller checks the Pod UID, reservation, namespace, claim name and UID, allocation, node policy and active epoch before granting access
- **AND** required mode verifies the matching mounted device identity while controller-only mode requires no node plugin or mount

#### Scenario: Invalid membership
- **WHEN** the public identity is malformed, duplicated, from a previous Pod or epoch, outside the permitted namespaces or missing a matching reservation
- **THEN** that identity receives no new grant and the participant cannot report application readiness

#### Scenario: Replacement
- **WHEN** a participant terminates or loses its reservation and another Pod takes its name
- **THEN** the old key loses access and its sessions close before the replacement can join
- **AND** the replacement must enroll with its own UID and fresh key

### Requirement: Protected credentials and transport
Participants MUST authenticate the broker over TLS. Participant private
keys MUST remain inside their originating Pod. Applications MUST have no
Kubernetes API credentials. The example SHALL keep private keys and bearer
tokens out of claim data, Pod status, ConfigMaps, CDI, arguments, logs and
test reports.

#### Scenario: Invalid transport or credentials
- **WHEN** a client attempts plaintext access, uses an untrusted certificate or wrong server identity, or lacks an authorized private key
- **THEN** it cannot exchange application messages and no insecure fallback is attempted

#### Scenario: Scoped access
- **WHEN** permissions are checked for the workload, controller, node and broker identities
- **THEN** none needs Secret API access or permission to mutate Pods
- **AND** participant API reads are limited to their own named claim and the controller can patch claim status only in the permitted namespaces

### Requirement: Cross-node messaging isolation
Each pair SHALL exchange request and reply messages across distinct workers.
Two acquisitions MUST be able to use identical subjects and claim names in
different namespaces without receiving each other's traffic.

#### Scenario: Same subject on two accounts
- **WHEN** both pairs use the same subject and distinct request values
- **THEN** each receives only replies from its own peer
- **AND** with a responder present only on the other account a request returns no responders

#### Scenario: Controller restart
- **WHEN** the scheduling controller restarts while both acquisitions are healthy
- **THEN** their owners, epochs, Ready transition times and connected participant sessions remain stable and messaging continues

### Requirement: Confirmed revocation before reuse
The controller MUST retain ownership until the broker confirms removal of
the old account and its sessions. Stale operations MUST leave later
acquisitions intact. Withdrawal MUST require a fresh drain check and
verified absence of fabric accounts.

#### Scenario: Saturated pool
- **WHEN** two slots are occupied and a third pair waits for capacity
- **THEN** the third pair has no usable account while both allocations remain
- **AND** after the last consumer of one leaves, the waiting pair can use that slot only under a fresh epoch after confirmed revocation
- **AND** the other pair retains its connections and continues messaging

#### Scenario: Reacquisition and delayed work
- **WHEN** the same claim UID reacquires a device after deallocation
- **THEN** the prior key cannot reconnect and a delayed grant or removal from the old epoch cannot affect the new account

#### Scenario: Interrupted retirement
- **WHEN** a release is unconfirmed, a claim remains in a dedicated namespace or an allocation elsewhere references the pool
- **THEN** withdrawal preserves inventory and durable records for retry
- **AND** after a verified drain and revocation the example can withdraw the inventory and remove the fixture
