# Spec Delta

## Purpose

Allow workloads in separate namespaces to use the same fixed fabric pool while
keeping allocation ownership, readiness and retirement independent.

## ADDED Requirements

### Requirement: Explicit namespace policy

The driver SHALL retain single-namespace behavior by default. Multi-namespace
operation SHALL require an explicit nonempty set of permitted namespaces.
A controller SHALL observe all namespaces in one complete list in that mode.

#### Scenario: Existing installation

- **WHEN** the operator uses the existing constructor and namespaced role
- **THEN** all claim reads and status updates stay in the configured namespace

#### Scenario: Incomplete observation

- **WHEN** the all-namespace list fails, is partial or cannot identify an allocated device
- **THEN** the pass fails without changing owners, claim status or retiring inventory

### Requirement: Namespace-bound ownership

The driver SHALL match an owner by namespace, name and UID, validate its
acquisition epoch and limit status writes and preparation to permitted claims.

#### Scenario: Equal names

- **WHEN** two permitted namespaces each have a claim named shared on a different slot
- **THEN** each receives its own conditional status updates and only its own
  current allocation can authorize node attachment

#### Scenario: Unauthorized occupancy

- **WHEN** a claim from an unapproved namespace is allocated a managed device
- **THEN** the driver rejects that allocation without patching it, releasing an
  existing owner or activating the device, and independently safe peers may progress

#### Scenario: Reuse after capacity exhaustion

- **WHEN** a third workload waits while both slots are occupied and one owner releases
- **THEN** a new allocation can use the released slot only after revocation
  and with a fresh epoch, preserving the other owner's identity and readiness

### Requirement: Guarded retirement

Retirement SHALL require a complete fresh observation before release and
again before deletion, and every backend must be verified idle.

#### Scenario: Unrelated claims

- **WHEN** claims outside the allowed namespaces use unrelated devices
- **THEN** they do not prevent retirement of a drained pool

#### Scenario: Late or foreign allocation

- **WHEN** a claim remains in a dedicated workload namespace or an allocation
  anywhere references this pool during either check
- **THEN** the controller refuses withdrawal and retains inventory
