# Spec Delta

## Purpose

Allow a shared fabric to serve claimants in changing namespaces while
preserving exclusive allocation, tenant isolation and safe pool retirement.

## ADDED Requirements

### Requirement: Explicit cluster-wide namespace eligibility

An operator SHALL explicitly select all namespaces for the whole pool or
standalone slot. This policy SHALL accept valid namespace names as tenants
without reconfiguration. Existing single-namespace and fixed-set behavior,
permissions and drain rules SHALL remain unchanged.

#### Scenario: A new tenant arrives

- **WHEN** a workload in a newly created namespace receives a valid exclusive allocation under the all-namespaces policy
- **THEN** the controller can reconcile it without a pool drain, namespace enrollment or restart

#### Scenario: Existing dedicated installations

- **WHEN** an installation retains its single namespace or fixed set
- **THEN** its read scope and eligibility remain unchanged and any remaining claim in a dedicated namespace blocks withdrawal

#### Scenario: Ambiguous configuration

- **WHEN** a caller supplies a wildcard or empty namespace, or tries to extend all namespaces with a named namespace
- **THEN** the configuration fails without silently changing scope

### Requirement: Complete occupancy before authorization

The controller SHALL classify one complete cluster-wide claim observation
per all-namespace reconciliation pass before changing any slot. A claim
occupying a device SHALL remain evidence of occupancy even when it cannot
authorize access.

#### Scenario: Visibility is incomplete

- **WHEN** listing is denied, fails, returns a continuation token or contains an allocation whose device identity cannot be determined
- **THEN** the pass fails without a narrower retry, reservation, activation, release or status mutation

#### Scenario: Unsupported or conflicting allocation

- **WHEN** a slot has multiple holders, a terminating holder or an allocation with wrong request, sharing, administrative access, extra devices or incompatible binding or node policy
- **THEN** the controller neither grants access nor treats that slot as free, while independent safe transitions remain possible

#### Scenario: Ambiguous ownership across devices

- **WHEN** a claim UID is present in multiple backend records or a backend read fails
- **THEN** no activation that depends on exclusive ownership proceeds until a fresh complete observation proves it

### Requirement: Tenant identity survives namespace churn

Each controller, worker and backend operation SHALL verify the applicable
namespace, claim name and UID, device identity, allocation and acquisition
epoch. All-namespace eligibility alone SHALL never authorize status writes,
Pod membership, credentials or attachment.

#### Scenario: Equal names in two tenants

- **WHEN** two namespaces each allocate a claim named shared on different slots
- **THEN** status patches target the respective namespace and name with UID and resource version preconditions and each worker accepts only its matching active binding

#### Scenario: Namespace or allocation is recreated

- **WHEN** a namespace and claim name are reused with a new claim UID, or the same claim UID reacquires a device
- **THEN** the old marker, endpoint or delayed operation cannot grant access to or revoke the replacement, and reuse requires confirmed revocation and a fresh epoch

#### Scenario: Untrusted identity or changed worker evidence

- **WHEN** a namespace is missing or invalid, an owner is incomplete, a claim changes allocation between worker reads or the marker differs from the active backend
- **THEN** the affected operation fails closed without substituting a default namespace or attaching a device

#### Scenario: Controller-only provisioning

- **WHEN** a worker receives a preparation request for a slot configured to skip all node operations
- **THEN** the worker refuses attachment even for a Ready claim in an eligible namespace

### Requirement: Pool-specific retirement under an allocation barrier

All-namespace retirement SHALL require a continuously enforced stop on new
allocations and evidence that pending and in-flight work cannot allocate
the pool. The operator SHALL stop competing writers and hold these
conditions through withdrawal. Without that evidence, retirement SHALL
refuse to release residual owners or withdraw inventory.

#### Scenario: A caller uses the dedicated retirement path

- **WHEN** a caller invokes the existing drain or withdrawal methods on an all-namespace slot or pool
- **THEN** the operation fails without mutation and directs the caller to guarded pool retirement

#### Scenario: Unresolved demand

- **WHEN** a pending claim, a generated claim or a scheduler operation may still allocate this pool, even though two lists show no allocations
- **THEN** retirement cannot proceed on those lists alone

#### Scenario: Unrelated work continues

- **WHEN** the barrier is effective and the remaining claims demonstrably cannot consume this pool, including claims for the same pool name under another driver or a different pool of this driver
- **THEN** those claims do not prevent retirement

### Requirement: Independently verified release and withdrawal

Retirement SHALL require a fresh complete cluster-wide claim observation
before conditional release and another after release before withdrawal.
Any allocation matching the driver and pool, including an unknown device,
SHALL block the corresponding phase. Only the dedicated writer's inventory
may be removed after confirmed revocation and fresh idle evidence for
every expected slot.

#### Scenario: A late allocation is discovered

- **WHEN** a matching allocation first appears at the second check, even on a terminating claim or an unrecognized device
- **THEN** withdrawal stops without deleting inventory or restoring an earlier grant

#### Scenario: Evidence is missing or stale

- **WHEN** either list is partial or malformed, the barrier lapses, a record is missing or replaced, a slot remains busy or revocation is unconfirmed
- **THEN** no further retirement mutation proceeds and a retry requires fresh evidence

#### Scenario: Successful retirement

- **WHEN** both observations exclude pool allocations, the barrier still holds and all expected backends independently confirm revocation and idle state
- **THEN** the dedicated writer withdraws its inventory, leaving unrelated claims, other writers and other pools untouched
