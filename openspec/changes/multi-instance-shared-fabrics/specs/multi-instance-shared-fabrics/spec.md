# Multi-instance shared fabrics

## Purpose

Let independent workloads share a pool of exclusive fabric instances while
each workload's Pods use the same instance across eligible workers.

## ADDED Requirements

### Requirement: Complete pool publication

One authoritative publisher SHALL advertise a fixed, nonempty set of unique
devices in one pool. All devices MUST have the same access scope, binding
conditions and node operation policy. Occupancy MUST NOT change the inventory.

#### Scenario: Publish and restart
- **WHEN** the controller publishes two slots and restarts with the same configuration in a different order
- **THEN** each slot appears exactly once in the pool with the original access policy
- **AND** unchanged inventory retains its slice identities and generation

#### Scenario: Invalid configuration
- **WHEN** configuration is empty, repeats a device, aliases backend records or mixes incompatible slot settings
- **THEN** startup fails before publishing, pruning or modifying ownership

#### Scenario: Single-slot compatibility
- **WHEN** an existing installation uses its original single-slot configuration
- **THEN** its public API, inventory, backend record, claim identity and optional two-Pod startup behavior remain compatible

### Requirement: Scheduler-selected exclusive capacity

Each workload SHALL request one device through a named claim without choosing
a slot. Only Kubernetes assigns the device. All consumers of that claim MUST
share its allocation. Different allocated claims MUST occupy distinct slots.

#### Scenario: Two workloads span the same workers
- **WHEN** two workloads each start two Pods on separate eligible workers with one claim per workload
- **THEN** both workloads can run concurrently on the same two workers
- **AND** each pair shares its claim UID as fabric ID and the two workloads have different devices and IDs

#### Scenario: A waiting workload takes the released slot
- **GIVEN** A and B occupy both slots and C has eligible consumers
- **WHEN** one of A's two consumers leaves
- **THEN** A retains its allocation and C stays unallocated with no ready fabric
- **WHEN** A's last consumer leaves and Kubernetes clears its allocation while its claim still exists
- **THEN** C can acquire A's former device with a fresh epoch
- **AND** B keeps its device, epoch, readiness transition time and running consumers throughout

### Requirement: Independent ownership and recovery

Each slot MUST fence ownership changes by device, claim identity, allocation
epoch and observed revision. Readiness SHALL require the matching active
backend. A failure confined to one slot MUST NOT revoke another slot,
rewrite its readiness or prevent independent reconciliation on valid evidence.

#### Scenario: A failed activation does not stop its peer
- **WHEN** one allocated slot repeatedly fails activation before committing and another has a valid acquisition
- **THEN** the first stays unready and the second can become ready
- **AND** a retry after recovery can finish the first acquisition without reactivating the second

#### Scenario: Late work and restart
- **WHEN** an earlier activation, readiness update or release completes after a slot has changed owners
- **THEN** neither the replacement nor the neighboring owner changes
- **AND** after restart a lost response is resolved from durable state without repeating a committed transition

#### Scenario: A claim moves between slots
- **WHEN** the same claim UID is reallocated to a different device between polls
- **THEN** its old marker and epoch cannot authorize attachment on the new device
- **AND** the old acquisition must be revoked before activating the new one with a fresh epoch

#### Scenario: Uncertain occupancy
- **WHEN** the claim list is incomplete or an allocation cannot be attributed safely
- **THEN** no affected slot is released, activated or reported ready on that evidence
- **AND** conflicting owners block the identified device and a terminating allocated claim continues to occupy it

### Requirement: Mode-specific access

Node-attached consumers MUST verify the exact allocated device, claim UID
and active epoch before exposing local metadata. Controller-only pools MUST
require verified wildcard skip support on each device and allocation.

#### Scenario: Worker verifies the selected slot
- **WHEN** one worker prepares both workloads
- **THEN** each receives metadata for its own claim and device only
- **AND** an unknown device, swapped backend or stale epoch fails preparation for the affected claim
- **AND** local cleanup for one UID cannot remove another UID's files or release any global slot

#### Scenario: Controller-only deployment
- **WHEN** both devices and their allocations retain the wildcard skip policy
- **THEN** the capacity and recovery scenarios work without node plugins or CDI mounts
- **AND** unsupported publication or a missing allocation policy fails closed without switching modes

### Requirement: Guarded pool retirement

With submissions and publication stopped, withdrawal MUST establish a
complete drain of the dedicated claim namespace and verify every configured
backend is idle before removing the writer's inventory.

#### Scenario: Unsafe withdrawal
- **WHEN** a claim remains, a list is partial, a backend cannot be verified or a conditional release fails
- **THEN** withdrawal leaves the pool published for investigation or retry

#### Scenario: Successful retirement
- **WHEN** all claims are gone and residual acquisitions have been conditionally released and verified idle
- **THEN** withdrawal removes the pool's owned slices and leaves foreign inventory untouched
