# Cluster-wide ResourceSlice publication

## Purpose

Let one publisher advertise a pool reachable from multiple nodes while keeping
every other publisher's inventory safe during reconciliation and withdrawal.

## ADDED Requirements

### Requirement: Explicit multi-node access

A publisher SHALL apply one explicit access choice to every slice in its
snapshot. Cluster publication MUST work without a Node lookup, Node owner
reference, kubelet registration or node service.

#### Scenario: All nodes can access one exclusive slot
- **WHEN** a publisher advertises one slot with all-node access
- **THEN** the pool contains that device once with `allNodes: true`
- **AND** the slice omits `nodeName`, `nodeSelector` and `perDeviceNodeSelection`

#### Scenario: One island spans multiple slices
- **WHEN** a pool with one selector term spans two slices
- **THEN** both slices carry the same `nodeSelector` and omit all other node selection fields

#### Scenario: Invalid selector shape
- **WHEN** the selector has zero or multiple terms
- **THEN** publication fails before any write or cleanup and never falls back to all nodes

### Requirement: Explicit authority over inventory

The publisher MUST limit mutations to its driver and stable publisher identity
and MUST reject conflicting ownership of a desired pool or object name.
Changing the set of reachable nodes SHALL confer no new cleanup authority.

#### Scenario: Foreign objects in a broad list
- **GIVEN** a list includes node-local slices, another driver's slices, unmarked slices and another publisher's pools
- **WHEN** the publisher withdraws its inventory
- **THEN** it deletes only its own non-node-local slices even if the server ignored list filters

#### Scenario: Conflicting pool or name
- **WHEN** a foreign slice occupies a desired driver and pool pair or a target object name
- **THEN** the publisher reports the conflict and neither adopts the object nor prunes the affected pool
- **AND** independent valid pools can still converge

### Requirement: Recoverable pool updates

The publisher SHALL preserve stable slice identities across restarts, advance
generation on changes to access or inventory, and verify the stored result
before pruning surplus slices. Concurrent changes MUST prevent stale writes.

#### Scenario: Restart and change access
- **GIVEN** a complete pool and a restarted publisher with the same identity and snapshot
- **WHEN** it reconciles and then narrows access from all nodes to a selector
- **THEN** the first pass performs no writes
- **AND** the second produces one higher generation with matching access and total slice count on all slices

#### Scenario: Incomplete publication
- **WHEN** a write fails or the server changes the requested access
- **THEN** the publisher reports failure and retains surplus slices for that pool
- **AND** a successful retry completes a consistent generation before pruning

#### Scenario: Another writer changes a listed object
- **WHEN** a slice changes or is recreated between listing and replacement or deletion
- **THEN** the stale operation cannot overwrite or remove the newer object
- **AND** a conflict requires a fresh ownership check before another attempt

#### Scenario: Empty pool and withdrawal
- **WHEN** a pool remains present with no devices or counters
- **THEN** one empty slice remains with the requested access
- **AND** a later authoritative snapshot omitting that pool withdraws its owned slices

### Requirement: Existing node publication remains compatible

Node publishers SHALL retain their current naming, Node ownership, access,
readiness and cleanup behavior.

#### Scenario: Both modes use the same driver with distinct pools
- **WHEN** the node plugin republishes its inventory after a Node UID change
- **THEN** it repairs its Node owner reference and retains its slice names and `nodeName`
- **AND** it leaves the cluster publisher's slices untouched
