# Spec Delta

## Purpose

Let controllers update access for the current Pods of a shared fabric
without exposing a replacement to stale grants or changing slot ownership.

## ADDED Requirements

### Requirement: Complete pool observation

The controller SHALL base each decision on the complete configured pool,
distinguishing confirmed access, outstanding operations and inactive slots.
An unreadable, malformed or incomplete observation MUST invalidate the
decision. An authoritative observation with zero eligible members is valid.

#### Scenario: A read fails

- **WHEN** a device is missing from the pool observation or a required Pod read fails
- **THEN** the controller issues no membership writes from that observation
- **AND** it retries from fresh evidence without treating the failure as departure

#### Scenario: Authoritative empty membership

- **WHEN** the last Pod loses its reservation while the allocation stays active
- **THEN** the controller requests removal of the last grant
- **AND** the owner, epoch and Ready transition time remain unchanged

### Requirement: Pool-wide access decisions

The library SHALL produce deterministic per-device access changes keyed by
Pod UID. It MUST preserve unchanged grants and exclude every candidate
sharing a backend-defined exclusive identity with another candidate in
the pool. A change of identity for an existing UID counts as replacement.

#### Scenario: Conflict across devices

- **WHEN** eligible Pods on two slots present the same exclusive identity
- **THEN** neither receives that grant and existing conflicting grants are scheduled for removal
- **AND** unrelated valid grants remain intact

#### Scenario: No change

- **WHEN** all confirmed grants match the eligible members regardless of input order
- **THEN** the decision requires no writes and preserves surviving sessions

### Requirement: Confirmed departures before additions

A pass that requests any membership removal MUST issue no additions in
the pool. Additions SHALL require successful allocation reconciliation
and fresh confirmation of every relevant access operation, including
revocation of the departed participants' effective access.

#### Scenario: Replacement and a new peer

- **WHEN** a Pod changes identity or a new Pod takes its name while a peer joins another slot
- **THEN** the first pass retains survivors and requests only removals
- **AND** neither the replacement nor the new peer can join until a later pass verifies revocation

#### Scenario: Blocked grants

- **WHEN** allocation reconciliation reports an error or another active slot awaits confirmation
- **THEN** independently confirmed slots can still drop departed members given complete, stable membership evidence
- **AND** no new access is granted and no outstanding operation is overwritten

### Requirement: Revalidation and conditional writes

Controllers MUST recheck the full membership evidence, backend records
and backend instance before committing a decision. They SHALL discard
stale decisions and condition each write on its observed record identity,
revision, owner and allocation epoch. A backend MUST reject stale operations.

#### Scenario: Same members with different evidence

- **WHEN** the observed parent UID, eligible reservations, backend instance or a peer record changes before the write phase, even if the intended grants are identical
- **THEN** the controller discards the entire decision and reads again

#### Scenario: Same claim reacquires a device

- **WHEN** a delayed operation or acknowledgment refers to an earlier allocation epoch for the same claim UID
- **THEN** it cannot alter the new allocation or satisfy confirmation for it

#### Scenario: Interrupted pass

- **WHEN** a write succeeds but its response is lost, or the controller restarts after a partial update
- **THEN** the controller rereads durable requests and backend confirmations before computing remaining work
- **AND** it neither replays the old decision nor treats a submitted request as proof of revocation

### Requirement: Independent allocation and access lifecycles

Membership reconciliation SHALL operate only on active allocations.
It MUST preserve pre-binding provisioning without waiting for participants,
the initial claim revision check, node policy validation and guarded
release and withdrawal in both deployment modes.

#### Scenario: Binding and release

- **WHEN** an allocation has no participants yet
- **THEN** global provisioning can complete without waiting for Pod startup or local preparation
- **AND** a later allocation release takes precedence over membership changes and requires confirmed revocation before reuse

#### Scenario: Independent backend implementations

- **WHEN** the NATS and simulated hardware controllers exercise the same departure and replacement sequence
- **THEN** both enforce the same access ordering with backend-specific proof of removal
- **AND** required node operations retain local checks while controller-only operation requires verified Kubernetes 1.37 skip support
