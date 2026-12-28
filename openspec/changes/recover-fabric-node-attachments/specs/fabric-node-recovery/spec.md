# Spec Delta

## Purpose

Allow a fabric worker to recover local endpoint operations after an
interruption while protecting current attachments and shared ownership.

## ADDED Requirements

### Requirement: Conditional local preparation

A worker SHALL expose a local endpoint only for the requested, currently
Ready allocation on a pool requiring node operations. The device MUST
enforce the binding, owner and allocation epoch at the point of effect.

#### Scenario: Ownership changes after validation

- **WHEN** the worker validates an allocation and a different epoch acquires the device before the attach takes effect
- **THEN** the old operation cannot program the replacement or return a prepared device

#### Scenario: Missing or inconsistent evidence

- **WHEN** the worker cannot verify the allocation or reconcile local evidence with the endpoint
- **THEN** it reports a claim error without granting new access or overwriting the evidence

#### Scenario: Controller-only deployment

- **WHEN** the pool skips all node operations
- **THEN** no worker is required and an attempted local prepare fails before local effects

### Requirement: Recoverable preparation

Repeated or concurrent prepares for the same current allocation on one
worker MUST converge to a single effective attachment with a stable
result. This guarantee SHALL survive cancellation and worker restart.

#### Scenario: Attach interrupted before or after the device commits

- **WHEN** the worker restarts with an uncertain attach outcome and receives a retry
- **THEN** it verifies current authorization and reconciles the observed device state
- **AND** it returns the same endpoint after confirmation without duplicate programming

#### Scenario: Publication fails after attach

- **WHEN** CDI publication fails after the device confirms the local effect
- **THEN** the failed claim receives an error and other claims retain their own results
- **AND** a retry for the same verified allocation can publish metadata without another effective attachment

### Requirement: Local and repeatable detach

Unprepare SHALL affect only the intended attachment on that worker.
It MUST preserve other workers, shared ownership, membership and readiness.
It MUST report success only after local removal is established and
older operations cannot recreate the attachment.

#### Scenario: Independent workers and lost reply

- **WHEN** two workers attach the same claim and one loses a detach response before restarting
- **THEN** retry on that worker confirms removal and repeated cleanup succeeds
- **AND** the other worker retains its endpoint and the global allocation is unchanged

#### Scenario: An interrupted operation finishes late

- **WHEN** a delayed attach or detach completes after the endpoint has been retired or replaced
- **THEN** it cannot restore retired access or remove the replacement, including for a reused claim UID

### Requirement: Ambiguous cleanup

A claim reference alone MUST NOT authorize destructive cleanup when
successive local attachments can share that reference. The worker SHALL
preserve the current endpoint and its metadata until safe removal can be
established independently.

#### Scenario: Same UID acquires a fresh epoch

- **WHEN** unprepare arrives after reacquisition and the worker cannot tell whether the current attachment is safe to remove
- **THEN** it reports a claim error without detaching the new endpoint or permitting metadata cleanup
- **AND** a later retry can complete once trusted evidence establishes that removal is safe

#### Scenario: Stale removal authorization

- **WHEN** permission to remove an endpoint was observed before a replacement attached
- **THEN** the earlier permission cannot authorize cleanup of the replacement
