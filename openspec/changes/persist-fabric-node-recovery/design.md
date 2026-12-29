# Design

## Context

The example already fences by allocation epoch, node, claim identity, local
generation and phase. The hook runs before metadata publication. A crash
there can leave an endpoint without a CDI file.

## Goals / Non-Goals

Demonstrate process recovery using the existing worker and device checks.
Preserve the read-only claim path, SkipAll behavior and separate controller
authority. Hardware qualification and production storage are outside scope.

## Decisions

- Retain the simulator as the device authority. Persist the entire small device
  under a single lock. Read the latest state for each command. A synchronized
  temporary file, atomic replacement and directory sync commit each change.
  Provision only a new private directory. Never recreate lost state on reopen.
- Record the programmed generation independently from the operation phase.
  Commit intent before programming. Resume from the observed effect, recheck
  grant and generation and acknowledge only the correct result. Preserve
  generation tombstones and used epochs. Revocation and local drain remain
  independent. Keep the memory path for deterministic cancellation tests.
- Validate a versioned, checksummed snapshot and its identities and phase
  invariants. Offload blocking storage operations from the async worker.
- Exit a child process without running destructors at each durable boundary.
  Reopen the device from another process and retry through the worker.

## Risks / Trade-offs

Full snapshots suit a small trusted simulator. The checksum detects accidental
damage. Authentication, malicious rollback, device replacement, distributed
locking and power-loss qualification require backend-specific guarantees.
