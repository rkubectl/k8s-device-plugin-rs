# Proposal

## Why

A retained terminal Pod can repeatedly regain a claim reservation on affected
Kubernetes controllers. Operators need to distinguish a stalled acquisition
from normal membership changes. See [the reproduction](../../../docs/validation/1r51/).

## What Changes

Evaluate immediate conditional marking after a confirmed reservation.
The [live experiment](../../../docs/validation/0yo9-2026-12-27.md)
still exceeded the Job deadline, so retain the current protocol.
Diagnose repeated invalidation before marking and test the safety boundary.

## Capabilities

### New Capabilities

- `fabric-claim-churn` covers contention diagnostics and the distinction
  between membership updates before and after a marker.

### Modified Capabilities

## Impact

The fabric crate uses workspace tracing and parking_lot for process-local
diagnostics. No public API, backend schema, claim format, Kubernetes version
requirement or permissions change. Tracked by Beads 0yo9.
