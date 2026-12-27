# Design

## Context

The NATS controller compares two observations before a conditional write.
Comparing only accepted public keys would miss changes to reservations
and workload identity.

## Goals / Non-Goals

Keep Kubernetes eligibility reusable across backends and both node modes.
Leave authentication, key uniqueness across slots, revocation ordering,
and conditional backend updates with the caller.

## Decisions

Use an explicit namespace, claim, Pod claim alias, service account and Pod
selection policy. Match exact names or bounded controller indexes before
issuing reads. Reuse the slot readiness check and the caller's backend
snapshot. Project each verified Pod to optional application evidence and
compare observations including the parent, reservations and accepted values.
Keep the projection synchronous so drivers can inspect a Pod without storing
full objects or adding a new async backend interface.

## Risks / Trade-offs

Serial GETs bound concurrent load but scale with reservations (at most 256).
Observations can become stale. Recheck before writes and retain the backend
revision fence. The Kubernetes 1.37 terminal Pod reservation issue still
affects acquisition before the Pending marker.
