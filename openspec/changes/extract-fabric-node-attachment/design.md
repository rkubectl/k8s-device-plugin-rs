# Design

## Context

The shared example checks a resolved claim before exposing CDI metadata.
The controller already verifies the same status marker against its snapshot.

## Goals / Non-Goals

Share verification across drivers and keep worker credentials read-only.
Keep hardware effects, authentication, journaling and revocation with the
driver. Leave allocation and membership reconciliation unchanged.

## Decisions

Select the slot in FabricPool before I/O. Use a single asynchronous read
callback between claim GETs. Check the returned active binding and reuse
the slot readiness predicate. Return the verified evidence for conditional
hardware operations. Keep ClaimPreparer and metadata delivery in their
current layers. Compile an example outside the workspace dependency graph.

## Risks / Trade-offs

The reads cannot lock hardware. Drivers must reject stale epochs at the
point of use and make local setup recoverable. Unprepare carries no epoch
and can only clean up local state. SkipAll still requires verified support.
