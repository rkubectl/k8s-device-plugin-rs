# Design

## Context

Until the epoch marker is stored, identical allocations at two revisions
can hide deallocation and reacquisition. The optional allocation timestamp
can be absent or repeat. A changed reservation list cannot prove continuity.

## Goals / Non-Goals

Evaluate resilience to unrelated writes and make stalls visible. Preserve
a single complete claim list per pass, conditional writes, broker fencing
and ordinary polling. Kubernetes owns terminal Pod reservation cleanup.

## Decisions

Keep one conditional change per slot per pass. Never refresh the revision
of an unmarked reservation. After the marker is present, a new consumer
can change the revision without invalidating the matching epoch.

We tested an optional snapshot method that returned the committed epoch
from the validated ConfigMap response. This allowed an immediate Pending
patch using the original claim UID and resourceVersion. It passed mock
conflict and lost-response tests but could not establish a marker during
sustained churn on v1.37.0. We removed the method and the extra write
path because the additional contract did not solve the observed stall.

Count distinct invalidated epochs per device and claim UID in memory.
Slot clones share the count. Pool construction gives each device its own
history. Release the lock before logging or awaiting any I/O. Warn at
powers of two starting with two. Clear the count on a valid marker,
departure, termination or another holder. Never consult diagnostic state
to authorize a transition.

## Risks / Trade-offs

A stall may reflect metadata edits or actual reacquisition. Logs cannot
prove the upstream bug. Short-lived controller instances can reset counts.
Retain the recommendation to use a fixed claim controller.
