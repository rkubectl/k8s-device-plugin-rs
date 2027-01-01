# Design

## Context

Kubernetes reserves the generated claim for a PodGroup. A Pod carries
the group name without a UID. The caller must pin the live UID of its
replica and protect membership, status and binding writes with admission.

## Goals / Non-Goals

Support the template case in #13. Leave directly named Pod claims, node
RPCs, controller ownership transitions and the ordinary validation profile
unchanged. Kubernetes manages group claims and their lifecycle.

## Decisions

Use the typed beta API under the 1.37 schema macro. Discover it before
reading a live group. Match its template alias and generated status to
the active backend owner, verifying the exact controller, claim annotation,
sole reservation and existing slot readiness checks. Never infer a name
from a prefix. Refuse ambiguous evidence.

List Pods once within the namespace. Reuse selection, current parent,
index, phase, service account and alias checks. Compare the entire
observation, including candidate bindings, parent, group and allocation,
before backend changes. Only project bound Pods with resolved claims.
Run the workload claim pattern on a separate gated test control plane.

## Risks / Trade-offs

Pod list permission exposes every Pod in the namespace. Scope RBAC
accordingly. API discovery alone cannot establish gate settings. Require
actual projections on both group and Pod. Repeated reads do not serialize
a backend write. Keep independent revision, epoch and revocation fences.
