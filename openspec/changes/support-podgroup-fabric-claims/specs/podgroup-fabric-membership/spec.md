# PodGroup fabric membership

## Purpose

Discover which Pods may participate in one replica's generated shared
fabric without treating a reservation as a grant to every Pod in a group.

## ADDED Requirements

### Requirement: Prove a group allocation

An explicit policy SHALL require a served scheduling.k8s.io/v1beta1
PodGroup, its configured namespace, name and UID, one template entry
and the corresponding generated claim. It SHALL verify the controlling
owner, alias, reservation and active slot including its Ready epoch.

#### Scenario: Replacement or competing reservation

- **WHEN** the group is replaced, deletion starts, a mapping is ambiguous, or the claim is owned by or reserved for a different consumer
- **THEN** the observation supplies no members even if the group name matches

#### Scenario: Default operation

- **WHEN** callers use direct Pod discovery or select 1.36 bindings
- **THEN** they require no scheduling API access or additional gates

### Requirement: Separate planning from access

Discovery SHALL evaluate a complete namespace Pod list against group,
template, resolved claim, service account, selection and live parent.
The bound projection SHALL exclude unscheduled Pods, unresolved claims
and competing attempts. Evidence SHALL distinguish identity changes.

#### Scenario: Two replicas and a waiting member

- **WHEN** replicas use the same template and one Pod is pending without a node
- **THEN** only matching Pods appear for each replica and the waiting Pod can appear only in planning

#### Scenario: Incomplete reads

- **WHEN** discovery or a read fails or the list is truncated
- **THEN** the caller receives an error and no partial observation
