# Spec Delta

## Purpose

Let a driver plan collective NIC programming before Pod binding while preserving independent slot fencing and workload access checks.

## ADDED Requirements

### Requirement: Distinguish planning from access

The default policy SHALL continue to require a bound Pod with a single direct fabric reference. An explicit multi-claim policy SHALL allow other references alongside exactly one unambiguous direct reference to the configured fabric claim and alias. An opt-in planning observation MUST distinguish unbound reservations from bound Pods. A reservation alone MUST NOT authorize attachment, credentials or workload traffic.

#### Scenario: Two claims on an unbound Pod

- **WHEN** a uniquely reserved Pending Pod has a direct fabric claim and a template-generated local claim but no node name
- **THEN** the planning caller can observe its UID, unbound state and claim references with the additional-claims option
- **AND** it remains absent from bound membership until bound and revalidated

#### Scenario: Invalid evidence

- **WHEN** the slot is inactive, the Ready epoch differs, or the fabric allocation includes an extra device
- **THEN** discovery returns no candidates or fails before reading Pods

#### Scenario: Ineligible Pod

- **WHEN** the alias or fabric target is ambiguous, a Pod is terminating, or reservation, service account, namespace, parent or index checks fail
- **THEN** that Pod cannot enter the plan
- **AND** read errors or oversized reservation sets abort the observation

### Requirement: Collective endpoint programming

The reference driver SHALL establish slot readiness independently of member availability. It MUST resolve and revalidate both local allocations before programming the pair, and publish NIC binding success only after confirmation of that exact plan. The driver SHALL leave allocation and binding decisions to Kubernetes.

#### Scenario: Delayed second endpoint

- **WHEN** the first Pod has a NIC and the other endpoint is missing
- **THEN** the slot can be Ready but the first NIC remains unready and its Pod unbound
- **WHEN** both verified NICs are programmed and confirmed
- **THEN** the driver reports their binding conditions, allowing both Pods to bind and node preparation to proceed

#### Scenario: Lost reservation or replacement

- **WHEN** a Pod, reservation, local allocation, endpoint identity or slot epoch changes during programming or a status retry
- **THEN** stale work cannot mark a replacement ready
- **AND** the driver reconciles any partial effects and confirms revocation before reuse, including reacquisition by the same claim UID

#### Scenario: Missing member or interrupted confirmation

- **WHEN** a member fails to arrive within the setup budget or confirmation is lost
- **THEN** no unconfirmed success is published
- **AND** the driver handles timeout, failure or retry from fresh evidence without waiting for node preparation, releasing a live owner or disrupting an independent slot
