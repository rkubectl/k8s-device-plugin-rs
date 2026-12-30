# Spec Delta

## Purpose

Allow a controller and a node plugin to maintain independent conditions on the same allocated device without losing each other's updates.

## ADDED Requirements

### Requirement: Independent condition types

The publisher SHALL offer explicit upserts and removals keyed by condition type. It MUST preserve all other types, data, network data and unrelated device entries. Existing complete-entry and field-replacement operations SHALL keep their semantics.

#### Scenario: Two cooperating writers

- **WHEN** a controller sets a NIC binding condition and a node updates link status on the same device
- **THEN** both conditions survive in either write order
- **AND** repeating either unchanged operation causes no write

#### Scenario: Remove an owned type

- **WHEN** the controller clears a failure type while retaining a successful binding condition
- **THEN** the link and binding conditions remain intact
- **AND** removing an absent type creates no entry and causes no write

### Requirement: Fresh conditional writes

Every attempt SHALL verify claim UID and current driver, pool, device and share identity, compute changes against the latest status and submit a version-conditional update. Invalid edits SHALL fail before writing. Conflict retries MUST remain bounded.

#### Scenario: Racing updates

- **WHEN** a patch conflicts with a newer link update
- **THEN** a retry preserves that newer condition
- **AND** a changed claim UID or missing target allocation prevents the retry from writing

#### Scenario: Limits and ambiguity

- **WHEN** an edit repeats a type, both sets and removes it, encounters duplicate stored types on the target, or would leave more than eight conditions
- **THEN** the entire edit fails without a partial patch, including on retry
- **AND** replacing one type or removing one and adding another at the limit is valid
