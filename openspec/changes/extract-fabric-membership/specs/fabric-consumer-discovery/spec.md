# Spec Delta

## Purpose

Allow fabric controllers to identify current Pod consumers of a ready slot
and recheck the same evidence before changing backend access.

## ADDED Requirements

### Requirement: Scoped Pod discovery

The library SHALL check the configured claim against an active slot and its
Ready epoch before reading a named parent or reserved Pods. It MUST restrict
Pod reads to configured names or indexes, reject oversized reservation sets,
and propagate read errors.

#### Scenario: Ineligible claim

- **WHEN** the claim is absent, replaced or no longer ready
- **THEN** no Pod evidence is accepted and no workload reads are issued

#### Scenario: Current consumer

- **WHEN** a Pod matches its unique reservation, namespace, service account, single direct claim reference, live phase, node and any required parent and index
- **THEN** the driver can project that Pod to evidence keyed by its UID
- **AND** conflicting accepted attempts for one index are excluded

### Requirement: Revalidation before granting access

Membership observations SHALL compare the accepted evidence, parent identity
and eligible reservations. The example MUST recheck observations and backend
records before issuing changes.

#### Scenario: Unchanged keys with changed evidence

- **WHEN** a parent UID or eligible reservation changes without changing the set of keys
- **THEN** the controller discards the stale decision
