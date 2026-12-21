# Proposal

## Why

One cluster-wide fabric pool currently assumes a dedicated workload namespace.
Two teams should be able to request the same DeviceClass and even reuse the
same claim name without sharing an allocation or receiving each other's status.

## What Changes

- Keep the existing namespaced API and permissions as the default. Add an
  opt-in set of permitted workload namespaces for a slot or pool.
- Observe all namespaces in one complete list in that mode. Authorize each
  allocation before any reservation, status change, activation or attachment.
- Stop unsafe transitions on ambiguous or unauthorized occupancy. Keep other
  independent slots available and guard retirement against late arrivals.
- Exercise both node-attached and controller-only deployment with two
  namespaces, identical claim names, capacity exhaustion and release.

## Capabilities

### New Capabilities

- `fabric-namespace-ownership` covers claim discovery, authorization, identity,
  status, attachment and safe withdrawal across workload namespaces.

### Modified Capabilities

## Impact

Changes affect `dra-fabric`, the shared fabric example, its verification and
opt-in RBAC. Only the opt-in controller needs cluster-wide claim listing.
Admission must restrict who can request the class. No new broker dependency,
backend record format, kubelet protocol or physical isolation guarantee.
