# Proposal

## Why

External drivers currently have to reproduce the shared example's claim and
backend checks before attaching a local endpoint. A worker needs read access
to the selected device without authority to change its global owner.

## What Changes

Expose the checks through dra-fabric, use them in the shared worker and
compile an independent example of both deployment modes.

## Capabilities

### New Capabilities

- `fabric-node-attachment` covers read-only verification of a resolved
  allocation and its active epoch before local work.

### Modified Capabilities

None.

## Impact

Keep existing controller APIs, Kubernetes schemas, deployment permissions,
allocation protocol and runtime cleanup. Track implementation in Bead ah13.
