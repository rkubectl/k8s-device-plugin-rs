# Proposal

## Why

A worker can disconnect with a programmed endpoint and intact CDI files.
The current node simulator replaces the owner directly, so consumers cannot
observe whether the previous path stopped working before reuse.

## What Changes

- Expose simulated effective access independently of local attachment records.
- Require the device to confirm revocation of the exact old allocation
  before a controller can activate the next one.
- Exercise delayed effects, controller reconstruction, offline workers,
  stale cleanup and same-UID reacquisition in the reference example.
- Run the transfer with required node operations and with controller-only
  provisioning on the 1.37 schema.

## Capabilities

### New Capabilities

- `fabric-access-revocation` covers observable exclusion across allocation transfers.

### Modified Capabilities

None. Preserve the existing allocation fences, membership removal barrier
and conditional node cleanup.

## Impact

Bead `4ipd` covers the fabric node simulator, examples, tests and guidance.
No library API, cluster permissions, hardware dependencies or release changes.
