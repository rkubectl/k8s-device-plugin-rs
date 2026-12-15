# Unreleased

## DRA ResourceSlice names

The publisher now uses shorter names such as
`00000-dra.example.com-worker-01-14008a39d2bec005`. The Rust API and the
driver, pool and device identities used by ResourceClaims are unchanged.

Upgrades and rollbacks automatically replace the ResourceSlice objects.
Update scripts or policies that match the old `slice-` prefix or exact names
before rolling out the driver. See the [publisher contract](../../dra/README.md#implementation-and-automation-contract)
for the naming and migration rules.
