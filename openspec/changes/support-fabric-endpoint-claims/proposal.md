# Proposal

## Why

[Issue #10](https://github.com/rkubectl/k8s-device-plugin-rs/issues/10) needs one shared island and a NIC and accelerator per Pod. Today a controller cannot discover those reserved Pods through the fabric policy before binding, and a second writer can overwrite the NIC's binding conditions.

## What Changes

- Add opt-in condition updates and removals by type inside the publisher's existing retry loop ([#14](https://github.com/rkubectl/k8s-device-plugin-rs/issues/14)).
- Allow extra claims explicitly and offer a separate observation of reserved, unbound candidates for planning ([#12](https://github.com/rkubectl/k8s-device-plugin-rs/issues/12)). Preserve default membership and access checks.
- Demonstrate two Pods using one direct fabric claim and separate template-generated local claims. Keep global slot readiness independent of the set of endpoints. Gate binding on confirmed NIC programming.
- Prove recovery when a peer never arrives or a reservation changes. Keep the existing controller-only and required-node paths.

## Capabilities

### New Capabilities

- `device-condition-updates` defines cooperation between writers of distinct condition types.
- `fabric-endpoint-planning` defines candidate discovery and the collective programming example.

### Modified Capabilities

None. Existing consumers retain their current behavior.

## Impact

The controller and fabric crates gain additive APIs and consumer examples. The DRA examples and scheduler tests demonstrate the contract without adding a broker or kubelet dependency to the fabric library. Keep Kubernetes 1.37 as the target, 1.36 schema consumers working and 1.38 compatibility checks running.

[The roadmap](../../../docs/plans/dra-next-adapters.md) tracks wider namespace policy, PodGroup reservations and hardware qualification separately. This change assumes a fixed namespace policy and direct Pod reservations.
