# Design

## Context

[Experiment 9rsd](../../../docs/validation/9rsd-2026-12-18.json) proved
placement and exclusivity. The original claim survived deallocation.

## Goals / Non-Goals

Exercise global readiness and kubelet preparation for a named claim with
an exclusive slot. Simulate the backend. Leave hardware fencing, transport,
per-card capacity, custom resources and plugin-free startup for separate work.

## Decisions

Use one trusted namespace and a dedicated driver. Publish the slot once per
island with a binding condition. Reconcile the allocation before binding
without waiting for node callbacks. Let the controller own the device's
conditions and data. Use the claim UID as the simulated instance identity.
Kubernetes [removes device status on deallocation](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/registry/resource/resourceclaim/strategy.go#L331-L381).
Keeping the entire simulated instance there eliminates a second store and
any delayed global delete. A retry for the same UID and slot represents
the same logical instance. A new UID always gets a different identity.

Use the standalone node service with the existing metadata adapter.
Validate current readiness and allocation before returning a prepared
device. Each worker maintains its own journal and read-only CDI mount.
Only kubelet unprepare removes that worker's attachment.

## Risks / Trade-offs

Namespace polling fits a small fixture. Restrict access to the DeviceClass
and protect status writes. The UID is public, carries no authorization
and cannot fence hardware. Real hardware needs durable allocation epochs,
conditional release and a recovery path before the slot can be reused.
