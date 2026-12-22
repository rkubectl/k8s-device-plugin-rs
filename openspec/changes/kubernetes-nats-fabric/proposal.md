# Proposal

## Why

The two-worker example allocates simulated fabric slots, and a separate loopback
test verifies NATS account isolation against mocked claims. We need to show
that actual Pods on different nodes can communicate only through their own
current allocation, including during restart and slot reuse.

## What Changes

- Add an opt-in private Rust example with a TLS-protected Core NATS broker,
  a controller and fixed pairs of participants on distinct workers. Exercise
  both required node operations and controller-only allocation.
- Provision an isolated account per claim UID and acquisition epoch before
  binding. Admit each Pod separately after binding using a locally generated
  NATS user key and its current Kubernetes reservation.
- Verify live request/reply, same-subject isolation, Pod replacement, controller
  restart, capacity exhaustion, confirmed revocation and reassignment across
  two dedicated namespaces.
- Preserve the existing example, local broker tests, public fabric API and
  default runtime dependencies. Keep broker-specific code and permissions
  confined to the opt-in installation.

## Capabilities

### New Capabilities

- `nats-fabric-membership` covers enrollment, authenticated communication and
  revocation for participants in a Kubernetes-allocated fabric.

### Modified Capabilities

None.

## Impact

The private example needs a broker image, TLS setup, scoped RBAC, Rust
participant and controller code, and an opt-in two-worker acceptance test.
Reuse existing DRA ownership and node preparation contracts. The fixture
assumes trusted workload authors and tests software messaging. It adds no
CRD, admission webhook, hardware support or production tenancy guarantee.
