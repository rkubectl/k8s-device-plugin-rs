# Changing tenants on a two-slot fabric

Use a fresh, isolated Kubernetes 1.37.0 cluster. This fixture allows any
namespace to receive a slot. Controller, worker and retirement Job all use
`--all-namespaces`. The [fixed pair](../namespaces/README.md) and the
single-namespace deployments keep their original permissions and drains.

## Run both modes

Follow the [runner prerequisites](../../README.md#repeatable-two-worker-test).
Use a native linux/arm64 archive containing this revision of the example,
a native arm64 host with Rosetta disabled, Cargo, kubectl and Mike Farah
yq v4. From the workspace root run these serially.

```sh
python3 dra/hack/validate-shared-fabric.py --kubernetes-version v1.37.0 \
  --all-namespaces target/fabric.tar
python3 dra/hack/validate-shared-fabric.py --kubernetes-version v1.37.0 \
  --all-namespaces --controller-only target/fabric.tar
```

The runner creates and removes a private profile per run. The
[acceptance test](../../tests/live/tenants.rs) starts A before creating
B's namespace. Both claims are named `fabric-a`. Two Pods per claim run
on separate workers. Recreating B's namespace must change the claim UID
and allocation epoch while preserving A, the controller and the inventory.
Required workers verify mounted metadata. Controller-only mode omits the
node service and checks that the mount is absent.

## Permissions and isolation

The controller can list full claims cluster-wide and patch claim status.
Kubernetes also requires the driver-specific patch grant. Only required
workers receive cluster-wide claim get. The retirement account can list
claims, read and update the two simulated records, read the named admission
objects, and list and delete slices. It cannot edit claim status. Keep
`fabric-system`, the Job and its inputs restricted to trusted operators.
The cluster grants expose sensitive configuration. Enforce driver and
writer ownership for slice changes and status updates in production.

Restrict who can create DeviceClasses and workloads. Apply admission and
per-class ResourceQuota to tenants, including generated claims and alternate
requests. Namespace eligibility never conveys another tenant's identity.
The ConfigMaps simulate atomic access revocation. They provide no traffic
isolation. Operators must verify effective revocation on a real backend.

## Retire or change policies

The [allocation barrier](barrier.yaml) is installed separately, only during
retirement. The disposable cluster has one API server and a single test
operator controlling all submissions. The test stops the publisher and
controller, drains both workloads and waits for deallocation. It installs
a fail-closed admission policy and binding on ResourceClaim status updates,
then verifies a server dry run of an allocation is denied by that rule.
It deletes both old claims, fencing requests for those UIDs, and checks
the only remaining claim has no demand. No workload can generate more.

The operator pins both verified resource versions in the Job's input.
The [Job](retire.yaml) rechecks them before release of each slot and before
withdrawal. A changed or missing object stops progress. The library checks
all allocations twice and the reader pins ConfigMap UIDs across the
conditional releases and fresh Idle observations. The test verifies the
unrelated claim survives, the writer's slice disappears, both slots are
Idle and the barrier remains in place.

These checks assume trusted inputs and uninterrupted enforcement. A
resource version cannot prove admission is enabled. On a real deployment
cover every API server and allocator, drain earlier writes, account for
pending and generated work, and hold exclusion until removal is confirmed.
If any step fails, preserve the barrier and inspect claims, actual grants,
backend identities and inventory. Recover under the old policy from fresh
reads. Never reset the backend or reapply an earlier grant.

To migrate or roll back, retire under the existing policy first. Dedicated
namespaces must be empty. Install the new admission and RBAC rules and
configure the same policy everywhere before republishing. Verify the
stored inventory before admitting work again.
