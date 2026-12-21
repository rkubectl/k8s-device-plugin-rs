# One pool, two workload namespaces

Each workload requests a fabric through an ordinary named ResourceClaim.
Pods share the claim within their own namespace. The scheduler picks one
of two exclusive slots in the same pool. No cross-namespace references or
tenant API are needed.

| Deployment | Namespace | ResourceClaim | Expected outcome |
| --- | --- | --- | --- |
| fabric-a | fabric-example | fabric-a | Acquires one slot |
| fabric-b | fabric-second | fabric-a | Acquires the other slot with a separate UID |
| fabric-c | fabric-second | fabric-c | Waits for A's last consumer, then takes its slot at a new epoch |

In [two Kubernetes 1.37.0 runs](../../../../../docs/validation/x6kg-2026-12-21.json)
both modes reassigned A's slot to C at epoch 2 while B kept its Pods
and acquisition. Each run checked the service accounts with 17 authorization
queries. The same native arm64 GNU Linux build ran on both clusters.
These tests used simulated ConfigMap backends. They did not exercise the
musl Dockerfile, a data plane or a production admission policy.

## Access and admission

Use an isolated cluster. The trusted controller reads **every** ResourceClaim
in one cluster-wide list per pass, including configuration for other drivers.
Its claim status patches require both the driver-specific permission and a
RoleBinding in each workload namespace. A node plugin has only `get` on
claims there. Controller-only mode omits the node account and DaemonSet.
Both modes retain the existing slice publisher and named ConfigMap grants.

Before allowing other users, restrict creation and changes of DeviceClasses
and enforce eligibility for the driver at admission. For example, use a
Kubernetes ValidatingAdmissionPolicy and binding to reject requests for
the class outside the two namespaces. Cover ResourceClaims and
ResourceClaimTemplates, including `firstAvailable` alternatives and any
other classes or request paths selecting this driver. The overlays do
not install admission policy. RBAC for the controller cannot stop the
scheduler from assigning capacity to an unauthorized claim. Such an
allocation blocks its slot. The controller leaves its owner and status
untouched while independently safe slots can progress.

To inspect the installed permissions as a cluster administrator, run
these checks against the disposable cluster. Expect `yes`, `yes`, `yes`,
then `no`. The final denial returns a nonzero exit code.

```sh
controller=system:serviceaccount:fabric-system:controller
kubectl auth can-i list resourceclaims.resource.k8s.io --all-namespaces --as="$controller"
for ns in fabric-example fabric-second default; do
  kubectl auth can-i patch resourceclaims.resource.k8s.io --subresource=status \
    -n "$ns" --as="$controller"
done
```

This checks RBAC on the status subresource. The live test also exercises
the driver's ability to publish actual device status on each claim.

## Exercise the handoff

Follow the [two-worker setup](../README.md#run-the-acceptance-test) including
the private kubeconfig, context, image ID and mode. Use a fresh disposable
cluster for each mode. Reserve `fabric-second` in addition to the original
fixture names. Run this test from the workspace root in place of
`multi_instance`.

```sh
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo test --locked -p k8s-device-plugin-dra \
  --example shared_fabric -- --ignored --exact tests::live::multi_namespace --nocapture
```

The test installs the overlays, verifies that C waits through a controller
restart and A scaling to one Pod, then scales A to zero. B must retain its
Pods, UID, device, epoch, Ready time and backend revision. The test also
checks refusal to withdraw before claim deletion, retires the pool and
leaves the idle records for inspection. Dispose of the cluster afterwards.

For manual use, follow the [manual walkthrough](../README.md#manual-walkthrough)
from the `multi` directory on a separate clean cluster. Substitute
`kubectl apply -k "namespaces/$mode"` for installation. Render each workload
with `./workload.sh "$mode" "$id" --multi-namespace`. Use the table above
for all workload commands, including rollouts, scaling and claim inspection.
The rendered file includes a cluster-scoped DeviceClass for the test
administrator to install. Workload authors should receive only the
namespaced resources.

## Retire or roll back

Stop submissions in both namespaces. Keep required workers running during
drain. For manual retirement run these commands from `multi` with the same
private cluster context. Stop on any error.

```bash
set -euo pipefail
kubectl -n fabric-example delete deployment fabric-a --cascade=foreground --timeout=120s
kubectl -n fabric-second delete deployment fabric-b fabric-c --cascade=foreground --timeout=120s
kubectl -n fabric-system delete deployment controller --cascade=foreground --timeout=120s
kubectl -n fabric-example delete resourceclaim fabric-a --timeout=120s
kubectl -n fabric-second delete resourceclaim fabric-a fabric-c --timeout=120s
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo run --locked -p k8s-device-plugin-dra \
  --example shared_fabric -- withdraw --multi-namespace
kubectl get resourceslices --field-selector spec.driver=fabric.example.com
kubectl -n fabric-system get configmap fabric-slot-0 fabric-slot-1 -o yaml
```

Retire under the original namespace policy before changing membership.
Any claim in either dedicated namespace, including pending and terminating
claims, or an allocation elsewhere for this pool prevents withdrawal.
Investigate failed reads, stale owners and conflicts before retrying.
Keep both records until they are Idle and the slices are gone. Use the
[cleanup commands](../README.md#retirement-and-rollback) with
`kubectl delete -k "namespaces/$mode" --ignore-not-found --timeout=120s`.
Install the previous configuration only after cleanup in fresh namespaces.
