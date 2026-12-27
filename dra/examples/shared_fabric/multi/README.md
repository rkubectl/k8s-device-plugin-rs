# Two independent fabrics on the same workers

This walkthrough uses one workload namespace. For a pool shared between
two namespaces, use the [separate overlays and test](namespaces/README.md).

Use one named ResourceClaim per workload. Each requests one device from
`fabric.example.com`. Kubernetes selects a slot and its Pods share that
allocation. The [workload renderer](workload.sh) reuses the single-slot
templates, giving each pair its own claim, anti-affinity label and, in
node-attached mode, metadata path. The application never selects a device.

The controller publishes both slots in `island-a` under the stable writer
`fabric-multi`, even while occupied. Each [backend](backend.yaml) has its
own UID, counter and revision. The controller can read and update only
those two records. Required node plugins can read them. The controller-only
overlay omits the node service, its account, permissions and mounts.
The [ownership protocol](../../../../dra-fabric/README.md) requires one
active writer and independent capacity. ConfigMaps simulate that capacity.
This example cannot establish physical isolation or test traffic.

The [two Kubernetes 1.37.0 runs](../../../../docs/validation/ff5t-2026-12-21.json)
used the same native arm64 image. In both modes C acquired A's former
slot at epoch 2. B retained its original Pods, epoch, Ready timestamp and
backend revision through the controller restart and handoff. The driver
was built offline for GNU Linux. The musl Dockerfile was outside these runs.

## Run the acceptance test

Use a fresh, disposable Kubernetes 1.37.0 cluster with one tainted control
plane and two clean workers. Keep the fixture's names, driver, namespaces
and worker labels exclusive. Restrict claim submissions to the dedicated
namespace. Follow the [image setup](../README.md#disposable-cluster-walkthrough-with-a-node-plugin)
for `shared-fabric:local` built with the 1.37 schema and `busybox:1.37` on
both workers. Set `KUBECONFIG` to one absolute path to a private kubeconfig
with admin access. Its current context and the control-plane node must
both be named `dra-fab-` followed by ten lowercase hex digits. The workers
must be named `<context>-worker-1` and `<context>-worker-2`. All three nodes
must report arm64 and kubelet v1.37.0.
The test labels both workers and creates cluster-scoped RBAC.

From the workspace root, set `FABRIC_TEST_CONTEXT` explicitly to that
cluster and `FABRIC_IMAGE_ID` to the imported driver's CRI image ID
(`sha256:…` from `crictl images -o json` on each worker). Run once per
cluster. For the second run, use a new cluster with
[`DRAOptionalNodeOperations` enabled](../README.md#controller-only-walkthrough)
on the control plane and both workers, and set `FABRIC_MODE=controller-only`.

```sh
export KUBECONFIG="${KUBECONFIG:?set a private kubeconfig}"
export FABRIC_TEST_CONTEXT="${FABRIC_TEST_CONTEXT:?select the disposable cluster}"
export FABRIC_IMAGE_ID="${FABRIC_IMAGE_ID:?set the driver CRI image ID}"
export FABRIC_MODE="${FABRIC_MODE:-required}"
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo test --locked -p k8s-device-plugin-dra \
  --example shared_fabric -- --ignored --exact tests::live::multi_instance --nocapture
```

The [Rust test](../tests/live.rs) checks the selected context for existing
fixture resources before installation. It bounds rollouts and drain waits
at 120 seconds each. Its scheduler diagnostics target Kubernetes 1.37.0
with two eligible workers. It prints a `FABRIC_REPORT` JSON record on
success. It leaves the stopped fixture and idle records for inspection.
Dispose of the whole cluster afterwards, or follow the cleanup below.

## Manual walkthrough

Use a separate fresh cluster. From this directory choose `mode=required`
or `mode=controller-only` and use the same mode throughout. Set `WORKER_A`
and `WORKER_B` to the two worker names. The private kubeconfig must select
this cluster. Run the following blocks in Bash. Stop on any error.
Create the records exactly once. Never apply them over a live installation.

```bash
set -euo pipefail
mode=${FABRIC_MODE:-required}
kubectl label nodes "${WORKER_A:?}" "${WORKER_B:?}" fabric.example.com/island=a
kubectl create namespace fabric-system --save-config
kubectl create -f backend.yaml
kubectl apply -k "$mode"
kubectl -n fabric-system rollout status deployment/controller --timeout=120s
if [[ $mode == required ]]; then
  kubectl -n fabric-system rollout status daemonset/node --timeout=120s
fi
for id in a b; do ./workload.sh "$mode" "$id" | kubectl apply -f -; done
for id in a b; do
  kubectl -n fabric-example rollout status "deployment/fabric-$id" --timeout=120s
done
kubectl get resourceslices --field-selector spec.driver=fabric.example.com -o yaml
kubectl -n fabric-example get pods -o wide
kubectl -n fabric-example get resourceclaims -o yaml
kubectl -n fabric-system get configmap fabric-slot-0 fabric-slot-1 -o yaml
```

Record A and B's actual assignments. Each pair spans the workers. Each
claim's UID must match its two Pods' fabric ID and its device's Active
owner. In required mode, inspect the logs for the mounted metadata. In
controller-only mode check `skipNodeOperations: ["*"]` on the slice and
each allocation, with no metadata file in the Pods.

```bash
./workload.sh "$mode" c | kubectl apply -f -
kubectl -n fabric-example wait pods -l app=fabric-c \
  --for=condition=PodScheduled=false --timeout=60s
kubectl -n fabric-example describe pods -l app=fabric-c
kubectl -n fabric-system rollout restart deployment/controller
kubectl -n fabric-system rollout status deployment/controller --timeout=120s
kubectl -n fabric-example scale deployment/fabric-a --replicas=1
kubectl -n fabric-example rollout status deployment/fabric-a --timeout=120s
for attempt in {1..60}; do
  count=$(kubectl -n fabric-example get resourceclaim fabric-a --request-timeout=5s \
    -o go-template='{{len .status.reservedFor}}')
  [[ $count == 1 ]] && break
  sleep 2
done
[[ $count == 1 ]]
kubectl -n fabric-example get resourceclaims -o yaml
```

With one reservation left on A, check that C still has no allocation
or ready status. Both of C's Pods should report that the two workers
cannot allocate all claims. A and B retain their epochs through restart
and A's first detach. Now let the last A consumer leave.

```bash
kubectl -n fabric-example scale deployment/fabric-a --replicas=0
kubectl -n fabric-example rollout status deployment/fabric-c --timeout=120s
kubectl -n fabric-example get resourceclaims -o yaml
kubectl -n fabric-example get pods -o wide
kubectl -n fabric-system get configmap fabric-slot-0 fabric-slot-1 -o yaml
```

A's claim should still exist with no allocation. C should hold A's original
slot with a fresh epoch. Compare B's device, epoch, backend resourceVersion,
Ready transition time and both Pod UIDs with the original observation.

## Retirement and rollback

Block new submissions. Keep the node plugins running through drain.
Stop the controller before withdrawing its inventory. Use the same
`--multi` configuration even in controller-only mode.

```bash
kubectl -n fabric-example delete deployment fabric-a fabric-b fabric-c \
  --cascade=foreground --timeout=120s
kubectl -n fabric-system delete deployment controller --cascade=foreground --timeout=120s
kubectl -n fabric-example delete resourceclaim fabric-a fabric-b fabric-c --timeout=120s
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo run --locked -p k8s-device-plugin-dra \
  --example shared_fabric -- withdraw --multi
kubectl get resourceslices --field-selector spec.driver=fabric.example.com
kubectl -n fabric-system get configmap fabric-slot-0 fabric-slot-1 -o yaml
```

Withdrawal refuses remaining claims, incomplete observations and stale
releases. Investigate failures and retry from fresh reads. Preserve both
records until they are Idle and the writer's slices are gone. The automated
test already performs this retirement and checks refusal before claim deletion.

Only after verifying retirement, remove this isolated fixture. To roll
back, install the original matching controller and workers in fresh
namespaces. Never run the two configurations against the same pool.

```bash
kubectl delete deviceclass fabric.example.com --timeout=120s
kubectl delete -f backend.yaml --timeout=120s
kubectl delete -k "$mode" --ignore-not-found --timeout=120s
kubectl label nodes "${WORKER_A:?}" "${WORKER_B:?}" fabric.example.com/island-
```
