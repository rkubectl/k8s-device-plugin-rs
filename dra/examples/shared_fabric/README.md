# Shared fabric example

[One named claim](workload.yaml) gives two Pods on different workers the
same simulated fabric ID. The controller advertises one exclusive slot
accessible to nodes labelled `fabric.example.com/island=a`. A second claim
must wait until Kubernetes releases that slot.

The example exposes a read-only identity file. It supplies no network
interface, traffic isolation, card capacity accounting or credentials.
Treat the ID as public. Use only a disposable, trusted test cluster.

## How it works

1. The [controller](main.rs) publishes one copy of `island-a/slot-0` with
   paired success and failure conditions and no node binding. Every two
   seconds it lists claims in `fabric-example`. It accepts a single exclusive
   result for this driver, pool, device and request `fabric`. The fixture
   assumes no other users of this driver in the cluster.
2. Provisioning consists of writing the claim UID to device status
   `data.fabricID` with `Ready=True` and `Failed=False`. The controller owns
   that device's data and conditions. It skips ready instances and uses
   the status publisher's UID, allocation and resourceVersion checks for
   writes. No Pod needs to bind before this step.
3. On each worker the [node service](node.rs) resolves the claim and checks
   the current UID, allocation, ID and conditions again. The existing
   [metadata adapter](../../../docs/dra-container-metadata.md) mounts the
   UID as `metadata.uid` in the container. Restart reuses the local journal.
   Unprepare cleans up only this worker's files for that UID.
4. [Kubernetes clears device status on deallocation](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/registry/resource/resourceclaim/strategy.go#L331-L381).
   The [scheduling experiment](../../../docs/validation/9rsd-2026-12-18.json)
   showed that the old claim can survive slot reassignment. Keeping all
   simulated global state on the claim avoids a deferred slot-wide delete.
   Reallocation of the same UID represents the same logical fabric. A real
   backend must distinguish allocation epochs, revoke old access and
   condition hardware release on the current owner before allowing reuse.

## Offline verification

From the workspace root, run the same command with 1.36 and 1.37.

```sh
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo test --locked -p k8s-device-plugin-dra --example shared_fabric
```

The tests exercise the publisher, controller status patches, prepare and
unprepare handlers and independent temporary CDI stores with a mock API.
They cover conflicts, restart, stale detach, invalid readiness and refusal
to withdraw with outstanding claims.

## Repeatable two-worker test

Run [validate-shared-fabric.py](../../hack/validate-shared-fabric.py) on
native arm64 macOS with Python 3, a compatible `kubectl`, Apple Container
1.8.0 and the native `cluster-versioned` helper. The test needs an idle
runtime, 7 GiB for three VMs, and registry access for the node image and
`busybox:1.37`. Provide a trusted linux/arm64 OCI archive tagged
`docker.io/library/shared-fabric:local`. For example, export an existing
image from the workspace root and run the test.

```sh
mkdir -p target
container image save --platform linux/arm64 -o target/fabric.tar docker.io/library/shared-fabric:local
python3 dra/hack/validate-shared-fabric.py --kubernetes-version v1.36.4 target/fabric.tar
```

Use `--kubernetes-version v1.37.0` for the other supported server.
The runner creates a random profile with a private kubeconfig, verifies
native workers with Rosetta disabled and imports the archive directly into
each worker. It checks binding while the controller is stopped, mounted
IDs, restart stability, contention, independent detach, slot reuse, late
claim deletion and guarded withdrawal. It writes progress to stderr and
a JSON summary to stdout after profile removal.

After a test failure the runner also deletes its verified profile. If
creation fails or profile ownership becomes uncertain, inspect the printed
profile name with `container cluster ls` and `container cluster-versioned list`
before any manual cleanup. The VM-free guard tests run in CI and locally
with `python3 dra/hack/test-validate-shared-fabric.py`.

## Live validation

The [automated runs on Kubernetes v1.36.4 and v1.37.0](../../../docs/validation/c59t-2026-12-18.json)
used the same arm64 GNU image built with the 1.36 schema. The v1.38.0
`kubectl` client exceeded the supported one-minor skew for v1.36.4.
The musl Dockerfile below was outside these runs.

On both versions, two Pods on different workers read the same fabric ID
and kept their attachments across controller and node plugin restarts.
The waiting Pod acquired the slot with a new ID after the last original
consumer exited, while the old claim still existed. See the
[original v1.37.0 test sequence](../../../docs/dra-design.md#shared-fabric-attachment-on-kubernetes-1370)
and [its results](../../../docs/validation/5gmb-2026-12-18.json).

## Disposable cluster walkthrough

Use Kubernetes 1.36 or 1.37 with device binding conditions, claim device
status and CDI enabled. Start with two clean workers and dedicated names
and labels. The fixture reserves the `fabric.example.com` driver and class,
`fabric-system` and `fabric-example` namespaces and the cluster roles in
[access.yaml](k8s/access.yaml). Do not deploy into existing namespaces.
Keep the driver and its service accounts separate from workload authors.

The controller needs cluster-wide slice publication, driver-specific
`arbitrary-node:patch`, and namespaced claim reads and status patches.
Node processes only read claims in the workload namespace and require
trusted writable host mounts for kubelet and CDI. The fixture grants broad
slice permissions. Restrict slice writes and class use through admission
before considering a shared cluster. Keep `maxSurge: 0` for node updates.
The socket probe omits `--ready` because inventory belongs to the controller.

Build the validation image from the workspace root and load
`shared-fabric:local` onto every scheduling node. The driver image policy
is `Never`. Make `busybox:1.37` available for the participants. Set
`KUBECONFIG` to the isolated cluster's private kubeconfig and set
`WORKER_A` and `WORKER_B` to its two worker names.

```sh
container build -f dra/Dockerfile --build-arg DRA_EXAMPLE=shared_fabric -t shared-fabric:local .
# Load the image with the cluster provider before applying the fixture.
cd dra/examples/shared_fabric
kubectl label nodes "${WORKER_A:?}" "${WORKER_B:?}" fabric.example.com/island=a
kubectl apply -k k8s
kubectl -n fabric-system rollout status deployment/controller --timeout=120s
kubectl -n fabric-system rollout status daemonset/node --timeout=120s
kubectl get resourceslices --field-selector spec.driver=fabric.example.com -o yaml
kubectl apply -f workload.yaml
kubectl -n fabric-example rollout status deployment/participants --timeout=120s
kubectl -n fabric-example get pods -o wide
kubectl -n fabric-example get resourceclaim shared -o yaml
kubectl -n fabric-example logs -l app=fabric-participant --prefix
```

Check for one slice with both binding conditions, two distinct hostnames,
two Pod UIDs in `reservedFor` and the same claim UID in status and both
logs. Scale the workload down to one replica to check independent detach.

## Retirement

Stop new submissions. Drain consumers before removing their claim or
stopping node services. Stop the sole controller, then run withdrawal with
the isolated kubeconfig from the same example directory. It requires an
empty workload namespace claim list and uses the publisher's guarded
deletion. Keep credentials and the driver installed until the slice is gone.

```sh
kubectl -n fabric-example delete deployment participants --cascade=foreground --wait
kubectl -n fabric-example delete resourceclaim shared --wait
kubectl delete deviceclass fabric.example.com
kubectl -n fabric-system delete deployment controller --cascade=foreground --wait
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo run --locked -p k8s-device-plugin-dra --example shared_fabric -- withdraw
kubectl get resourceslices --field-selector spec.driver=fabric.example.com
# Continue only after confirming that no slice remains.
kubectl delete -k k8s --ignore-not-found
kubectl label nodes "${WORKER_A:?}" "${WORKER_B:?}" fabric.example.com/island-
```
