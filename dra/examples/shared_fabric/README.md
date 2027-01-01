# Shared fabric example

[One named claim](workload/workload.yaml) gives two Pods on different workers the
same simulated fabric ID. The controller advertises one exclusive slot
accessible to nodes labelled `fabric.example.com/island=a`. A second claim
must wait until Kubernetes releases that slot.

For concurrent workloads, use the [two-slot pool](multi/README.md).
Each workload requests one fabric and Kubernetes picks an available device.
Both deployment modes also support [sharing the pool across two namespaces](multi/namespaces/README.md)
with one cluster-wide claim list and namespaced status permissions.
For changing tenants, use the separate [all-namespace fixture](multi/all-namespaces/README.md).
It requires wider permissions and an allocation barrier during retirement.

Both modes use the [same fenced lifecycle](../../../dra-fabric/README.md).
The default `controller` and `node` roles expose a read-only identity file.
The [controller-only mode](#controller-only-walkthrough) requires no local
attachment and exposes no file. The simulation supplies no network
interface, traffic isolation, card capacity accounting or credentials.
Treat the ID as public. Use only a disposable, trusted test cluster.

The optional [collective workload](collective/README.md) holds application
startup until two participants have checked the same allocation. The
ordinary Deployment starts each participant independently.

To exchange messages over a software fabric, run the
[local Core NATS test](#local-core-nats-test). It uses the same pool
reconciliation with a real broker and a mock Kubernetes API.
For real cross-worker messaging in either node mode, use the separate
[Kubernetes NATS example](../nats_fabric/README.md) in a fresh cluster.

See the [two-claim endpoint example](endpoints/README.md) for one shared slot and a NIC and accelerator per Pod.

## Kubernetes 1.38 API check

The [weekly compatibility workflow](../../../.github/workflows/kubernetes-1.38.yml)
runs the fabric controller and node plugin with the 1.37 Rust schema against
a private Kubernetes v1.38.0 API server, scheduler, resource claim controller
and etcd. To reproduce it on Linux x86-64 or macOS arm64, initialize the
kubelet submodule and run from the repository root with Rust, authenticated
GitHub CLI, `curl`, `shasum`, `tar` and OpenSSL installed. macOS also requires
Go 1.27 or newer to build the scheduler and controller manager.

```sh
sh dra/hack/check-kubernetes-1.38.sh
```

The script checks SHA-256 digests for the [envtest archive](https://github.com/kubernetes-sigs/controller-tools/releases/tag/envtest-v1.38.0)
and the Kubernetes release binaries (Linux) or vendored source (macOS).
The [test](tests/apiserver.rs) uses a temporary kubeconfig and privileged
credentials scoped to the loopback server. It leaves your kubeconfig untouched.

The test exercises two provisioning failures in both required and
controller-only modes.

1. A concurrent ConfigMap update makes the backend reject activation with
   HTTP 409. The claim stays unready, prepare fails without installing files,
   and a fresh read allows activation of the same pending epoch. Two Pods
   share that allocation on different simulated Nodes. The fixture marks
   one Failed and the other Succeeded and keeps both in the API while the
   resource claim controller removes their reservations and releases the slot.
2. For a replacement Pod, the fixture sets the device's `Failed=True`
   condition on the exact Pending claim revision. This simulates a definitive
   device rejection. Ordinary backend errors remain retryable because a
   write may have committed before its reply was lost. The test requires
   a `FailedScheduling` event for that Pod with the rejection reason, an
   unbound Pod and deallocation with no remaining device status. Kubernetes
   retries the same Pod and claim UID. The controller retires the failed
   epoch, rejects a stale claim revision and reports Ready on a fresh epoch.

During the first allocation, the [restart test](tests/apiserver/restart.rs)
runs each controller pass in a fresh process. Each process reads the private
kubeconfig, verifies the backend, publishes inventory, reconciles the pool
once and exits without running destructors. The parent checks the stored
state after reservation, the Pending report, activation and the Ready report.
The same owner and epoch must survive every restart. After activation the
Pod must stay unbound and prepare must still fail until Ready. A fifth pass
must leave the backend and claim revisions unchanged. These exits occur
between completed operations. They do not simulate power loss during a
hardware write.

A second replacement joins the recovered allocation. Deleting the first
preserves the other reservation. After the last deletion the test checks
deallocation, marker cleanup and guarded slice withdrawal. A watch replays
every claim revision from creation through deletion to catch even a brief
return of a [terminal Pod's reservation](../../../docs/validation/1r51/README.md).
The test supplies Pod status and creates replacements directly. The linked
live test also exercises Job retries and real kubelets.

The [two-slot test](tests/apiserver/multi.rs) runs in both modes. Kubernetes
chooses distinct devices for concurrent claims A and B. Pod anti-affinity
spreads each pair of consumers across the two simulated Nodes. Both Nodes
have spare Pod capacity, so the test requires a scheduler event reporting
that neither can allocate claim C. C stays unchanged when A drops from two
consumers to one.

After A's last consumer leaves, the fixture lets Kubernetes reassign the
slot to C before the fabric controller polls again. The controller must
retire A's ownership before activating C with a fresh epoch. The test
replays A's delayed release and checks for HTTP 409, unchanged ownership
for C, stable claim and backend revisions for B, and unchanged inventory.
It then drains all three claims and verifies withdrawal.

The mock kubelet client calls the example plugin over private Unix sockets.
Two temporary worker directories hold separate metadata and CDI files. The
test rebuilds the plugin between calls to exercise prepare retries, detaches
one worker while the other stays attached, then retries cleanup after claim
deletion. It also checks that the plugin refuses early, deallocated and
controller-only prepare requests.

The fixture creates Node and Pod API objects without worker VMs. It does
not run containers. Deployment RBAC, real kubelet registration and operation
skipping, workload mounts and hardware access still need separate validation.

## How it works

1. The [controller](main.rs) publishes one copy of `island-a/slot-0` with
   paired success and failure conditions and no node binding. Every two
   seconds it lists claims in `fabric-example`. It accepts a single exclusive
   result for this driver, pool, device and request `fabric`. The fixture
   assumes no other users of this driver in the cluster.
2. A dedicated [ConfigMap](backend.yaml) in `fabric-system` simulates a
   persistent backend. Its `slot.json` record moves from Idle to Pending to
   Active. Each reservation increments a counter, which survives release.
   The ConfigMap UID and counter together form `allocationEpoch`. The public
   `fabricID` remains the claim UID. Neither value grants access.
3. The controller reads the backend before listing claims. Each pass makes
   at most one conditional change. It reserves against the observed claim
   revision, writes the epoch with Ready=False and Failed=False, verifies
   the stored marker, activates the backend and finally sets Ready=True.
   A conflict or lost response starts another pass with fresh reads.
   Before the marker is stored a changed claim revision burns the unused
   reservation. Afterward, changes to consumers leave the epoch intact.
4. In the default mode each [node](node.rs) checks the ready claim, the active backend owner
   and epoch, then rereads the claim before returning prepared devices.
   The [metadata adapter](../../../docs/dra-container-metadata.md) mounts
   `metadata.uid` and reuses its local journal on restart. A worker that
   cannot verify ownership fails preparation independently.
5. [Kubernetes clears device status on deallocation](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/registry/resource/resourceclaim/strategy.go#L331-L381).
   A missing marker after activation requires a fresh epoch even when the
   same claim reacquires the slot between polls. Release uses the original
   ConfigMap UID and resourceVersion. Late requests cannot revoke a newer
   owner. A terminating claim with an allocation still occupies the slot.

The API server makes each write conditional. Claim and ConfigMap updates
are separate operations. Keep one controller and one trusted status writer.
A missing or inconsistent backend requires operator investigation. Stop
submissions and drain before recovery. Never reset a live counter or
manually clear the marker. A real device must enforce epochs on privileged
operations and revoke existing access. Kubelet unprepare supplies only a
claim UID, so it cannot distinguish local teardown requests for successive
epochs of that UID. It only removes local files and never releases the slot.

## Offline verification

From the workspace root, run the same command with 1.36 and 1.37.

```sh
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo test --locked -p k8s-device-plugin-dra --example shared_fabric
```

The tests exercise the publisher, controller status patches, prepare and
unprepare handlers and independent temporary CDI stores with a mock API.
They cover interrupted writes, conflict recovery, same-UID reuse, partial
attachment and guarded withdrawal. The live test also hides a release from
the controller and requires a stale conditional release to fail.

## Local Core NATS test

On a Unix host with `nats-server` on `PATH` (tested with 2.15.4), run
the following from the workspace root. No cluster or existing broker is
needed. The 1.37 schema exercises both node policies. With 1.36 the same
command exercises the required-node policy and broker failure.

```sh
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo test --locked -p k8s-device-plugin-dra \
  --example shared_fabric -- --ignored tests::pool::namespaces::nats::
```

The [test backend](tests/pool/namespaces/nats.rs) implements
`FabricSnapshot` for two in-memory slots. Each test starts its own broker
on a random loopback port. Two claims named `shared` in different
namespaces use the same subject, `fabric.ping`.

1. Reserve a fresh epoch. Activation provisions one NATS account for the
   claim UID and epoch, with two independent users and no account imports
   or exports. Both connections must succeed before the slot becomes
   Active. The next reconciliation reports Ready.
2. A request reaches the responder in its own account. The same request
   from the other account gets `NoResponders`. Repeat in both directions.
3. Remove the account and reload the broker. Check both clients disconnect
   and their credentials fail authentication before marking the slot Idle.
   Reallocate the same claim UID and check an old login still fails.
   The other pair retains its connection IDs and continues exchanging messages.
4. In a separate run, stop the broker before releasing one slot and
   activating the other. The first retains its owner and the second
   stays Pending.

Credentials last for one acquisition and stay in the test process and a
private temporary broker configuration. Claim status carries only public
identity and epoch data. The deployed example still uses ConfigMaps.
This test covers Core NATS messaging on loopback. It does not exercise
Pod credential delivery, TLS, broker recovery, durable delivery or network
interface isolation. For a cluster deployment, use authenticated TLS,
short-lived credentials delivered through a protected workload identity,
and durable ownership records that survive controller and broker restarts.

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
each worker. By default it checks both node plugins and mounted IDs.

For a controller-only run, build the current example with the 1.37 schema
and install [Mike Farah's yq v4](https://github.com/mikefarah/yq) on the host.
From the workspace root run

```sh
python3 dra/hack/validate-shared-fabric.py --kubernetes-version v1.37.0 --controller-only target/fabric.tar
```

This option enables the alpha `DRAOptionalNodeOperations` gate only in the
new v1.37.0 profile. It restarts both worker kubelets and updates the static
Pod manifests for the API server, scheduler and controller manager. It
checks the running control plane and both kubelet configurations before
applying the [controller-only overlays](#controller-only-walkthrough).
The test requires `skipNodeOperations: ["*"]` on the published slice and
the claim allocation, two Ready consumers on distinct workers, and no
node DaemonSet, driver files or mounted metadata.

Both modes check binding while the controller is stopped, restart stability,
same-UID reacquisition, stale release rejection, contention, independent
consumer removal, slot reuse, late claim deletion and guarded withdrawal.
The runner writes progress to stderr and a JSON summary to stdout after
profile removal.

After a test failure the runner also deletes its verified profile. If
creation fails or profile ownership becomes uncertain, inspect the printed
profile name with `container cluster ls` and `container cluster-versioned list`
before any manual cleanup. The VM-free guard tests run in CI and locally
with `python3 dra/hack/test-validate-shared-fabric.py`.

## Live validation

The [two-mode regression](../../../docs/validation/bs92-2026-12-19.json)
used one image built from `db936e4` with the 1.37 schema after extracting
the controller and fabric crates. The default v1.37.0 cluster ran the
controller and two node plugins. A separate v1.37.0 cluster with
`DRAOptionalNodeOperations` enabled ran only the controller. Both workers
started consumers of the same claim without local metadata in that run.

The [1.37 schema baseline](../../../docs/validation/rj24-2026-12-19.json)
uses the fenced driver from `09ae09a` with `k8s-openapi` 0.29.0 on two
Kubernetes v1.37.0 workers. For a forward-compatibility run, verify the
saved OCI archive before import and compare the runner's `image` with
`build.driverConfig` afterward. A rebuild requires a fresh baseline.

```sh
record=docs/validation/rj24-2026-12-19.json
printf '%s  %s\n' "$(jq -r .build.archiveSha256 "$record")" "${ARCHIVE:?}" | shasum -a 256 -c -
```

As of 2026-12-19, [kindest/node](https://hub.docker.com/r/kindest/node/tags?name=v1.38)
had no v1.38 tag. The v1.38.0 run awaits an official arm64 image and
qualification of its digest with the native helper. Keep the 1.37-built
driver and CDI workload unchanged for that run.

The [fencing runs on Kubernetes v1.36.4 and v1.37.0](../../../docs/validation/koi7-2026-12-18.json)
used the same arm64 GNU image built with the 1.36 schema. The v1.38.0
`kubectl` client exceeded the supported one-minor skew for v1.36.4.
The musl Dockerfile below was outside these runs.

Both runs observed epochs 1, 2 and 3 on one backend. The controller
missed the first deallocation. The same claim acquired epoch 2 and the
API server rejected a delayed release from epoch 1. A different claim
received epoch 3. With the controller stopped, withdrawal returned the
backend to Idle with counter 3 and removed the slice.

As in the [earlier lifecycle runs](../../../docs/validation/c59t-2026-12-18.json),
two Pods on different workers read the same fabric ID
and kept their attachments across controller and node plugin restarts.
The waiting Pod acquired the slot with a new ID after the last original
consumer exited, while the old claim still existed. See the
[original v1.37.0 test sequence](../../../docs/dra-design.md#shared-fabric-attachment-on-kubernetes-1370)
and [its results](../../../docs/validation/5gmb-2026-12-18.json).

## Controller-only walkthrough

The 1.37 bindings expose `skipNodeOperations` on both the slice and the
allocation result. The default v1.37.0 API server accepted a separate
dry-run slice but dropped `skipNodeOperations: ["*"]`.
[DRAOptionalNodeOperations](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/features/kube_features.go#L1545-L1548)
defaults on in 1.38. The [kubelet checks each driver's allocated devices](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/cm/dra/claiminfo.go#L86-L138)
before skipping an operation.

Use a fresh, trusted cluster with two eligible workers, no registered
`fabric.example.com` plugin, and support for the feature on the API server,
scheduler and both kubelets. Build the same example with schema 1.37 and
load its image as described below. Use dedicated namespaces. Never apply
both modes together or switch modes with outstanding claims.

From `dra/examples/shared_fabric`, with an isolated kubeconfig, set the
two worker names. The [driver overlay](controller-only/driver/kustomization.yaml)
removes the DaemonSet and its service account and permissions. The
[workload overlay](controller-only/workload/kustomization.yaml) changes
only the command that reads the CDI file. The example image contains both
roles. Applications using only the fabric and controller libraries can
omit the kubelet dependencies entirely.

```sh
set -eu
kubectl label nodes "${WORKER_A:?}" "${WORKER_B:?}" fabric.example.com/island=a
kubectl create namespace fabric-system
kubectl create -f backend.yaml
kubectl apply -k controller-only/driver
kubectl -n fabric-system rollout status deployment/controller --timeout=120s
for attempt in $(seq 1 30); do
  if kubectl get resourceslices --field-selector spec.driver=fabric.example.com -o json |
    jq -e '(.items | length) == 1' >/dev/null; then break; fi
  sleep 1
done
kubectl get resourceslices --field-selector spec.driver=fabric.example.com -o json |
  jq -e '(.items | length) == 1 and .items[0].spec.skipNodeOperations == ["*"]'
kubectl apply -k controller-only/workload
kubectl -n fabric-example rollout status deployment/participants --timeout=120s
kubectl -n fabric-example get resourceclaim shared -o json |
  jq -e '(.status.reservedFor | length) == 2 and
    [.status.allocation.devices.results[].skipNodeOperations] == [["*"]]'
kubectl -n fabric-example get pods -l app=fabric-participant -o json |
  jq -e '(.items | length) == 2 and
    ([.items[].spec.nodeName] | unique | length) == 2 and
    all(.items[]; any(.status.conditions[]; .type == "Ready" and .status == "True"))'
```

The controller probes each skip-all write with a dry run and verifies
the persisted response. It rejects a missing or partial skip policy on
the allocation. Inspect controller logs on failure. Follow [retirement](#retirement)
with `controller-only/driver` in place of `k8s` for final deletion.
See the [two-worker test](#repeatable-two-worker-test) to automate the
entire lifecycle on a disposable cluster.

## Disposable cluster walkthrough with a node plugin

Use Kubernetes 1.36 or 1.37 with device binding conditions, claim device
status and CDI enabled. Start with two clean workers and dedicated names
and labels. The fixture reserves the `fabric.example.com` driver and class,
`fabric-system` and `fabric-example` namespaces and the cluster roles in
[access.yaml](k8s/access.yaml). Do not deploy into existing namespaces.
Keep the driver and its service accounts separate from workload authors.

The controller needs cluster-wide slice publication, driver-specific
`arbitrary-node:patch`, and namespaced claim reads and status patches.
The controller can get and update only the named `fabric-slot` ConfigMap
in `fabric-system`. Nodes can get that object and read workload claims.
They require trusted writable host mounts for kubelet and CDI. The fixture
grants broad slice permissions. Restrict slice writes and class use through admission
before considering a shared cluster. Keep `maxSurge: 0` for node updates.
The socket probe omits `--ready` because inventory belongs to the controller.

For upgrades and rollback, drain and retire the previous fixture first.
Install matching workers and controller together in clean namespaces.
Create the backend exactly once. It is excluded from the Kustomization
so routine reapplication cannot reset its state. If creation reports
AlreadyExists, stop and inspect the existing backend before proceeding.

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
kubectl apply -f k8s/access.yaml
kubectl create -f backend.yaml
kubectl apply -k k8s
kubectl -n fabric-system get configmap fabric-slot -o yaml
kubectl -n fabric-system rollout status deployment/controller --timeout=120s
kubectl -n fabric-system rollout status daemonset/node --timeout=120s
kubectl get resourceslices --field-selector spec.driver=fabric.example.com -o yaml
kubectl apply -k workload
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
empty claim list, conditionally clears residual ownership and checks
for Idle and an empty list again before withdrawing inventory. Keep
credentials and the driver installed until the slice is gone.

```sh
kubectl -n fabric-example delete deployment participants --cascade=foreground --wait
kubectl -n fabric-example delete resourceclaim shared --wait
kubectl delete deviceclass fabric.example.com
kubectl -n fabric-system delete deployment controller --cascade=foreground --wait
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo run --locked -p k8s-device-plugin-dra --example shared_fabric -- withdraw
kubectl get resourceslices --field-selector spec.driver=fabric.example.com
kubectl -n fabric-system get configmap fabric-slot -o yaml
# Continue only after confirming Idle and no remaining slice.
kubectl delete -f backend.yaml
kubectl delete -k k8s --ignore-not-found
kubectl label nodes "${WORKER_A:?}" "${WORKER_B:?}" fabric.example.com/island-
```
