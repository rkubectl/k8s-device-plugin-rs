# Kubernetes NATS fabric

Two Pods on different workers can request one shared ResourceClaim and
exchange messages through their own TLS-protected Core NATS account.
The [release image](../../../docs/validation/fy0i-2026-12-23.json) and
[earlier development build](../../../docs/validation/8i12-2026-12-22.json)
passed the Kubernetes 1.37.0 tests with required node operations and
controller-only allocation.

This disposable example runs a singleton Core NATS **2.15.4** broker. To test
the contract locally with that binary and OpenSSL on PATH, from the repo root run

```sh
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo test --locked -p k8s-device-plugin-dra --example nats_fabric -- --ignored server::
```

CI runs this loopback test with both the 1.36 and 1.37 schemas. It sends
traffic before and after a simulated same-UID allocation change using a real
TLS broker. The old subscription must close before reuse. Fresh keys can
exchange messages on the same subject while retired keys remain denied.
A separate account keeps its connection and cannot reach either subscriber.
The test supplies the account changes directly, without a Kubernetes cluster.

The supervisor writes the whole config atomically, signals its own child
and proves a fresh private control NKey works over TLS. It checks the same
server ID on the probe, account list and complete authenticated connection
list. Before acknowledging removal, it verifies that every session for a
removed key has closed, even when the account remains. The loopback monitor
never appears on the Service. Participants use only `fabric.*` and reply inboxes.

## Conformance with persistent ownership

Run the [controller-only conformance test](protocol/conformance.rs) from
the workspace root with NATS 2.15.4, OpenSSL and GitHub CLI available.

```sh
sh dra/hack/check-kubernetes-1.38.sh --nats-only
```

The command downloads the checksum-pinned Kubernetes 1.38.0 test binaries
and uses the 1.37 Rust bindings. It starts private loopback instances of
etcd, the API server and NATS. It ignores the host kubeconfig and creates
its own slot and observation ConfigMaps. CI runs this check in the 1.37
job alongside the two-schema broker tests.

The [fabric suite](../../../dra-fabric/README.md#check-a-backend-before-deployment)
expects a completed operation on success. The NATS controller needs
multiple passes. The adapter advances the supervisor only after the
controller reports outstanding work. It reconstructs each pass from the
stored records and checks the slot UID, resource version and exact broker
confirmation before completing the write. Only an API conflict counts as
a fenced write. Timeouts and transport failures fail the test.

Activation initially creates an empty account. The fixture enrolls one
test participant for each active epoch and checks a fresh TLS login and
message exchange. It also tries each retired key. During release it
interrupts the supervisor after the broker removes access and before it
writes confirmation. Access must be denied, but the controller must retain
ownership until a later pass confirms removal.

This check supplies claim identities and participant keys directly. It
does not schedule Pods, validate a broker Pod, run node operations or
exercise power loss. The broker and database live only for the test.

## Ownership and recovery

Each claim reserves one of the two slots from the
[multi-namespace pool](../shared_fabric/multi/namespaces/README.md).
The controller lists claims across all namespaces once per pool pass.
It stores the worker-compatible `slot.json` and versioned `broker.json`
together using the observed ConfigMap UID and resourceVersion. Conflicts
require new reads. Keep the two records and observation object intact.

1. Reserve Pending with a fresh ConfigMap UID and counter epoch. After the
   matching Pending claim marker, request an empty account. Only a confirmed
   empty account can become Active and then Ready. This lets Pods bind.
2. Each init container checks its named claim, reservation, policy and Ready
   marker twice. Required mode also checks the mounted CDI device identity.
   Only init mounts the projected API token. A fresh 0600 user seed lives
   in a memory-backed volume mounted read-only in the application. Only the
   public key, version, Pod UID, claim UID and epoch enter init status.
3. The controller checks the named Pods, service accounts, allocation,
   reservation and successful init messages again before granting access.
   Departures precede additions. The same two subjects serve all pairs.
   Readiness requires a recent reply containing the pair, side and challenge.
   A preStop hook leaves time to observe a revoked login with the local key.
4. An acknowledgment identifies the broker Pod and process, slot, record
   UID, epoch, owner, operation and exact key set. The broker verifies
   source revisions again before publishing evidence. A controller restart
   keeps sessions. A missing broker blocks new readiness and reuse. Confirm
   the old Pod has stopped before recreating it from `broker.yaml`.
   The new process starts closed, ignores old requests and requires
   fresh enrollment. Clients retry authentication for up to two minutes.
5. Revocation retains the old owner until account and connection removal
   are confirmed. Even a partially activated account must be revoked.
   The next owner waits for a fresh Idle observation. An outage can delay
   revocation. There is no transaction across the two systems or HA failover.

## Managed workload membership

For the optional Indexed Job, use a kube-controller-manager with
[Kubernetes #141276](https://github.com/kubernetes/kubernetes/pull/141276),
included in v1.38.0. The [retry reproducer and results](../../../docs/validation/1r51/)
explain how to check an earlier release for the fix. The original
[v1.37.0 results](../../../docs/validation/2143-2026-12-26.json) used manual
cleanup for the Job retry. Fixed pairs and StatefulSets need no such cleanup.

The fixed pairs are the default. The optional StatefulSet installation
allows only `fabric-set-0` through `fabric-set-2` in `fabric-example`.
The separate Job option adds `fabric-job` in `fabric-second`. Both use
their own named `fabric-a` claim and a service account named after the
workload. Enabling the Job gives the controller GET access to **any known
Pod name in that dedicated namespace**. Kubernetes RBAC cannot match
generated names by prefix. Neither option grants Pod list, watch or write.

The controller uses [dra-fabric membership discovery](../../../dra-fabric/README.md#discovering-the-pods-sharing-a-slot)
to check the Ready allocation, reservations, controlling workload UID,
Pod UID and service account. The example verifies successful init, the
arrival's claim UID and epoch, and the public key. The
[pool access planner](../../../dra-fabric/README.md#planning-member-access)
excludes duplicate keys across both accounts and separates departures
from additions. The controller rechecks both records, complete membership
observations and broker confirmations before issuing conditional requests.
Only the broker can confirm that a key and its sessions are gone. Outstanding
requests survive controller restarts and block further grants.
Use trusted workload authors and restrict parent and Pod mutations.
Owner references and termination messages are insufficient to authenticate
an untrusted author. A failed API read defers a change until a fresh pass.

A membership change keeps the Ready transition time and allocation epoch.
Scaling to zero revokes every key. While the claim remains allocated the
empty account still belongs to that claim. After actual deallocation,
the broker must confirm revocation before reuse, even for the same UID.

### Running the managed example

Use a new cluster and the same release image as in the isolated installation
below. The managed acceptance test needs Mike Farah's yq v4 and kubectl on
the host. Set the same private kubeconfig, context, image ID and node mode.
From the repository root run

```sh
FABRIC_WORKLOADS=stateful K8S_OPENAPI_ENABLED_VERSION=1.37 \
  cargo test --locked -p k8s-device-plugin-dra --example nats_fabric \
  -- --ignored --exact live::managed::kubernetes --nocapture
```

Use `FABRIC_WORKLOADS=with-job` on a fresh cluster to include the dedicated
Job namespace. Inspect the controller permissions and Pod templates from
this directory before installing.

```sh
kubectl kustomize managed/stateful/required
kubectl kustomize managed/with-job/controller-only
./managed/render.sh required stateful
./managed/render.sh controller-only job
```

The StatefulSet uses parallel Pod management so its first replica can wait
for a peer on another worker. A lone Pod stays enrolled but unready.
The init container atomically replaces the seed on retry. Application
restarts reuse the Pod's seed. Scaling between two and three replicas
keeps serving while each Pod verifies fresh cross-worker replies.

The Indexed Job runs a requester at index 0 and a responder at index 1.
Index 0 has 30 seconds after connecting to verify a reply. Its success
lets Kubernetes retire index 1. The Job has a four-minute deadline and
bounded retries.

The acceptance test starts with one parallel slot to force a timeout.
Once the Job counts the failed requester, the test admits both indexes.
It checks that the failed Pod remains through completion and that its
replacement uses a fresh UID and key. The fabric components have no
permission to delete Pods.

On affected control planes the failed Pod repeatedly regains and loses
its reservation. The fabric abandons a pending reservation when the
claim revision changes before its marker is recorded. This can prevent
binding until the Job deadline. Even [attempting the patch immediately](../../../docs/validation/0yo9-2026-12-27.md)
failed under sustained churn. See [marker recovery and warnings](../../../dra-fabric/README.md#pending-markers-under-contention).

If the controller warns about repeated claim revisions, compare these
UIDs with the Pods in the Job namespace using an administrator account.
Run the watch and the Pod listing in separate terminals.

```sh
kubectl -n fabric-second get resourceclaim fabric-a -w -o json |
  jq --unbuffered -c '[.metadata.resourceVersion, [.status.reservedFor[]?.uid]]'
kubectl -n fabric-second get pods -o custom-columns=NAME:.metadata.name,UID:.metadata.uid,PHASE:.status.phase
```

For manual retirement delete the StatefulSet and optional Job with
foreground propagation, wait for their Pods to drain, then stop the
controller and delete the named claims. Keep the matching
`FABRIC_WORKLOADS` setting on the broker, controller and withdrawal
command. Follow the guarded retirement checks below.

## Isolated installation

Use a new native arm64 disposable cluster with v1.37.0 kubelets for each
mode. For `with-job`, run the v1.38.0 control plane or a verified backport.
Follow the [admission prerequisites](../shared_fabric/multi/namespaces/README.md#access-and-admission).
Use trusted Pod authors and restrict changes to DeviceClasses, claim
templates, claims, Pods, service accounts and fixture objects. A Pod author
can forge init status or select another service account. The overlays do
not install admission controls. Never run the simulated controller, a second
broker or a second controller against these records.

Build from the repository root with the kubelet submodule initialized.
Use the same image on both workers for all commands, including the broker
and the existing required-mode node binary. No registry push is needed.

```sh
container build --arch arm64 -f dra/examples/nats_fabric/Dockerfile -t shared-fabric:local .
mkdir -p target
container image save --arch arm64 -o target/nats-fabric.tar shared-fabric:local
```

Use a private kubeconfig whose current context and control-plane name
are `dra-fab-` followed by
ten lowercase hex digits, with workers named `<context>-worker-1` and
`<context>-worker-2`. On Apple Container with separate worker image stores,
import the same archive into both workers. Verify the two CRI image IDs
match and use that config digest for the test.

```sh
export KUBECONFIG="${KUBECONFIG:?private absolute path}"
export FABRIC_TEST_CONTEXT="${FABRIC_TEST_CONTEXT:?new disposable context}"
(
  set -eu
  test "$(kubectl config current-context)" = "$FABRIC_TEST_CONTEXT"
  for worker in "$FABRIC_TEST_CONTEXT-worker-1" "$FABRIC_TEST_CONTEXT-worker-2"; do
    container exec -i "$worker" ctr -n k8s.io images import --local - < target/nats-fabric.tar
    container exec "$worker" crictl inspecti -o json docker.io/library/shared-fabric:local |
      jq -er '.status.id'
  done
)
```

Controller-only requires [DRAOptionalNodeOperations](../shared_fabric/README.md#controller-only-walkthrough)
on all three nodes and omits the node DaemonSet and its grants.

```sh
export FABRIC_IMAGE_ID="${FABRIC_IMAGE_ID:?expected CRI sha256 ID}"
export FABRIC_MODE="${FABRIC_MODE:-required}"  # or controller-only
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo test --locked -p k8s-device-plugin-dra \
  --example nats_fabric -- --ignored --exact live::kubernetes --nocapture
```

The [Rust acceptance test](live.rs) labels workers, creates the overlay,
records and class, generates a short-lived test CA in a private temporary
directory and installs the server TLS Secret. It distributes only the CA
certificate to both workload namespaces. It starts the broker before
scaling the controller from zero to one. Inspect the rendered inputs with
`kubectl kustomize required`, `kubectl kustomize controller-only` and
`./workload.sh required a` from this directory. A and B share a claim name
in different namespaces. C waits in B's namespace for A's slot.

The controller can list claims cluster-wide, patch status only in the two
dedicated namespaces and read named Pods and claims. The broker can only
read named slots and read or update its observation. A participant can
only get its own named claim. No component needs Secret API access or Pod
mutation. The cluster administrator mounts the TLS Secret only in the broker.

## Retirement and rollback

For a manual drain, stop submissions, then delete the six workload Pods
with the broker, workers and controller still running. Wait for deletion.
Stop the controller with foreground deletion, delete the three claims,
then run this from the repository root with the same private kubeconfig.

```sh
K8S_OPENAPI_ENABLED_VERSION=1.37 cargo run --locked -p k8s-device-plugin-dra \
  --example nats_fabric -- withdraw
```

Withdrawal checks the complete claim list, challenges the current broker
to confirm both removals, rereads both records for identity and Idle,
then checks drain again before removing inventory. On failure retain the
broker, RBAC and records and retry after resolving the reported problem.
Never use the simulated withdrawal command here. After success verify no
driver slices remain. Dispose of the isolated cluster. Roll back to the
simulated fixture only with fresh records in a clean installation.
