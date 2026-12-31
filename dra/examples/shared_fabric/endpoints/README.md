# One shared slot and two node-local endpoints

Use this fixture in a fresh, dedicated namespace. Submit two independent
Pods. Each names the same ResourceClaim `shared` and gets its own claim
from the `local` template. Kubernetes chooses a NIC and accelerator with
matching `fabric.example.com/locality`. Waiting for the first Pod to start
before submitting the second would deadlock collective setup.

All three publishers use `fabric.example.com`. One active controller owns
the stable cluster writer ID `fabric-example` and pool `island-a`. One
plugin per worker owns only `endpoint/<node>`. Reserve those names across
the entire driver. Publication scopes protect cleanup, but cannot arbitrate
two writers advertising the same pool. Use distinct DeviceClass selectors
and stop each writer before withdrawing its complete snapshot.

The framework handles publication, slot ownership transitions, candidate
discovery, cooperative condition updates and kubelet RPCs. The driver owns
the expected pair, topology and locality checks, the setup deadline,
programming, effective confirmation, revocation and recovery. Fencing the
slot makes it Ready independently of either endpoint. Each NIC gates
binding on Programmed and has a separate SetupFailed signal. A node writer
can own link health separately. Keep scheduling, binding and claim
allocation with Kubernetes.

The NIC class supplies an opaque profile. The controller and worker compare
the full allocation, including the ordered configuration for this driver
and each request. The simulator checks agreement only. A hardware driver
must also validate and apply its parameters.

## Run the example

Use the [native two-worker prerequisites](../README.md#repeatable-two-worker-test)
and a fresh image with the workspace h2 patch. The runner creates and removes
a private Kubernetes 1.37.0 profile for each invocation. The second invocation
requires yq v4 and enables DRAOptionalNodeOperations on that profile only.

```sh
container build --arch arm64 -f dra/examples/nats_fabric/Dockerfile -t docker.io/library/shared-fabric:local .
container builder stop
container image save --arch arm64 -o target/endpoints.tar docker.io/library/shared-fabric:local
python3 dra/hack/validate-shared-fabric.py --kubernetes-version v1.37.0 --endpoints target/endpoints.tar
python3 dra/hack/validate-shared-fabric.py --kubernetes-version v1.37.0 --endpoints --controller-only target/endpoints.tar
```

The [required](driver/kustomization.yaml) and [skip-slot](skip-slot/kustomization.yaml)
overlays both deploy the node plugin. Only the slot can skip kubelet operations.
The runner creates the [classes](classes.json), [shared claim](shared.json),
[template](local.json) and [first Pod](member-a.json). It withholds the
[second Pod](member-b.json) through a setup timeout and submits it on retry.
For normal startup submit both Pods together. Use the manifests only in a
dedicated cluster. Restrict node slice writes to the assigned worker and
driver by admission in a real deployment. Both roles read the two named Pods,
their claims and the slot. Only the controller can change the simulated switch
or report NIC binding status.

## Recovery contract

The [controller](plan.rs) checks the generated claim name, controlling Pod UID,
exclusive reservation, allocation timestamp, exact two results and single
`metadata.name` node selector. It rejects administrative access, shares and
skipped local operations. The fixed inventory maps each node to one NIC and
one accelerator. Each pending allocation has a 20-second setup budget measured
from Kubernetes' allocation timestamp. Missing or ambiguous evidence cannot
authorize setup. Without usable evidence the scheduler's own timeout applies.
Keep clocks synchronized and budget below the scheduler binding timeout.

The simulator stores both routes in one conditional write to the slot ConfigMap.
Only a fresh read of both routes under the current owner and epoch permits a
success write. Each pass rechecks candidates, endpoints and backend state.
Until a NIC carries this exact programming token its claim version must still
match the plan. A conflict invalidates stale work even if the claim UID, device
and timestamp recur. The two status writes are independent. One Pod can bind
first. Its local prepare still requires both successes and separately checked
bound membership on its worker. No Pod receives credentials or traffic access.

Losing a member removes the pair without releasing a live slot. The next
pass must see revocation before reuse. A lost slot marker fences reacquisition
even with the same claim UID. Node unprepare only removes local metadata.
Stop submissions, drain both Pods and claims, verify empty worker journals
and an idle switch, stop the controller and run `withdraw`. The cluster writer
leaves both node pools intact. The runner retires them with the disposable
workers. Restore the previous deployment only after that drain.

The [scheduler test](../tests/apiserver/endpoints.rs) runs in the regular
1.38 compatibility workflow using 1.37 bindings. It uses real control-plane
processes and synthetic Nodes. Native worker validation checks metadata
mounts and removal. The [switch](../../../../dra-fabric/examples/switch.rs)
and [offline worker](../../fabric_node/README.md) simulations cover independent
ports and delayed revocation. [NATS](../../nats_fabric/README.md) tests broker
traffic separately. None of these qualify a physical NIC, traffic isolation
on a hardware fabric or simultaneous application startup.
