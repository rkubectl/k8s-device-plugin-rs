# Starting a pair together

Use this example when both workers must finish local setup before either
application starts. The ordinary fabric controller still provisions the
slot **before** binding. Waiting for kubelet inside its binding condition
would prevent the Pods from reaching the workers.

The [workload](workload) creates two fixed Pods on different workers.
The first init container, `arrive`, verifies its Pod reservation, the ready
claim and the active backend epoch. With node attachment it also validates
the mounted claim and device. In [controller-only mode](../controller-only/collective)
it requires the wildcard skip policy and needs no CDI mount. A successful
exit records a short JSON termination message with the Pod UID, node, claim
UID and epoch. Kubelet publishes that message in the Pod's current init
container status.

The `wait` init container checks both named Pods, their messages, the exact
two reservations and active allocation twice. A missing peer, changed
membership or transient read failure breaks the sequence. Checks repeat
every two seconds. Only matching observations allow the application to
start. The applications can start at different times. A peer can disappear
after the final check. Applications remain responsible for ongoing health,
reconnection and shutdown.

Each init command has a 120-second deadline from process startup, including
API requests. Scheduling, image pulls and kubelet preparation have separate
timing. A stale local epoch, malformed arrival or denied read fails the
attempt. With `restartPolicy: Never` a failed init leaves that application
stopped. Inspect `kubectl -n fabric-example logs member-a -c wait` or
`-c arrive`. A replacement Pod must record its own UID. After timeout or
an allocation change, drain both members and recreate the pair.

## Trust and permissions

Use a dedicated, trusted namespace and the public simulated backend only.
Pod authors could forge termination messages or run another Pod with this
service account. Never put credentials in messages or in this ConfigMap.
A projected token with a requested lifetime of ten minutes, namespace and
CA are mounted only in the init containers. [RBAC](workload/access.yaml)
grants the participant account GET on the two Pods, the named claim and
the single backend ConfigMap. The application receives no API token.

## Manual run

Follow the [driver setup](../README.md) through slice publication in a
fresh cluster. Use a current image on both workers. From the
`shared_fabric` directory select one workload in place of the ordinary
Deployment. Use `controller-only/collective` with the controller-only driver.

```sh
pair=collective/workload
kubectl create -k "$pair"
kubectl -n fabric-example wait --for=condition=Ready pod/member-a pod/member-b --timeout=180s
kubectl -n fabric-example get pods member-a member-b -o wide
kubectl -n fabric-example get pods member-a member-b -o json |
  jq '.items[] | .status.initContainerStatuses[] | select(.name=="arrive") | .state.terminated.message | fromjson'
```

To retry or retire, stop new submissions, drain both Pods and confirm
the claim has no reservations, allocation or device status. Delete the
collective resources. For a retry, wait for the idle backend and create
the same workload again. For retirement continue the [withdrawal
procedure](../README.md#retirement) at controller deletion.

```sh
kubectl -n fabric-example delete pod member-a member-b --ignore-not-found --wait
kubectl -n fabric-example get resourceclaim shared -o json |
  jq -e '(.status.reservedFor | length)==0 and .status.allocation==null and (.status.devices | length)==0' &&
  kubectl delete -k "$pair" --ignore-not-found
```

## Automated two-worker test

Use the [isolated runner prerequisites](../README.md#repeatable-two-worker-test)
and Mike Farah's yq v4 for either mode. Provide an archive containing the
new init commands built with the 1.37 schema. From the workspace root run
these commands sequentially.

```sh
python3 dra/hack/validate-shared-fabric.py --kubernetes-version v1.37.0 --collective target/fabric.tar
python3 dra/hack/validate-shared-fabric.py --kubernetes-version v1.37.0 --collective --controller-only target/fabric.tar
```

Each run withholds member B until A times out, drains A, then starts a
fresh A on the same claim. The runner restarts the controller while A
waits and finally submits B. It checks the two arrival messages and
application start timestamps, token isolation, permissions, mode-specific
metadata, release and withdrawal. The timestamps are supporting evidence
on these synchronized test VMs. The startup protocol uses identities and
epochs, never a comparison of worker clocks.

On 2026-12-20, [both Kubernetes 1.37.0 runs](../../../../docs/validation/zgoi-2026-12-20.json)
passed on separate native arm64 clusters. In each mode, the first
application started six seconds after the second arrival. Both runs
ended with zero fabric slices. The simulated backend exercises startup
and cleanup only. It cannot demonstrate hardware connectivity or traffic
isolation.
