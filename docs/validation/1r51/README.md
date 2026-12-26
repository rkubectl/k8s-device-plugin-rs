# Retained Job Pods and shared ResourceClaims

On 2026-12-26 we reproduced the reservation loop without a fabric driver.
Kubernetes [#141276](https://github.com/kubernetes/kubernetes/pull/141276)
fixes it in kube-controller-manager. Use a release containing that fix for
automatic retries with retained Pods. At the time of testing the
[1.37 backport](https://github.com/kubernetes/kubernetes/pull/144773)
was open. The tagged v1.37.0 through v1.37.4 sources lacked the terminal
Pod guards. Only v1.37.0 and v1.38.0 were tested live.

## Reproduce without NATS

Use a disposable cluster. The fixture creates a cluster-wide DeviceClass
and ResourceSlice. Enable `DRAOptionalNodeOperations` on the control plane
and worker kubelets and make `busybox:1.36.1` available on the workers.
The slice skips all node operations so there is no plugin to install.

From this directory, create the named claim and start a watch before
creating the Job. Use a fresh namespace for each run.

```sh
kubectl create namespace retry-test
kubectl -n retry-test create -f claim.yaml
kubectl get resourceslice retry.example.com -o json |
  jq -e '.spec.skipNodeOperations == ["*"]'
kubectl -n retry-test get resourceclaim shared -w -o json |
  jq --unbuffered -c '[.metadata.resourceVersion, .status.allocation.allocationTimestamp,
    [.status.reservedFor[]?.uid]]'
```

In a second terminal with the same context, run

```sh
kubectl -n retry-test create -f job.yaml
kubectl -n retry-test wait --for=condition=Complete job/retry --timeout=100s
kubectl -n retry-test get pods -o custom-columns=NAME:.metadata.name,UID:.metadata.uid,PHASE:.status.phase
```

The Job runs one index. Attempt zero exits with code 1. Kubernetes retains
that Pod, then creates a replacement with a failure count of 1. It sleeps
for 15 seconds and exits successfully. During that sleep only the new UID
should be reserved. Stop the watch after the allocation clears. Delete
the test namespace and the two cluster-scoped objects created above.

```sh
kubectl delete namespace retry-test
kubectl delete resourceslice/retry.example.com deviceclass/retry.example.com
```

## Claim watch results

| Control plane | Distinct revisions observed | Revisions with retry UID | Of those, also containing failed UID |
| --- | ---: | ---: | ---: |
| v1.37.0 | 376 | 368 | 184 |
| v1.38.0 | 9 | 1 | 0 |

Both Jobs completed and both claims drained. In each run the claim UID
stayed constant. Kubernetes cleared the first allocation and issued a new
one for the retry. Counts include the initial watch snapshot and can vary
with timing. We compared UIDs from the watch against the two terminal Pods.

On v1.37.0 the first allocation at revision 948 cleared at 961. Revision
982 reserved only the retry, 984 added the failed UID and 985 removed it.
These changes repeated with the same allocation until it cleared at 1391.
On v1.38.0 the first allocation at 1592 cleared at 1605. The retry at 1626
held only its own UID until deallocation at 1668. Revision strings here
identify observations within each run. They are opaque to clients.

The [v1.37.0 controller](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/controller/resourceclaim/controller.go#L754-L790)
rechecks referencing Pods on claim updates. Claim reconciliation removes
a terminal Pod's reservation, but Pod reconciliation can add it back
because it is already scheduled. The fix skips terminal Pods both
[before queueing](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/resourceclaim/controller.go#L510-L517)
and [during reconciliation](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/resourceclaim/controller.go#L888-L898).
Claim cleanup still runs.

The simple Job has no binding condition. The NATS example needs a stable
claim revision to record its Pending marker before binding. Under churn
this step can fail repeatedly, as in the [original run](../2143-2026-12-26.json).
Keeping that check prevents a stale observation from authorizing a new
allocation.

## Environment and replay

The runs used native arm64 Apple Container 1.8.0, the 1.8.0-k8s-versioned
helper at `7b8465d`, two workers, separate image stores and Rosetta disabled.
The installed helper creates v1.37.0 nodes. For the comparison we changed
only the three control-plane static Pod images in the disposable profile.
We waited for the new API server's `/version` and `/readyz` before changing
the scheduler and controller manager, then verified all three running
image IDs and Ready conditions. The kubelets and kube-proxy stayed at
v1.37.0. This covers control-plane version skew with v1.37.0 workers.

| Image on registry.k8s.io | Digest |
| --- | --- |
| `kube-apiserver:v1.38.0` | `sha256:4939fc987833b4e0d2fd6b77252045271a5f119a47bd29d5d0021d6073e4fb6e` |
| `kube-controller-manager:v1.38.0` | `sha256:629cc70de3627e001248ac0d6743381d34ac301877d910e1cd2a80b518bd1847` |
| `kube-scheduler:v1.38.0` | `sha256:67955215c91b7dd24263ad16bdf42c49df3920fd6985a0b7547ce125cc2e98d3` |

The [managed acceptance test](../../../dra/examples/nats_fabric/README.md#running-the-managed-example)
uses `FABRIC_WORKLOADS=with-job`. We built the release from `bf88a51` with
the v1.37 Rust schema and NATS Server 2.15.4. Both workers reported the
same CRI image ID as the earlier v1.37.0 runs,
`sha256:0c74b2e70d7f6abf74b8a53362787b573fbbd784ed112595c866be60eb7a8ca0`.
Only the host test changed to retain the Pod and assert its continued
presence after Job completion.

## Managed retry with the v1.38.0 control plane

In each fresh cluster the requester timed out alone. The test waited for
the Job to count the failure, then increased parallelism to two. The
replacement requester used a different UID and public key, completed a
cross-worker challenge and finished the Job while the first Pod was
still present in phase Failed. Normal foreground Job deletion cleaned
up the Pods after completion.

| Mode | First allocation revision | Reacquisition revision | Retry revisions containing the failed UID |
| --- | --- | --- | ---: |
| Required node operations | 1296 | 1451 | 0 |
| Controller only | 1383 | 1528 | 0 |

An administrator watched the Job namespace's Pods and ResourceClaims
during each run. Each trace showed the same claim UID across both
allocations, a gap with no allocation, the new requester and responder
sharing the second allocation, then an empty reservation list and no
allocation. The fabric controller retained its existing read-only Pod
access. Neither the allocation checks nor runtime permissions changed.

The required-node run passed in 240.72 seconds and the controller-only
run in 234.61 seconds. Both verified workload permissions, StatefulSet
scaling and replacement, controller restart, Job completion, drain and
withdrawal. No ResourceSlices remained. We removed all three disposable
profiles and verified that the 14 original profiles and their states,
builder state, machine inventory, image tags and digests, runtime settings,
bundled plugin hashes, kubeconfig checksum and current context matched the
baseline.
