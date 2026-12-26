#!/usr/bin/env bash
# Use the same Pod security, credentials and DRA mounts as the fixed pairs.
set -euo pipefail
cd "$(dirname "$0")"
case "$1" in
    required|controller-only) ;;
    *) exit 2 ;;
esac
case "$2" in
    stateful) name=fabric-set; namespace=fabric-example; workloads=stateful ;;
    job) name=fabric-job; namespace=fabric-second; workloads=with-job ;;
    *) exit 2 ;;
esac

{
    yq 'select(.kind != "Pod")' ../workload/resources.yaml
    echo ---
    yq '
      (select(.kind == "StatefulSet" or .kind == "Job") | .spec.template.spec) |=
        (load("../workload/participant.yaml") | explode(.) | .spec) * . |
      (select(.kind == "StatefulSet" or .kind == "Job") | .spec.template.spec |
        (.containers[], .initContainers[]) | .env) += [
          {"name": "NODE_NAME", "valueFrom": {"fieldRef": {"fieldPath": "spec.nodeName"}}},
          {"name": "FABRIC_WORKLOADS", "value": "workload-mode"}
        ] |
      del(select(.kind == "StatefulSet") | .spec.template.spec.affinity) |
      del(select(.kind == "Job") | .spec.template.spec.containers[].lifecycle) |
      del(select(.kind == "Job") | .spec.template.spec.containers[].readinessProbe)
    ' "$2.yaml"
} | sed -e "s/pair-namespace/$namespace/g" \
        -e "s/pair-name/$name/g" \
        -e "s/claim-name/fabric-a/g" \
        -e "s/node-mode/$1/g" \
        -e "s/workload-mode/$workloads/g"
