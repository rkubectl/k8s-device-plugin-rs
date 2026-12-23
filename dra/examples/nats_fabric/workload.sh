#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
case "$1" in
    required|controller-only) ;;
    *) exit 2 ;;
esac
case "$2" in
    a) namespace=fabric-example; claim=fabric-a ;;
    b) namespace=fabric-second; claim=fabric-a ;;
    c) namespace=fabric-second; claim=fabric-c ;;
    *) exit 2 ;;
esac
kubectl kustomize workload | sed \
    -e "s/pair-namespace/$namespace/g" \
    -e "s/pair-name/fabric-$2/g" \
    -e "s/claim-name/$claim/g" \
    -e "s/node-mode/$1/g"
