#!/usr/bin/env bash
# Reuse the single-claim manifests, including the mode-specific metadata path.
set -euo pipefail
cd "$(dirname "$0")/.."
case "$1" in
    required) base=workload ;;
    controller-only) base=controller-only/workload ;;
    *) exit 2 ;;
esac
case "$2" in
    a|b|c) name="fabric-$2" ;;
    *) exit 2 ;;
esac
kubectl kustomize "$base" | sed \
    -e "s/fabric-participant/$name/g" \
    -e "s/name: participants$/name: $name/" \
    -e "s/shared/$name/g"
