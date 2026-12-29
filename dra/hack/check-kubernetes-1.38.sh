#!/bin/sh
# Pin the server independently of the Rust schema and the kubelet source pin.
set -eu
cd "$(dirname "$0")/../.."

case "$(uname -s)-$(uname -m)" in
    Linux-x86_64)
        platform=linux-amd64
        digest=57426dac293d676c3c9f27855f7363f3bb6dbde1ba609faba65219d7154756e8
        ;;
    Darwin-arm64)
        platform=darwin-arm64
        digest=2f75fd795bf92a9c1f952dc50e986fe8d5c5bd7c4d6b579f3d722e7fdfde0876
        ;;
    *)
        echo "No pinned Kubernetes 1.38 envtest archive for this platform" >&2
        exit 1
        ;;
esac

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
gh release download envtest-v1.38.0 -R kubernetes-sigs/controller-tools \
    --pattern "envtest-v1.38.0-$platform.tar.gz" -O "$tmp/envtest.tar.gz"
unset GH_TOKEN GITHUB_TOKEN
printf '%s  %s\n' "$digest" "$tmp/envtest.tar.gz" | shasum -a 256 -c -
tar -xzf "$tmp/envtest.tar.gz" -C "$tmp"

export KUBEBUILDER_ASSETS="$tmp/controller-tools/envtest"
export K8S_OPENAPI_ENABLED_VERSION=1.37
if ! cargo test --locked -p k8s-device-plugin-dra --example shared_fabric -- \
    --ignored --exact tests::apiserver::kubernetes_1_38 > "$tmp/result" 2>&1; then
    cat "$tmp/result" >&2
    exit 1
fi
# Cargo also exits successfully if the filter matches no tests.
grep -F 'test result: ok. 1 passed' "$tmp/result" || { cat "$tmp/result" >&2; exit 1; }
