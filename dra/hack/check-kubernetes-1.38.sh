#!/bin/sh
# Pin the control plane independently of the Rust schema and kubelet source.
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
run_test() {
    if ! cargo test --locked -p k8s-device-plugin-dra --example "$1" -- \
        --ignored --exact "$2" > "$tmp/result" 2>&1; then
        cat "$tmp/result" >&2
        exit 1
    fi
    # Cargo also exits successfully if the filter matches no tests.
    grep -F 'test result: ok. 1 passed' "$tmp/result" || { cat "$tmp/result" >&2; exit 1; }
}

# The broker test needs persistent ConfigMaps, but no scheduling components.
if [ "${1:-}" = --nats-only ]; then
    run_test nats_fabric protocol::conformance::durable_handoff
    exit 0
fi

release=https://dl.k8s.io/release/v1.38.0
download() {
    curl --fail --silent --show-error --location --retry 3 "$release/$1" -o "$2"
    printf '%s  %s\n' "$3" "$2" | shasum -a 256 -c -
}

case "$platform" in
    linux-amd64)
        download bin/linux/amd64/kube-scheduler "$KUBEBUILDER_ASSETS/kube-scheduler" \
            deb4fa30c267934b503ecfba67755ee1037d6967ffe54a6e3a19b7e887670e72
        download bin/linux/amd64/kube-controller-manager "$KUBEBUILDER_ASSETS/kube-controller-manager" \
            f829b76c0b51be3cf9844ffc1842fc0bf7fc8be75baf661d269ea60dd9e9be9a
        chmod +x "$KUBEBUILDER_ASSETS/kube-scheduler" "$KUBEBUILDER_ASSETS/kube-controller-manager"
        ;;
    darwin-arm64)
        # Kubernetes publishes these server binaries for Linux only.
        download kubernetes-src.tar.gz "$tmp/source.tar.gz" \
            82f1b8950c8847204fac4c523b61b984fc5bb564fd0cec2c58e7674587c5fd26
        mkdir "$tmp/source"
        tar -xzf "$tmp/source.tar.gz" -C "$tmp/source"
        (
            cd "$tmp/source"
            CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 GOTOOLCHAIN=local GOPROXY=off \
                go build -mod=vendor -ldflags '-X k8s.io/component-base/version.gitVersion=v1.38.0' \
                -o "$KUBEBUILDER_ASSETS/" ./cmd/kube-scheduler ./cmd/kube-controller-manager
        )
        ;;
esac

run_test shared_fabric tests::apiserver::kubernetes_1_38
run_test shared_fabric tests::apiserver::groups::workload_claims
