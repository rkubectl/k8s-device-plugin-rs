# k8s-device-plugin-proto

Generated Rust bindings for Kubernetes Device Plugin, DRA, and plugin
registration gRPC protocols. The `dra` Cargo feature enables the stable DRA
`v1` bindings; `dra-health` additionally enables both `dra::health::v1` and
`dra::health::v1alpha1`. Health v1 is used by kubelet v1.37 and later;
v1alpha1 preserves compatibility with the v1.36 baseline.

The package includes the required kubelet protocol sources from the
`proto/kubelet` submodule. Building from a Git checkout requires that submodule;
crates.io packages include the protocol sources directly. The build script uses
the Rust `protox` compiler and Tonic/Prost generator, so no external `protoc`
installation is required for any feature combination.

The submodule is pinned to the upstream `kubernetes-1.37.2` tag, aligned with
the Kubernetes v1.37 schemas in `k8s-openapi` 0.29 / `kube` 5. Git records the
tag's exact commit in the submodule entry. The four previously compiled protocol
files and LICENSE are byte-identical to the previous `kubernetes-1.36.5` pin;
the fifth compiled file is the stable health v1 protocol from v1.37.2.
The supported cluster baseline remains v1.36; the protocol source tag and
Kubernetes object API versions are separate compatibility choices. For future
ecosystem upgrades, review a matching stable kubelet tag, compare protocol
changes, verify generated bindings, and run the Kubernetes compatibility matrix
before advancing the pin or cluster baseline.

Most driver authors should depend on `k8s-device-plugin-lib` or
`k8s-device-plugin-dra` instead of using these generated bindings directly.

## Kubernetes 1.38 protocol check

The [separate compatibility workflow](https://github.com/rkubectl/k8s-device-plugin-rs/actions/workflows/kubernetes-1.38.yml)
runs Mondays at 06:17 UTC, on relevant pushes to main and on manual dispatch.
To reproduce the protocol job from the repository root with the submodule initialized,
run

```sh
sh proto/hack/check-kubelet-1.38.sh
cargo test --locked -p k8s-device-plugin-proto --all-features
```

The script requires a clean kubelet submodule at the repository pin.
It compares every packaged kubelet `.proto` file with the newest stable
`kubernetes/kubelet` tag in the `v0.38.x` series and flags extra protocol
files in the selected API versions. It fetches upstream into a temporary bare
repository and leaves the pin untouched. Review any difference, including
comments, before deciding whether a wire change affects a driver.

The protocol job builds the pinned bindings and checks RPC definitions.
A second job exercises [shared fabric scheduling and claim cleanup](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/dra/examples/shared_fabric/README.md#kubernetes-138-api-check)
with the Kubernetes 1.38 API server, scheduler and resource claim controller
using the 1.37 Rust bindings. The required 1.36 and 1.37 schema matrix continues separately.
See the [1.38 readiness assessment](https://github.com/rkubectl/k8s-device-plugin-rs/blob/main/docs/validation/4ipd-2026-12-28.md#kubernetes-138-readiness)
for the live cluster and Rust binding prerequisites.
