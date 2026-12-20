# Choosing a DRA driver name

Use one lowercase DNS subdomain of at most 63 bytes, such as
`fabric.example.com`. Keep the same spelling in registration, inventory,
claims, selectors, permissions and plugin paths. The Rust [`DriverName`
type](../dra-core/src/identity.rs) rejects uppercase input. Never lowercase
an incoming allocation to make it match a local driver.

## Kubernetes behavior

On 2026-12-20 we created a `resource.k8s.io/v1` ResourceSlice named
`case-probe` with `spec.driver: Fabric.Example.com` on separate native
arm64 Kubernetes v1.36.4 and v1.37.0 clusters. Both servers warned that
driver names should be lowercase and preserved the submitted spelling.

| Probe | v1.36.4 | v1.37.0 |
| --- | --- | --- |
| List with `--field-selector spec.driver=Fabric.Example.com` | `case-probe` | `case-probe` |
| List with `--field-selector spec.driver=fabric.example.com` | Empty | Empty |
| Create with `metadata.name: Fabric.Example.com` | Rejected | Rejected |
| Create with `spec.driver` set to `bad_name` or 64 letters | Rejected | Rejected |

These probes tested the API. The v1.38.0 kubectl client reported a version
skew warning for the v1.36.4 server. The kubelet and CDI findings below
come from source review.

| Upstream path | v1.36.4 | v1.37.0 |
| --- | --- | --- |
| ResourceSlice validation uses the CSI driver validator | [resource](https://github.com/kubernetes/kubernetes/blob/v1.36.4/pkg/apis/resource/validation/validation.go#L72) | [resource](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/apis/resource/validation/validation.go#L82) |
| The validator checks DNS syntax on a lowercase copy | [core](https://github.com/kubernetes/kubernetes/blob/v1.36.4/pkg/apis/core/validation/validation.go#L1810-L1840) | [core](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/apis/core/validation/validation.go#L1844-L1874) |
| Kubelet registers the name returned by `GetInfo` | [registration](https://github.com/kubernetes/kubernetes/blob/v1.36.4/pkg/kubelet/pluginmanager/operationexecutor/operation_generator.go#L114-L132) | [registration](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/kubelet/pluginmanager/operationexecutor/operation_generator.go#L114-L132) |
| Plugin lookup uses the exact driver string as the map key | [lookup](https://github.com/kubernetes/kubernetes/blob/v1.36.4/pkg/kubelet/cm/dra/plugin/dra_plugin_manager.go#L272-L292) | [lookup](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/kubelet/cm/dra/plugin/dra_plugin_manager.go#L274-L294) |
| Kubelet passes through the prepared CDI IDs | [claim](https://github.com/kubernetes/kubernetes/blob/v1.36.4/pkg/kubelet/cm/dra/claiminfo.go#L145) | [claim](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/kubelet/cm/dra/claiminfo.go#L223) |

## Implications for drivers

Both node and cluster [publishers](../dra-controller/src/resourceslice/scope.rs)
include part of the driver string in generated ResourceSlice names.
Allowing uppercase in the parser alone could therefore produce invalid
object names. The [claim resolver](../dra/src/claim.rs) matches allocation
results and opaque configuration exactly. Folding case could pass another
driver's devices or settings to the local backend.

The [metadata adapter](../dra/src/metadata.rs) uses the driver as the
vendor in `<driver>/metadata=<id>`. The [CDI 0.8 specification](https://github.com/cncf-tags/container-device-interface/blob/v0.8.0/SPEC.md#L179-L186)
describes a DNS subdomain prefix. The reference parsers in
[v0.8.0](https://github.com/cncf-tags/container-device-interface/blob/v0.8.0/pkg/parser/parser.go#L115-L166)
and [v1.0.1](https://github.com/cncf-tags/container-device-interface/blob/v1.0.1/pkg/parser/parser.go#L115-L166)
also require a leading letter. The
[cache](https://github.com/cncf-tags/container-device-interface/blob/v1.0.1/pkg/cdi/cache.go#L343-L349)
looks up the exact qualified name. The metadata builder rejects a
digit-leading driver name at configuration time and preserves the spelling
of accepted names. This check leaves `DriverName` validation unchanged.
