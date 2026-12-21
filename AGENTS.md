<!-- br-agent-instructions-v1 -->

---

## Beads Workflow Integration

This project uses [beads_rust](https://github.com/Dicklesworthstone/beads_rust)
(`brr`) for issue tracking. The shared issue export is
`.beads/issues.jsonl`; it is tracked in git and must be synchronized and
committed with the work it describes.

### Essential Commands

```bash
# View ready issues (open, unblocked, not deferred)
brr ready

# List and search
brr list --status open # All open issues
brr show <id>          # Full issue details with dependencies
brr search "keyword"   # Full-text search

# Create and update
brr create --title="..." --description="..." --type task --priority P2
brr update <id> --status in_progress
brr close <id> --reason "Completed"
brr close <id1> <id2>  # Close multiple issues at once

# Sync with git
brr sync --flush-only  # Export DB to JSONL
brr sync --status      # Check sync status
```

### Workflow Pattern

1. **Start**: Run `brr ready` to find actionable work
2. **Claim**: Use `brr update <id> --status in_progress`
3. **Work**: Implement the task
4. **Complete**: Use `brr close <id>`
5. **Sync**: Always run `brr sync --flush-only` at session end

### Key Concepts

- **Dependencies**: Issues can block other issues. `brr ready` shows only open, unblocked work.
- **Priority**: P0=critical, P1=high, P2=medium, P3=low, P4=backlog (use numbers 0-4, not words)
- **Types**: task, bug, feature, epic, chore, docs, question
- **Blocking**: `brr dep add <issue> <depends-on>` to add dependencies

### Session Protocol

**Before ending any session, run this checklist:**

```bash
brr sync --flush-only   # Export the shared issue state to JSONL
git status              # Check code and .beads/issues.jsonl changes
git add <files> .beads/issues.jsonl
git commit -m "..."
git push
```

### Best Practices

- Check `brr ready` at session start to find available work
- Update status as you work (`in_progress` → `closed`)
- Create new issues with `brr create` when you discover tasks
- Use descriptive titles and set appropriate priority/type
- Always run `brr sync --flush-only` before committing issue-state changes

---

## DRA Runtime Documentation

Before changing the DRA runtime or its deployment artifacts, read
[`dra/README.md`](dra/README.md) as the concise integration contract and
[`docs/dra-design.md`](docs/dra-design.md) for scope, validation evidence, and
the future phases.

- Phase 1 supports the stable `resource.k8s.io/v1` API, one `ResourceSlice`
  per pool, pluginwatcher registration, and claim preparation/unpreparation.
- The validation manifests are intentionally not production RBAC guidance.
  Preserve `maxSurge: 0` unless the target kubelet's seamless-upgrade support
  has been explicitly verified.
- The root Cargo manifest pins a temporary `h2` compatibility fork for real
  kubelet registration. It applies only to this workspace; downstream
  applications must repeat the root `[patch.crates-io]` entry until the
  documented upstream cleanup condition is met.
- Use the DRA guide's validation checklist, including the kind smoke test,
  after changing kubelet-facing behavior.

<!-- end-br-agent-instructions -->

## Rust cleanup conventions

- Keep defaults and invariants on the responsible type. Reuse existing
  constructors and builders; use lossless `From`/`Into` conversions for ordinary
  values. Keep semantically distinct values explicit, such as
  `AttributeValue::version("1.2.3")` versus a plain string attribute. Add helpers
  for repeated behavior or type semantics, rather than hiding useful literals.
- Check the locked dependency's constructors and builders before writing a
  `kube` object literal. Prefer matching helpers such as
  `api::DeleteParams::default().preconditions(...)`,
  `api::ListParams::default().fields(...)`, and `api::PatchParams::apply(...)`.
  Keep literals where no matching helper exists. Choose constructors for their
  behavior: deletion propagation helpers set a policy and are not equivalent
  to an unspecified policy.
- Use one import per item. Separate standard-library, third-party, workspace,
  and local imports. Prefer module-qualified generic names such as `json::Value`,
  `fs::File`, and `task::JoinHandle`, with `use serde_json as json`. Reuse an
  existing parent scope via `use super::*` in child modules where that is the
  established pattern; avoid redundant imports.
- Alias Kubernetes REST API modules from `k8s_openapi` consistently:
  `corev1`, `resourcev1`, `resourcev1alpha3`, and `metav1`, then qualify their
  types (for example, `metav1::ObjectMeta` and `metav1::Condition`). Keep API versions visible in
  aliases for other groups. Prefer `apiresource::Quantity`,
  `runtime::RawExtension`, and `client::Body` over single-type renames or
  repeated deep paths. Reuse parent aliases; keep trait imports needed for
  method resolution.
- Do not rename generated protobuf modules imported from
  `k8s_device_plugin_proto`. Import parent modules without aliases and retain
  explicit group/version paths such as `dra::v1`, `dra::health::v1alpha1`,
  `dra::registration`, and `v1beta1`. Reuse parent imports in child modules.
  Trait-only imports such as `use dra::v1::DraPlugin as _;` remain appropriate.
- Construct Kubernetes APIs exclusively through the sealed `KubeClientExt`.
  Use `cluster_k` or `namespaced_k` for typed factories. `None` selects the
  client's default namespace. Use `all_resource_claims()` for cluster-wide
  claim lists and watches. Direct `Api::all`, `Api::namespaced` and
  `Api::default_namespaced` calls belong only in the implementation on
  `kube::Client`. Clippy enforces this across runtime code, tests and examples.
- Use `kube::ResourceExt` for Kubernetes metadata when its semantics match.
  Use `k8s_openapi::Metadata` accessors to borrow exact optional fields or
  mutate them. Preserve missing fields when validating identity or wire data.
  In particular, `name_any()` can fall back to `generateName`. Move fields
  directly from consumed objects when that avoids copying.
- Keep type hints next to the operation that needs them when clear, for example
  `.collect::<BTreeMap<_, _>>()` and `json::from_slice::<json::Value>(bytes)`.
  Retain annotations that clarify complex types or trait-object boundaries.
- Use the private `default()` helper when the surrounding expression already
  determines the type, especially `..default()` in struct updates. Reuse the
  helper through the existing parent scope, and keep any helper needed by a
  separate crate or example private. Preserve named constructors and explicit
  `Type::default()` calls where they convey intent or are needed for inference.
- When a transformation owns an input that is no longer needed, consume it:
  use `.into_iter()` and move fields rather than borrowing and cloning them.
  Let inference supply iterator item types, such as `.collect::<Vec<_>>()`.
  Extend this ownership through private conversion helpers and their callers;
  keep borrowed public APIs, shared snapshots, retry state, and independently
  owned outputs intact. Do not add clones just to fit a borrowed helper or
  force moves that complicate an otherwise clear borrow. Clippy's
  `redundant_clone` rule catches mechanically detectable cases.
- Prefer standard-library helpers and direct expressions over manual glue.
  Preserve behavior, wire values, coordination filenames, and the declared
  minimum Rust version when replacing an implementation.
- Let tracing record native scalar and string values. Use explicit Display
  formatting for errors, path displays, or types that need it.
- Use Display formatting for ordinary strings in messages. Keep Debug when it
  serves a specific purpose, such as exposing invalid input's quotes/escapes,
  rendering structured values or durations, or implementing a debug visitor.
- Expand complex JSON objects for readability. Keep raw expected wire values
  and explicit enum variants in tests when they independently verify semantics.
- Check schema macro bodies and JSON literals by hand after formatting.
  Run both Clippy passes in `mise run clippy` so example tests are checked too.
- Prefer existing `k8s_openapi`, `kube`, or workspace types for complete objects
  and ordinary fixtures. Serialize typed objects at the transport boundary;
  do not build a JSON tree just to deserialize it into a known type.
  Explicit partial merge patches are a good use of `json::json!`: preserve
  absent fields instead of serializing a full resource with defaults or nulls.
  Raw JSON also fits open extension payloads, independent wire assertions, and
  deliberate malformed/defaulting tests. Document other schema gaps rather
  than substituting an unrelated Kubernetes type.

## Function ownership and conversions

- Put behavior that belongs to a local domain type in its inherent `impl`.
  Keep validation and formatting with the type whose invariants they need.
  Use `&self` for retained state and `self` when consuming an owned input;
  preserve borrowed public APIs and shared snapshots.
- Implement `From` for ordinary infallible value projections, `TryFrom` for
  fallible conversions, and `FromStr` for parsing when their contracts fit.
  Prefer implementing `From`/`TryFrom` over `Into`/`TryInto`. Do not add a
  redundant `to_wire` method beside an equivalent conversion implementation.
  Document fields that have no target representation and any wire-specific
  normalization; keep semantic distinctions explicit.
- Respect crate ownership and orphan rules. Put a conversion implementation
  in a crate owning one of its types. Use a fitting optional owner-crate
  conversion feature only when the architecture permits that coupling.
  Classic core's types/traits stay independent of generated gRPC and Kubernetes
  API dependencies, including optional ones. DRA core owns context-free
  OpenAPI projections and deliberately depends on schema-unselected OpenAPI;
  applications choose the schema. Protocol adapters remain in runtime layers.
  Do not reverse a foundational dependency or add a wrapper/extension trait
  solely to remove a free function.
- Keep free functions for standalone algorithms, multi-object orchestration,
  context-dependent transport policy, foreign types without a useful local
  owner, entry points and fixtures. Do not disguise pool-scoped validation or
  error policy as a context-free conversion. Avoid tuple-based `TryFrom`
  implementations that hide meaningful operation/context parameters.
- Before changing placement, trace callers, identify the invariant and
  owning crate, and check existing constructors, traits and builders. Preserve
  trust-boundary validation, error precedence, wire bytes, coordination
  paths and async cancellation/guard lifetimes. Keep independent wire and
  malformed-input assertions when updating callers.
- Use the ownership/conversion checklist in [CONTRIBUTING.md](CONTRIBUTING.md).
  Clippy checks conversion/naming mechanics; architectural ownership remains
  a review decision. Do not ban free functions with a name-based check.

## Synchronization primitives

- Prefer `parking_lot` over equivalent `std::sync` locks (`Mutex`, `RwLock`,
  `Condvar`, and `Once`) for synchronous coordination, including examples and
  tests. Clippy's `disallowed_types` rule enforces this preference.
- Use `tokio::sync` when tasks must await acquisition, a guard must span async
  work, or asynchronous channels, notifications, or initialization fit the
  lifecycle. An async function alone is not a reason to use an async mutex:
  keep short data-only critical sections synchronous and release their guards
  before `.await`. Avoid blocking runtime threads on long waits or I/O.
- The metadata registry uses `parking_lot::Mutex` for short lookups; its
  per-claim Tokio owned guards serialize async operations and remain owned by
  blocking filesystem work through RPC cancellation. Preserve that boundary.
- Keep published async mock lock APIs compatible. `std::sync::Arc`, `Weak`,
  atomics, and primitives without a `parking_lot` equivalent remain valid.
  Filesystem locks provide cross-process exclusion and cannot be replaced by
  in-process mutexes. Any necessary exception to the lint needs a local,
  documented reason.
