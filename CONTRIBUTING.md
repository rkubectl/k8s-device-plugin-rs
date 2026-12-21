# Contributing

Start with [AGENTS.md](AGENTS.md) for issue tracking and repository conventions.
Track implementation and validation in Beads and commit the synchronized
`.beads/issues.jsonl` with the work. Preserve unrelated local edits.

## Rust ownership and conversions

Identify the invariant and the type responsible for it before adding a helper.
Prefer an inherent method when behavior uses that type's state or invariants.
Use the standard conversion traits when the source/target pair describes the
operation naturally: `From` for infallible projections, `TryFrom` for fallible
conversions, and `FromStr` for parsing. An equivalent `to_wire` wrapper adds no
value beside `From`; callers can use `.into()` or the target's `from` method.

Choose ownership deliberately. Consume values that are no longer needed and
move their fields. Borrow retained snapshots, retry state and shared data;
do not add a clone merely to fit a helper's signature. Preserve semantically
distinct constructors such as version attributes, and document intentional
wire projections/normalization rather than implying a reversible conversion.

Rust orphan rules apply across workspace crates. DRA cannot implement
`From<dra_core::PoolDevice>` for an OpenAPI device because both types are foreign.
Classic core's types and traits stay independent of generated gRPC and
Kubernetes API types, including optional dependencies. DRA core owns
context-free OpenAPI projections for its own types and deliberately depends on
schema-unselected OpenAPI. Keep protocol adapters in the runtime and use free
functions where neither endpoint has a useful local owner. Applications choose
the Kubernetes schema.
Use a standard conversion where one of the types is already local, such as
the metadata journal projection or the accelerator example's pair model.
Do not move domain types or invert foundational dependencies merely to satisfy
a style preference. Applications continue to select their Kubernetes schema.

Free functions fit algorithms, orchestration, contextual transport policy,
foreign-type operations, entry points and fixtures. A conversion requiring
pool-scoped validation, retry history or explicit driver context may be clearer
as a function or method with those parameters. Do not introduce single-use
wrapper types, extension traits or tuple-based conversions solely to eliminate
free functions. A test fixture helper should name a useful scenario rather
than duplicate an existing constructor.

## Review checklist

- Check import groups, module aliases, inferred defaults, diagnostics and
  test fixtures against [AGENTS.md](AGENTS.md). Inspect code inside schema
  macros and JSON literals directly because rustfmt can leave them untouched.
- Does the behavior have a responsible type? Is it already provided by an
  existing method, constructor, builder or standard trait?
- Does a conversion's ownership, fallibility and meaning fit `From`,
  `TryFrom` or `FromStr`, without a redundant parallel API?
- Is the implementation legal in its owning crate? Are the architecture's
  dependency boundaries intact, including classic core independence and consumer
  schema selection?
- Is retained state borrowed and consumed input moved? Are semantic/wire
  distinctions and any non-reversible projections documented?
- Are trust-boundary checks, error ordering, wire values/bytes, stable names,
  and async guard/cancellation lifetimes preserved?
- Do existing independent wire/malformed-input tests still prove the contract?
  Have changed feature combinations and both supported schemas been checked?

## Validation

Write substantial new validation tools in Rust. Small shell scripts are
fine for straightforward command sequences. Keep existing Python tools
until their next substantial change. For shared fabric validation, use
the current runner for the Kubernetes 1.38 replay (`wtd6`), then verify
the private Rust `xtask` against that baseline before retiring the Python
runner and its tests (`qr2n`).

Run `mise run ci` for formatting, strict Clippy, tests, tooling and independent
consumer checks. Direct Cargo commands use
`K8S_OPENAPI_ENABLED_VERSION=1.36` or `1.37` when OpenAPI is enabled; classic
and schema-free core/Quantity consumers must continue to work without it.
Run schema builds sequentially or use isolated target directories.

`mise run clippy` checks both ordinary targets and the example test
harnesses. Keep the separate `--examples --profile test` pass in local
and hosted CI. The ordinary `--all-targets` pass compiles examples as
binaries and can miss their `#[cfg(test)]` code. CI runs both passes
with default and all features on each supported schema.

The independent core consumer check exercises default, minimal and all core
features without a Kubernetes schema and rejects transport/API dependencies.
Clippy's explicit `from_over_into`, `infallible_try_from`,
`should_implement_trait`, `wrong_self_convention` and `new_ret_no_self` rules
enforce mechanical conventions. They cannot determine architectural ownership;
the checklist is required. Generated and vendored code is excluded from
ownership refactoring. See the [ownership assessment](docs/plans/zw5-function-ownership.md)
for concrete decisions and retained-function examples.
