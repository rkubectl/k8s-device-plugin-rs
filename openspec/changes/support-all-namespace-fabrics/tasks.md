# Tasks

## 1. Namespace policy and ownership

- [x] 1.1 Introduce the private slot policy and shared constructor validation. Test fixed-set defaults, duplicate and invalid names, uniform pool configuration, conversion from a slot and rejection of mixed policies. Keep all-namespace construction internal until guarded retirement works.
- [x] 1.2 Apply the policy to owner and snapshot validation. Test incomplete identities, invalid namespace syntax, missing revision or epoch, exact owner matching and compatibility of existing serialized states and public validation methods.
- [x] 1.3 Reuse one complete claim list per pass. Assert request paths for all three scopes and zero writes on denied, truncated or malformed observations. Cover valid zero-request claims, unsupported and terminating holders, duplicate ownership, failed backend reads and independent slot progress.
- [x] 1.4 Document the tenant boundary and test equal claim names, namespaced status preconditions, namespace recreation, same-UID reacquisition, delayed writes and stale worker evidence. Verify local Pod membership, both worker reads, required attachment and refusal under SkipAll.

## 2. Guarded pool retirement

- [x] 2.1 Separate the dedicated drain predicate from the all-namespace pool check. Test both existing retirement methods on slots and pools, including rejection under the new scope, dedicated namespace leftovers and outside allocations.
- [x] 2.2 Implement guarded retirement with a live exclusion check and authenticated backend reads. Assert the order of both complete lists, conditional releases, fresh idle verification and withdrawal. Test pending and generated demand, in-flight work and loss of exclusion before each mutation.
- [x] 2.3 Inject matching allocations at either list, including unknown devices and terminating or unsupported claims. Verify no unsafe release or withdrawal, refusal on either incomplete list and successful retirement with unrelated claims and other writers intact.
- [x] 2.4 Exercise missing, extra, replaced or non-idle records, partial release, lost responses and unconfirmed revocation. Verify retries require fresh evidence and cannot restore stale access. Document the backend and barrier obligations and recovery sequence.
- [x] 2.5 Expose both all-namespace constructors and the guarded pool operation together. Compile a public consumer showing standalone and multi-slot use, including retirement, on the supported 1.36 and 1.37 schemas. Check existing consumers unchanged.

## 3. Isolated deployment and acceptance

- [x] 3.1 Extend the two-slot shared fabric fixture with a separate opt-in deployment and retirement job. Verify controller, worker and retirement permissions, failure on denied reads or status writes, tenant isolation and unchanged default manifests. Document admission, quota, barrier verification, migration and rollback.
- [x] 3.2 On an isolated native arm64 Kubernetes 1.37 two-worker profile with Rosetta disabled, exercise equal names, a new tenant, namespace deletion and recreation, revocation and reuse in required and controller-only modes. Confirm unrelated claims survive guarded retirement and verify the writer's inventory is gone.
- [x] 3.3 Run the regular Kubernetes 1.38 scheduler checks with 1.37 bindings. Record coverage separately from worker acceptance, including the allocator exclusion mechanism, and restore the original profiles and context.
- [x] 3.4 Run formatting, both Clippy passes, schema and consumer checks, strict OpenSpec validation and CI. Record evidence and remaining deployment limits in the DRA guide and Bead c3yr before assessing release readiness.
