# Tasks

## 1. Local device model

- [ ] 1.1 Add the simulated device to `dra/examples/fabric_node/`. Test conditional intents, effect confirmation and revision checks across worker reconstruction. Show that a retired handle cannot be reused even within one epoch.
- [ ] 1.2 Separate read-only shared ownership from worker-local changes. Verify stale activation, missing state, conflicting records and an old command delivered after detach cannot program a new endpoint. Document the required device guarantees and simulated durability boundary.

## 2. Preparation and recovery

- [ ] 2.1 Connect the worker through public `ClaimPreparer` and `validate_attachment` APIs. Test the required policy, rejected SkipAll, mismatched binding, deletion and a changed epoch between validation and effect. Assert one result per claim.
- [ ] 2.2 Exercise concurrent and repeated prepares, cancellation before and after device commit, lost replies and worker reconstruction. Verify one effective attach and a stable response only for a freshly validated allocation.
- [ ] 2.3 Implement conditional local detach and document when unprepare must return an error. Test interrupted detach, repeated cleanup, same-UID reacquisition, reattachment within an epoch and stale drain evidence. Verify a trusted current drain permits retry and leaves peers and shared state intact.

## 3. Runtime and external consumers

- [ ] 3.1 Use the metadata-enabled DRA service in an example test. Force a CDI publication failure in a temporary directory after successful attach. Retry after worker reconstruction and verify unchanged sibling results, one effective attachment and correct metadata.
- [ ] 3.2 Exercise ambiguous unprepare through the service. Verify a claim error preserves replacement metadata and CDI files, then verify safe retry and idempotent removal. Include a late completion while another worker remains attached.
- [ ] 3.3 Add copyable instructions and extend isolated consumer checks for the worker source. Run on both application-selected schemas and verify the standalone worker avoids Tonic, NATS and the kubelet stack.

## 4. Integration checks

- [ ] 4.1 Run formatting, both strict Clippy passes, all-target tests and doctests on 1.36 and 1.37. Run the independent consumers and strict OpenSpec validation. Record the simulated recovery coverage separately from live Kubernetes and physical device evidence.
