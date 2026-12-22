# Tasks

## 1. Verify the broker contract

- [ ] 1.1 Add a private Rust example and pinned local NATS test with TLS, an empty participant account and a rotating control probe. Verify successful reload, rejected configuration, denied anonymous access, untrusted CA, wrong hostname and plaintext refusal. Document the tested version and command.
- [ ] 1.2 Exercise two accounts with separate user NKeys and the same subjects. Verify account and connection observations, key-only removal, session closure, rejected old logins after same-UID reacquisition and unchanged peer connection IDs. Fail on incomplete evidence or timeout.
- [ ] 1.3 Implement the singleton broker supervisor with atomic configuration replacement and scoped observations. Test stale operations, concurrent slot changes, lost acknowledgments and deny-by-default process restart. Document the confirmation protocol and recovery limits.

## 2. Connect DRA ownership to broker provisioning

- [ ] 2.1 Implement conditional slot updates with versioned broker intent alongside the existing ownership data. Test worker decoding, fresh epochs, unchanged records, missing fields, object replacement and stale UID or resourceVersion conflicts against the mock API.
- [ ] 2.2 Integrate pool reconciliation and publication in both node modes. Verify the complete claim list precedes ownership changes, unauthorized occupancy blocks unsafe transitions and Ready follows confirmed empty-account activation without waiting for Pods.
- [ ] 2.3 Implement confirmed removal and NATS-aware withdrawal. Test interruption at each transition, stale confirmations, partial activation, broker loss, same-UID reuse, late claims and stale releases. Document the ordering and verify that failed retirement preserves inventory.

## 3. Enroll and run participants

- [ ] 3.1 Implement the init command and public arrival record. Test exact reservation and epoch checks, required CDI identity, controller-only skip policy, private file permissions and absence of credentials from status and diagnostics.
- [ ] 3.2 Reconcile membership from current Pod, claim and backend reads. Cover duplicate keys, failed or stale init status, disallowed namespaces, mismatched UIDs, terminating members and same-name replacements. Prove removal completes before replacement enrollment.
- [ ] 3.3 Implement the Rust participant with bounded TLS authentication, request/reply, responder startup and readiness checks. Verify distinct peer challenges, no responders outside the account and failed authentication after revocation. Document the Pod trust boundary.

## 4. Deploy with scoped access

- [ ] 4.1 Build the example and broker images and render both opt-in overlays. Verify the TLS Service, CA and Secret mounts, Pod anti-affinity, init-only API token, memory-backed seed volume, required worker strategy and absence of node components in controller-only mode. Document setup and rollback.
- [ ] 4.2 Add named Roles and bindings for the controller, broker and participants. Check rendered resources and live authorization for allowed operations and denials, including unrelated namespaces, Secret reads, Pod mutations and excess claim access. Document admission prerequisites.

## 5. Prove cross-node behavior

- [ ] 5.1 Add an opt-in Rust acceptance test with explicit disposable context, image checks and bounded waits. Verify cross-worker messaging, same-name claim isolation, controller restart, participant replacement, saturation, handoff, stable peer connections and guarded retirement.
- [ ] 5.2 Run both modes on separate native arm64 Kubernetes 1.37 clusters with Rosetta disabled. Exercise broker interruption and recovery, verify cleanup against the host baseline and record redacted evidence and limitations. Preserve the 1.38 replay fixture.
- [ ] 5.3 Run the existing example and broker regressions on both supported schemas, both strict Clippy passes, formatting, CI and strict OpenSpec validation. Check the normal runtime dependency tree excludes NATS and link the acceptance evidence from the example guide.
