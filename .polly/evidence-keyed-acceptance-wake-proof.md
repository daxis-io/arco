# Evidence: draft durable immediate wake for one keyed worker-pull acceptance

Status: **implemented, not executed locally.** No test, clippy or cargo command ran
in this worktree. Every Rust check below is deferred to hosted CI. All identifiers
are synthetic; no tokens, account IDs, bucket names or secrets appear here.

## Pinned revisions

| Item | Value |
| --- | --- |
| Base (preserved, #691 head) | `808c3e862383886f1835f8f17f03e8ed06671774` |
| Base tree | `bb83d66f7d99340cc5921d8512f9ef8c50bf996e` |
| Source commit this evidence covers (code) | `d969e4d18c0d30d89df51174a5919c80c77beb30` |
| Source tree (code) | `bd4ece0c38d9b67e67255878d339e54d6d8a0563` |
| Stack base for the draft PR | `polly/worker-pull-wake-acceptance-control` (#691) |

Not modified: `polly/flow-pointer-envelope-readers` (#642 base), `polly/flow-worker-pull-pointer-claim` (#642 head), `polly/worker-pull-winning-publication` (#644).

## Local gates: none run

| Gate | Result | Reason |
| --- | --- | --- |
| `cargo build` / `cargo test -p arco-flow` / `cargo test -p arco-api` | **not run** | Operator instruction: no local cargo. Build storage unavailable (Data volume at 100%, Archil CLI absent). Shared target at `/Users/ethanurbanski/arco/target` untouched. |
| `cargo clippy` with warnings denied (touched crates) | **not run** | Same as above. |
| `cargo fmt --check` | **not run** | Not invoked. Instead `rustfmt --edition 2024` was applied to the five touched files to match `rustfmt.toml`. Formatting only; not a gate. Hosted `cargo fmt --check` is the gate. |
| Focused test collection (`cargo test -- --list`) | **not run** | Same as above. No counts are claimed. |
| Hosted GitHub Actions on the draft PR | **pending** | Authoritative gate, per the operator. Results are on the PR. |

Editor (rust-analyzer) diagnostics appeared only for unchanged code and proc-macros that were not built. Those are not compiler results and are not gates.

## Activation doc check (before coding)

`flow-activation-chain-design.md` pins `origin/main` `35dff7aa`. Current `origin/main` is `700440dc`. The proof's assumptions hold on current main:

- Pull workspaces are rejected by the push dispatcher (`dispatcher_service.rs`, `use the worker-pull host for this workspace`).
- Pull advance returns `immediate_work` and `next_deadline`.
- Keyed reservations (`get_reservation`, `reservation_path`) exist in `routes/orchestration.rs`.
- The fold-capability registry is unchanged on main.

One divergence, not a contradiction: main's `AcceptedIdentity` has added a `terminal: Option<SelectedTerminal>` field. This branch lacks it, so a merge conflict is expected. Neither `808c3e86` nor `700440dc` contains the other.

## Design implemented

- **Capability.** `worker_pull.immediate_wake.v1` added to `SUPPORTED_FOLD_CAPABILITIES`. `fold_capability_ready` returns true for it, a marker only: fold semantics do not change.
- **Binding.** When `durableWakeDraft` is set, `accept_plan` adds the capability to the `RunTriggered` and `PlanCreated` events, as the dependency-release binding does. The publication that selects the acceptance enables the capability on the manifest in the same revision.
- **Entry.** `AcceptedIdentity` gains `wake_marked: bool` and `wake: Option<ImmediateWake>`. `ImmediateWake` holds `generation` (1), `delivery_id` (`wake:<run_id>:1`), `acceptance_event_id` (the trigger event ID) and `pending` (true). The fields are omitted when unmarked, so unmarked entries serialize exactly as before.
- **Deviation.** The brief asks the entry to keep the *original acceptance revision*. The revision ULID is minted after the decision, so the decision cannot record it. The accepting trigger event ID is used instead: it is known up front and it survives successors.
- **Fail-closed validation.** `validate_wakes(manifest)` runs in `transact_locked` before every decision, including the same-key retry. It checks: the selected capability first (`manifest_supports`); then that a marked entry has its binding; then that generation, delivery ID, and `pending` match. Any failure is a `Conflict` (409). It never re-accepts.
- **Same-key retry.** When an existing entry matches the plan, the retry must name the same accepting event ID as its wake, or it is a conflict.
- **Opt-in.** `WorkerPull::with_durable_wake_draft()` rebinds `config_id`, so a restart without the flag fails closed. The pilot file key is `durableWakeDraft`, default off.

## Focused test (written, not executed)

`durable_wake_draft_binds_one_keyed_acceptance_across_lost_reply_and_newer_claim`, in `crates/arco-api/src/worker_pull_pilot_tests.rs`. It uses the existing pilot HTTP path, the pointer-fault backend with claim-aware reads, and the keyed-replay route.

Steps the test encodes:

1. Fault 1. The proposal is staged, the pointer is not selected. Assert the pointer is unchanged and `visible_manifest()` is `None`.
2. Fault 2. The publication selects the proposal, and the reply is lost. Assert the retryable 503 and that the pointer reply was dropped.
3. Reader check on the restarted router: `wake_marked`, `wake` (generation 1, delivery ID, acceptance event ID, pending), the manifest carries the capability, and both events carry it. Assert no timers and no dispatches.
4. Same-key retry: 200, `created: false`, same run and plan IDs, selected manifest and pointer bytes unchanged.
5. Newer claim publishes a successor. Assert the entry is unchanged and the revision moved. Same-key retry again: 200, `created: false`, successor unchanged.
6. Four fail-closed mutations of the selected manifest: absent binding, mismatched delivery ID, unselected capability, unreadable binding. Each must return a non-success, must not move the pointer, and is then restored. After restore, the retry succeeds.

Expected pass/skip counts: **not measured.** The test has not run.

## Acceptance-table checkpoints

| Checkpoint | Status |
| --- | --- |
| Proposal staged, pointer not selecting it: proposed identity and obligation absent from selected state | Written; **not executed** |
| Publication selects; lost reply; same-key retry: `created: false`, no second acceptance or generation, zero dispatch | Written; **not executed** |
| Recovery after a newer claim and successor publication; binding validated before interpretation; absent/mismatched/unreadable binding fails closed | Written; **not executed** |
| Pre-existing claim, attempt and dispatch guards unchanged | Source unchanged; `transact_locked` only gains a check before `decide`. Not executed. |
| Process exits after publication and before arming delivery | **Deferred** (arming is a later gate) |
| Arm response lost, or a newer claim intervenes, with acknowledgement fencing | **Deferred** (no arming or acknowledgement in this draft) |

Revision IDs before publication, after publication and after the retry, plus the plan digest and the obligation values, are **not captured**. They exist only as output from a run that did not happen here.

## Deferred later gates (not implemented, not claimed)

1. Compatibility, retention and rollback for existing workspaces. This includes the older-compactor barrier: a compactor without the capability refuses the schema version. Flow and fence owners must review it.
2. Actual process restart and resumption, separate from the in-test router restart.
3. Provider delivery and arming, with the same delivery identity.
4. Generation-fenced acknowledgement, so stale acknowledgements cannot clear a newer obligation.
5. Enabling the draft beyond this opt-in test configuration.
6. Reconciling the `terminal` field main added to `AcceptedIdentity`.

No provider or cloud resource was provisioned for this proof.
