# Evidence: draft durable immediate wake for one keyed worker-pull acceptance

Status: **verified by hosted CI on code head `4decb49d`.** No cargo, clippy or test command ran locally. Standalone `rustfmt --edition 2024` was used for formatting only; it is not a gate. Every Rust gate ran in hosted GitHub Actions. All identifiers are synthetic. No tokens, account IDs or bucket names appear here.

## Pinned revisions

| Item | Value |
| --- | --- |
| Current verified code head | `4decb49dc37ab37c01de7c55f595be685ebc48d1` (tree `576da1f077b64f9d636bbd6c4dc1a0b60fcc877e`) |
| Verifying run for the current head | [50887171457](https://github.com/daxis-io/arco/actions/runs/50887171457), `workflow_dispatch`, success |
| Previous verified code commit (historical receipt) | `31bd568654d80c9390c1e2b6ca124667e3ffce03` (tree `d9cd6a2a123ac5f2bf2a00e56dff686914663875`), verified by run 50709582381 |
| Merge-state commit on this branch | `b0eb0ff66cc92fbbd9e343c8649671d61ee1e668`, which merges the refreshed #691 (`6d4ddad6`) into this branch |
| Evidence commit | The docs-only commit that changes this file. Its SHA is reported with the PR, not inside this file. |
| Base (preserved, #691 head before the merge) | `808c3e862383886f1835f8f17f03e8ed06671774` (tree `bb83d66f7d99340cc5921d8512f9ef8c50bf996e`) |
| Stack base for PR #762 | `polly/worker-pull-wake-acceptance-control` (#691) |

Not modified: the #642 branches (`polly/flow-pointer-envelope-readers`, `polly/flow-worker-pull-pointer-claim`) and #644 (`polly/worker-pull-winning-publication`).

## Merge state and review round (`b0eb0ff6` to `4decb49d`)

Commits added in this round, in order:

| Commit | Change |
| --- | --- |
| `b919c351` | B2 fix. Terminal capture compares wake-marked rows against the frozen capabilities plus the wake. Adds the claim accessor and the claim-aware preflight primitive in arco-flow. |
| `38b0b709` | B1 fix. The draft enables pointer takeover. Submission, snapshot and replay reads become claim-aware only when the host takes the claim. The proof test asserts the claims and compares decoded logical pointers. |
| `042a8e2a` | Adds the terminal-replay-after-expiry test under the draft (B2 test). |
| `4decb49d` | Formatting only: `rustfmt --edition 2024` on the touched files. It fixes the Format failure of run 50882740800. This is the current head. |

Hosted runs in this round:

| Run | Head | Event | Result |
| --- | --- | --- | --- |
| [50879369950](https://github.com/daxis-io/arco/actions/runs/50879369950) | `b0eb0ff6` | `workflow_dispatch` | success. Post-merge baseline, started before this round. |
| [50882740800](https://github.com/daxis-io/arco/actions/runs/50882740800) | `042a8e2a` | `workflow_dispatch` | failure in Format only. Every other job passed, including Clippy, API and Flow Tests, Core Tests and Test. Offending hunks: `crates/arco-api/src/worker_pull_pilot.rs:245` (a `pilot_acceptance_error` line over width), `worker_pull_pilot_tests/selected_terminal.rs` lines 451 and 468 (`assert_eq!` arguments), and `worker_pull_pilot_tests.rs:922` (an `assert!` over width). Fixed by `4decb49d`. |
| [50887171457](https://github.com/daxis-io/arco/actions/runs/50887171457) | `4decb49d` | `workflow_dispatch` | success, every job. This verifies the current head. |

## Review findings verified against the code (B1 and B2)

Both blocking findings were **confirmed** by reading the code at `b0eb0ff6`. Line numbers below are for that commit unless marked as current.

### B1: pointer claims were never acquired (confirmed)

- `crates/arco-api/src/worker_pull_pilot.rs:119-124`: the loader called `with_selected_terminal_replay()` and, when the draft was on, `with_durable_wake_draft()`. It never called `with_pointer_takeover_fence()`.
- Across the workspace, `with_pointer_takeover_fence()` is called only from `crates/arco-flow/src/orchestration/worker_pull/tests/pointer_takeover.rs` (lines 13, 18 and 562).
- `crates/arco-flow/src/orchestration/worker_pull.rs:1418-1441`: lock acquisition and `ClaimedPointer::acquire` run only when `pointer_claim_enabled` is set. For the pilot it never was.
- Replay and submission used read modes that refuse a claim. `routes/orchestration.rs` (reconcile) called `require_submission_pointer`, which uses `ReadPointer::LegacyEffects`, and `load_orchestration_projection(…, true)`, which uses `load_state_for_legacy_effects`. `compactor/pointer.rs` calls `require_unclaimed()` for those modes. The create-run preflight used the same mode.
- The proof test set only `bind_pointer_reads` and never acquired a claim. Its epoch assertions ordered fenced publications, not claims.

Fix:
- With `durableWakeDraft` on, the pilot also calls `with_pointer_takeover_fence()` on the same host (`crates/arco-api/src/worker_pull_pilot.rs:124` now). Default off is unchanged.
- Claim-aware reads run only when the host takes the claim. These are `state::require_claim_aware_workspace_pointer` (`crates/arco-flow/src/orchestration/state.rs:50`, `ReadPointer::Logical`), `require_submission_pointer(storage, claims)` (`worker_pull_pilot.rs:240`), `pilot_pointer_claims` (`routes/orchestration.rs:4286`), and the replay lookup's `!claims` (`routes/orchestration.rs:4307`). The snapshot preflight passes the same flag.
- No change to the fence semantics was needed, so there was no blocker to report.

How the proof now shows a claim was acquired, in `crates/arco-api/src/worker_pull_pilot_tests.rs`:
- **Line 1405, `assert_claim(&staged_bytes)`**, runs after the first POST's selection write has failed by fault injection. The stored pointer must still be an envelope with `envelope_version == 1`, `claim.lease_sequence > 0`, and a non-empty `claim.acquisition_id`. The selection write never landed, so only the claim CAS can have written that envelope: `ClaimedPointer::acquire`'s `put_raw` with `WritePrecondition::MatchesVersion` (`crates/arco-flow/src/orchestration/compactor/pointer/claim.rs:124-128`). The same step asserts the logical pointer equals the pre-proposal pointer.
- **Line 1433, `assert_claim(&selected_pointer_bytes)`**, checks the lost-reply selection carries a claim.
- **Line 1513, `assert_claim(&successor_pointer_bytes)`**, checks the newer-claim successor carries a claim.
- Pointer comparisons across retries use the decoded logical pointer (`logical_pointer`, line 910). A claim rewrites only the envelope, so raw-byte equality was the wrong check.
- Fault 2 is aimed at the selection write only. `is_claim_write` (line 70) treats an envelope whose logical bytes equal the stored logical bytes as the claim CAS, and skips the armed fault for it.

### B2: wake-marked runs lost terminal replay after expiry (confirmed)

- The wake is bound to the publication events only. `bind_immediate_wake` (`worker_pull.rs:340-352`) runs after the frozen plan is persisted, so the frozen plan keeps its original capabilities.
- `worker_pull/selected_terminal.rs` compared the folded run and task rows with the frozen plan exactly: `run.fold_capabilities != trigger.fold_capabilities` and `task.fold_capabilities != created.fold_capabilities`. The folded rows carry the published set, which includes the wake. Every wake-marked run therefore failed the comparison.
- Capture (`crates/arco-flow/src/orchestration/compactor/service.rs:1138-1149`) returned no terminal for an eligible run. The projection was pruned. The same-key POST then returned PENDING with `stateUnavailable: true` (`TriggerRunResponse::replayed`).

Fix (`b919c351`): the expected sets are the frozen capabilities plus `WORKER_PULL_IMMEDIATE_WAKE_V1` when the identity is wake-marked (`publication_fold_capabilities`, `worker_pull.rs:357` now). Both comparisons stay exact. An identity that is not wake-marked compares against the frozen set, as before.

Test: `durable_wake_keyed_terminal_replay_survives_projection_expiry` (`042a8e2a`, `crates/arco-api/src/worker_pull_pilot_tests/selected_terminal.rs`). It enables the draft, checks that the publication carries the wake and the frozen plan does not, expires the projection through the existing frontier rollover, and asserts the terminal summary is retained (`terminal` = 1). It then asserts that the same-key POST returns `(200, expected)`: `created: false`, `SUCCEEDED`, no `stateUnavailable`.

Default off: the existing `opted_in_keyed_post_*` and `keyed_terminal_replay_*` tests run with the draft off. They passed in run 50887171457.

Honest note: neither new test was observed failing on `b0eb0ff6`. I did not make a red run. The verdicts rest on the code reading above, and the green run shows the fixed code passing.

**Gate relaxations added in this round: none.** No `#[allow]` was added and the xtask allowlist was not changed.

## Hosted gates (current head)

**Run:** https://github.com/daxis-io/arco/actions/runs/50887171457
**Event:** `workflow_dispatch` on `polly/keyed-acceptance-wake-proof` at `4decb49d`. Conclusion: `success`.

Per-job conclusions:

| Job | Conclusion | Job |
| --- | --- | --- |
| Format | success | [157073738401](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738401) |
| Clippy | success | [157073738291](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738291) |
| Check | success | [157073738262](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738262) |
| Core Tests | success | [157073738514](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738514) |
| API and Flow Tests | success | [157073738492](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738492) |
| Compile-Negative Tests | success | [157073738440](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738440) |
| Doc Tests | success | [157073738517](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738517) |
| Docs | success | [157073738636](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738636) |
| Gates | success | [157073738476](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738476) |
| Proto Compatibility | success | [157073738735](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738735) |
| Python Tests | success | [157073738101](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738101) |
| Cargo Deny | success | [157073738622](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738622) |
| Cargo Deny (Advisories) | success | [157073738526](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073738526) |
| Test (aggregate) | success | [157089298161](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157089298161) |
| Dependency Review | skipped (pull_request only) | [157073740173](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073740173) |
| Release Tag Discipline | skipped (tag push only) | [157073740894](https://github.com/daxis-io/arco/actions/runs/50887171457/job/157073740894) |

### Focused test results

The proof and the new test live in `crates/arco-api/src/worker_pull_pilot_tests.rs` and `crates/arco-api/src/worker_pull_pilot_tests/selected_terminal.rs`. Both compile into the `arco-api` library test binary.

- Command (API and Flow Tests step): `cargo test -p arco-api --all-features --lib`
- Verbatim result line:

  `test result: ok. 410 passed; 0 failed; 3 ignored; 0 measured; 0 filtered out; finished in 11.27s`

- The three ignored tests are child-process helpers that CI runs in their own steps: `terminal_replay_actor`, `packaged_terminal_fixture_actor` and `recovery_actor`. They are from the merged stack, not from this round.
- Verbatim `... ok` lines from the same step:

  `test worker_pull_pilot_tests::durable_wake_draft_binds_one_keyed_acceptance_across_lost_reply_and_newer_claim ... ok`

  `test worker_pull_pilot_tests::selected_terminal::durable_wake_keyed_terminal_replay_survives_projection_expiry ... ok`

- The `arco-flow` library with `--features test-utils`, same run: `test result: ok. 887 passed; 0 failed; 0 ignored`.
- The job log's test steps contain no test failure lines.

The counts above are test functions. The earlier `395 passed` figure in the receipt below is for `31bd5686`, before the merge brought in main's tests.

## Historical receipt: `31bd5686` (kept, not the current head)

**Run:** https://github.com/daxis-io/arco/actions/runs/50709582381
**Event:** `workflow_dispatch` on branch `polly/keyed-acceptance-wake-proof` at `31bd5686`.

This is not a `pull_request` check. Every `ci.yml` run on this branch is `workflow_dispatch` (runs 50702309500, 50704253997, 50706840162, 50709582381, 50879369950, 50882740800, 50887171457). `ci.yml` declares `pull_request` for base `main`, so the dispatch route was added in commit `d37213cf`, which adds only `workflow_dispatch:`. The head of #691 (`808c3e86`) has no `ci.yml` run at all. I have not determined why #644's head got a `pull_request` run on its non-main base while this PR's heads did not.

| Job | Conclusion | Job |
| --- | --- | --- |
| Format | success | [156476782037](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782037) |
| Clippy | success | [156476782350](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782350) |
| Check | success | [156476782392](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782392) |
| Core Tests | success | [156476782550](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782550) |
| API and Flow Tests | success | [156476782558](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782558) |
| Compile-Negative Tests | success | [156476782441](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782441) |
| Doc Tests | success | [156476782362](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782362) |
| Docs | success | [156476782493](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782493) |
| Gates | success | [156476782433](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782433) |
| Proto Compatibility | success | [156476782509](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782509) |
| Python Tests | success | [156476782630](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782630) |
| Cargo Deny | success | [156476782665](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782665) |
| Cargo Deny (Advisories) | success | [156476782563](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476782563) |
| Test (aggregate) | success | [156483899824](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156483899824) |
| Dependency Review | skipped (pull_request only) | [156476783886](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476783886) |
| Release Tag Discipline | skipped (tag push only) | [156476784086](https://github.com/daxis-io/arco/actions/runs/50709582381/job/156476784086) |

Its verbatim result line for the API library step: `test result: ok. 395 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 4.49s`. The proof test showed `durable_wake_draft_binds_one_keyed_acceptance_across_lost_reply_and_newer_claim ... ok`.

## Earlier runs on this branch (not gates for the current head)

| Run | Head | Result | Cause and fix |
| --- | --- | --- | --- |
| [50702309500](https://github.com/daxis-io/arco/actions/runs/50702309500) | `d37213cf` | failure: Clippy, Core Tests, Test | Clippy `match_same_arms` at `compactor/service.rs` (the wake arm duplicated the dependency-release arm). Clippy `too_many_lines` at `worker_pull.rs:752` (`accept_plan`, 105/100 lines). Core Tests: the xtask `flow-boundary-check` rejected the direct `arco_flow::orchestration::compactor` imports at `worker_pull_pilot_tests.rs:10-11`. Those imports came in with the #691 control commits: `808c3e86` has them, while #642's head `2d4ec87c` and #644's head `8ba8bd61` do not. It also failed three `ci_parity` tests, since `xtask ci` runs that check first. Fixed by `25e29409`. |
| [50704253997](https://github.com/daxis-io/arco/actions/runs/50704253997) | `25e29409` | failure: Clippy, API and Flow Tests, Test | Clippy `items_after_statements` at `worker_pull_pilot_tests.rs:1440`. API and Flow Tests: one arco-flow test, `orchestration::worker_pull::tests::running_expiry_reopens_full_disk_authority_then_uses_existing_retry_policy`, returned `Retryable("worker-pull invocation timed out")`. **Not root-caused.** It is outside the wake proof. The arco-flow source is identical from `25e29409` to `31bd5686`. The same test passed in runs 50706840162 and 50709582381. Fixed for Clippy by `10de22e5`. |
| [50706840162](https://github.com/daxis-io/arco/actions/runs/50706840162) | `10de22e5` | failure: Clippy | `type_complexity` at `worker_pull_pilot_tests.rs:1441`, the inline five-tuple case array. Fixed by `31bd5686`. |
| [50879369950](https://github.com/daxis-io/arco/actions/runs/50879369950) | `b0eb0ff6` | success | Post-merge baseline for the refreshed #691. |
| [50882740800](https://github.com/daxis-io/arco/actions/runs/50882740800) | `042a8e2a` | failure: Format only | Three rustfmt hunks in the new assertions (see the merge-state table). Fixed by `4decb49d`. Other jobs passed. |

## Fix commits and relaxations pending review

| Commit | Change | Gate status |
| --- | --- | --- |
| `25e29409` | Merged the same-body match arms in `fold_capability_ready`. Added `#[allow(clippy::too_many_lines)]` on `accept_plan` (`worker_pull.rs:752`). Added one xtask allowlist entry for the test file (`tools/xtask/src/main.rs:2082`). | **Two relaxations, pending review** (see below). The arm merge is not a relaxation. |
| `10de22e5` | Inlined the corruption function-pointer type. | No relaxation. |
| `31bd5686` | Named the case tuple as a module-level `Corruption` alias. | No relaxation. |
| `b919c351`, `38b0b709`, `042a8e2a`, `4decb49d` | B2 fix, B1 fix, B2 test, formatting. | No relaxation added. |

**Pending review: gate relaxations.**

1. `#[allow(clippy::too_many_lines)]` on `WorkerPull::accept_plan`, `crates/arco-flow/src/orchestration/worker_pull.rs:752`. The function is 105 lines after the wake binding. The allow is local to that function.
2. An xtask `flow-boundary-check` allowlist entry for `crates/arco-api/src/worker_pull_pilot_tests.rs`, `tools/xtask/src/main.rs:2082`. The stated reason is "test-only pilot proof reads the selected compactor manifest and fold directly; no production path imports it". A reviewer should decide whether test-only imports belong on this allowlist, or whether a flow-owned test helper should replace them.

Production diff against base `808c3e86`: two lines are removed, and both are reworked. The dependency-release match arm is merged into an or-pattern with the wake arm, with the same result. `let events` becomes `let mut events`. No existing claim, attempt or dispatch guard line is removed. The later commits change no existing guard.

## Local gates: none run

| Gate | Result | Reason |
| --- | --- | --- |
| `cargo build`, `cargo test`, `cargo clippy` | **not run** | Operator instruction: no local cargo. |
| `rustfmt --edition 2024 --check` | run for formatting only, on the touched files, in `4decb49d` | Not a gate. The hosted `Format` job is the gate. |
| Focused test collection | **not run** | Counts above come from the hosted log. |

## Design implemented

- **Capability.** `worker_pull.immediate_wake.v1` is in `SUPPORTED_FOLD_CAPABILITIES`. `fold_capability_ready` returns true for it. It is a marker only: fold semantics are unchanged. It changes the older-compactor barrier, so it needs Flow and fence owner sign-off.
- **Opt-in.** The pilot file key `durableWakeDraft` (default off, `crates/arco-api/src/worker_pull_pilot.rs:41`) calls `WorkerPull::with_durable_wake_draft()`. That rebinds `config_id`, so a restart without the flag fails closed. The same branch also calls `with_pointer_takeover_fence()` (`worker_pull_pilot.rs:124`).
- **Claims.** With the draft on, every transaction takes the workspace pointer claim, including same-key replays, which go through `accept_plan`. Claim-aware reads apply only when the host takes the claim.
- **Binding.** When the draft is on, `accept_plan` adds the capability to the `RunTriggered` and `PlanCreated` publication events. The publication that selects the acceptance enables the capability in the same revision.
- **Entry.** `AcceptedIdentity` has `wake_marked: bool` and `wake: Option<ImmediateWake>`. `ImmediateWake` holds `generation` (1), `delivery_id` (`wake:<run_id>:1`), `acceptance_event_id` (the trigger event ID), `acceptance_revision` and `pending` (true).
- **Original acceptance revision: recorded.** `acceptance_revision` is stamped at first selection. In `compactor/service.rs`, the `pull.is_some()` branch runs right after `manifest.revision_ulid` is assigned and before the candidate is written. It calls `PullState::stamp_acceptance_revision`, which touches only unstamped entries. Successors keep it.
- **Validation.** `validate_wakes(storage, manifest)` runs in `transact_locked` before every decision, including the same-key retry. The requirement comes from the selected revision. When it carries the capability, every accepted entry must be a marked wake acceptance. The check covers, in order: the marker; the binding; generation, delivery ID and `pending`; a non-empty trigger ID and a stamped revision; and the trigger ID against the persisted accepted plan (`load_accepted_run_plan`, checksum-verified). Any failure is a `Conflict` (409), except the unreadable case, which is 503. Nothing re-accepts a run.
- **Terminal capture.** Terminal capture for a wake-marked run compares against the frozen capabilities plus the wake. Non-wake-marked runs are unchanged.
- **Same-key retry.** When an existing entry matches the plan, the retry must name the same accepting event ID as its wake, or it returns a conflict.

## Focused test: executed in hosted CI

`durable_wake_draft_binds_one_keyed_acceptance_across_lost_reply_and_newer_claim`, in `crates/arco-api/src/worker_pull_pilot_tests.rs`. It passed on `4decb49d` (verbatim above). It uses the pilot HTTP path, the pointer-fault backend with body-bound reads, and the keyed-replay route. Pointer comparisons use decoded logical content.

1. **Fault 1.** The first POST's selection write fails. The pointer must carry a claim envelope (`assert_claim`, line 1405) and its logical content must equal the pre-proposal pointer. `visible_manifest()` is `None`.
2. **Fault 2.** The publication selects the proposal and the reply is lost. The test asserts the retryable 503, that the pointer reply was dropped, and that the selected pointer carries a claim (line 1433).
3. **Reader check, after an in-process router restart.** The test asserts `wake_marked`, the wake fields (generation 1, delivery ID, acceptance event ID, pending), and the capability on the manifest and on both events. It asserts zero timers and zero dispatches. It asserts `accepted_runs` has exactly one entry, before any retry.
4. **Same-key retry.** The test asserts 200, `created: false`, the same run and plan IDs, and an unchanged selected manifest and logical pointer.
5. **Newer claim and successor.** The successor carries a claim (line 1513). Its pointer and manifest epochs are greater than the first selected ones. The entry is unchanged and `acceptance_revision` equals the first selected revision. The same-key retry returns 200 with `created: false`, and the logical pointer is unchanged.
6. **Different valid payload, same key.** The test asserts 409 with `run_key '<key>' already reserved with different trigger payload`, and an unchanged logical pointer.
7. **Five corruptions of the selected manifest**, each asserting its own status and message. Each must leave the logical pointer unchanged, and each is restored afterwards.
   - Both wake fields removed: 409, "selected worker-pull acceptance lacks its wake marker".
   - Wrong non-empty trigger ID: 409, "does not match the accepted plan".
   - Mismatched delivery ID: 409, "does not match its acceptance".
   - Unselected wake capability: 409, "selected worker-pull wake capability is absent".
   - Unreadable binding: 503, "needs a retry with the same run key", and the reader fails to decode it.
8. **After restore**, the same-key retry returns 200 with `created: false`. The successor manifest and logical pointer are unchanged.

**Revision IDs and digests are not captured as artifacts.** The test asserts them in-process. The CI log holds no revision strings, because cargo suppresses stdout of passing tests.

## New focused test: terminal replay after projection expiry

`durable_wake_keyed_terminal_replay_survives_projection_expiry`, in `crates/arco-api/src/worker_pull_pilot_tests/selected_terminal.rs`. Passed on `4decb49d`. It enables the draft, checks the wake is on the publication and not on the frozen plan, expires the projection by the frontier rollover, asserts `terminal` = 1 on the selected identity, and asserts the same-key POST returns `(200, expected)` with `SUCCEEDED` and no `stateUnavailable`.

## Acceptance-table checkpoints

| Checkpoint | Status |
| --- | --- |
| Proposal staged, pointer not selecting it: proposed identity and obligation absent from selected state | **Proven by hosted test**: step 1. |
| Publication selects the proposal; lost reply; same-key retry returns `created: false`, no second acceptance or wake generation, zero dispatch before advance | **Proven by hosted test**: steps 2 to 4, with wake generation 1 asserted. |
| Recovery after a newer claim and successor publication; binding validated before interpretation; absent, mismatched or unreadable binding fails closed | **Proven by hosted test**: steps 5 to 8, with a specific message per case. Fence ordering is asserted by epoch. |
| Pointer claim is acquired by the draft's transactions | **Proven by hosted test**: `assert_claim` at lines 1405, 1433 and 1513. |
| Terminal replay after projection expiry with the draft on | **Proven by hosted test**: the new terminal-replay test. |
| Existing claim, attempt and dispatch guards unchanged | **Not removed.** The existing suites passed in CI. No separate guard-specific proof. |
| Process exits after publication and before arming delivery | **Deferred.** The restart in the test is in-process, not a process restart. |
| Arm response lost, or a newer claim intervenes, with acknowledgement fencing | **Deferred.** This draft has no arming and no acknowledgement. |

## Limitations

1. **Turning `durableWakeDraft` off after use is one-way.** The configuration identity changes, and a workspace that has accepted a wake has its capability in the selected revision. The draft's shared validator then fails closed on every transaction. There is no escape hatch in this draft.
2. **Cost.** `validate_wakes` runs on every `transact_locked`. It is O(accepted_runs) under the pointer lock, and each marked entry reads its persisted accepted plan. This is bounded by the existing `MAX_TASKS` budget, but it has not been measured.
3. **Acceptance revision.** `acceptance_revision` is checked only for non-empty. It is not re-verified against the pointer history.
4. **Hard-coded values.** `generation == 1` and `pending == true` are hard-coded and must be relaxed before arming or acknowledgement is added.
5. **Read paths.** Reads that do not go through a transaction, such as `GET /runs` through the legacy projection, do not validate the wake marker. Only the arming or delivery gate must validate the wake before acting. This proof adds no arming.
6. **Barrier.** The new fold capability is a one-way barrier for older compactors. It needs Flow and fence owner sign-off.
7. **Forward compatibility.** `deny_unknown_fields` on `ImmediateWake` means any future field breaks every older reader.
8. **What the test asserts.** `accepted_runs.len() == 1` is asserted only before the retries. No `advance` is exercised in this proof, so no dispatch or timer is produced by it.
9. **Claims on the draft.** With the draft on, every transaction writes the pointer claim, which is one extra pointer write per transaction. The deployment backend must support body-bound CAS reads, and every writer for the scope must support claimed pointers. The fence is the existing one and was not changed.
10. **Claims cost on replay.** Same-key replays take a transaction and therefore a claim. This cost has not been measured.

## Local and hosted limitations of this evidence

- No local gate ran. The hosted receipts are `50709582381` (historical, `31bd5686`) and `50887171457` (current, `4decb49d`).
- The arco-flow timeout in run `50704253997` is not root-caused. It was not reproduced in the next runs, and the arco-flow source did not change between them.
- The two gate relaxations above are pending review.
- Neither new test was observed failing on `b0eb0ff6`. The B1 and B2 verdicts rest on the code reading above, and the green run shows the fixed code passing.

## Deferred later gates (not implemented, not claimed)

1. Compatibility, retention and rollback for existing workspaces. This includes the older-compactor barrier: a compactor without the capability refuses the schema version. Flow and fence owners must review it.
2. Actual process restart and resumption, separate from the in-test router restart.
3. Provider delivery and arming, with the same delivery identity.
4. Generation-fenced acknowledgement, so stale acknowledgements cannot clear a newer obligation.
5. Enabling the draft beyond this opt-in test configuration.

No provider or cloud resource was provisioned for this proof.

## Activation doc check (before coding)

`flow-activation-chain-design.md` pins `origin/main` `35dff7aa`. Current `origin/main` at the time of the first check was `700440dc`. The proof's assumptions held on that main:

- Pull workspaces are rejected by the push dispatcher (`dispatcher_service.rs`, "use the worker-pull host for this workspace").
- Pull advance returns `immediate_work` and `next_deadline`.
- Keyed reservations (`get_reservation`, `reservation_path`) exist in `routes/orchestration.rs`.
- The fold-capability registry was unchanged on that main.

The divergence on `AcceptedIdentity` is resolved on this branch. Main added `AcceptedIdentity.terminal: Option<SelectedTerminal>`. The refreshed #691 merge (`b0eb0ff6`) brought it in, so `terminal` is present on this branch. The B2 fix makes terminal capture exact for wake-marked runs, and the new terminal-replay test covers it.
