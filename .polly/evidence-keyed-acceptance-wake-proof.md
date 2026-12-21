# Evidence: draft durable immediate wake for one keyed worker-pull acceptance

Status: **implemented and verified by hosted CI on one commit.** No cargo, clippy or test command ran locally. Every Rust gate below ran in hosted GitHub Actions. All identifiers are synthetic. No tokens, account IDs or bucket names appear here.

## Pinned revisions

| Item | Value |
| --- | --- |
| Exercised source commit (verified by hosted run 50709582381) | `31bd568654d80c9390c1e2b6ca124667e3ffce03` |
| Exercised source tree | `d9cd6a2a123ac5f2bf2a00e56dff686914663875` |
| Evidence commit | The commit that adds this file. It changes only `.polly/evidence-keyed-acceptance-wake-proof.md`. Its SHA is reported with the PR, not inside this file. |
| Base (preserved, #691 head) | `808c3e862383886f1835f8f17f03e8ed06671774` (tree `bb83d66f7d99340cc5921d8512f9ef8c50bf996e`) |
| Stack base for PR #762 | `polly/worker-pull-wake-acceptance-control` (#691) |

Not modified: the #642 branches (`polly/flow-pointer-envelope-readers`, `polly/flow-worker-pull-pointer-claim`) and #644 (`polly/worker-pull-winning-publication`).

## Hosted gates (authoritative)

**Run:** https://github.com/daxis-io/arco/actions/runs/50709582381
**Event:** `workflow_dispatch` on branch `polly/keyed-acceptance-wake-proof` at `31bd5686`.

This is not a `pull_request` check. Every `ci.yml` run on this branch is `workflow_dispatch` (runs 50702309500, 50704253997, 50706840162 and 50709582381), and the PR's check rollup contains no `ci.yml` jobs. `ci.yml` declares `pull_request` for base `main`, so the dispatch route was added in commit `d37213cf`, which adds only `workflow_dispatch:`. The head of #691 (`808c3e86`) has no `ci.yml` run at all. I have not determined why #644's head got a `pull_request` run on its non-main base while this PR's heads did not.

Per-job conclusions for run 50709582381:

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

### Focused test result

The proof test lives in `crates/arco-api/src/worker_pull_pilot_tests.rs`. `crates/arco-api/src/lib.rs:74` compiles it into the `arco-api` library test binary.

- Command (step in API and Flow Tests): `cargo test -p arco-api --all-features --lib`
- Verbatim result line from the run log:

  `test result: ok. 395 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 4.49s`

- Proof test, verbatim from the same step:

  `worker_pull_pilot_tests::durable_wake_draft_binds_one_keyed_acceptance_across_lost_reply_and_newer_claim ... ok`

- The `--tests` step runs the same library binary first. Its verbatim line is `test result: ok. 395 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 4.60s`, and the proof test shows `... ok` there too.
- The API and Flow Tests job log contains zero `FAILED` lines.
- Same run, `arco-flow` library: 849 passed, 0 failed (`--features test-utils`); 877 passed, 0 failed (`--features "test-utils,legacy-scheduler"`).

The counts above are test functions. The binary has 0 ignored tests.

## Earlier runs on this branch (not gates for the current head)

| Run | Head | Result | Cause and fix |
| --- | --- | --- | --- |
| [50702309500](https://github.com/daxis-io/arco/actions/runs/50702309500) | `d37213cf` | failure: Clippy, Core Tests, Test | Clippy `match_same_arms` at `compactor/service.rs` (the wake arm duplicated the dependency-release arm). Clippy `too_many_lines` at `worker_pull.rs:752` (`accept_plan`, 105/100 lines). Core Tests: the xtask `flow-boundary-check` rejected the direct `arco_flow::orchestration::compactor` imports at `worker_pull_pilot_tests.rs:10-11`. Those imports came in with the #691 control commits: `808c3e86` has them, while #642's head `2d4ec87c` and #644's head `8ba8bd61` do not. #691's head has no `ci.yml` run, so this was the first run of the boundary check on this stack. It also failed three `ci_parity` tests, since `xtask ci` runs that check first. API and Flow Tests passed. Fixed by `25e29409`. |
| [50704253997](https://github.com/daxis-io/arco/actions/runs/50704253997) | `25e29409` | failure: Clippy, API and Flow Tests, Test | Clippy `items_after_statements` at `worker_pull_pilot_tests.rs:1440`, a type alias declared after statements. API and Flow Tests: one arco-flow test, `orchestration::worker_pull::tests::running_expiry_reopens_full_disk_authority_then_uses_existing_retry_policy`, returned `Retryable("worker-pull invocation timed out")`. **Not root-caused.** It is outside the wake proof. The arco-flow source is identical from `25e29409` to `31bd5686`, which touches only the test file. The same test passed in runs 50706840162 and 50709582381. Fixed for Clippy by `10de22e5`. |
| [50706840162](https://github.com/daxis-io/arco/actions/runs/50706840162) | `10de22e5` | failure: Clippy | `type_complexity` at `worker_pull_pilot_tests.rs:1441`, the inline five-tuple case array. All other jobs passed. Fixed by `31bd5686`. |
| [50709582381](https://github.com/daxis-io/arco/actions/runs/50709582381) | `31bd5686` | success (above) | The run that verifies this document. |

## Fix commits and relaxations pending review

| Commit | Change | Gate status |
| --- | --- | --- |
| `25e29409` | Merged the same-body match arms in `fold_capability_ready`. Added `#[allow(clippy::too_many_lines)]` on `accept_plan` (`worker_pull.rs:752`). Added one xtask allowlist entry for the test file (`tools/xtask/src/main.rs:2082`). | **Two relaxations, pending review** (see below). The arm merge is not a relaxation. |
| `10de22e5` | Inlined the corruption function-pointer type. | No relaxation. |
| `31bd5686` | Named the case tuple as a module-level `Corruption` alias. | No relaxation. |

**Pending review: gate relaxations.**

1. `#[allow(clippy::too_many_lines)]` on `WorkerPull::accept_plan`, `crates/arco-flow/src/orchestration/worker_pull.rs:752`. The function is 105 lines after the wake binding. The allow is local to that function.
2. An xtask `flow-boundary-check` allowlist entry for `crates/arco-api/src/worker_pull_pilot_tests.rs`, `tools/xtask/src/main.rs:2082`. The stated reason is "test-only pilot proof reads the selected compactor manifest and fold directly; no production path imports it". A reviewer should decide whether test-only imports belong on this allowlist, or whether a flow-owned test helper should replace them. The alternative is a larger production change, which this step did not make.

Production diff against base `808c3e86`: two lines are removed, and both are reworked. The dependency-release match arm is merged into an or-pattern with the wake arm, with the same result. `let events` becomes `let mut events`. No existing claim, attempt or dispatch guard line is removed.

## Local gates: none run

| Gate | Result | Reason |
| --- | --- | --- |
| `cargo build`, `cargo test`, `cargo clippy` | **not run** | Operator instruction: no local cargo. The build volume was near full, the Archil CLI was absent, and the shared target `/Users/ethanurbanski/arco/target` was not touched. |
| `cargo fmt --check` | **not run** | `rustfmt --edition 2024` was applied to the touched files for formatting only. It is not a gate. The hosted `Format` job is the gate. |
| Focused test collection (`cargo test -- --list`) | **not run** | Same storage constraint. Counts above come from the hosted log. |

## Design implemented

- **Capability.** `worker_pull.immediate_wake.v1` is in `SUPPORTED_FOLD_CAPABILITIES`. `fold_capability_ready` returns true for it. It is a marker only: fold semantics are unchanged. It changes the older-compactor barrier, so it needs Flow and fence owner sign-off.
- **Opt-in.** The pilot file key `durableWakeDraft` (default off, `crates/arco-api/src/worker_pull_pilot.rs:41`) calls `WorkerPull::with_durable_wake_draft()`. That rebinds `config_id`, so a restart without the flag fails closed.
- **Binding.** When the draft is on, `accept_plan` adds the capability to the `RunTriggered` and `PlanCreated` events. The publication that selects the acceptance enables the capability in the same revision.
- **Entry.** `AcceptedIdentity` has `wake_marked: bool` and `wake: Option<ImmediateWake>`. `ImmediateWake` holds `generation` (1), `delivery_id` (`wake:<run_id>:1`), `acceptance_event_id` (the trigger event ID), `acceptance_revision` and `pending` (true).
- **Original acceptance revision: recorded.** `acceptance_revision` is stamped at first selection. In `compactor/service.rs`, the `pull.is_some()` branch runs right after `manifest.revision_ulid` is assigned and before the candidate is written. It calls `PullState::stamp_acceptance_revision`, which touches only unstamped entries. The first-selected entry carries its revision, and successors keep it. An earlier draft of this document said this was not recorded. That was wrong.
- **Validation.** `validate_wakes(storage, manifest)` runs in `transact_locked` before every decision, including the same-key retry. The requirement comes from the selected revision. When it carries the capability, every accepted entry must be a marked wake acceptance. The check covers, in order: the marker; the binding; generation, delivery ID and `pending`; a non-empty trigger ID and a stamped revision; and the trigger ID against the persisted accepted plan (`load_accepted_run_plan`, checksum-verified). Any failure is a `Conflict` (409), except the unreadable case, which is 503. Nothing re-accepts a run.
- **Same-key retry.** When an existing entry matches the plan, the retry must name the same accepting event ID as its wake, or it returns a conflict.

## Focused test: executed in hosted CI

`durable_wake_draft_binds_one_keyed_acceptance_across_lost_reply_and_newer_claim`, in `crates/arco-api/src/worker_pull_pilot_tests.rs`. It passed on `31bd5686` (verbatim result above). It uses the pilot HTTP path, the pointer-fault backend with claim-aware reads, and the keyed-replay route.

1. **Fault 1.** The proposal is staged and the pointer is not selected. The test asserts the pointer bytes are unchanged and `visible_manifest()` is `None`.
2. **Fault 2.** The publication selects the proposal, and the reply is lost. The test asserts the retryable 503 and that the pointer reply was dropped.
3. **Reader check, after an in-process router restart.** The test asserts `wake_marked`, the wake fields (generation 1, delivery ID, acceptance event ID, pending), and the capability on the manifest and on both events. It asserts zero timers and zero dispatches. It also asserts `accepted_runs` has exactly one entry, before any retry.
4. **Same-key retry.** The test asserts 200, `created: false`, the same run and plan IDs, and unchanged selected manifest and pointer bytes.
5. **Newer claim and successor.** The test asserts the successor pointer and manifest epochs are greater than the first selected ones. It asserts the entry is unchanged and `acceptance_revision` equals the first selected revision. The same-key retry returns 200 with `created: false`, and the successor pointer bytes are unchanged.
6. **Different valid payload, same key.** The test asserts 409 with `run_key '<key>' already reserved with different trigger payload`, and unchanged successor pointer bytes.
7. **Five corruptions of the selected manifest**, each asserting its own status and message. Each must leave the successor pointer bytes unchanged, and each is restored afterwards.
   - Both wake fields removed: 409, "selected worker-pull acceptance lacks its wake marker".
   - Wrong non-empty trigger ID: 409, "does not match the accepted plan".
   - Mismatched delivery ID: 409, "does not match its acceptance".
   - Unselected wake capability: 409, "selected worker-pull wake capability is absent".
   - Unreadable binding: 503, "needs a retry with the same run key", and the reader fails to decode it.
8. **After restore**, the same-key retry returns 200 with `created: false`. The successor manifest and pointer are unchanged.

**Revision IDs and digests are not captured as artifacts.** The test asserts them in-process: the acceptance revision equals the first selected revision, the successor revision differs, and the identity digest equals the staged digest. The test also prints a JSON summary. Cargo suppresses stdout of passing tests, and the CI log contains no `stagedRevision` string (zero matches). This document therefore records no revision IDs, digests or obligation values.

## Acceptance-table checkpoints

| Checkpoint | Status |
| --- | --- |
| Proposal staged, pointer not selecting it: proposed identity and obligation absent from selected state | **Proven by hosted test**: step 1. |
| Publication selects the proposal; lost reply; same-key retry returns `created: false`, no second acceptance or wake generation, zero dispatch before advance | **Proven by hosted test**: steps 2 to 4, with wake generation 1 asserted. |
| Recovery after a newer claim and successor publication; binding validated before interpretation; absent, mismatched or unreadable binding fails closed | **Proven by hosted test**: steps 5 to 8, with a specific message per case. Fence ordering is asserted by epoch, not only by a changed revision. |
| Existing claim, attempt and dispatch guards unchanged | **Not removed** (see the production diff note above). The existing suites passed in CI. No separate guard-specific proof. |
| Process exits after publication and before arming delivery | **Deferred.** The restart in the test is in-process, not a process restart. |
| Arm response lost, or a newer claim intervenes, with acknowledgement fencing | **Deferred.** This draft has no arming and no acknowledgement. |

## Limitations

1. **Turning `durableWakeDraft` off after use is one-way.** The configuration identity changes, and a workspace that has accepted a wake has its capability in the selected revision. The draft's shared validator then fails closed on every transaction. There is no escape hatch in this draft.
2. **Cost.** `validate_wakes` runs on every `transact_locked`. It is O(accepted_runs) under the pointer lock, and each marked entry reads its persisted accepted plan. This is bounded by the existing `MAX_TASKS` budget, but it has not been measured.
3. **Acceptance revision.** `acceptance_revision` is checked only for non-empty. It is not re-verified against the pointer history.
4. **Hard-coded values.** `generation == 1` and `pending == true` are hard-coded and must be relaxed before arming or acknowledgement is added.
5. **Read paths.** The reconcile step for a pilot reservation goes through `accept_plan` and `transact_locked`, so it validates the wake. Reads that do not go through a transaction, such as `GET /runs` through the legacy projection, do not validate the wake marker. Only the arming or delivery gate must validate the wake before acting. This proof adds no arming.
6. **Barrier.** The new fold capability is a one-way barrier for older compactors. It needs Flow and fence owner sign-off.
7. **Forward compatibility.** `deny_unknown_fields` on `ImmediateWake` means any future field breaks every older reader.
8. **What the test asserts.** `accepted_runs.len() == 1` is asserted only before the retries. No `advance` is exercised in this proof, so no dispatch or timer is produced by it.

## Local and hosted limitations of this evidence

- No local gate ran. The hosted result is for one run, `50709582381`, on `31bd5686`.
- The arco-flow timeout in run `50704253997` is not root-caused. It was not reproduced in the next two runs, and the arco-flow source did not change between them.
- The two gate relaxations above are pending review.

## Deferred later gates (not implemented, not claimed)

1. Compatibility, retention and rollback for existing workspaces. This includes the older-compactor barrier: a compactor without the capability refuses the schema version. Flow and fence owners must review it.
2. Actual process restart and resumption, separate from the in-test router restart.
3. Provider delivery and arming, with the same delivery identity.
4. Generation-fenced acknowledgement, so stale acknowledgements cannot clear a newer obligation.
5. Enabling the draft beyond this opt-in test configuration.
6. Reconciling the `terminal` field that main added to `AcceptedIdentity`.

No provider or cloud resource was provisioned for this proof.

## Activation doc check (before coding)

`flow-activation-chain-design.md` pins `origin/main` `35dff7aa`. Current `origin/main` is `700440dc`. The proof's assumptions hold on current main:

- Pull workspaces are rejected by the push dispatcher (`dispatcher_service.rs`, "use the worker-pull host for this workspace").
- Pull advance returns `immediate_work` and `next_deadline`.
- Keyed reservations (`get_reservation`, `reservation_path`) exist in `routes/orchestration.rs`.
- The fold-capability registry is unchanged on main.

One divergence, not a contradiction: main's `AcceptedIdentity` has added a `terminal: Option<SelectedTerminal>` field. This branch lacks it, so a merge conflict is expected.
