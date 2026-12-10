# Flow engine adoption baseline (gate G0)

**Date:** 2026-11-30
**Scope:** an executable, engine-agnostic acceptance harness for one
representative Flow workflow, and the results it records against the current
engine. This change adds tests and this report only. It does not change
production code.

**Harness:** `crates/arco-api/tests/flow_engine_baseline_g0.rs`

**Rule for this report:** a case counts as PASS, KNOWN-GAP, LIMITATION or
PROPOSED only when the harness executed it at the pinned revision. Source
reading and historical test runs are recorded as inventory, never as results.

**Update, 2026-11-30: `G0-PROPOSED-PUB-GATE` adopted.** The owner adopted
this proposal: downstream tasks wait for owner-verified upstream output. The
change titled "downstream tasks wait for owner-verified upstream output"
implements it for new manual runs and reruns. Its two cases now run by default
under the id `G0-PUB-GATE` and pass. Section 4 records the post-change run,
section 6 the decision, and section 8 the coverage. The other baseline figures
below are unchanged from `551f1c49`.

**Case categories.**
- **PASS:** established required behaviour, met today; runs in CI.
- **KNOWN-GAP** (`G0 known gap <id>`): established required behaviour, not met
  today; ignored.
- **LIMITATION** (`G0 entry-point limitation <id>`): an entry point cannot
  express the representative workflow. The case states the required
  behaviour; ignored.
- **PROPOSED** (`G0 proposed requirement <id> (owner decision pending)`): no
  current contract establishes the behaviour. The case records a candidate
  requirement and the observed behaviour for an owner decision; ignored.
  Section 6 gives the arguments for and against each.

## Follow-up: automation planning in PR #535

The original observations below are retained at their original pin. The
PR #535 follow-up changes three known gaps to passing cases:
`G0-AUTO-DEPS`, `G0-AUTO-PLAN`, and `G0-BACKFILL-PARTITIONS`. The schedule
case selects all four assets explicitly; automation uses the manual default
and does not add unselected upstream assets. The backfill case selects one
asset and verifies one run per canonical partition key. The harness uses the
shared manifest-backed range resolver and request-recovery path. The focused
`cargo test -j 1 -p arco-api --all-features --test flow_engine_baseline_g0 g0_f_ -- --nocapture`
run passed four collected cases, including all three listed above; two separate
entry-point limitation cases remained ignored. On PR #535's merged validation
head `0fb6dd6cdf27c397605c2235bc4b940e4184ed29`, the complete default G0
harness collected 18 cases: 12 passed and 6 remained ignored. The three known
gaps listed above flipped to passing in this PR.

## Follow-up: upstream partition scope

The owner adopted `G0-PROPOSED-UPSTREAM-PARTITION`. A later change implements
it in the shared manifest planner (`plan_manifest_tasks` in
`crates/arco-flow/src/orchestration/interim_manifest_planning.rs`), which
manual runs and automation both use. A selected key reaches only partitioned
assets whose declaration accepts it. Unpartitioned upstreams and downstreams
are planned, dispatched and recorded without a key, and a partitioned asset
that does not accept the key rejects the plan. Reruns validate each inherited
key against the task's frozen partition declaration: unpartitioned assets run
without a key, and a key a partitioned asset does not accept rejects the
rerun. Plans accepted before the change are frozen and recover with the keys
they were accepted with. The contract is in the orchestration product contract's "Partition
scope" section (`docs/guide/src/reference/orchestration-product-contract.md`).

`g0_b_unpartitioned_upstreams_carry_no_partition_key` is no longer ignored. On
that change's base, main `98d864188cd3902cbf9208694c4c1a23fb2bdc74`, plus the
change, the default G0 run collected 18 cases: 13 passed (12 G0 cases plus
the self-check) and 5 remained ignored. The ignored run (`-- --ignored`) gave
5 failed, each at the assertion its ignore reason names. The remaining
ignored cases are two entry-point limitations and three proposed-requirement
cases covering `G0-PROPOSED-PUB-GATE` and `G0-PROPOSED-PARTITION-SET`.
That run predates the publication gate; with both changes and the
backfill-control case merged, the default run gives 16 passed and 3 ignored
(section 4).

## 1. Pins and toolchains

| Item | Value |
| --- | --- |
| Arco revision under test | `551f1c49a53f4d255e8c4b3dfc8cf46624792267` (main, 2026-11-30), clean checkout plus this change |
| Vendored retry extraction | `vendor/rivers-retry-d7cbc206`. `SOURCE.json` records upstream revision `d7cbc2065554093b0ddddc40cd0fc3174d79324c`. File SHA-256 `fc6651b58dd16804fbd0c3aa74d6eef62534fbe361b50bda9df7f0a154c7b1c8`, git blob `7ec6a536440e912609346ce727eab5a28e5ca908` |
| Vendored file hashes | `retry.rs` `68128802d76c05ce5190be896509588fe3ba08e4616a922c18fdbaffb0926fed`, `execution/compute.rs` `0e130b8432460344fc1d3acf4fd5c92f746d61f0f84a9f6ce41da4fd15ce6582`. Both match the upstream blobs at `d7cbc206` and at `bedbd513` (hashed from a local clone) |
| Upstream Rivers main | `bedbd513320e5129d6b5821029910444b903b5c6` (2026-11-23), 42 commits after `d7cbc206`. Upstream declares `rust-version = "1.92.0"` and pins toolchain channel `1.97.1` |
| Arco toolchain | `rust-toolchain.toml` channel `1.88`; workspace `rust-version = "1.88"` |
| Executed with | `rustc 1.88.0 (6b00bc388 2025-06-23)`, `cargo 1.88.0 (873a06493 2025-05-10)`, macOS host |

Arco's only Rivers dependency is the path dependency
`rivers-retry = { path = "../../vendor/rivers-retry-d7cbc206" }` in
`crates/arco-flow/Cargo.toml`. No Rivers git dependency exists.

## 2. Representative workflow

The workflow is test data in the harness (`representative_manifest`):

```text
g0.src_a --+
           +--> g0.joined --> g0.region_totals[region = east | north | west]
g0.src_b --+
```

- `g0.src_a` and `g0.src_b` are unpartitioned sources.
- `g0.joined` depends on both sources and is unpartitioned.
- `g0.region_totals` depends on `g0.joined`. It has one static dimension,
  `region`, with exactly three values. The canonical keys are
  `region=s:ZWFzdA`, `region=s:bm9ydGg` and `region=s:d2VzdA`.
- Every successful attempt writes a Parquet object to
  `outputs/g0/<run>/<task>/attempt-<n>.parquet` in the workspace scope. The
  row records the task, partition, attempt, and the manifest identity and code
  entry point named by the attempt's dispatch payload. The worker reports a
  version-1 `PublicationDescriptor` carrying the store's object version, size,
  SHA-256 and schema reference. The API's owner verifier
  (`ScopedStoragePublicationVerifier`) checks that claim, the same path the
  existing local pipeline and external worker fixtures use.
- Definition B, used only by case (g), drops the `g0.src_b -> g0.joined` edge
  and declares a different code entry point for every asset (`<asset>_v2`
  instead of `<asset>_v1`).

**Multi-output asset: UNSUPPORTED.** Neither manifest format can represent one.
The deployed manifest entry (`AssetEntry` in
`crates/arco-api/src/routes/manifests.rs`) carries exactly one asset key, and
the SDK export (`python/arco/src/arco_flow/manifest/model.py`) writes one key
per asset. Neither has an output list. No case was written for it.

## 3. How the harness drives the engine

Everything runs in one test process against one in-memory object store. No
cloud credentials are needed.

| Surface | What the harness uses |
| --- | --- |
| Public API | `ServerBuilder::test_router` in dev posture: manifest deploy, run trigger, backfill create, pause and cancel, run detail, and worker task callbacks |
| Dispatch | The packaged dispatcher router (`dispatcher_service::router`, `POST /run`). It is constructed fresh for every activation, as a new process would be |
| Repair and retry | The packaged sweeper router (`sweeper_service::router`, `POST /run`), also fresh per activation |
| Worker | A deterministic worker behind the operator queue seam (`HttpTaskEnqueuer`). It receives the real dispatch envelopes and answers with the typed worker contract (`TaskStartedRequest`, `TaskCompletedRequest`, `PublicationDescriptor`). It records the manifest identity and entry point from each payload in a test-visible execution log and in its Parquet output |
| Automation | The harness composes `ScheduleController`, `BackfillController` with the shared manifest resolver, and `RunRequestProcessor` against one loaded state. The packaged reconciler also sweeps cancelled backfills for outstanding child cancellations and rechecks admissions under the append lock. The reconciler binary tests cover those two paths |
| State reads | The pointer-published projection (`MicroCompactor::load_state`, task graph from the per-edge dependency rows), the API run detail, and the verified output objects |

**Automation parity.** The schedule and backfill cases compare against a
**manual partitioned baseline**: one manual run per region, each selecting the
aggregate with its upstreams. That baseline is checked to have the
representative shape in every case that uses it. The comparison is
independent of how an engine splits work into runs. It collects, across the
runs an entry point created, every planned aggregate task with its partition
key and the asset graph of its upstream closure. The schedule and backfill
runs are then driven through the deterministic worker, and dispatch order is
checked against the representative graph.

The cases name required outcomes only: which tasks dispatch, in what order,
with which partition keys and payloads, and which terminal states the API
reports. They do not reference the engine's internal types beyond reading the
published projection. A replacement engine behind the same API, dispatch and
callback surfaces can run the same file. Only the automation driver
(`Harness::automation_activation`) must follow the automation entry point if
that changes.

**Harness limits.**
- Dev posture skips task-token signature checks. Attempt and attempt-id
  fencing and publication verification still run.
- The sweeper's clock cannot be injected from outside its crate, so case (d)
  waits about 30 seconds of real time for the durable retry deadline.
  Its timing verdicts use reliable action times, not call-completion times
  (section 4). A slow runner therefore cannot hide a *definitively* early
  action: one with a reliable time before the deadline fails the case. What
  a pass proves is narrower. It shows no window was definitively EARLY and
  at least one window was definitively ON-TIME. A window holding an action
  with no reliable time is INCONCLUSIVE and proves nothing, yet it can
  coexist with an ON-TIME window in a passing run. When reading CI runs, a
  passing test is not the same as a proven requirement:
  - only a run whose printed result is **CONCLUSIVE** (no INCONCLUSIVE
    window) proves that nothing retried before the deadline;
  - a passing run whose printed result is **INCONCLUSIVE** leaves the
    INCONCLUSIVE windows unproven, and must be reported that way.
- State is read after the workflow quiesces, not continuously.
- There are no process boundaries, provider queues, crash injection or
  multi-workspace routing. Those belong to later gates.

**CI lane.** The file runs in the `test-api-flow` job ("API and Flow Tests")
of `.github/workflows/ci.yml`, in the step
`cargo test -p arco-api --all-features --tests -- --skip parity_m1_ --skip parity_m2_ --skip parity_m3_`.
CI does not run ignored cases.

**Reproduce.**

```bash
cargo test -p arco-api --all-features --test flow_engine_baseline_g0
cargo test -p arco-api --all-features --test flow_engine_baseline_g0 -- --ignored
```

## 4. Results at `551f1c49`

The target collects **18 test cases from 18 test functions**; none is
parameterized. Seventeen are G0 cases. The eighteenth,
`harness_self_check_retry_action_classification`, checks the harness's own
retry-timing verdicts (case (d)) on synthetic inputs that a correct engine
cannot produce.

The default run gives **9 passed (8 G0 cases plus the self-check), 9
ignored**. The ignored run (`-- --ignored`) gives **9 failed**, each at the
assertion its ignore reason names:
- 3 known gaps;
- 2 entry-point limitations;
- 4 proposed-requirement cases, covering 3 ids.

When a gap is fixed, an interface is defined, or a requirement is accepted,
remove that case's `#[ignore]` in the same change. A proposed requirement the
owner rejects is deleted or inverted rather than fixed.

**After `G0-PUB-GATE` was adopted.** The change that implements the
publication gate removes the `#[ignore]` from both of its cases and adds
assertions on the run and task states. It adds no case, so the target still
collects 18 test cases from 18 test functions. The default run gives **11
passed (10 G0 cases plus the self-check), 7 ignored**. The ignored run gives
**7 failed**, each at the same assertion as before:
- 3 known gaps;
- 2 entry-point limitations;
- 2 proposed-requirement cases, covering 2 ids.

Both runs used the same commands as below, on the change merged with main
after #530 landed (`b025d200`), and after touching every changed source file
and `arco-worker-contract`. The two `G0-PUB-GATE` rows in the table below
record that post-change run; every other row is the `551f1c49` baseline.

With PR #535's three automation flips also merged, the same target still
collects 18 test cases from 18 test functions. The default run gives **14
passed (13 G0 cases plus the self-check), 4 ignored**. The ignored run gives
**4 failed**, each at its case assertion:
- 2 entry-point limitations;
- 2 proposed-requirement cases, covering 2 ids.

Automation-created runs freeze their plans through the same path as manual
runs, so they bind the same dependency-release rule. The scheduled-run
`G0-AUTO-DEPS` case therefore runs under the gate, and it passes.

With the upstream-partition change (`G0-PROPOSED-UPSTREAM-PARTITION`, see
"Follow-up: upstream partition scope") also merged, the target still collects
18 test cases from 18 test functions. The default run gives **15 passed (14 G0
cases plus the self-check), 3 ignored**: the 12 cases passing after PR #535,
the upstream-partition case, and the two `G0-PUB-GATE` cases. The ignored run
gives **3 failed**, each at its case assertion:
- 2 entry-point limitations;
- 1 proposed-requirement case, `G0-PROPOSED-PARTITION-SET`.

PR #575 adds the backfill-control case
`g0_backfill_cancel_while_one_child_is_awaiting_publication`, which runs by
default. With it merged, the target collects 19 test cases from 19 test
functions. The default run gives **16 passed (15 G0 cases plus the
self-check), 3 ignored**, and the ignored run gives the same **3 failed**.

**Evidence boundary for these figures.**

| | |
| --- | --- |
| Commands | `cargo test -p arco-api --all-features --test flow_engine_baseline_g0 -- --nocapture` (default run) and `cargo test -p arco-api --all-features --test flow_engine_baseline_g0 -- --ignored --test-threads=1` (ignored run) |
| Base commit | `551f1c49a53f4d255e8c4b3dfc8cf46624792267`; the branch changes no other file |
| Test file | As committed in `57db58cd`; later commits change only this report |
| When and how | 2026-11-30, rustc 1.88.0, run after touching `arco-worker-contract`, `arco-core`, `arco-flow`, `arco-api` and the test file, so that no stale shared build was reused |

The table below matches that pair of runs:
- each PASS row describes assertions that passed in the default run;
- each observed value (states, errors, shapes, partitions, verdicts and
  timings) is the value that run printed;
- each ignored row's observation is the failure message from the ignored
  run.

Earlier runs, recorded as history only (they are not the figures above):
- The revision-3 test file (`54c1949d`) on main `7185fa02f484b26778a4c4806d44044245ecf7ab`: 9 passed, 9 ignored; the ignored run failed the same 9 cases.
- The revision-2 test file (`93d007dc`) on `7185fa02`: 8 passed, 9 ignored.

The current test file has **not** been run on `7185fa02`. Since revision 3 it
changes only harness-side code: retry-window attribution, verdicts and the
self-check.

| Item | Case | Result | Observed |
| --- | --- | --- | --- |
| (a) | `g0_a_dependency_order_join_waits_for_both_sources` | PASS | The first dispatch held only the two sources. With `g0.src_a` succeeded and `g0.src_b` still running, a dispatch pass handed nothing to the queue. `g0.joined` dispatched only after both sources were acknowledged, and the aggregate only after the join, with key `region=s:ZWFzdA`. Run `SUCCEEDED`; all four outputs `VISIBLE` |
| (b) | `g0_b_partition_runs_plan_one_aggregate_task_per_key` | PASS | The manual partitioned baseline has the representative shape: three aggregate tasks with exactly the three keys, one each, each over `g0.joined` and both sources. Each aggregate envelope carried its key; all runs `SUCCEEDED` |
| (b) | `g0_b_one_run_selects_the_partition_set` | PROPOSED `G0-PROPOSED-PARTITION-SET` | See section 6. The established requirement (three partitions, one task each) is met by the per-partition runs above |
| (b) | `g0_b_unpartitioned_upstreams_carry_no_partition_key` | PROPOSED `G0-PROPOSED-UPSTREAM-PARTITION` at this pin; adopted and passing since (see "Follow-up: upstream partition scope") | See section 6 |
| (c) | `g0_c_failing_source_leaves_downstream_not_run` | PASS | `g0.src_a` failed with a non-retryable error. Only the two sources were ever dispatched. API states: `g0.src_a` `FAILED`, `g0.src_b` `SUCCEEDED`, `g0.joined` `SKIPPED`, `g0.region_totals` `SKIPPED`, run `FAILED`. A sweeper activation afterwards created no repairs |
| (d) | `g0_d_one_injected_failure_is_retried_exactly_once` | PASS | `g0.src_b` attempt 1 failed (retryable) and entered `RETRY_WAIT`. Its durable deadline fell just under 30 s after the failure callback was acknowledged (29,981 ms in the recorded run; the value varies by a few milliseconds per run). Timing is judged from reliable action times, not from when a call returned (see "Retry timing" below). Recorded verdicts: early dispatch pass, early sweeper activation and early re-dispatch pass `NO-RETRY-ACTION`. The sweeper activation after the deadline was `ON-TIME`, with `DispatchRequested` 1,516 ms after the deadline. Dispatch and delivery was `ON-TIME`, with `DispatchEnqueued` and the queue handoff both 1,551 ms after it. Run result: **CONCLUSIVE**, meaning no window was `INCONCLUSIVE`. Across all sweeper activations exactly one retry repair was created. Dispatch counts were `src_a` ×1, `src_b` ×2, `joined` ×1 and aggregate ×1. Run `SUCCEEDED`, `retryAttribution.retries = 1`. **Retry owner:** see below |
| (e) | `g0_e_missing_publication_cannot_complete_run` | PASS | The aggregate reported success with no publication. Read after the workflow quiesced: run `RUNNING`, task `SUCCEEDED`, output visibility `PENDING`. This matches the publication contract (`docs/guide/src/reference/publication-contract-030.md`): required-output computation with no publication state remains pending in public run inspection |
| (e) | `g0_e_forged_publication_cannot_complete_run` | PASS | The aggregate claimed a checksum that does not match its object. Read after quiescence: visibility `FAILED`, `publishError = "publication checksum mismatch"`, run `FAILED` |
| (e) | `g0_e_forged_upstream_publication_holds_downstream` | PASS `G0-PUB-GATE` (adopted; previously PROPOSED) | `g0.src_a` reported a forged descriptor; its visibility was `FAILED` and the task `FAILED`. Only `g0.src_a` and `g0.src_b` were dispatched. `g0.joined` and `g0.region_totals` were `SKIPPED` with `errorMessage = "upstream_output_unverified: upstream task g0.src_a output failed verification"`, and the run was `FAILED`. At `551f1c49`, `g0.joined` and then `g0.region_totals` were dispatched and the run ended `FAILED` |
| (e) | `g0_e_missing_upstream_publication_holds_downstream` | PASS `G0-PUB-GATE` (adopted; previously PROPOSED) | `g0.src_a` reported success with no descriptor; its visibility stayed `PENDING`. Only `g0.src_a` and `g0.src_b` were dispatched. `g0.joined` and `g0.region_totals` stayed `PENDING`, and the run stayed `RUNNING`. At `551f1c49`, `g0.joined` and then `g0.region_totals` were dispatched |
| (f) | `g0_f_schedule_tick_runs_the_representative_workflow` | LIMITATION `G0-LIMIT-SCHEDULE-PARTITIONS` | Schedule ticks carry no partition selection. The first scheduled run's shape was `[(None, {"g0.region_totals": []})]`, against the baseline's three keyed aggregates over the full graph. The worker's execution log shows one aggregate attempt with partition `None`, not one per key. Driven through the worker, it broke dependency order: `g0.joined` was dispatched before both sources succeeded, and `g0.region_totals` before `g0.joined`. The run still reached `SUCCEEDED` |
| (f) | `g0_f_schedule_tick_plans_and_runs_the_representative_graph` | KNOWN-GAP `G0-AUTO-DEPS` | This case covers what a schedule can express, an asset selection over the four assets. The scheduled run's graph was `{"g0.joined": [], "g0.region_totals": [], "g0.src_a": [], "g0.src_b": []}`, while the baseline graph has the representative edges. Driven through the worker, it showed the same three order violations, and the run ended `SUCCEEDED` |
| (f) | `g0_f_schedule_tick_run_binds_an_accepted_plan` | KNOWN-GAP `G0-AUTO-PLAN` | The scheduled run has no labels, so no accepted-plan binding exists, and its dispatch payloads carry no manifest identity |
| (f) | `g0_f_backfill_runs_the_representative_workflow` | LIMITATION `G0-LIMIT-BACKFILL-ASSETS` | A backfill over the four assets and three partitions is refused with `400 {"code":"BAD_REQUEST","message":"multi-asset backfills are not supported yet"}`. No runs are created, so the shape is empty and the worker executed no aggregate attempt |
| (f) | `g0_f_backfill_plans_and_runs_one_aggregate_task_per_partition` | KNOWN-GAP `G0-BACKFILL-PARTITIONS` | This case covers what a backfill can express: the aggregate alone over the three partitions, with the default chunk size. It produced one run, planned aggregate partitions `[None]`, and handed the worker one attempt with no partition. That run ended `SUCCEEDED` |
| (f) | `g0_f_multi_asset_backfill_is_refused_or_fully_planned` | PASS | Invariant: a multi-asset backfill is either rejected without recording anything, or every selected asset is planned somewhere among the runs it creates. It does not check per-partition coverage; the backfill limitation case states that requirement. Today it is refused with `400`, and no backfill or run is recorded |
| (g) | `g0_g_accepted_run_executes_definition_a_after_b_is_deployed` | PASS | See the scope below |

**Scope of (g).** The run accepted under definition A was driven, after B was
deployed, through freshly constructed dispatcher activations. The case shows:
- it kept A's graph: `g0.joined` waited for `g0.src_b`, an edge B removed;
- for each of the four tasks, the worker's single execution and its verified
  output (read back from the object the owner verifier accepted) recorded
  manifest A's identity and A's entry point `<asset>_v1`;
- a run accepted after B recorded manifest B and `<asset>_v2`, so the
  observable distinguishes the two definitions.

This proves the engine hands A's frozen declaration to the worker unchanged
after B is deployed. It does not show that a production worker resolves and
runs code from that declaration; the deterministic worker only records it.

**Retry ownership, case (d).** On the default push path, the **legacy fold
policy** decides the retry, and the **sweeper's anti-entropy pass** executes
it. The case asserts the evidence for this:
- The workspace is not worker-pull.
- The accepted plan is descriptor version 1 and carries no
  `arco.retry_policy` label.
- Eligibility and deadline therefore come from the non-Rivers branch of
  `fold_task_finished` and `retry_backoff` in
  `crates/arco-flow/src/orchestration/compactor/fold.rs`: 30 s base, doubling,
  capped at 900 s.
- The next attempt comes from the `retry_wait_bootstrap` repair in
  `crates/arco-flow/src/orchestration/controllers/anti_entropy.rs`, through
  `sweeper_service.rs`.

These ownership assertions pin the current engine; update them when retry
ownership moves. The vendored Rivers profile (`orchestration/retry_policy.rs`)
is bound only when the API runs the worker-pull pilot
(`with_rivers_retry_policy()` in `routes/orchestration.rs` `trigger_run`). The
pilot needs JWT authentication and a durable bucket (`worker_pull_pilot.rs`
`validate_api_config`), so this harness did not run that path. Its retry
ownership is **UNTESTED** here. The two policies use the same first delay
(30 s), so a deadline alone cannot tell them apart; the binding evidence
above can.

**Retry timing, case (d).** "Nothing retries before the deadline" is judged
from reliable action times, never from when a harness call returned. A call
that straddles the deadline therefore cannot hide an early action.

The recorded actions for attempt 2 are:
- the queue handoff, timed by the harness clock at the moment the engine
  handed the attempt to the worker queue;
- the engine's ledger facts for the attempt, `DispatchRequested` and
  `DispatchEnqueued`, timed by their ULID event ids.

Each action is attributed to the activation that produced it by the
harness's before/after snapshots of these actions. Attribution never uses an
action's own time, so an action with no reliable time still lands in the
window that produced it. The windows are: the early dispatch pass, the early
sweeper activation, the early re-dispatch pass, the sweeper activation after
the deadline, and the final dispatch and delivery. Actions already present
before the first activation form their own window.

The deadline is the projection's `retry_not_before`. Each window gets one
verdict, checked in this order:
1. **EARLY:** some action in the window is reliably timed before the
   deadline. EARLY wins over everything else.
2. **INCONCLUSIVE:** some action in the window has no reliable time, for
   example a ledger fact whose id is not a ULID. This holds regardless of the
   window's other, timed actions, and regardless of whether the window lies
   before, across or after the deadline.
3. **ON-TIME:** the window has actions, all reliably timed at or after the
   deadline.
4. **NO-RETRY-ACTION:** no retry action appeared while the window ran.

The case fails if any window is EARLY. INCONCLUSIVE never counts as proof
that nothing was early. The case passes only when no window is EARLY and at
least one window is definitively ON-TIME, that is, a reliably timed retry
action at or after the deadline. A NO-RETRY-ACTION window is definitive, but
on its own it does not show the retry happened. The case prints the per-window
verdicts and a run result: CONCLUSIVE when no window is INCONCLUSIVE,
otherwise INCONCLUSIVE. A run that passes with an INCONCLUSIVE window has not
proven the requirement for that window, and this report must say so for any
recorded run.

The recorded run was **CONCLUSIVE**:
- the three early windows were NO-RETRY-ACTION;
- the sweeper activation after the deadline was ON-TIME, with its
  `DispatchRequested`;
- the final dispatch and delivery was ON-TIME, with its `DispatchEnqueued`
  and the queue handoff.

A correct engine cannot produce EARLY or INCONCLUSIVE, so
`harness_self_check_retry_action_classification` pins the verdicts with
synthetic windows:
1. a timed action 1 ms before the deadline in a straddling window: EARLY,
   fails;
2. a timed action exactly at the deadline: ON-TIME, passes, conclusive;
3. only an untimed action: INCONCLUSIVE, fails (no definitive window);
4. no actions: NO-RETRY-ACTION, fails (the retry is not shown);
5. a timed on-time action plus an untimed action in one window:
   INCONCLUSIVE;
6. an untimed action in a wholly early window: INCONCLUSIVE;
7. a timed early action plus an untimed action: EARLY;
8. an INCONCLUSIVE early window next to an ON-TIME window: passes, but not
   conclusive.

**Limits of the ULID-time evidence.** An engine event id is minted by a
process-global ULID generator (`next_event_id` in
`crates/arco-flow/src/orchestration/events/mod.rs`) when the event value is
constructed. Its time component:
- has millisecond wall-clock resolution;
- is not a monotonic clock reading. The generator is monotonic in id order,
  so if the wall clock steps back it can keep an earlier millisecond;
- is comparable to the deadline and the harness clock only because this
  harness runs in one process on one host. It is not proof of ordering across
  distributed hosts;
- marks when the event was constructed, which follows the controller's
  decision. It is not a timestamp of the repair decision itself, nor of the
  event's durable append.

The queue-handoff time is the harness's own clock reading in the same
process.

**Other inventory (not executed, so not results).**
- Range and filter backfills are UNTESTED: the packaged resolver resolves no
  partitions.
- Sensors are UNTESTED: every packaged evaluator is a no-op.
- The backfill-control case exercises the cancel route with an executing child and a child awaiting publication. Direct run cancellation and reruns remain outside the G0 case list.
- Observed while building the schedule cases: a newly deployed hourly
  schedule, with the manifest defaults (24-hour catch-up window, one tick per
  activation), emits its *oldest* due tick first. Successive automation
  activations create runs for successive past hours (`compute_due_ticks` in
  `controllers/schedule.rs`). The harness stops at the first scheduled run.
  This is not a G0 case; it is recorded for the automation slice.

## 5. Case ids

| Category | Id | Meaning | Case(s) |
| --- | --- | --- | --- |
| KNOWN-GAP | `G0-AUTO-DEPS` | Automation-planned runs have no dependency edges and dispatch out of order | `g0_f_schedule_tick_plans_and_runs_the_representative_graph` |
| KNOWN-GAP | `G0-AUTO-PLAN` | Automation-planned runs bind no accepted plan or manifest, and their dispatch payload is empty | `g0_f_schedule_tick_run_binds_an_accepted_plan` |
| KNOWN-GAP | `G0-BACKFILL-PARTITIONS` | A backfill chunk with more than one partition plans and runs a single task with no partition key | `g0_f_backfill_plans_and_runs_one_aggregate_task_per_partition` |
| LIMITATION | `G0-LIMIT-SCHEDULE-PARTITIONS` | Schedule ticks cannot select partitions | `g0_f_schedule_tick_runs_the_representative_workflow` |
| LIMITATION | `G0-LIMIT-BACKFILL-ASSETS` | A backfill selects one asset, so it cannot plan the aggregate with its upstreams | `g0_f_backfill_runs_the_representative_workflow` |
| ADOPTED, PASS | `G0-PUB-GATE` (was `G0-PROPOSED-PUB-GATE`) | Downstream dispatch waits for upstream output verification (adopted by owner decision 2026-11-30; implemented and running by default) | `g0_e_forged_upstream_publication_holds_downstream`, `g0_e_missing_upstream_publication_holds_downstream` |
| ADOPTED, PASS | `G0-PROPOSED-UPSTREAM-PARTITION` | Unpartitioned upstream tasks carry no selected partition (adopted by owner decision; passing since the follow-up above) | `g0_b_unpartitioned_upstreams_carry_no_partition_key` |
| PROPOSED | `G0-PROPOSED-PARTITION-SET` | One run selects a partition set and plans one aggregate task per key under one join | `g0_b_one_run_selects_the_partition_set` |

## 6. Proposed requirements awaiting a contract decision

None of the behaviours below is established by a current contract, so none
is recorded as a gap. Each case states the candidate requirement and reproduces
the observed behaviour. The owner decides whether to adopt, reject or amend
it.

### `G0-PROPOSED-PUB-GATE`: downstream dispatch waits for upstream publication verification

**Decision (2026-11-30): adopted, and implemented as `G0-PUB-GATE`.** The
owner adopted the requirement, with these terms:
- **Required output.** An upstream that requires a visible output releases its
  dependents only once that output is owner-verified (`Visible`). A late
  publication, bound by a completion replay of the same attempt, releases them
  when it is verified.
- **Computation-only upstreams.** An upstream declared with
  `publishes_output=False` releases its dependents on computation success. This
  is the per-asset opt-out the "Against" list below asked for.
- **Failed verification.** A definitive rejection is treated as an upstream
  failure: the upstream task fails, dependents are `SKIPPED` with an
  `upstream_output_unverified` reason, and the run ends `FAILED`. Transient
  owner I/O records no verdict, so the output stays `Pending` until a
  completion replay verifies it.
- **Pending verification.** Dependents wait, and the run stays `RUNNING`.
  There is no publication deadline yet; that is backlog (section 10).
- **Versioning.** The rule is bound per run by the server-authored fold
  capability `dependency_release.verified_output.v1` on the frozen run and plan
  events.
  Before the first bound run, the writer publishes the shared fold-capability
  barrier (ADR-046) and checks that the selected manifest supports the
  capability. Manual, rerun and automation-created plans are frozen through the
  same path (decision D-9). Runs accepted earlier keep releasing dependencies
  on computation success.

The publication contract and the orchestration product contract
(`docs/guide/src/reference/orchestration-product-contract.md`, "Dependency
release") now define downstream scheduling. The rest of this subsection is the
proposal as it was recorded before the decision.

**Candidate requirement.** A downstream task does not dispatch while a
required output of an upstream task is missing (`PENDING`) or failed
verification (`FAILED`).

**Observed (two independent cases).** In each case `g0.src_a` has one
publication condition and `g0.src_b` publishes normally (`VISIBLE`).
- Forged descriptor on `g0.src_a`: its visibility was `FAILED`, yet
  `g0.joined` and then `g0.region_totals` were dispatched to the worker. The
  run ended `FAILED`.
- Missing descriptor on `g0.src_a`: its visibility was `PENDING`, yet
  `g0.joined` and then `g0.region_totals` were dispatched to the worker. The
  run stayed `RUNNING`.

Readiness follows computation success (`satisfy_downstream_edges` in
`compactor/fold.rs`), not output verification.

**Contract status.** The publication contract
(`docs/guide/src/reference/publication-contract-030.md`) separates successful
computation from readable publication. It defines `Pending`, `Visible` and
`Failed` visibility, and states that required-output computation with no
publication state remains pending in public run inspection. It says nothing
about when downstream tasks may dispatch.

**For.**
- A downstream task that reads its upstream's published object can consume
  unverified or forged bytes. The forged case shows downstream work running on
  an output verification already rejected.
- Gating keeps every verified-output guarantee transitive across the graph,
  rather than holding it only at the run's final state.
- Downstream work done on a failed upstream output is wasted when the run is
  going to fail anyway.

**Against.**
- The contract deliberately records computation success before slow owner
  verification. A replay of the completion callback can finish verification
  later without rerunning work. Gating on `PENDING` puts verification latency,
  and any lost-response recovery, on the critical path of every edge.
- Not every downstream task reads its upstream's published object; some
  dependencies are ordering-only. A global gate needs a per-edge or per-asset
  opt-out, which is new contract surface.
- It changes readiness semantics in the fold. That is the decision the engine
  adoption is meant to move, so it belongs in the engine-host contract rather
  than in a pre-adoption patch.

### `G0-PROPOSED-UPSTREAM-PARTITION`: unpartitioned upstream tasks carry no selected partition

**Decision.** Adopted by the owner and implemented; see "Follow-up: upstream
partition scope". The case now passes. The observation and arguments below are
kept as recorded at `551f1c49`.

**Candidate requirement.** When a run selects a partition of a partitioned
asset and plans its unpartitioned upstreams, the upstream tasks, their
dispatch envelopes and their partition-status rows carry no partition key.

**Observed.** For the `east` run, `g0.src_a`, `g0.src_b` and `g0.joined` were
planned and dispatched with `region=s:ZWFzdA`. Partition-status rows exist
for all three unpartitioned assets under that key. The manual planner applies
one run-level key to every task (`build_task_defs_for_selection` in
`crates/arco-flow/src/planning/selection.rs`).

**Contract status.** The orchestration product contract
(`docs/guide/src/reference/orchestration-product-contract.md`) does not
define how a selected partition applies to unpartitioned upstreams. The
manifest's per-dependency `mapping` field ("Partition mapping strategy") is
stored, but the planner and the fold never read it.

**For.**
- An unpartitioned asset has no partition dimension. A status row such as
  `g0.src_a @ region=s:ZWFzdA` records a materialization that the asset's own
  partitioning cannot name.
- Workers receive a partition scope that does not apply to the asset they
  execute.
- Three per-partition runs re-materialize the same unpartitioned upstream
  under three different keys.

**Against.**
- The run-level key may be intended as the run's scope. Then upstream work is
  attributed to the partition it was computed for, which is a coherent reading
  of a per-partition run.
- Without defined partition mappings (identity, all-to-one, and so on), there
  is no contract for which upstream partition, if any, a downstream partition
  needs. Fixing the stamp alone settles only one case of that larger decision.
- The envelope documents its `partitionKey` as exactly what the control plane
  recorded. Changing what is recorded changes what workers and the
  partition-status projection see.

### `G0-PROPOSED-PARTITION-SET`: one run selects a partition set

**Candidate requirement.** A single run can select the aggregate's three
partitions. It plans one aggregate task per key under one join and one set
of source tasks, all in one accepted plan.

**Observed.** The run API has no partition-set selector. The case submits
the set through the one multi-valued partition input the request schema
accepts, a `partitions` list repeating the `region` dimension; that request
is only today's probe. It returns
`400 {"code":"BAD_REQUEST","message":"duplicate partition key: region"}`.
Task keys are asset keys, so a run can hold only one task per asset.

**Contract status.** The G0 acceptance contract requires exactly the three
partition keys with one task each, and the harness's expected shape allows
any split across runs. Per-partition manual runs meet that today
(`g0_b_partition_runs_plan_one_aggregate_task_per_key`). The orchestration
product contract
(`docs/guide/src/reference/orchestration-product-contract.md`) does not
define partition-set selection in one run.

**For.**
- One accepted plan and one run key cover the whole set, so a client
  submits, tracks and cancels one unit.
- Shared unpartitioned upstream work (`g0.src_a`, `g0.src_b`, `g0.joined`)
  runs once instead of once per partition, and every partition reads the
  same upstream materialization.
- Backfill chunks already carry partition sets. An engine-level
  representation of a set in one run would give
  `G0-BACKFILL-PARTITIONS` a target that keeps every key.

**Against.**
- The established requirement is already met by per-partition runs.
- A set in one run needs:
  - a task-key scheme that allows several tasks per asset;
  - an API selector;
  - run-key fingerprint changes;
  - partition-mapping semantics for the shared upstreams (see
    `G0-PROPOSED-UPSTREAM-PARTITION`).
- Per-partition runs isolate failures. In one run, one partition's terminal
  failure makes the whole run `FAILED`, and reruns or retries act on the set.

## 7. Module ownership at `551f1c49`

Paths are relative to `crates/arco-flow/src/orchestration/` unless they say
otherwise.

| Behaviour | Deciding code today | Notes |
| --- | --- | --- |
| Planning, manual run | `crates/arco-api/src/routes/orchestration.rs` `trigger_run` → `build_task_defs_for_request` → `crates/arco-flow/src/planning/selection.rs` `build_task_defs_for_selection` | The graph comes from manifest dependencies. One partition key per run, applied to every task. Frozen as an `AcceptedRunPlan` (`accepted_plan.rs`) before the run is published |
| Planning, rerun | `routes/orchestration.rs` `rerun_run` → `task_defs_for_rerun` | Graph from the parent run's projection; accepted plan carries parent payloads. Refused in the worker-pull pilot |
| Planning, automation | `controllers/run_request_processor.rs` `build_tasks` | No edges; keeps a partition key only when exactly one is selected; no accepted plan |
| Planning, unwired | `crates/arco-flow/src/planning/compiler.rs`, `controllers/run_bridge.rs` | Only tests construct `RunBridgeController` |
| Dependency progression and readiness | `compactor/fold.rs` `satisfy_downstream_edges`, `propagate_failure`; for bound runs `release_verified_output` and `propagate_unverified_output` | At `551f1c49`, readiness followed computation success, not output verification. Runs bound to `verified-output-v1` now release a required output's dependents on `Visible` (`G0-PUB-GATE`) |
| Dispatch of ready work | `controllers/ready_dispatch.rs`, `controllers/dispatcher.rs`, run by `dispatcher_service.rs` `POST /run` | Needs an external activation |
| Retries, push path | `compactor/fold.rs` `fold_task_finished` (non-Rivers branch) and `retry_backoff`; next attempt from `controllers/anti_entropy.rs` `retry_wait_bootstrap` via `sweeper_service.rs` | Executed in case (d) |
| Retries, worker-pull path | `retry_policy.rs` → vendored `rivers_retry::should_retry` and `compute_delay`; selected per event in `compactor/service.rs`; bound at acceptance by `AcceptedRunPlan::with_rivers_retry_policy` | Not executed here |
| Retries, timer path | `RetryHandler` in `crates/arco-flow/src/bin/arco_flow_automation_reconciler.rs` | Handles fired retry timers only; no initial retry timer is emitted |
| Cancellation | API `cancel_run` → `OrchestrationStateService` (`state.rs`); `compactor/fold.rs` `fold_run_cancel_requested`; running tasks via heartbeat `should_cancel` in `callbacks/handlers.rs` | Cooperative |
| Backfills | API `create_backfill` (single asset); `controllers/backfill.rs` (chunks, concurrency); then `RunRequestProcessor` | Explicit lists only with the packaged resolver |
| Schedules | Manifest deploy (`upsert_schedule_definitions` in `crates/arco-api/src/routes/manifests.rs`) or API `upsert_schedule`; `controllers/schedule.rs` | Evaluated only when the automation reconciler is activated; no partition selection |
| Sensors | `controllers/sensor.rs`, `controllers/sensor_evaluator.rs`; API `manual_evaluate_sensor` | Packaged evaluator is a no-op |
| Publication verification | `callbacks/publication.rs` `ScopedStoragePublicationVerifier`; `callbacks/handlers.rs` completion; run-state mapping in `state.rs` and the API | One Parquet object per claim |
| Lost-dispatch and stale-attempt repair | `controllers/anti_entropy.rs` via `sweeper_service.rs` | Time-based |

## 8. Feature coverage

| Feature | Manual API path | Automation path | G0 evidence |
| --- | --- | --- | --- |
| Asset dependencies | Supported | Not planned | (a) PASS; `G0-AUTO-DEPS` |
| One static partition per run | Supported | One-key backfill chunk only | (b) PASS |
| Partition set in one run | Not supported | Schedules: none (`G0-LIMIT-SCHEDULE-PARTITIONS`). Backfills: a chunk with more than one key loses the key (`G0-BACKFILL-PARTITIONS`) | PROPOSED `G0-PROPOSED-PARTITION-SET` |
| Representative workflow end to end | Supported as three per-partition runs | Schedule cannot select partitions; backfill cannot select upstreams | (b) PASS; two LIMITATION cases |
| Unpartitioned upstream of a partitioned asset | Key stamped on upstream (at this pin); planned without a key since the follow-up | Not planned | `G0-PROPOSED-UPSTREAM-PARTITION`: PROPOSED at this pin, now adopted and passing |
| Multi-output asset | Not representable | Not representable | UNSUPPORTED |
| Failure propagation | Supported | Same fold | (c) PASS |
| Retry (push) | Legacy fold policy plus sweeper | Same | (d) PASS |
| Retry (worker-pull) | Vendored Rivers profile | Not available in the pilot | UNTESTED |
| Required verified output | Supported | Same callbacks | (e) PASS |
| Downstream gating on verified output | Gated for new manual runs and reruns (owner decision 2026-11-30) | Gated: automation plans are frozen through the same path and bind the same rule (decision D-9) | (e) PASS `G0-PUB-GATE` |
| Accepted-plan immutability | Supported | No accepted plan | (g) PASS; `G0-AUTO-PLAN` |
| Multi-asset backfill | n/a | Refused; nothing recorded | (f) PASS (invariant); `G0-LIMIT-BACKFILL-ASSETS` |
| Range and filter backfill | n/a | Packaged resolver returns none | UNTESTED |
| Sensors | Push evaluate only | No-op evaluator | UNTESTED |
| Direct run cancellation | Supported | n/a | UNTESTED |
| Reruns | Supported (push only) | n/a | UNTESTED |

## 9. Entry points

| Entry point | Route or caller | Planning and acceptance | Events |
| --- | --- | --- | --- |
| Manual run | `POST /api/v1/workspaces/{ws}/runs` → `trigger_run` | Manifest graph planner; accepted plan persisted, then run-key reservation, then publication | `RunTriggered`, `PlanCreated` |
| Rerun | `POST /api/v1/workspaces/{ws}/runs/{run_id}/rerun` → `rerun_run` | Graph from the parent run's projection; accepted plan with parent payloads | `RunTriggered`, `PlanCreated` |
| Run-key repair | `POST /api/v1/workspaces/{ws}/runs/run-key/backfill` → `backfill_run_key` | Rewrites legacy run-key reservations with fingerprints; creates no run | None for runs |
| Schedule | Manifest deploy or `PUT /api/v1/workspaces/{ws}/schedules/{id}` defines it; the automation reconciler's `POST /run` evaluates it | `ScheduleController`, then `RunRequestProcessor`; no accepted plan | `ScheduleTicked`, `RunRequested`, then `RunTriggered`, `PlanCreated` |
| Sensor | Poll: automation reconciler (no-op evaluator). Push: `POST /api/v1/workspaces/{ws}/sensors/{id}/evaluate` → `manual_evaluate_sensor` | `RunRequestProcessor` for the resulting requests | `SensorEvaluated`, `RunRequested`, then `RunTriggered`, `PlanCreated` |
| Backfill | `POST /api/v1/workspaces/{ws}/backfills` → `create_backfill`; chunks from the automation reconciler | `BackfillController`, then `RunRequestProcessor` | `BackfillCreated`, `BackfillChunkPlanned`, `RunRequested`, then `RunTriggered`, `PlanCreated` |
| Dispatch | Dispatcher `POST /run` | `ReadyDispatchController`, then `DispatcherController`; payload from the accepted plan when bound | `DispatchRequested`, `DispatchEnqueued` |
| Repair dispatch and retry bootstrap | Sweeper `POST /run` | `AntiEntropySweeper` | `DispatchRequested`, `DispatchEnqueued`, `TaskFinished` (stale attempts) |
| Timers | The dispatcher arms them; timer ingest records them as fired; the reconciler acts on fired retry and heartbeat timers | `RetryHandler`, `HeartbeatHandler` | `TimerRequested`, `TimerFired`, `DispatchRequested` |
| Worker callbacks | `/api/v1/tasks/{task_id}/started`, `/heartbeat`, `/completed`; `GET /api/v1/tasks/{task_id}/publication` | `callbacks/handlers.rs`, publication verifier | `TaskStarted`, `TaskHeartbeat`, `TaskCompletionRecorded`, `TaskOutputVisibilityChanged` |
| Worker-pull pilot | `/worker-pull` routes (`worker_pull/http.rs`); manual trigger only | Accepted plan with the Rivers retry profile | Pilot protocol |
| Embedding callers | `OrchestrationStateService` (`docs/guide/src/reference/orchestration-embedding.md`); dispatcher and sweeper routers hosted by `bin/arco_flow_dispatcher.rs`, `bin/arco_flow_sweeper.rs`, `examples/operator_owned_dispatcher.rs` and this harness | n/a | n/a |

## 10. What later slices do with this

- Each known-gap id names one ignored case. A slice that fixes the gap
  removes that case's `#[ignore]` in the same change, and CI then holds the
  fix.
- A limitation case flips when its entry point gains the needed selector.
  The case's request may need to change to the new interface; its required
  outcome does not.
- The remaining proposed requirement (`G0-PROPOSED-PARTITION-SET`) needs an
  owner decision first. If adopted, the id becomes a known gap; if rejected,
  the case is deleted or inverted. `G0-PROPOSED-PUB-GATE` and
  `G0-PROPOSED-UPSTREAM-PARTITION` were each adopted and implemented in one
  change, so their cases went straight to passing (the first as
  `G0-PUB-GATE`).
- Backlog from `G0-PUB-GATE`: there is no publication deadline. A required
  output that is never published leaves its dependents waiting and its run
  `RUNNING`. The run can be cancelled while dependents still wait. Once every
  task has finished, it only awaits publication and is not cancellable (`409`
  `run_awaiting_publication`). Retention, which expires only terminal runs,
  keeps it. A deadline would need a durable, replay-stable expiry that fails
  the output, plus the same propagation.
- Automation runs gained accepted plans in PR #535. Decision D-9 binds them to
  the same dependency-release rule through the shared freeze path.
- A replacement engine must keep every PASS case passing. The multi-asset
  backfill invariant must hold either way: refuse with nothing recorded, or
  plan every selected asset.
- G0 does not cover process crashes, lost acknowledgments, duplicate or late
  callbacks, the worker-pull retry profile, direct run cancellation, reruns, or
  zero-idle activation. Those remain for later gates.
