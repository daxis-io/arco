# Flow engine adoption baseline (gate G0)

**Date:** 2026-11-30
**Scope:** an executable, engine-agnostic acceptance harness for one
representative Flow workflow, and the results it records against the current
engine. This change adds tests and this report only. It does not change
production code.

**Harness:** `crates/arco-api/tests/flow_engine_baseline_g0.rs`

**Rule for this report:** a case counts as PASS or KNOWN-GAP only when the
harness executed it at the pinned revision. Source reading and historical test
runs are recorded as inventory, never as results.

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
  `outputs/g0/<run>/<task>/attempt-<n>.parquet` in the workspace scope. It
  reports a version-1 `PublicationDescriptor` carrying the store's object
  version, size, SHA-256 and schema reference. The API's owner verifier
  (`ScopedStoragePublicationVerifier`) checks that claim, which is the same
  path the existing local pipeline and external worker fixtures use.
- Definition B, used only by case (g), drops the `g0.src_b -> g0.joined`
  edge and changes the aggregate's code entry point.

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
| Public API | `ServerBuilder::test_router` in dev posture: manifest deploy, run trigger, backfill create, run detail, and worker task callbacks |
| Dispatch | The packaged dispatcher router (`dispatcher_service::router`, `POST /run`). It is constructed fresh for every activation, as a new process would be |
| Repair and retry | The packaged sweeper router (`sweeper_service::router`, `POST /run`), also fresh per activation |
| Worker | A deterministic worker behind the operator queue seam (`HttpTaskEnqueuer`). It receives the real dispatch envelopes and answers with the typed worker contract (`TaskStartedRequest`, `TaskCompletedRequest`, `PublicationDescriptor`) |
| Automation | The automation reconciler's request handler is private to its binary, so the harness composes the same controllers in the same order against one loaded state: `ScheduleController`, `BackfillController` (with the packaged explicit-only resolver), then `RunRequestProcessor`. Sensors are omitted because every packaged evaluator is a no-op. No timers fire in these cases |
| State reads | The pointer-published projection (`MicroCompactor::load_state`, task graph from the per-edge dependency rows), plus the API run detail |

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

The target collects **14 test cases from 14 test functions**; none is
parameterized. The default run gives **8 passed, 6 ignored**. The ignored run
(`-- --ignored`) gives **6 failed**, and every failure is the known gap its
ignore reason names. A known-gap case flips to passing when its gap is fixed;
at that point, remove its `#[ignore]`.

The same file, applied unchanged on top of main at
`7185fa02f484b26778a4c4806d44044245ecf7ab`, gave identical results: 8 passed
and 6 ignored, and the 6 ignored cases failed at the same assertions. That
check confirms the harness merges cleanly. The pinned results below are from
`551f1c49`.

| Item | Case | Result | Observed |
| --- | --- | --- | --- |
| (a) | `g0_a_dependency_order_join_waits_for_both_sources` | PASS | The first dispatch held only the two sources. With `g0.src_a` succeeded and `g0.src_b` still running, a dispatch pass handed nothing to the queue. `g0.joined` dispatched only after both sources were acknowledged, and the aggregate only after the join, with key `region=s:ZWFzdA`. Run `SUCCEEDED`; all four outputs `VISIBLE` |
| (b) | `g0_b_partition_runs_plan_one_aggregate_task_per_key` | PASS | Three manual runs, one per region. Each planned exactly one aggregate task downstream of `g0.joined`, the three keys were exactly the selected set, and each aggregate envelope carried its key. All runs `SUCCEEDED` |
| (b) | `g0_b_one_run_selects_the_partition_set` | KNOWN-GAP `G0-PARTITION-SET` | One run cannot select a partition set. The run API has no partition-set selector, and the only multi-valued partition input returns `400 {"code":"BAD_REQUEST","message":"duplicate partition key: region"}` |
| (b) | `g0_b_unpartitioned_upstreams_carry_no_partition_key` | KNOWN-GAP `G0-UPSTREAM-PARTITION-STAMP` | The selected key is stamped on the unpartitioned tasks. `g0.src_a`, `g0.src_b` and `g0.joined` were planned and dispatched with `region=s:ZWFzdA`, and partition-status rows exist for all three unpartitioned assets under that key |
| (c) | `g0_c_failing_source_leaves_downstream_not_run` | PASS | `g0.src_a` failed with a non-retryable error. Only the two sources were ever dispatched. API states: `g0.src_a` `FAILED`, `g0.src_b` `SUCCEEDED`, `g0.joined` `SKIPPED`, `g0.region_totals` `SKIPPED`, run `FAILED`. A sweeper activation afterwards created no repairs |
| (d) | `g0_d_one_injected_failure_is_retried_exactly_once` | PASS | `g0.src_b` attempt 1 failed (retryable) and entered `RETRY_WAIT`. Its durable deadline was 29,980 ms after the failure callback was acknowledged. Before the deadline neither the dispatcher nor the sweeper acted. After it, one sweeper activation created one repair, and the dispatcher handed attempt 2 to the queue exactly once. Dispatch counts were `src_a` ×1, `src_b` ×2, `joined` ×1 and aggregate ×1. Run `SUCCEEDED`, `retryAttribution.retries = 1`. **Retry owner:** see below |
| (e) | `g0_e_missing_publication_cannot_complete_run` | PASS | The aggregate reported success with no publication. Run `RUNNING`, task `SUCCEEDED`, output visibility `PENDING`; the run never reads `SUCCEEDED` |
| (e) | `g0_e_forged_publication_cannot_complete_run` | PASS | The aggregate claimed a checksum that does not match its object. Visibility `FAILED`, `publishError = "publication checksum mismatch"`, run `FAILED` |
| (e) | `g0_e_unverified_upstream_output_does_not_release_downstream` | KNOWN-GAP `G0-PUB-GATE` | Unverified upstream output releases the downstream work. `g0.src_a` (forged, visibility `FAILED`) and `g0.src_b` (no publication, visibility `PENDING`) still released `g0.joined`, and then `g0.region_totals`, to the worker. The run ended `FAILED` only afterwards |
| (f) | `g0_f_schedule_tick_plans_the_manual_dependency_graph` | KNOWN-GAP `G0-AUTO-DEPS` | The schedule-created run over the same four assets has no edges: `{"g0.joined": [], "g0.region_totals": [], "g0.src_a": [], "g0.src_b": []}`. Its first dispatch pass handed all four tasks to the worker at once. The manual plan for the same selection has the representative edges |
| (f) | `g0_f_schedule_tick_run_binds_an_accepted_plan` | KNOWN-GAP `G0-AUTO-PLAN` | The schedule-created run has no labels, so no accepted-plan binding exists, and its dispatch payloads carry no manifest identity (`manifestId` absent) |
| (f) | `g0_f_backfill_plans_one_aggregate_task_per_partition` | KNOWN-GAP `G0-BACKFILL-PARTITIONS` | An explicit three-partition backfill of the aggregate, with the default chunk size, produced one run with one aggregate task and partition `None` |
| (f) | `g0_f_unsupported_multi_asset_backfill_is_refused` | PASS (unsupported shape refused) | A two-asset backfill is refused with `400`, and no backfill is recorded |
| (g) | `g0_g_accepted_run_executes_definition_a_after_b_is_deployed` | PASS | A run accepted under definition A, then driven after B was deployed, executed A. `g0.joined` still waited for `g0.src_b`, every envelope carried manifest A's identity, and the aggregate ran A's entry point. Run `SUCCEEDED`. A run triggered after B planned B's graph |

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

The vendored Rivers profile (`orchestration/retry_policy.rs`) is bound only
when the API runs the worker-pull pilot (`with_rivers_retry_policy()` in
`routes/orchestration.rs` `trigger_run`). The pilot needs JWT authentication
and a durable bucket (`worker_pull_pilot.rs` `validate_api_config`), so this
harness did not run that path. Its retry ownership is **UNTESTED** here. The
two policies use the same first delay (30 s), so a deadline alone cannot tell
them apart; the binding evidence above can.

**Other inventory (not executed, so not results).**
- Partitioned schedule targets are UNSUPPORTED: schedule ticks carry
  `partition_selection: None` (`controllers/schedule.rs`).
- Range and filter backfills are UNTESTED: the packaged resolver resolves no
  partitions.
- Sensors are UNTESTED: every packaged evaluator is a no-op.
- Cancellation and reruns are outside the G0 case list and UNTESTED.
- Observed while building case (f): a newly deployed hourly schedule, with the
  manifest defaults (24-hour catch-up window, one tick per activation), emits
  its *oldest* due tick first. Two automation activations produced runs for
  two different past hours (`compute_due_ticks`). This is not a G0 case;
  it is recorded here for the automation slice.

## 5. Known-gap ids

| Id | Gap | Case |
| --- | --- | --- |
| `G0-PARTITION-SET` | A manual run carries at most one partition key; there is no partition-set selection | `g0_b_one_run_selects_the_partition_set` |
| `G0-UPSTREAM-PARTITION-STAMP` | The selected partition key is stamped on unpartitioned upstream tasks, envelopes and partition status | `g0_b_unpartitioned_upstreams_carry_no_partition_key` |
| `G0-PUB-GATE` | Downstream tasks become ready on computation success even when upstream required output is unverified | `g0_e_unverified_upstream_output_does_not_release_downstream` |
| `G0-AUTO-DEPS` | Automation-planned runs have no dependency edges | `g0_f_schedule_tick_plans_the_manual_dependency_graph` |
| `G0-AUTO-PLAN` | Automation-planned runs bind no accepted plan or manifest, and their dispatch payload is empty | `g0_f_schedule_tick_run_binds_an_accepted_plan` |
| `G0-BACKFILL-PARTITIONS` | A backfill chunk with more than one partition plans a single task with no partition key | `g0_f_backfill_plans_one_aggregate_task_per_partition` |

## 6. Module ownership at `551f1c49`

Paths are relative to `crates/arco-flow/src/orchestration/` unless they say
otherwise.

| Behaviour | Deciding code today | Notes |
| --- | --- | --- |
| Planning, manual run | `crates/arco-api/src/routes/orchestration.rs` `trigger_run` → `build_task_defs_for_request` → `crates/arco-flow/src/planning/selection.rs` `build_task_defs_for_selection` | The graph comes from manifest dependencies. One partition key per run, applied to every task. Frozen as an `AcceptedRunPlan` (`accepted_plan.rs`) before the run is published |
| Planning, rerun | `routes/orchestration.rs` `rerun_run` → `task_defs_for_rerun` | Graph from the parent run's projection; accepted plan carries parent payloads. Refused in the worker-pull pilot |
| Planning, automation | `controllers/run_request_processor.rs` `build_tasks` | No edges; keeps a partition key only when exactly one is selected; no accepted plan |
| Planning, unwired | `crates/arco-flow/src/planning/compiler.rs`, `controllers/run_bridge.rs` | Only tests construct `RunBridgeController` |
| Dependency progression and readiness | `compactor/fold.rs` `satisfy_downstream_edges`, `propagate_failure` | Readiness follows computation success, not output verification (`G0-PUB-GATE`) |
| Dispatch of ready work | `controllers/ready_dispatch.rs`, `controllers/dispatcher.rs`, run by `dispatcher_service.rs` `POST /run` | Needs an external activation |
| Retries, push path | `compactor/fold.rs` `fold_task_finished` (non-Rivers branch) and `retry_backoff`; next attempt from `controllers/anti_entropy.rs` `retry_wait_bootstrap` via `sweeper_service.rs` | Executed in case (d) |
| Retries, worker-pull path | `retry_policy.rs` → vendored `rivers_retry::should_retry` and `compute_delay`; selected per event in `compactor/service.rs`; bound at acceptance by `AcceptedRunPlan::with_rivers_retry_policy` | Not executed here |
| Retries, timer path | `RetryHandler` in `crates/arco-flow/src/bin/arco_flow_automation_reconciler.rs` | Handles fired retry timers only; no initial retry timer is emitted |
| Cancellation | API `cancel_run` → `OrchestrationStateService` (`state.rs`); `compactor/fold.rs` `fold_run_cancel_requested`; running tasks via heartbeat `should_cancel` in `callbacks/handlers.rs` | Cooperative |
| Backfills | API `create_backfill` (single asset); `controllers/backfill.rs` (chunks, concurrency); then `RunRequestProcessor` | Explicit lists only with the packaged resolver |
| Schedules | Manifest deploy (`upsert_schedule_definitions` in `crates/arco-api/src/routes/manifests.rs`) or API `upsert_schedule`; `controllers/schedule.rs` | Evaluated only when the automation reconciler is activated |
| Sensors | `controllers/sensor.rs`, `controllers/sensor_evaluator.rs`; API `manual_evaluate_sensor` | Packaged evaluator is a no-op |
| Publication verification | `callbacks/publication.rs` `ScopedStoragePublicationVerifier`; `callbacks/handlers.rs` completion; run-state mapping in `state.rs` and the API | One Parquet object per claim |
| Lost-dispatch and stale-attempt repair | `controllers/anti_entropy.rs` via `sweeper_service.rs` | Time-based |

## 7. Feature coverage

| Feature | Manual API path | Automation path | G0 evidence |
| --- | --- | --- | --- |
| Asset dependencies | Supported | Not planned | (a) PASS; (f) `G0-AUTO-DEPS` |
| One static partition per run | Supported | Supported only as a one-key backfill chunk | (b) PASS |
| Partition set in one run | Not supported | Chunk with more than one key loses the key | `G0-PARTITION-SET`, `G0-BACKFILL-PARTITIONS` |
| Unpartitioned upstream of a partitioned asset | Key stamped on upstream | Not planned | `G0-UPSTREAM-PARTITION-STAMP` |
| Multi-output asset | Not representable | Not representable | UNSUPPORTED |
| Failure propagation | Supported | Same fold | (c) PASS |
| Retry (push) | Legacy fold policy plus sweeper | Same | (d) PASS |
| Retry (worker-pull) | Vendored Rivers profile | Not available in the pilot | UNTESTED |
| Required verified output | Supported | Same callbacks | (e) PASS; gating `G0-PUB-GATE` |
| Accepted-plan immutability | Supported | No accepted plan | (g) PASS; `G0-AUTO-PLAN` |
| Schedules | n/a | Supported; catch-up drains oldest first | (f) |
| Explicit backfill, one asset | n/a | Supported | (f) |
| Multi-asset backfill | n/a | Refused | (f) PASS (refused) |
| Range and filter backfill | n/a | Packaged resolver returns none | UNTESTED |
| Sensors | Push evaluate only | No-op evaluator | UNTESTED |
| Cancellation | Supported | n/a | UNTESTED |
| Reruns | Supported (push only) | n/a | UNTESTED |

## 8. Entry points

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

## 9. What later slices do with this

- Each known-gap id names one ignored case. A slice that fixes a gap removes
  that case's `#[ignore]` in the same change. CI then holds the fix.
- A replacement engine must keep every PASS case passing, and the
  unsupported-shape case must stay a refusal, not a silent fallback.
- G0 does not cover process crashes, lost acknowledgments, duplicate or late
  callbacks, the worker-pull retry profile, cancellation, reruns, or
  zero-idle activation. Those remain for later gates.
