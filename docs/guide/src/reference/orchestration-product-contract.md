# Orchestration Product Contract

Arco orchestration owns the product surface for runs, tasks, schedules, sensors,
backfills, worker dispatch, and operational evidence. The useful lesson from
Rivers is product clarity: users should know where code runs, how to run the
same lifecycle locally, and where to inspect state. Arco keeps that clarity
without adopting a database-backed orchestration authority or a Kubernetes-only
runtime model.

This page defines the product contract for those boundaries. It does not add a
new CLI command, protobuf field, dispatch envelope field, or runtime backend by
itself.

## Terms

An execution location is the deployable boundary where user code runs. It can
represent a local process, managed queue worker, Kubernetes deployment, or
future hosted runner. It names runtime identity and routing, but it is not a
catalog object and does not grant catalog, metastore, or workspace authority.
ADR-040 records this architecture contract; this guide does not imply a shipped
runtime registry.

The control plane plans runs, evaluates automation, records append-first events,
folds projections, dispatches work, and publishes read models. It owns
idempotency, attempt identity, task-token validation, retries, cancellation,
and projection publication.

A worker executes user code after receiving a `WorkerDispatchEnvelope`. The
worker reports lifecycle facts through callback endpoints using the scoped task
token and active attempt identity. Workers heartbeat only when the selected
runtime supports heartbeat callbacks. Workers do not write projections directly.

The packaged dispatcher and sweeper default to Cloud Tasks. Their
worker handoff uses `arco_flow::dispatch::enqueue_worker_dispatch` and the
`HttpTaskEnqueuer` contract. The public `dispatcher_service::router` and
`sweeper_service::router` let an operator host both controllers with the same
queue. An operator-built dispatcher may provide a
different queue implementation, but must durably accept a task before reporting
success, deduplicate retries by task ID, honor timer delays and queue routing,
and report uncertain acceptance as an error so the outbox can retry. The
packaged binaries can select an operator HTTP ingress with
`ARCO_FLOW_WORKER_TRANSPORT=http`; this mode refuses scheduled timers. The [single-host file
queue example](../../../runbooks/operator-owned-flow-dispatcher.md) has local
durability, process-reopen, callback, and sweeper redrive tests, but is not
production qualified. The expired original queue record still needs a
retention policy, and the chosen state provider needs qualification.

The evidence surface is the published orchestration projections. They are
derived read models, not the enforcement path for authorization, dispatch, or
correctness decisions.

Catalog-facing readers that need run-backed asset metadata use the
manifest-published `catalog_run_index` projection. It is a derived read index
over folded run and task state, not a replacement source of truth and not a
worker-written object path.

## Lifecycle

| Product step | Owner | Contract evidence |
| --- | --- | --- |
| Run request is emitted by automation | Schedule, sensor, or backfill controller | `RunRequested` paired with `ScheduleTicked`, `SensorEvaluated`, or `BackfillChunkPlanned`; `schedule_ticks`, `sensor_evals`, `backfill_chunks`, and conflicts in `run_key_conflicts` |
| Run becomes executable | API or run bridge | `RunTriggered`; `runs` |
| Plan is created | Control plane | `PlanCreated`; `tasks` and `dep_satisfaction` |
| Task becomes dispatchable | Control plane | `DispatchRequested`; `dispatch_outbox` |
| Queue accepts dispatch | Dispatch adapter | `DispatchEnqueued`; `dispatch_outbox` |
| Worker reports callback facts | Worker callback API | `TaskStarted`, optional `TaskHeartbeat`, and `TaskFinished`; `tasks` |
| Owner verifies a published output | Worker callback API and storage owner | `TaskOutputVisibilityChanged`; `tasks`, and under the verified-output rule `dep_satisfaction` and `partition_status` |
| Retry wait or timeout is scheduled | Timer controller | `TimerRequested`, `TimerEnqueued`, `TimerFired`; `timers` |
| Schedule tick is evaluated | Schedule controller | `ScheduleTicked`; `schedule_ticks` and `schedule_state` |
| Sensor is evaluated | Sensor controller | `SensorEvaluated`; `sensor_state` and `sensor_evals` |
| Backfill is created and chunked | Backfill controller | `BackfillCreated`, `BackfillChunkPlanned`, `BackfillStateChanged`; `backfills` and `backfill_chunks` |
| Partition status changes | Projection fold | `partition_status` |
| Catalog reader enumerates run-backed asset metadata | Projection fold | Manifest-published `catalog_run_index_by_org` artifacts; see [Catalog Run Index](./catalog-run-index.md) |
| Run-key conflict is detected | Projection fold | `run_key_conflicts` |

Every public orchestration claim should map to one of these event contracts,
published projection evidence, OpenAPI/proto contracts, or a runnable test.

## Computation-only assets

A workspace manifest deployer may declare an asset with
`publishes_output=False`. Manual, scheduled, sensor, and backfill runs and
reruns freeze this choice in their accepted plans and may complete it without
a verified output. A computation-only upstream releases its dependents as soon
as its computation succeeds. An upstream that publishes output releases them
only once that output is verified; see [Dependency release](#dependency-release).
Computation-only partitions update `last_materialization_*` on computation
success and appear materialized even though no verified data version is
created. Assets publish output by default.

Automation binds the currently deployed workspace manifest when a run is
accepted. Its frozen plan contains the manifest checksum, task declarations,
and dependency graph; recovery uses that plan rather than current definitions.
A corrupt deployed manifest blocks new automation acceptance until repaired.
Backfill creation returns HTTP 503 when manifest storage is temporarily
unavailable and HTTP 400 for malformed or mismatched manifest metadata.
Backfill chunks group work for progress tracking; each partition key has a
separate run. Each run's key is scoped to its tasks as described in
[Partition scope](#partition-scope). Range and filter backfills bind the manifest used
to resolve their partition list when the backfill is accepted; each resulting
run separately binds the deployed manifest when that run is accepted. Range
selection supports a single static or time dimension. Multi-asset backfills
and other range selectors are rejected. Static ranges compare values in string
order. Schedules and backfills use the manual default: unselected upstream
assets are not added. Select every desired asset in a schedule. Automation is
unsupported by the worker-pull pilot. Chunk `runKey` is a versioned prefix for
new chunks, `runId` is omitted, and `partitionRuns` lists each partition run.
Month and year windows use the start date (`d:YYYY-MM-01` and `d:YYYY-01-01`).
A partition planning rejection fails its chunk and causes the backfill to fail
once its chunks have settled. A removed asset, renamed dimension, or changed
time granularity fails a pinned range or filter once, before accepting a run
under the new declaration. For explicit keys and static-to-time changes,
automation rejects each invalid key separately.

Backfill automation admits at most one batch per published cut, limited to the
remaining `maxConcurrentRuns` slots visible at that cut. A later repair can
fold a previously appended batch after a newer cut has admitted work.
An empty fenced compaction repairs a released acquisition that advanced past
the published epoch. Sustained writes from another workspace can still exhaust
the retry budget because the compaction lock is bucket-wide. Each attempt
with plannable work can acquire that lock for repair and publish an empty
manifest. Chunk planning and run admission each have a retry budget, so one
activation can perform up to `2 × (ARCO_FLOW_BACKFILL_CAS_RETRIES + 1)`
such repairs (eight at the default). A conditional acquisition for the
proposed batch can follow each repair. One workspace per bucket is the
supported dogfood topology until the D1 per-workspace lock. The lock record also
keeps, per workspace, the last acquisition that may have appended there or fenced it.
That is recorded and unused: it changes no admission, retry or repair.

Operators control a backfill with `POST /api/v1/workspaces/{workspace_id}/backfills/{backfill_id}/pause`,
`/resume`, and `/cancel`. Pause stops new chunks and child-run admissions. In-flight
runs continue. Resume continues planning from the existing chunks. Cancel makes
the backfill `CANCELLED` immediately and requests cancellation of each child
whose execution is still non-terminal, using the same operation as cancelling
that run directly. Children that have finished computing may finish publishing
required outputs. Their chunks settle normally and the parent stays cancelled.
A cancelled child's chunk shows `FAILED`. A requested chunk whose children never
started stays `PLANNED`. A multi-partition chunk whose children were partly
started and cancelled and partly never started stays `RUNNING`: a chunk settles
only once every partition has a run, and its never-started partitions get none
after the cancel. A child that only awaits publication is not cancelled, even
when its last task finishes while the cancel is in progress (see
[Dependency release](#dependency-release)). Repeating pause or cancel returns the
current backfill.
If a child cancellation request fails, cancel returns HTTP 503 with the parent
already `CANCELLED`. A repeat cancel or an automation activation retries
outstanding requests.

The first terminal transition folded wins. Invalid transitions return HTTP 409.
A missing backfill or a foreign workspace returns HTTP 404. Pre-upgrade backfills
with legacy chunks or unpinned range/filter selectors can be cancelled. If left
running, they finish in-flight runs and then fail with a reason. Resuming one
requires recreation. Failed backfills, chunks, and partition runs can expose
a `failureReason`. Projection merges select the greatest state version and then
row version.

## Partition scope

A run selects at most one partition key. Manual runs, schedules, sensors and
backfills plan through one shared manifest planner, which scopes that key to
each planned task:

- When a key is selected, every selected root asset must be partitioned and
  the roots must share identical partitioning.
- A task for a partitioned asset carries the key, normalized by that asset's
  own partition declaration. Every partitioned asset in the plan, including
  upstreams and downstreams added by `includeUpstream` or
  `includeDownstream`, must accept the key. Otherwise the run is rejected:
  `400` for a manual run, `RunRequestRejected` for automation. Partition
  mappings between differently partitioned assets are not defined, and the
  manifest's per-dependency `mapping` field is not read.
- A task for an unpartitioned asset carries no key, even in a partitioned run.
  Its dispatch envelope has no `partitionKey`, and the run's selected key
  creates no `partition_status` row for it. A row can still appear if the
  worker reports a physical Delta partition (`deltaPartition`) in the task's
  output. Such a row records what the worker wrote and is keyed by the
  reported value, not by the run's key.
- A rerun keeps the parent run's frozen task graph and inherits each task's
  key, validated against that task's partition declaration frozen in the
  parent's accepted plan:
  - A task whose asset is unpartitioned runs without a key.
  - A partitioned asset must accept the inherited key with the same
    dimension, type and value checks as a new run. The only relaxation is
    the time-string cutoff: a key accepted with a time string before the
    cutoff stays valid and keeps its accepted spelling.
  - When the parent's task payload froze no declaration, the declaration is
    recovered from the parent plan's frozen manifest, read by identity and
    checksum.
  - A rerun with an inherited key that its asset does not accept, or whose
    declaration cannot be recovered, is rejected with `400`.
  - A retried rerun request whose run key is already reserved, with a
    matching fingerprint, returns that rerun and recovers its frozen plan
    before any of these checks run.
- Accepted plans are frozen. Runs and reruns accepted before this scoping,
  whose plans carry the key on unpartitioned upstream tasks, recover, replay
  and fold with the keys they were accepted with, including their
  `partition_status` rows.

## Dependency release

New runs are bound to the verified-output dependency-release rule when their
plan is frozen. That covers manual runs, reruns, and runs created by schedules,
sensors and backfills, which freeze their plans through the same path. Before
the first bound run in a workspace, the writer establishes the shared
fold-capability barrier for `dependency_release.verified_output.v1` (see
[Fold-capability rollout](#fold-capability-rollout)). The binding is
server-authored: it is recorded on the frozen run and plan events, the run row
and every task row of the plan, and no run label or other client input selects
it. Because the plan carries it too, the rule holds in any fold order, including
a replay that folds a task's completion before the run's own trigger event.
Under this rule:

- A downstream task becomes `READY` only when every upstream that requires a
  visible output has `SUCCEEDED` and its output is owner-verified (`Visible`),
  and every computation-only upstream has `SUCCEEDED`.
- An output that is verified later releases its dependents in the fold that
  records the verification. This covers a completion replay that binds the
  attempt's publication after the computation succeeded.
- An upstream output that definitively fails verification (`Failed`) fails the
  upstream task. This covers a forged claim, an object missing from storage, and
  a corrupt object. Its dependents are `SKIPPED` with an error message that
  starts with `upstream_output_unverified`, and the run ends `FAILED` in the
  public state, the run projection and the catalog run index. The failed
  verification is final for that attempt; rerun-from-failure plans the task
  again together with its skipped dependents.
- Owner I/O that fails transiently or times out is not a verdict. The output
  stays `Pending` and the completion callback returns a retryable error, so the
  worker replays the same claim and verification runs again.
- While a required verification is pending, dependents wait and the run stays
  `RUNNING`.
- Cancelling stops execution. A run whose tasks have all finished, and that is
  held `RUNNING` only by a pending verification, has nothing left to stop, so
  it is not cancellable. `POST .../runs/{run_id}/cancel` returns `409` with code
  `run_awaiting_publication` and records nothing, and a `RunCancelRequested`
  event for such a run folds as a no-op, as it does for a finished run. The
  verification settles the run: `SUCCEEDED` once every required output is
  `Visible`, or `FAILED` on a definitive rejection. A run with a task that is
  still waiting, queued or executing stays cancellable. Callers that cancel
  many runs, such as a backfill cancel, skip such a run as they skip a finished
  one.
- Once a run is `SUCCEEDED`, `FAILED` or `CANCELLED`, a later verification
  never changes its state.
- Only a `Visible` output records `last_materialization_*` and its data version
  in `partition_status`, timed by its publication, with the code version its
  successful completion reported (the run's code version, which partition
  freshness compares). A computation-only task keeps the behaviour described
  above.
- A `SUCCEEDED` run finishes at the latest of its tasks' completion times and
  its verified outputs' publication times. A `FAILED` or `CANCELLED` run
  finishes at its latest task completion; a publication verified after that
  does not move it, and a task cancelled with its run records the cancel time.
- These records are the same in any fold order: in the order compaction
  accepted the facts, in a ledger rebuild that folds them by event ID, and in a
  replay that folds the run's own trigger event last. The server mints each
  verdict and late claim with an event ID strictly after the completion or
  claim it follows and the latest facts it had observed for the task and run,
  drawing fresh random bits so two callbacks never mint the same ID; if the
  ledger still reports an ID as taken, the fact is minted again. A verdict or
  claim that still folds before its attempt's completion is held on the task
  row and applied when that completion folds. Only facts for the attempt in
  flight and the next one are held, and they are discarded when that attempt
  ends without success, its lease expires or the run is cancelled.
- With verified-output v1, bound facts and rows with a recorded materialization
  version order attempts and materializations independently. The additional
  `partition_status.materialization_order.v1` marker extends that ordering to
  unbound facts on unversioned rows. The latest attempt can fail while an earlier
  completion owns the materialization. Upgrade every manifest reader and
  compactor before setting `ARCO_FLOW_PARTITION_MATERIALIZATION_ORDER_READY=true`
  on a compactor. It can then activate the marker at the verified-output barrier
  or in an existing verified-output workspace. Disabling the setting stops new
  activation and continues marked work. Older builds refuse marked manifests.
  A row already advanced past an unversioned materialization, including under
  verified-output v1 alone, uses the row version as a conservative upper bound.
  A completion below the bound leaves the materialization in place. A
  definitive rejection records the attempt it judges as failed even when its
  event ID sorts below that attempt's completion.

In the worker-pull pilot, native Delta publication records the output as
`Visible` together with the completion, so it releases dependents in the same
fold.

Runs accepted before this rule existed keep releasing dependencies on
computation success, so their histories fold unchanged. So do:

- runs whose writer could not establish the barrier, for example because the
  workspace's compactor does not implement the capability;
- plans an operator freezes without the binding.

`AcceptedRunPlan::with_verified_output_release` binds the rule for
operator-built plans.

Known gap (backlog): there is no publication deadline yet. A required output
that is never published stays `Pending`. While it has dependents still waiting,
the run can be cancelled, which cancels them. Once every task has finished, the
run is awaiting publication and cannot be cancelled, so it stays `RUNNING`.
Projection retention expires only terminal runs, so such a run is also
retained. The planned publication deadline is the follow-up that bounds these
runs: it would fail an output that is not verified in time, which settles the
run.

## Fold-capability rollout

Fold changes that an older compactor would apply incorrectly are gated by named
fold capabilities. `docs/adr/adr-046-flow-acceptance-frontier.md` ("Fold
capability barrier") describes the mechanism and its rollout procedure.
Two capabilities exist, `lease_expiry.v1` (checked lease expiry) and
`dependency_release.verified_output.v1` (the rule above), and they share one
barrier:

- The selected orchestration manifest lists its enabled capabilities in
  `fold_capabilities`. Enabling the first one raises the manifest to a schema
  version that older compactors refuse on every compaction and rebuild path.
- Writers enable new semantics for new work only when the selected manifest
  supports the capability.
- The barrier is published before the first capability-dependent work.
  Only compactors configured as ready first publish `lease_expiry.v1`. While
  the marker is absent, any other compactor refuses a compaction request naming
  it (400). Once the marker is present, a readiness-off compactor accepts such a
  request and keeps the marker. The writer
  that binds the first run publishes `dependency_release.verified_output.v1`
  through the fenced compaction path and checks that it is visible. If it
  cannot, the work keeps the old rules. Automation checks once before loading its
  planning cut. If the marker is missing, it asks the remote compactor to publish
  it through `POST /internal/refresh-verified-output`. An older server can
  refuse without acquiring the compaction lock. Each frozen plan keeps the
  activation’s decision, and conditional appends carry its required capabilities.
- A published capability is never removed.
- In a workspace with any capability enabled, projection deltas keep the order
  in which the compactor accepted their facts. A late publication claim
  therefore stays bound across a reload even if its event ID sorts below the
  completion it follows.

Upgrade every state reader and every compactor before any workspace gets a
capability marker, in this order:

1. compactors, with `ARCO_FLOW_LEASE_EXPIRY_FOLD_READY` off;
2. the other state readers: dispatcher, sweeper and other controllers;
3. the writers that bind runs: the API and the automation reconciler.

Enable lease-expiry readiness only after that, on the compactors and on any
component that compacts in process. It is off by default. Leave it off on
controllers that use a remote compactor. The next publication through a ready
compactor then selects the marker, so a new run or a new manifest deploy
activates an otherwise idle, provisioned push workspace. With the marker, a completion that was
saved but never published can still be expired. v0.3.0 and older releases do not
support the marker. The split-services cutover runbook ("Lease expiry rollout")
has the steps, and ADR-046 ("Deployment order") explains the order. Rolling a compactor back after a barrier exists halts compaction
for that workspace until the compactor is upgraded again. It never folds
capability-dependent work under the old rules. Once any workspace carries a
marker, never roll a reader back to a release before #548. Such a reader loads
the projection without validating its schema, so it would merge
acceptance-ordered deltas by event ID.

## Run Code Version

For public API run triggers planned from a deployed manifest,
`RunTriggered.code_version` and `system.orchestration.runs.code_version`
identify the manifest `codeVersionId` used to plan the run. This is the
pipeline definition or user-code revision, not the API service build identifier
from `ARCO_CODE_VERSION`.

Automation-created runs record the code version of the manifest bound at
acceptance, even if their request was created under an earlier deployment.

## Callback Responses

A 200 from the completion callback means that the report was accepted. It does
not mean that the task succeeded.

`TaskCompletedResponse.finalState` acknowledges the worker-reported outcome for
the completed attempt. For retryable failures it remains `FAILED`; the durable
projection in `system.orchestration.tasks` may subsequently move the task to
retry-wait or redispatched state for the next attempt. It also remains
`SUCCEEDED` when the output then fails verification.

`TaskCompletedResponse.taskState` is the state of the task, read after everything
the callback published: `SUCCEEDED`, `FAILED`, `CANCELLED`, `SKIPPED` or
`RETRY_WAIT`. `TaskCompletedResponse.outputVisibilityState` is the visibility of
the attempt's output in the same read (`PENDING`, `VISIBLE` or `FAILED`), if the
task records one. Both are an observation of the task at that time, not a record
of what this report caused: another request can have changed the task since.
Workers that act on the result of the task must read these fields, not
`finalState`.

An output that fails verification has visibility `FAILED`. If the output is
required and the run is bound to verified-output release, the task is `FAILED`
too. An optional output, or a required output of a run without that binding,
leaves the task `SUCCEEDED`.

Both fields are absent if the state could not be read in time, does not show how
the attempt ended or a verdict that the callback already knows, or if the task is
at another attempt. Worker-pull hosts do not send them. Read the run in those
cases.

A repeat of an accepted report is acknowledged again, but its `taskState` and
`outputVisibilityState` are a new observation and can differ. If a rejected output
failed the task, a repeat of that report is refused with 409
`task_already_terminal`, and its `state` is `FAILED`.

Responses can gain optional fields within a version. Readers must ignore response
fields they do not know; a reader that rejects them can fail. See the
[schema evolution policy](schema-evolution-policy.md).

## Local Development Parity

Local development must use the same run, task, dispatch, callback, compaction,
and projection lifecycle as production. A local shortcut may use an in-memory
or local queue backend, but it must still produce the same durable events and
published evidence.

The deterministic local UAT gate is:

```bash
scripts/run_user_acceptance_pipeline_uat.sh --deterministic
```

That command runs the Arco-owned local pipeline UAT together
with the focused Batch 0 reconciliation checks. It is CI-safe and needs no
cloud credentials or deployed environment. The former durable-storage and
deployed API/worker modes were removed: they depended on an external engine
harness, and acceptance against a deployed environment is operator tooling
outside this repository. Local
branch-readiness checks combine the deterministic gate with shell smoke tests, formatting,
and diff whitespace checks are available through:

```bash
scripts/run_user_acceptance_pipeline_uat.sh --with-hygiene
```

For constrained local machines or parallel worktrees, cargo subcommands can be
serialized and pointed at an isolated target directory:

```bash
scripts/run_user_acceptance_pipeline_uat.sh --with-hygiene --serial-cargo --isolated-target /tmp/arco-uat-target
```

Clippy remains a separate CI hygiene gate. The deterministic UAT command proves
orchestration correctness; it must not absorb repo-wide lint backlog into the
acceptance signal.

The current CLI exposes `arco dev --check` as a check-only workflow. It verifies
CLI/configuration wiring and lists the missing runtime pieces, but it does not
start a local run, deliver work to a worker, process callbacks, compact
projections, or verify their publication. Its machine-readable
report marks `ready: false` until an end-to-end local loop exists. Until then,
docs should describe the required lifecycle as planned behavior or as a
dry-run/check workflow, not as shipped local orchestration.

## Boundaries

Arco intentionally keeps these boundaries:

- Authoritative orchestration state is the object-store ledger plus
  pointer-published projections.
- `WorkerDispatchEnvelope` is the worker execution contract.
- Execution locations describe where user code runs; they do not grant
  metastore or catalog privileges.
- Kubernetes is one possible execution-location backend, not the product model.
- Task callbacks require scoped tokens and active attempt identity.
- Worker payloads are explicit JSON or proto-compatible contracts.
- System tables are read-only evidence over published projections plus L0
  events, so deterministic UAT can query freshly completed local runs before the
  next compaction publishes a new base projection.
- `catalog_run_index` is a pointer-published read index derived from
  orchestration runs and tasks. Catalog readers should consume it instead of
  listing canonical run-object prefixes.

## Avoided Models

Arco explicitly avoids these product and architecture defaults:

- No database-backed orchestration authority in place of the file-native ledger,
  projections, and published pointers.
- No Kubernetes-only model. Kubernetes can be an execution backend, but local
  processes, managed queue workers, and hosted runners must fit the same
  contract.
- No broad worker privileges. Dispatch and callback authority stay scoped to
  tenant, workspace, queue, attempt, task token, token expiry, and callback
  path.
- No opaque unsafe payload defaults. Worker inputs must stay explicit JSON or
  protobuf-compatible contracts.
- No user-facing docs ahead of behavior. Future behavior belongs in plans or is
  labeled as planned until tests, OpenAPI/proto contracts, or projection
  evidence prove it.

## Verification Expectations

Before a behavior is described as shipped, it should have one of:

- a focused Rust test for the controller, worker envelope, callback, or API
  route;
- an OpenAPI or protobuf contract test;
- a projection publication test proving the manifest selects the expected
  artifact;
- a guide page that labels the behavior as planned rather than implemented.

Relevant gates include `worker_dispatch_envelope_tests`,
`orchestration_protocol_invariants`, `orchestration_parity_gates_m2`,
`orchestration_sensor_tests`, `orchestration_sensor_e2e_tests`,
`openapi_orchestration_routes`.
