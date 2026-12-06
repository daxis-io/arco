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
a verified output. Dependencies are released on computation success for every
upstream task, including tasks that publish output; downstream execution does not
wait for publication verification. Computation-only partitions update
`last_materialization_*` and appear materialized even though no verified data
version is created. Assets publish output by default.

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
supported dogfood topology until the D1 per-workspace lock.

Operators control a backfill with `POST /api/v1/workspaces/{workspace_id}/backfills/{backfill_id}/pause`,
`/resume`, and `/cancel`. Pause stops new chunks and child-run admissions. In-flight
runs continue. Resume continues planning from the existing chunks. Cancel makes
the backfill `CANCELLED` immediately and requests cancellation of each child
whose execution is still non-terminal, using the same operation as cancelling
that run directly. Children that have finished computing may finish publishing
required outputs. Their chunks settle normally and the parent stays cancelled.
A cancelled child's chunk shows `FAILED`. A requested chunk whose children never
started stays `PLANNED`. Repeating pause or cancel returns the current backfill.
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

## Run Code Version

For public API run triggers planned from a deployed manifest,
`RunTriggered.code_version` and `system.orchestration.runs.code_version`
identify the manifest `codeVersionId` used to plan the run. This is the
pipeline definition or user-code revision, not the API service build identifier
from `ARCO_CODE_VERSION`.

Automation-created runs record the code version of the manifest bound at
acceptance, even if their request was created under an earlier deployment.

## Callback Responses

`TaskCompletedResponse.finalState` acknowledges the worker-reported outcome for
the completed attempt. For retryable failures it remains `FAILED`; the durable
projection in `system.orchestration.tasks` may subsequently move the task to
retry-wait or redispatched state for the next attempt.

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
