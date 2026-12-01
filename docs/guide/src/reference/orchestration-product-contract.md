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
`publishes_output=False`. Manual runs and reruns freeze this choice in their
accepted plans and may complete it without a verified output. A
computation-only upstream releases its dependents as soon as its computation
succeeds. An upstream that publishes output releases them only once that output
is verified; see [Dependency release](#dependency-release).
Computation-only partitions update `last_materialization_*` on computation
success and appear materialized even though no verified data version is
created. Scheduled, sensor, and backfill runs still require verified output
until automation plans use the manifest. Assets publish output by default.

## Dependency release

New manual runs and reruns are bound to the verified-output dependency-release
rule when their plan is frozen, provided the workspace's visible orchestration
manifest shows that the compactor implements it (fold capability
`dependency_release.verified_output.v1`, see
[Fold-capability rollout](#fold-capability-rollout)). The binding is
server-authored: it is recorded on the frozen run event and the run row, and no
run label or other client input selects it. Under this rule:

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
- Only a `Visible` output records `last_materialization_*` and its data version
  in `partition_status`, timed by its publication. A computation-only task
  keeps the behaviour described above.

In the worker-pull pilot, native Delta publication records the output as
`Visible` together with the completion, so it releases dependents in the same
fold.

Runs accepted before this rule existed keep releasing dependencies on
computation success, so their histories fold unchanged. So do:

- runs planned by schedules, sensors and backfills, which have no accepted
  plan yet;
- runs accepted while the visible manifest did not advertise the capability,
  for example the first run in a workspace that has no orchestration manifest
  yet;
- plans an operator freezes without the binding.

`AcceptedRunPlan::with_verified_output_release` binds the rule for
operator-built plans.

Known gap (backlog): there is no publication deadline yet. A required output
that is never published stays `Pending`, so its dependents wait and the run
stays `RUNNING` until it is cancelled. Projection retention expires only
terminal runs, so such a run is also retained until it is cancelled.

## Fold-capability rollout

Fold changes that an older compactor would apply incorrectly are gated by named
fold capabilities (ADR-020 addendum):

- Every compactor publication lists the capabilities its build implements.
- Writers enable the new semantics for new work only when the visible manifest
  lists the capability.
- Before the first capability-dependent work in a workspace, the writer
  publishes the rollout barrier through the fenced compaction path. The
  barrier is a manifest that records the capability as required, at a schema
  version older compactors refuse on every compaction and rebuild path. The
  writer checks that the barrier is visible before writing any
  capability-dependent event. If the barrier cannot be published, the work
  keeps the old rules.

Deploy compactors, and every binary that compacts in process, before the API
and controllers. Rolling a compactor back after a barrier exists halts
compaction for that workspace until the compactor is upgraded again. It never
folds capability-dependent work under the old rules.

## Run Code Version

For public API run triggers planned from a deployed manifest,
`RunTriggered.code_version` and `system.orchestration.runs.code_version`
identify the manifest `codeVersionId` used to plan the run. This is the
pipeline definition or user-code revision, not the API service build identifier
from `ARCO_CODE_VERSION`.

Automation-created runs preserve source metadata when schedule, backfill, or
sensor requests carry a manifest code version. Schedule definitions and
backfills created through the API seed that metadata from the latest deployed
manifest; sensor evaluators must provide the code version in the emitted run
request before the resulting run can make the same code-version claim.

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
