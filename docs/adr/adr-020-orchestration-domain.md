# ADR-020: Orchestration as Unified Domain

## Status

Accepted

## Context

Arco Flow orchestration needs storage for runs, tasks, timers, and dispatch outbox.
The current MVP uses a Postgres-backed scheduler, but this doesn't align with
Arco's serverless, Parquet-native architecture established in ADR-018.

Following the unified platform pattern, orchestration should become another domain
with its own manifest, ledger path, and Parquet projections. This enables:

- Stateless controllers that reconcile from Parquet projections
- Reuse of the compactor infrastructure
- IAM-enforced sole writer (per ADR-018)
- Event-driven architecture aligned with existing patterns

## Decision

**Add `orchestration` domain following existing patterns.**

### Storage Layout

Following ADR-005 storage layout:

```
{bucket}/{tenant}/{workspace}/
├── ledger/orchestration/{ulid}.json    # Append-only events
├── state/orchestration/{table}/        # Compacted Parquet files
└── manifests/orchestration.manifest.json
```

### Tables

| Table | Purpose | Primary Key |
|-------|---------|-------------|
| `runs.parquet` | Run state and counters | `(tenant_id, workspace_id, run_id)` |
| `tasks.parquet` | Task state machine | `(tenant_id, workspace_id, run_id, task_key)` |
| `dep_satisfaction.parquet` | Per-edge dependency facts | `(tenant_id, workspace_id, run_id, upstream_task_key, downstream_task_key)` |
| `timers.parquet` | Active durable timers | `(tenant_id, workspace_id, timer_id)` |
| `dispatch_outbox.parquet` | Pending dispatch intents | `(tenant_id, workspace_id, dispatch_id)` |

### Deterministic Merge

All tables include `row_version` (event_id ULID) for deterministic merge:

```rust
fn merge_rows(existing: Row, incoming: Row) -> Row {
    // ULID comparison: lexicographically later = newer
    if incoming.row_version > existing.row_version {
        incoming
    } else {
        existing
    }
}
```

For `tasks.parquet`, an additional `state_rank` tiebreaker ensures terminal states
(SUCCEEDED, FAILED, SKIPPED) are preferred when row_versions are equal.

### Controller Pattern

Controllers read base snapshot + L0 deltas from manifest (never ledger):

```rust
trait OrchestrationController {
    /// Read state from manifest-referenced Parquet files
    fn read_state(&self, manifest: &OrchestrationManifest) -> Result<State>;

    /// Compute actions based on state
    fn reconcile(&self, state: &State) -> Vec<Action>;

    /// Execute actions (emit events, create Cloud Tasks)
    fn execute(&self, actions: Vec<Action>) -> Result<Vec<Event>>;
}
```

### Event Categories

Controllers emit only Intent and Acknowledgement facts to the ledger:

| Category | Events | Description |
|----------|--------|-------------|
| Intent | `DispatchRequested`, `TimerRequested` | "I want this to happen" |
| Acknowledgement | `DispatchEnqueued`, `TimerEnqueued` | "External system accepted" |
| Worker Facts | `TaskStarted`, `TaskHeartbeat`, `TaskFinished` | "This happened" |

Derived state changes (`TaskBecameReady`, `TaskSkipped`, `RunCompleted`) are
**projection-only** - computed during compaction fold and written to Parquet,
not emitted as ledger events. The event envelope intentionally excludes
projection-only events to prevent accidental ledger writes.

### Durable Event Version-Skew Rule

Older readers and compactors must tolerate unknown durable event `data.type`
tags and fold them as no-ops so a newer writer cannot wedge compaction.

New event kinds that change visible state must follow a reader-first rollout:
deploy readers, compactors, and projections that understand the tag before any
writer emits it as a required state transition. Writer-before-reader rollout is
allowed only for diagnostic or otherwise non-critical events where older readers
can safely ignore the fold semantics.

### Execution Model

Controllers are pure, stateless reconcilers. They are executed by an external
runner that:
- Loads state via the manifest (base snapshot + L0 deltas)
- Calls controller reconcile methods
- Persists emitted events to the ledger

In this repository, the end-to-end dispatch loop is proven via tests; production
runtime wiring is owned by the orchestration service layer.

## Consequences

### Positive

- Follows established patterns (minimal new concepts)
- Reuses compactor infrastructure
- IAM-enforced sole writer automatically applies
- Stateless controllers enable horizontal scaling
- Event sourcing provides full audit trail

### Negative

- Eventual consistency for task state (controlled by compaction lag)
- More complex than simple Postgres scheduler
- Requires watermark freshness guards for timer actions

### Mitigations

- Watermark freshness guards prevent stale decisions (ADR-022)
- Anti-entropy sweeper recovers stuck work
- Micro-compaction provides near-real-time visibility (~1-5s lag)
- A retryable failure with attempts remaining folds to `RETRY_WAIT` with a
  replay-stable deadline derived from the failure event timestamp: five-second
  exponential backoff, capped at 300 seconds. An explicit non-retryable worker
  error is terminal.
- Anti-entropy emits the next deterministic dispatch once that deadline is due.
  Rows written before the deadline field existed are treated as due immediately
  so an upgrade cannot preserve a stranded `RETRY_WAIT` task.

## Addendum (2026-11-30): verified-output dependency release

**Context.** The fold released a downstream dependency as soon as the upstream
computation succeeded, before owner verification of the upstream's published
output. The G0 acceptance harness showed downstream work dispatching on
pending and forged upstream outputs. The owner decided that a downstream task
must wait for owner-verified upstream output.

**Decision.** Readiness becomes a versioned rule bound per run through the
fold capability `dependency_release.verified_output.v1`, which uses the shared
fold-capability barrier described in ADR-046 ("Fold capability barrier"):

- Every writer that freezes a run plan binds the capability on its frozen
  `RunTriggered` event and on its frozen `PlanCreated` event, through the shared
  freeze path (`interim_manifest_planning::persist_plan`). This covers manual
  runs, reruns and automation-created runs. The binding is part of the accepted
  plan's canonical bytes and is persisted on the run row
  (`runs.fold_capabilities`) and on every task row the plan creates
  (`tasks.fold_capabilities`). The writer appends both events in one batch. A
  replay sorted by event ID can still fold a plan's task events before its run
  event; those task events follow the plan's binding, so no dependent is
  released and no materialization is recorded before verification in any fold
  order. The two events carry the identical binding, both bound or both
  unbound: a plan bound on only one of them is refused when it is frozen and
  fails closed when it is recovered. Unbound plans fold exactly as before,
  except for the partition ordering described below. A
  deferred materialization records the code version the task's successful
  completion reported, kept on the task row until verification, and is
  versioned by that completion's event ID rather than the verdict's. A bound
  `SUCCEEDED` run completes at the latest of its tasks' completion and verified
  publication times; a `FAILED` or `CANCELLED` run at its latest task
  completion. Live compaction folds facts in acceptance order, while a ledger
  rebuild folds them by event ID, and IDs are minted per process. The server
  therefore mints each verdict and late claim strictly after the completion or
  claim it follows and the latest task and run facts it observed, with fresh
  random bits above that floor so concurrent callbacks do not collide in the
  create-only ledger, and re-mints if the ledger reports the ID as taken. The
  fold holds a verdict or claim that still arrives before its attempt's
  completion until that completion folds, for the attempt in flight and the
  next one only. Once the workspace's selected manifest, or the batch being
  folded, carries the capability, the partition row orders attempts and
  materializations independently for every fact, bound run or not; it also
  does for facts of bound runs and on rows that already record a
  `last_materialization_version`. Every materialization is then ordered
  against the latest materialization and records its version, and an attempt
  that moves the row's version past a materialization first records that
  materialization's version. An unbound attempt records it too, because once
  any attempt has moved the row's version past an unrecorded materialization,
  that materialization's version is gone from the row and a bound
  materialization folded later could only be ordered against the attempt. The
  compactor derives this from the durable capability marker for each batch
  and does not persist it. Workspaces that never enable the capability keep
  the single ordering, so their replay is unchanged. A row last written by the
  single ordering, whose version a later attempt had already moved past its
  materialization before the capability was enabled, no longer records that
  materialization's version, and no persisted fact recovers it. Such a row is
  ordered by its row version at its first independent fact, an upper bound
  that is recorded then: a later materialization replaces it, and one that
  sorts below the bound is dropped, as the single ordering would drop it.
  Task rows, edges and run state do not depend on fold order, and neither do
  partition rows for facts folded after the capability is enabled.
  Before the first bound plan in a workspace, the writer establishes the barrier
  for the capability and checks that the selected manifest supports it. If it
  cannot, the plan keeps the legacy rule. Once the capability is enabled, every
  projection delta keeps acceptance order (ADR-046), so a bound claim survives
  a reload whatever its event ID.
- For a bound run, an upstream task with `requires_visible_output = true`
  satisfies its downstream edges only when its output becomes `Visible`. That
  happens in the completion that records it as `Visible`, or in a later
  `TaskOutputVisibilityChanged` fold. A computation-only upstream still
  satisfies them on computation success.
- A definitive `Failed` verification of such an output fails the task: its
  state becomes `FAILED` and the run counts it as failed. Its dependents become
  `SKIPPED` with an `upstream_output_unverified` error message, and the run row,
  the catalog run index and the public run state are all `FAILED`.
  Rerun-from-failure therefore plans the task again with its skipped
  dependents. Later visibility events for the attempt are ignored.
- A bound run is not complete while a successful task's required output is not
  yet `Visible`: the run row stays `RUNNING`, consistent with the public state.
- The required output records `last_materialization_*` in `partition_status`
  when it becomes `Visible`, never on computation success or on `Failed`.
- Owner verification classifies its outcome. A definitively wrong claim, such
  as an invalid descriptor, a missing object, or a mismatched version, size,
  checksum or format, records `Failed`. Transient owner I/O or a timeout
  records no verdict. The output stays `Pending`, and the completion callback
  returns a retryable error so the worker replays it and the same immutable
  claim is verified again.
- A claim is bound to its attempt before any owner I/O. A completion binds it
  in the completion event. A late publication, meaning a completion replay for
  an attempt that succeeded without a claim, first records a `Pending`
  visibility fact carrying the descriptor. After a transient failure the claim
  therefore stays bound. A replay naming a different claim conflicts, and the
  task output upload route sees the attempt's bound claim.
- Concurrent callbacks can each see no claim bound and each record a different
  claim. The fold binds the first claim and ignores the rest. A handler
  therefore reads current state once its own binding fact is durable, and only
  then verifies or acknowledges its claim. If another claim is bound, it
  returns 409 before any owner I/O and records no verdict. If no binding is
  visible yet, it returns a retryable error. Identical concurrent claims are
  idempotent.
- Runs without the binding fold exactly as before. That covers every run
  accepted before the rule existed, including one whose client-supplied labels
  happen to read `arco.dependency_release: verified-output-v1`, and runs whose
  writer could not establish the barrier.

**Consequences.** Existing histories keep their meaning. A replay test pins an
old-shape plan and history, with and without that historical label, to the
projection the fold produced before the rule was added. A run whose tasks have
all finished and that only awaits verification has stopped executing, so it is
not cancellable: the fold ignores a cancel request for it, and the API refuses
one with `409` `run_awaiting_publication`. A verification never moves a run out
of `SUCCEEDED`, `FAILED` or `CANCELLED`. Runs without the binding cancel as
before; a second replay test pins that to a projection captured before the
rule. There is no publication deadline yet, so a required output that is never
published leaves its run `RUNNING`: cancellable while dependents still wait, and
not cancellable once every task has finished. The planned publication deadline
bounds such runs.

## Acceptance and lease expiry addendum

[ADR-046](adr-046-flow-acceptance-frontier.md) defines acceptance as folding
into the pointer-selected manifest chain. Lease expiry is a checked proposal:
the fold applies it only to the unchanged running attempt. A heartbeat or
completion accepted first wins; once expiry is accepted, the old attempt is
stale and a retry can overlap it. Watermark age is not the safety check for
this proposal. The heartbeat deadline starts at attempt start and uses the
later of that time and the last heartbeat, plus timeout and grace.
Heartbeat events without a server fold marker retain their original overwrite semantics on replay;
server heartbeat version 2 folds timestamps monotonically. Writers emit it only after the
selected manifest advertises `lease_expiry.v1`. The shared capability barrier
and its fail-closed rollback procedure are described in ADR-046.

## Related ADRs

- ADR-018: Tier-1 Write Path Architecture (sole writer pattern)
- ADR-021: Cloud Tasks Naming Convention (dispatch ID strategy)
- ADR-022: Per-Edge Dependency Satisfaction (duplicate-safe readiness)
