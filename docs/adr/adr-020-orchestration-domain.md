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

## Addendum (2026-11-30): versioned dependency release

**Context.** The fold released a downstream dependency as soon as the upstream
computation succeeded, before owner verification of the upstream's published
output. The G0 acceptance harness showed downstream work dispatching on
pending and forged upstream outputs. The owner decided that a downstream task
must wait for owner-verified upstream output.

**Decision.** Readiness becomes a versioned rule bound to the accepted plan,
not an unversioned fold change:

- When the API freezes a manual run or rerun plan, it records the server-owned
  run label `arco.dependency_release` with the value `verified-output-v1` on the
  frozen `RunTriggered` event. The label is part of the accepted plan's
  canonical bytes, so it is covered by `arco.accepted_plan_sha256`. Clients
  cannot supply it.
- For a run that carries this exact binding, an upstream task with
  `requires_visible_output = true` satisfies its downstream edges only when its
  output becomes `Visible`. This happens either in the completion that records
  it as `Visible`, or in a later `TaskOutputVisibilityChanged` fold. A
  computation-only upstream still satisfies them on computation success.
- A `Failed` verification of such an output propagates like an upstream
  failure: edges resolve `FAILED`, dependents become `SKIPPED` with an
  `upstream_output_unverified` error message, and the public run state is
  `FAILED`. A later visibility event for that attempt is ignored.
- The required output records `last_materialization_*` in `partition_status`
  when it becomes `Visible`, not on computation success.
- Runs without the binding, including every run accepted before the rule
  existed, runs created by automation, and runs carrying any other label value,
  fold exactly as before. Accepted-plan reads do not reject the label, so a
  historical client-supplied value cannot block recovery or dispatch. Under the
  ADR-020 version-skew rule, readers and compactors that understand the binding
  must be deployed before any writer records it. An older compactor folds a
  bound run under the previous rule.

**Consequences.** Existing histories keep their meaning. A replay test pins an
old-shape plan and history to the projection the fold produced before the rule
was added. New runs carry no projection schema change, because the binding
lives in the persisted run labels. There is no publication deadline yet, so a
required output that is never published leaves its run `RUNNING` until it is
cancelled.

## Related ADRs

- ADR-018: Tier-1 Write Path Architecture (sole writer pattern)
- ADR-021: Cloud Tasks Naming Convention (dispatch ID strategy)
- ADR-022: Per-Edge Dependency Satisfaction (duplicate-safe readiness)
