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
