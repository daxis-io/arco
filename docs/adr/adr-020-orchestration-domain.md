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

## Addendum (2026-11-30): fold-capability rollout barrier

**Context.** Some fold changes give new events, or new runs, semantics that a
deployed older compactor would fold incorrectly. Examples are the
verified-output dependency release below and a lease-expiry event. "Deploy the
compactors first" is not enforced, and a rollback could put an older compactor
back in front of work that depends on the new semantics.

**Decision.** One generic mechanism, the fold capability, guards every such
change:

- **Names.** A capability is a string of the form `area.feature.vN`, defined in
  `orchestration::fold_capabilities` and listed in `SUPPORTED_FOLD_CAPABILITIES`.
  This addendum defines `dependency_release.verified_output.v1`. A lease-expiry
  change reuses the mechanism under `lease_expiry.v1`.
- **Advertise.** Every manifest a compactor publishes lists the capabilities its
  build implements in `fold_capabilities`. That includes the first, empty
  publication of a workspace. A compactor that predates a capability does not
  list it, and one that predates the field drops it when it republishes.
- **Check before enabling.** A writer, such as an API route or a controller,
  selects new semantics for new work only when `manifest_supports(&manifest,
  capability)` holds for the visible manifest. With no visible manifest, an
  unreadable one, or one without the capability, the writer keeps the legacy
  behaviour.
- **Server-authored binding.** Work that depends on a capability carries it in
  the server-authored `fold_capabilities` field of its orchestration event
  envelope, for example the frozen `RunTriggered` event of an accepted plan.
  Events converted from client-supplied protobuf envelopes never carry it, and
  no event written before the field existed contains it. Client-settable values,
  such as run labels, never select fold semantics.
- **Barrier before the first bound work.** Before a writer appends any event
  that depends on a capability, the visible manifest must already record the
  capability in `required_fold_capabilities` at schema version 4
  (`MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES`). The delete-channel and
  worker-pull level moves to `base_schema_version`. The first time it needs the
  capability, the writer gets there through the fenced compaction path with a
  capability-only request (`MicroCompactor::require_fold_capabilities_fenced`,
  or `required_fold_capabilities` with no event paths on a remote `/compact`).
  That request publishes the manifest without folding any event, and the
  writer checks that it is visible before binding. If the barrier cannot be
  established, for example because the compactor rejects the request or the
  publication fails, the writer keeps the legacy behaviour for that work and
  writes no bound event. The worker-pull pilot accepts a plan by publishing its
  events and the requirement in the same manifest, so there the barrier is
  atomic with the work.
- **Fail closed after enabling.** Compactors released before the barrier accept
  at most schema version 3. They refuse a version 4 head on every path that
  folds events, including `/compact` and `/rebuild`, both of which validate the
  head manifest first. A capability-aware compactor refuses a manifest, or an
  event, that requires a capability it does not implement. Remote compaction
  requests for bound work, and capability-only requests, send
  `required_fold_capabilities`. Compactors released before the field reject the
  request as an unknown field (`deny_unknown_fields`) instead of acting on it.
  Compactions that fold bound work also record its capabilities. The required
  set never shrinks.

**Deployment and rollback.** Deploy compactors, and every binary that compacts
in process, before the writers that bind new work. Writers keep the legacy
behaviour until a capability-aware compactor has published the workspace's
manifest. Once a writer has established the barrier, rolling a compactor back
to a build without the capability halts compaction for that workspace,
including ledger rebuilds. The rolled-back compactor refuses the schema version
or the required capability, so it never folds bound work. Upgrade it again to
resume. Projection reads are unaffected. A rollback before the barrier is
established needs nothing special, because no bound work exists yet.

**Adding a capability.** Define the constant and add it to
`SUPPORTED_FOLD_CAPABILITIES`. Bind new work through the event envelope field.
Gate the writer on `manifest_supports`, and establish the barrier before it
writes its first bound work. Version the fold change on the bound work, never
on client input.

## Addendum (2026-11-30): verified-output dependency release

**Context.** The fold released a downstream dependency as soon as the upstream
computation succeeded, before owner verification of the upstream's published
output. The G0 acceptance harness showed downstream work dispatching on
pending and forged upstream outputs. The owner decided that a downstream task
must wait for owner-verified upstream output.

**Decision.** Readiness becomes a versioned rule bound per run through the
fold capability `dependency_release.verified_output.v1`:

- When the visible manifest advertises the capability, the API binds it on the
  frozen `RunTriggered` event of each new manual run or rerun plan. The binding
  is part of the accepted plan's canonical bytes and is persisted on the run row
  (`runs.fold_capabilities`).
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
  happen to read `arco.dependency_release: verified-output-v1`, as well as runs
  created by automation and runs accepted while the visible manifest did not
  advertise the capability.

**Consequences.** Existing histories keep their meaning. A replay test pins an
old-shape plan and history, with and without that historical label, to the
projection the fold produced before the rule was added. There is no
publication deadline yet, so a required output that is never published leaves
its run `RUNNING` until it is cancelled.

## Related ADRs

- ADR-018: Tier-1 Write Path Architecture (sole writer pattern)
- ADR-021: Cloud Tasks Naming Convention (dispatch ID strategy)
- ADR-022: Per-Edge Dependency Satisfaction (duplicate-safe readiness)
