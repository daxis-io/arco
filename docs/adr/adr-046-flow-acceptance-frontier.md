# ADR-046: Flow Acceptance Frontier

## Status

Accepted

## Context

Flow activations load a workspace projection, decide what to do, publish facts,
arm a durable wake, and exit. A watermark measures time since a fold advanced;
idle workspaces can therefore look stale. A lock-epoch witness also cannot prove
that every durable ledger object was folded. Neither measure validates a
state-dependent decision made before publication.

## Decision

A fact is accepted when it is folded into the chain selected by the workspace
manifest pointer's conditional update. A durable ledger object outside that
chain is a proposal, not an acknowledged fact. Each publication folds against
its predecessor; a conflict requires the facts to be folded against the new head.

Adopt Option E: use the selected chain as the acceptance frontier and check
state-dependent proposals at the fold. A lease expiry names the observed task
row version and applies only while the task is running with the same attempt,
attempt ID, and row version. A heartbeat or completion accepted first wins. An
expiry accepted first consumes the attempt and uses the retryable-failure
transition. Expiry retries anchor the existing backoff no earlier than the
proposal timestamp and add replay-stable jitter. A later heartbeat or completion
for that attempt is stale. The fold predicate uses state alone, not the
compactor clock.

Heartbeat event version 1 retains its original overwrite behavior on replay,
including when a later event carries an earlier timestamp. Upgraded writers emit
version 2; its fold keeps the maximum of the previous and new timestamps. The
version is in the durable event envelope, so full replay selects the same rule.
Deploy readers that understand version 2 before upgrading heartbeat writers.

New deltas produced after the reader rollout preserve task, run, dependency,
partition-status, and task-index changes in manifest order even if their event IDs sort before
older row versions. Existing deltas retain their original merge rules. Without
this distinction, a reconstructed projection could discard an accepted
heartbeat, completion, or expiry while retaining its idempotency key.

The deadline is the later of attempt start and the last accepted heartbeat,
plus the configured timeout and 30 seconds of grace. Only the reaper clock being
ahead of the heartbeat receiver consumes the skew budget. Wake and activation
latency may delay expiry. A retry can overlap the original worker; execution is
at least once. External side effects need idempotency keys scoped to run, task,
and operation, not attempt ID. A healthy heartbeat thread alone does not bound
how long the actual work runs.

## Staged plan

1. Add precondition-checked expiry and reader-first rollout, bounded reaping,
   and bounded dispatch. Keep the backfill freshness gate until its follow-up.
2. Move the shared compaction lock to workspace scope and harden recovery and
   publication diagnostics. The pointer remains the linearization point.
3. Generalize checked proposals and receipts for the execution engine, including
   capacity preconditions for backfill and run admission.
4. Evaluate convergence on the Flow authority root in the catalog state kernel.

## Consequences

Idle time is no longer evidence of an unsafe expiry once its precondition is
checked at acceptance. Competing expiries and a changed row become observable
no-ops. This does not stop an expired worker or fence external side effects.
Deploy readers before emitters and retain the guarded legacy path until the
manifest declares support. Raw ledger order is not a substitute for the selected
acceptance chain; retained publication history and orphan cleanup are separate
work.
