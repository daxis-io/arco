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

Use the selected chain as the acceptance frontier and check
state-dependent proposals at the fold. A lease expiry names the observed task
row version and applies only while the task is running with the same attempt,
attempt ID, and row version. A heartbeat or completion accepted first wins. An
expiry accepted first consumes the attempt and uses the retryable-failure
transition. Expiry retries anchor the existing backoff no earlier than the
proposal timestamp and add replay-stable jitter. A later heartbeat or completion
for that attempt is stale. The fold predicate uses state alone, not the
compactor clock.

Heartbeat events without a server fold marker retain their original overwrite behavior on replay,
including when a later event carries an earlier timestamp. Once the selected
manifest advertises `lease_expiry.v1`, upgraded writers set `server_heartbeat_version`
to 2; its fold
keeps the maximum of the previous and new timestamps. The server-authored
version is in the durable event envelope, so full replay selects the same rule.

New deltas produced after the reader rollout preserve task, run, dependency,
partition-status, and catalog run index changes in manifest order even if their event IDs sort before
older row versions. Existing deltas retain their original merge rules. Without
this distinction, a reconstructed projection could discard an accepted
heartbeat, completion, or expiry while retaining its idempotency key.

Manifest order also holds, whether or not lease expiry is enabled, for every new
delta in a workspace whose selected manifest carries any fold capability, and
for a delta whose batch requires one. Readers released with the barrier
(#548 onward) validate the manifest's capabilities before they use its
projection, and they merge ordered deltas. Compactors released before the
barrier refuse the manifest's schema. A projection reader released before #548
does not: an API, dispatcher, sweeper or controller of that age loads the
projection without validating the schema and would merge these deltas by event
ID. Readers must therefore be upgraded first (see "Deployment order" under
"Fold capability barrier"). Without ordered deltas, a late publication claim
accepted after a completion, but minted with a lower event ID by another API
replica, could be dropped on reload while its idempotency key blocks the retry.
Workspaces without a capability keep the original merge rule.

The deadline is the later of attempt start and the last accepted heartbeat,
plus the configured timeout and 30 seconds of grace. Only the reaper clock being
ahead of the heartbeat receiver consumes the skew budget. Wake and activation
latency may delay expiry. A retry can overlap the original worker; execution is
at least once. External side effects need idempotency keys scoped to run, task,
and operation, not attempt ID. A healthy heartbeat thread alone does not bound
how long the actual work runs.

## Freshness witness on the shared lock

One compaction lock record serves the whole bucket. It carries a bounded map from
a hashed workspace identity to the last acquisition under which that workspace may
have appended, and whether its holder confirmed the publish. The acquiring write
marks the workspace open, before any append is possible. A holder that promises
not to append takes a separate guard type that appending code does not accept, and
leaves the entry alone.

A workspace is current past later acquisitions only if its entry is a confirmed
publish at its manifest epoch. The map does not record the sequence from which it is
complete, because a missing entry never counts as evidence: binaries that do not
know the map drop all of it when they acquire, eviction removes single entries, and
both leave only the comparison of the lock sequence with the epoch. A start sequence
would let a missing entry mean "no append", which is false after the record is
deleted and its sequence restarts below older epochs.

Takeover, renewal, release and a force-break by a workspace-tracking lock keep the
entries of other workspaces, if the storage supports body-bound reads. A force-broken
holder's entry stays open. A lock without tracking drops every entry, also when it
force-breaks.

A holder confirms its entry only if the visible manifest carries its fence as the epoch.
The compaction response says so in `published`: this batch is visible through a manifest
that this request, or a twin with the same batch and fence, published at exactly that
epoch. It is false if nothing changed, if a persisted snapshot lost the pointer write, if
the answer comes from the recovery of an earlier attempt, and if the manifest kept a
higher epoch because the lock record was reset. There is one exception to "only
`published` confirms": after an explicit empty fence, which every compactor publishes,
the holder reads the manifest epoch itself. A lease that did nothing restores the
preceding entry, and any other unconfirmed lease leaves its entry open.

The map, the sequence and the version for the conditional write come from one
body-bound response. On a store that repeats version tokens, such as one with content
ETags, separate requests could combine the token of one record with the map of
another. Only an adapter that does not support such a read falls back to separate
requests; it keeps the lock but no map. On such an adapter, repeated ETags can still
make the sequence go down, as they could before. Any other read error fails the
operation. A deleted record that is restored with identical bytes cannot be told from
one that never changed, so recovery must write a record without a map.

After the record is lost, its sequence climbs through old epochs again, so an epoch does
not name a cut. Conditional planning admission therefore also reads the selected manifest
under the lock and refuses a changed revision.

### Two answers from one read

The witness cannot see an append that landed after its lease ended, and a later
ordinary publish hides an earlier lost append of the same workspace. Before the map,
such a workspace turned stale once another one took the lock. A confirmed entry behind a
later acquisition is therefore a separate result, "current for this workspace". It never
allows a legacy lease expiry, which fails a task without a check at fold time.

It must not lead to one either. Any publication makes the sequence exact again. It also
refreshes the watermark behind the compaction-lag guard, but only if its last event ID is
greater than the committed one: an empty fence and a batch of older IDs leave the
watermark alone. The next sweep could then expire a RUNNING task whose completion was
lost. So one rule decides whether an entry counts at all:

> A workspace entry counts only if checked expiry is enabled in the manifest being acted
> on, or nothing is RUNNING in it. Otherwise it is ignored, open or confirmed, and the
> exact lock sequence decides, as if the record kept no entries.

`entry_counts` in `flow_service.rs` is the only place that decides this. The freshness
witness, the conditional acquisition and the checks under the lock all use it, on a
manifest and projection that were loaded together. Where they act on an entry, they also
check under the lock that this manifest is still the selected one, so the decision still
holds. Nothing was RUNNING then, and a row that becomes RUNNING later does so through
another publication. That one makes the sequence exact by itself. It does not
necessarily refresh the watermark: if its event IDs are older than the committed one, the
watermark stays where the earlier publication put it.

A lagging sweep separates its batch by what each event needs. A checked expiry needs
nothing from the entry and is published either way, also if the check under the lock
fails with an error. A batch of checked expiries alone makes no such check. Dispatch
creation, redispatch and retries are published only if the entry still holds under the
lock.

| Consumer | Where the entry counts | Beside a RUNNING task with legacy expiry |
| --- | --- | --- |
| Sweeper: dispatch creation, redispatch, due retries, while the watermark lags | exact sequence or entry; the entry is checked again under the lock | exact sequence |
| Sweeper: unconditional (legacy) lease expiry | nothing is RUNNING, so there is none | exact sequence, plus the compaction-lag guard |
| Sweeper: checked lease expiry | needs neither the sequence, the entry nor the watermark; the fold checks the row version | not used |
| Sweeper: cancellation settlement | allowed; decided again under the lock | exact sequence |
| Backfill planning, `load_backfill_cut`, `append_events_at_epoch` | exact sequence or entry, in the conditional acquisition too | exact sequence, in the conditional acquisition too |
| Closing an unpublished epoch (`load_repaired_cut`) | only if the entry does not show the workspace current | whenever the sequence is ahead of the epoch and the lock is free |
| Automation reconciler timers | the compaction-lag guard alone | the compaction-lag guard alone |

The last column is the rule from before the map. Every other append takes the lock
without a freshness condition, as before. There is one stricter case: conditional
planning also refuses a changed manifest revision, which differs only after the lock
record was lost.

The older rule does not rule out a legacy expiry after a lost completion. When the
planner of a RUNNING backfill reads a stale cut, on its first attempt or on a retry, it
closes the cut with an empty compaction, which leaves the watermark alone. The planned
batch then has newer event IDs and refreshes it, and the next sweep can fail the task.
The map neither adds to that nor prevents it. Checked expiry does not end it either, as
the next paragraph says.

Checked expiry compares the row version when it folds. That protects a task whose
completion or heartbeat was folded in the meantime. It does not protect a completion that
no compaction has folded yet: the row has not changed, so the expiry applies.

Upgrade compactors first to get confirmed entries early. Either order is safe: without
`published` in the response, only explicit empty fences confirm, and the sequence
comparison applies to everything else.

## Staged plan

1. Add precondition-checked expiry and reader-first rollout, bounded reaping,
   and bounded dispatch. Keep the backfill freshness gate until its follow-up.
2. Move the shared compaction lock to workspace scope and harden recovery and
   publication diagnostics, including suppression of expiry during a callback
   outage. The pointer remains the linearization point.
3. Generalize checked proposals and receipts for the execution engine, including
   capacity preconditions for backfill and run admission.
4. Evaluate convergence on the Flow authority root in the catalog state kernel.

## Consequences

Idle time is no longer evidence of an unsafe expiry once its precondition is
checked at acceptance. Competing expiries and a changed row become observable
no-ops. This does not stop an expired worker or fence external side effects.
The per-activation reap limit is a rate limit; it does not detect a callback outage.
Deploy readers before emitters and retain the guarded legacy path until the
manifest declares support. Raw ledger order is not a substitute for the selected
acceptance chain; retained publication history and orphan cleanup are separate
work.

## Fold capability barrier

The selected manifest publishes a sorted `fold_capabilities` set. Writers use
`manifest_supports` against that manifest before emitting dependent facts; an
unavailable or unsupported manifest cannot enable the new behavior. The first
capability publication upgrades the manifest schema to the required-understanding
version and retains the prior schema's worker-pull and deletion semantics in the
capability envelope. Existing compactors reject that newer schema before folding.
After enablement, rolling back to one of those compactors therefore halts folding
until a capable compactor is restored. Older non-compactor readers do not fail
closed. Upgrade every state reader first, including API callbacks, dispatcher,
sweeper, reconciler and compactors; then enable compactor advertisement and
confirm the selected manifest before enabling dependent writers.
Future fold changes add their own versioned capability name and reader support;
unknown capabilities fail closed, and existing names are not repurposed.

Two capabilities use this barrier: `lease_expiry.v1` and
`dependency_release.verified_output.v1` (ADR-020, "verified-output dependency
release"). One registry, `orchestration::fold_capabilities`, lists every
capability a build implements, and manifest validation refuses any other. Both
capabilities are enabled through the same path, which adds the name to
`fold_capabilities` and raises the schema. They differ only in what triggers the
enabling:

- Compactors configured as ready (`ARCO_FLOW_LEASE_EXPIRY_FOLD_READY`) enable
  `lease_expiry.v1`, and writers refresh it through the compactor. No other path
  enables it: a compaction request, local or a remote fenced `/compact`, that
  names `lease_expiry.v1` while the marker is absent is refused (400) by a
  compactor that is not ready, and nothing is folded or published.
- The writer that binds the first run enables
  `dependency_release.verified_output.v1`. Before it writes any bound event, it
  requests a capability-only fenced compaction, either locally or as a remote
  `/compact` request whose `required_fold_capabilities` names the capability. It
  then checks that the selected manifest supports the capability. If it does
  not, the run keeps the legacy rule.

Remote compaction requests for bound work carry the same field, and compactors
released before it reject the request as an unknown field. A compaction that
folds an event naming a capability in its server-authored envelope also enables
that capability, and it refuses capabilities this build does not implement.

Each capability is first enabled only under its own readiness rule. A marker
the selected manifest already carries is never removed: a compactor rolled back
to a configuration that would not enable it keeps it on every manifest it
publishes.

Deployment order. Every state reader and every compactor must run a release
with the barrier before any workspace gets its first capability marker. A
workspace gets one when a ready compactor publishes `lease_expiry.v1`, or when
an upgraded API or automation reconciler binds its first run to
`dependency_release.verified_output.v1`. Roll out in this order:

1. compactors, with `ARCO_FLOW_LEASE_EXPIRY_FOLD_READY` off;
2. the other state readers: dispatcher, sweeper and other controllers;
3. the writers that bind runs: the API and the automation reconciler.

Set `ARCO_FLOW_LEASE_EXPIRY_FOLD_READY` only after all three steps are done.
Once any workspace carries a marker, never roll a reader back to a release
before #548: it would read the projection without validating the schema and
merge ordered deltas by event ID. A reader from #548 onward that lacks one of
the manifest's capabilities fails closed instead, and a compactor rollback
halts compaction for the workspace.

The worker-pull wake draft uses the same barrier. `worker_pull.immediate_wake.v1` is
published with the first draft acceptance. `worker_pull.wake_acknowledgement.v1` guards
the acknowledgement that a wake delivery records, which builds with only the first
capability cannot decode. A host enables it only when its pilot file sets
`durableWakeDeliveryReady` and an operator sends the activation request, which publishes
the capability alone. No host records an acknowledgement on a manifest without it. The
operator must first upgrade every reader and writer of the workspace, because Flow does
not detect older processes.

A new capability adds its name to the registry, defines its readiness rule,
binds new work only through a server-authored field, and establishes the
barrier before its first dependent fact.

## Exact recovery through a selected cut

A push cut pins the tenant, workspace, pointer bytes and immutable revision.
Follow the selected parent links from verified genesis and fold each witnessed
batch in event-ID order. Empty publications and repeated occurrences in separate
publications retain their positions. Within a batch, distinct events with the
same ID are ambiguous. The receipt witness keeps its original encoding.

Version 1 records the fold version, delete-channel setting, terminal retention
window, tenant key fingerprint, watermark durability and base replacement
decision. The selected delta records its merge rule. A reader applies the same
prune before each event and reconstructs the materialized predecessor before
the next batch. Exact recovery requires the corresponding key and understood
inputs throughout the chain. An older publication without these inputs requires
a new genesis for version 1. This format has no legacy checkpoint importer.
A salvage publication disqualifies its descendants from exact export.

Each replayed publication uses its own selected manifest's exact capability
set, including empty capability barriers. Destination rollout flags govern live
promotion only. Restore rejects any recorded capability the build cannot
implement and checks the reconstructed capability set in every replayed
revision's projection digest. Existing verified-output manifests and historical receipt witnesses
remain readable without replay metadata. Reading them does not establish an
exact recovery baseline.

An independently retained cut bounds recovery after loss of the primary
pointer. Preserve transaction records and root super-manifests alongside the
cut for outstanding root read tokens. The cut retains the original selected
manifest identities and referenced projection artifacts. Ledger-only salvage
cannot establish which published claims won.
