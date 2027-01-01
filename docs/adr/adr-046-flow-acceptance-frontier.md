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

## Workspace evidence on the shared lock

One compaction lock record serves the whole bucket. It carries a bounded map from a
hashed workspace identity to an acquisition of that workspace, and whether its holder
confirmed the publish. **The map is recorded and
unused.** Freshness, planning, admission, repair, settlement and expiry compare the lock
sequence with the manifest epoch, as they did before the map. An idle workspace still
looks stale after another workspace takes the lock.

### What an entry says

`sequence` is the fencing sequence of the workspace's latest acquisition that did not end
by saying it appended nothing: it appended, may have appended, or published an explicit
empty fence. `published` says only that everything this one acquisition appended is
visible at an epoch equal to that sequence. It says nothing about earlier acquisitions,
whose lost appends a later publish or fence hides.

The write that takes the lock marks the workspace open, before any append is possible. A
missing entry means "unknown", never "no
append": binaries that do not know the map drop all of it when they take the lock, and
the map keeps only the 256 entries with the highest sequences. A write gives up more of
them, oldest first, if the record would exceed 64 KiB. A malformed map, or one with a
duplicate name, counts as absent and never makes the record unreadable.

A holder confirms its entry only if the visible manifest carries its fence as the epoch.
The compaction response says so in `published`: this batch is visible through a manifest
that this request, or a twin with the same batch and fence, published at exactly that
epoch. It is false if nothing changed, if a persisted snapshot lost the pointer write, if
the answer comes from the recovery of an earlier attempt, and if the manifest kept a
higher epoch because the lock record was reset. An older compactor does not send it, which
also reads as false. A lease that appended nothing restores the preceding entry. That
includes the capability refresh and barrier, whose empty publish moves the epoch past a
confirmed entry. Any other unconfirmed lease leaves its entry open.

The evidence costs no storage request. A request made for it under the lease could stall
and outlive the lease, so a holder uses only what the compactor already reports.

Takeover, renewal, release and a force-break by a workspace-tracking lock keep the entries
of other workspaces, if the storage supports body-bound reads. A force-broken holder's
entry stays open. A lock without tracking drops every entry.

The map, the sequence and the version for the conditional write come from one body-bound
response. On a store that repeats version tokens, such as one with content ETags, separate
requests could combine the token of one record with the map of another. Only an adapter
that does not support such a read falls back to separate requests; it keeps the lock but
no map.

This read has a different error surface from the HEAD and GET it replaces. If a store
serves those but fails the body-bound request, taking, renewing, breaking or releasing the
lock fails where it succeeded before, and the cleanup of a dropped guard leaves the lease
to its TTL. It fails closed on purpose: separate requests could mix two records.

### Why nothing uses it

An earlier version let a workspace with a confirmed entry plan, retry and recover
dispatches after another workspace took the lock, while none of its tasks was RUNNING.
That can fail a task that succeeded. Times are in seconds, and lease expiry is not
checked at fold time:

1. At 310 a due retry is published on the entry. This refreshes the watermark. Without
   the entry, the retry waits and the watermark stays at 1.
2. At 311 a `TaskStarted` that was minted at 0 is published. Its event ID is older than
   the committed one, so the watermark stays at 310.
3. At 312 the task's completion is appended, and its publication is lost.
4. At 313 a deployment publishes an explicit empty fence. The sequence is exact again.
5. At 340 a sweep sees an exact sequence and a recent watermark, and fails the task.

Without the entry, the watermark is old at 340 and the expiry waits. That nothing is
RUNNING when the entry is used does not help, because the task starts later.

### Before anything may use it

All of these must hold:

- No publication made on an entry can permit an unconditional lease expiry, then or later.
  Either the workspace can never run one again, or that expiry stops relying on the
  watermark and the exact sequence.
- The consumer tolerates what an entry cannot see: an append that landed after its lease
  ended, and a lost append that a later publish of the same workspace hid. Checked expiry
  alone does not protect such a completion, because its row has not changed.
- The consumer decides again under the lock, against the manifest it planned from. After
  the lock record is lost, its sequence climbs through old epochs again, so an epoch does
  not name a cut.
- A test runs the schedule above against the consumer.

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
A checked expiry compares the proposal with the selected row only. A completion
that was saved to the ledger and never published has not changed that row, so the
attempt can still be expired.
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
  `lease_expiry.v1` with their next publication, whatever that publication is
  for. A controller with the setting can also ask for a publication. Without a
  remote compactor it publishes in process. With one, it calls the compactor's
  refresh endpoint, which takes the compaction lock itself when it has to
  publish. The storage access contract lets the compactor only read that lock, so
  under those grants the publication fails and nothing is written. The controller then keeps the legacy
  semantics: it takes no lock and sends no compaction, because an acquisition
  can make a current workspace look stale, and a publication can hide an earlier
  unpublished append. The endpoint names the failed step in a response header,
  which is for logs only. No other path enables the marker: a compaction request, local or a remote fenced `/compact`, that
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

Set `ARCO_FLOW_LEASE_EXPIRY_FOLD_READY` only after all three steps are done, on
the compactors and on any component that compacts in process. Leave it off on
controllers that use a remote compactor: they follow the selected marker, not
their own setting. An otherwise idle, provisioned push workspace gets the marker with its next new
run or new manifest deploy. The split-services cutover runbook has the steps.
v0.3.0 and older releases predate the barrier and support neither capability.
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
