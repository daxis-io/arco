# Runbook: Control-Store Replay Latency / Bytes Over Budget

Prototype budgets (Tier-1 control-store strategy, 2026-06-25): cold writer
startup to first write-ready state <= 2 s; maximum manifest-reachable replay on
cold start <= 64 MiB; "control compaction backlog — alert before replay budget
is exceeded."

## Symptoms

- Cold starts of a control-store domain get slower: every
  `begin_control_txn`/read loads the manifest's L1 `base_states` and replays
  the L0 transaction suffix reachable from the current manifest.
- Replay p95 approaches or exceeds 2 s; manifest-reachable bytes approach the
  64 MiB promotion budget.
- Cost/latency grows with the un-consolidated L0 suffix: each commit adds a
  `tx_refs` entry until layout maintenance publishes an equivalent L1 anchor.

## Detection

Alerts (`monitoring/alerts.yaml`, group `arco.state_store`):

- `ArcoControlStoreReplayLatencyHigh` — replay p95 above the 2 s cold-start
  budget;
- `ArcoControlStoreReplayBytesNearBudget` — replay bytes above 48 MiB (75% of
  the 64 MiB budget), firing before the budget is breached as the strategy
  requires.

The corresponding promotion-gate measurements are
`ManifestReachableReplayBytes` and
`CompactionBacklogBeforeReplayBudgetBreach`
(`crates/arco-catalog/src/state_store/promotion_gate.rs`).

## Diagnosis

Code reference (internal, not operator-callable): `replay_manifest` in
`crates/arco-catalog/src/state_store/control_mvp.rs`. It loads the
manifest's `base_states` (consolidated L1
segments, verified through their checksummed indexes), then loads and applies
**every** `tx_refs` entry in the L0 suffix, and verifies the result against
`manifest.state_checksum_sha256`. Replay is therefore bounded by layout
maintenance, not by checkpoints: commits durably request maintenance at 16
reachable L0 segments and fail closed with `MaintenanceBackpressure` at 32
(`L0_MAINTENANCE_INTENT_THRESHOLD` / `L0_MAINTENANCE_BACKPRESSURE_THRESHOLD`).
Checkpoint objects (`ArcoStateAdmin::checkpoint` writes them) pin retained
reads but do not shorten current-head replay.

1. Measure the actual chain: read `head/current.json`, fetch the manifest,
   count `base_states` and `tx_refs`, and size the L1 and L0 segment prefixes
   (which also include unreachable segments not yet collected):

   With `BASE=tenant=${TENANT}/workspace=${WORKSPACE}/control/v1/domains/${DOMAIN}`
   in the catalog bucket, use your storage provider's object tools to:

   - read `${BASE}/head/current.json` and take its manifest id with
     `jq -r .manifest_id`;
   - read `${BASE}/manifests/${MANIFEST_ID}.json` and count its entries with
     `jq '{l1: (.base_states | length), l0: (.tx_refs | length)}'`;
   - measure the total size of `${BASE}/segments/l1/` and `${BASE}/segments/l0/`.

2. Identify the growth driver: a chatty caller committing many small
   transactions, or a domain that simply accumulated history.
3. Confirm whether layout maintenance is keeping up: `arco_state_store_l0_segments`
   should drop after each worker run, and a rising count together with
   `arco_state_store_maintenance_backpressure_total` incrementing means the
   worker is not running or its jobs are not publishing.

## Remediation

- Run layout maintenance: as of 2026-09-23 the scheduled
  `arco-control-store-worker` job (`docs/runbooks/control-store-worker.md`)
  drives `DurableMaintenanceWorker::{prepare_at,start_at,resume_at,advance_at,publish_at}`
  (`crates/arco-catalog/src/state_store/control_mvp/maintenance.rs`), which
  publishes an equivalent L1 anchor through exact head CAS without advancing
  the logical sequence. Execute the job manually if the schedule is behind.
- Short term while maintenance catches up: reduce commit volume on the
  affected domain (batch writes into fewer transactions).
- Taking checkpoints helps `read_checkpoint` consumers pin known-good states
  but does **not** reduce current-head replay cost — do not treat checkpoint
  cadence as a mitigation for this alert.
- A domain that breaches the 64 MiB budget is out of the promotion contract
  and must not take on new write traffic until maintenance has consolidated
  it.
- Record breaches in the domain's promotion evidence: the Phase 3C gate
  (`promotion_gate.rs`) treats these measurements as required inputs.

## Retention horizon (second maintenance kind)

As of 2026-09-26 `DurableMaintenanceWorker` has a second job kind beside
consolidation: `prepare_horizon_at` admits a `RetentionHorizon` job that
renders the current head into fresh L1 shards without expired rows (expiry
hint older than one hour before the job's clock) and tombstones at or below
the certified horizon, then runs the same `start_at`/`advance_at`/`publish_at`
cycle. It needs no maintenance intent, returns no plan when nothing is
eligible, and bounds retained rows rather than the L0 suffix; it is not a
mitigation for this alert. As of 2026-09-27 the scheduled worker job runs it
once per domain per run, after that domain's consolidation slot
(`docs/runbooks/control-store-worker.md`). Contract:
`../plans/state-store-retention-format-v1.md`.

The two kinds share the head's layout generation and claim the workspace
retention epoch at activation, so at most one of two concurrent jobs
publishes; the other fails its compatibility check with `PreconditionFailed`
and is abandoned. For a horizon job:

- `Superseded` (`MaintenanceStatus::Superseded` in `maintenance.rs`) has
  two meanings for a horizon job. The first is what it means for
  consolidation: the head moved past the job's source and the 24 h
  descriptor lifetime expired before a regenerated publication landed
  (before expiry a consumed attempt returns to `ReadyToPublish` and the
  next `publish_at` regenerates over the new head). The second is specific
  to horizons: when a commit after preparation rewrote a key the admitted
  plan purges, `publish_at` records the job `Superseded` and refuses with
  `PreconditionFailed`. That refusal is permanent for the job (its purged
  set is fixed by the job identity), so there is nothing to abandon; call
  `prepare_horizon_at` again for a fresh job. The worker re-reads the job
  and reports it `terminal` in the run that observes the refusal, clears
  its record, runs consolidation in that same run, and prepares a fresh
  horizon on the next run; no operator action is needed (see the worker
  runbook's known limitations).
- A stuck retention epoch (`stuck_epoch` in the worker's epoch phase, see
  `docs/runbooks/control-store-worker.md`) blocks horizon activation exactly
  as it blocks consolidation: `start_at` claims the epoch under the retention
  lock and fails closed while a foreign epoch is in flight.

## Outbox trim and retained rows

As of 2026-09-27 the worker's `trim` phase removes acknowledged catalog
projection outbox records after each drain
(`CatalogProjectionMaterializer::trim_once`; the fixed-consumer path that
installs no binding metadata in the catalog root). Outbox rows therefore no
longer accumulate in the replayed catalog state beyond one run's backlog:
trimmed records are folded out at replay, and the trim commit itself is one
L0 segment the next consolidation folds. A published retention-horizon job
additionally drops expired rows and tombstones no retained reader can
observe. Both bound the retained rows a replay materializes, not the
per-commit cost: format 9 still replays the whole retained state
(`base_states` plus the L0 suffix) on every commit, so the 2 s and 64 MiB
budgets remain governed by consolidation cadence and by how much live state
the domain holds.

## Receipts and audit rows (retention step 3)

As of 2026-09-27 the catalog adapter no longer writes audit rows (key tag 4)
to the authority KV. The audit record rides the projection intent and lands
in the catalog audit projection, a set of Parquet files outside the KV
(`docs/guide/src/reference/system-catalog.md`). Tag 4 is retired and
reserved: a format-9 root written before this change may still hold tag-4
rows, and nothing expires or deletes them.

On format 9 every idempotency receipt (key tag 3) is now written with an
expiry hint of `occurredAtMs + 24 h` (`CATALOG_RECEIPT_RETENTION_MS`);
unkeyed mutations write a receipt too, and the test-only bounded format 8
writes plain receipts. The hint is not a read filter: a keyed request replays
its original response for at least 24 hours, and an expired receipt keeps
answering replays until it is purged. The retention horizon purges only rows
whose expiry is more than one hour before its clock, so a receipt becomes
purge-eligible strictly after `occurredAtMs + 25 h` and leaves the replayed
state with the next published horizon.

A catalog root's retained rows are therefore roughly: the receipts of the
last ~25 hours (plus the time until the next published horizon), the
tombstones the horizon cannot yet purge, outbox rows not yet trimmed, live
catalog state, and any tag-4 rows left from before this change. For at least
30 days after a catalog restore it also holds the receipt tombstones that
restore wrote (see below). This bounds the row count, not the per-commit
cost: every commit still replays the whole retained state, and the caveat
above stands.

## Restores and receipt tombstones (retention step 4)

As of 2026-10-01 a catalog restore never restores receipts: at the restore
sequence it deletes every receipt live before the restore
(`docs/runbooks/state-store-restore-repair-required.md`). Each delete is a
tombstone, and tombstones carry no expiry hint, so the expiry purge never
removes them. The retention horizon purges them only once `horizon_sequence`
reaches the restore sequence: at least 30 days after the restore (the
token-retention floor plus its one-hour margin), and later while a
checkpoint, snapshot or export pin holds the horizon back. A receipt that
would have been purged about 25 hours after it was written therefore stays
in the replayed state as a tombstone for at least 30 days. At the pilot rate
that is up to about 180k extra retained rows per restore for that period,
on top of the receipts written after the restore. These rows add to what
every commit replays; they do not lengthen the L0 suffix.

## Current Wiring Status

Status as of 2026-09-27: the `arco_state_store_replay_duration_seconds` and
`arco_state_store_replay_bytes` emitters exist, along with
`arco_state_store_l0_segments` and
`arco_state_store_maintenance_backpressure_total`, so the alerts can fire once
a root is bound. The control store is route-wired for one exact root behind
`ARCO_CATALOG_CONTROL_V1_*`, legacy by default, not provider-qualified, and not
authoritative on any deployed root; the promotion gate has not run against
real provider measurements. Maintenance (consolidation and retention horizon)
and the catalog outbox trim are scheduled through the cron-driven worker job,
not through queue-driven wake.
