# Runbook: Control-Store Worker Job

Binary: `crates/arco-api/src/bin/arco_control_store_worker.rs`
Deployment: a scheduled, single-shot batch job run by the operator's own job
runner (reference cadence `*/5 * * * *`, task timeout 1800 s, no automatic
task retries)

## What it does

One invocation is single-shot and runs five phases against the `control/v1`
root selected by the configured tenant and workspace. Phases are independent:
a failure in one is logged and recorded, and the remaining phases still run. The
process exits `0` only when every phase completed or deferred to the next run,
and non-zero when any phase failed with a typed error or the workspace
retention epoch is stuck, so a failed execution is visible in the job
runner's execution history.

1. **Retention epoch inspection** (`phase="epoch"`, `domain="workspace"`).
   Reads `retention/coordination/mutation-epoch.json` and classifies it (see
   `stuck_epoch` below). This is the backstop for the one failure mode the
   worker cannot heal on its own.
2. **Layout maintenance** (`phase="maintenance"`), for each control domain in
   order: `catalog`, `projection-outbox-acks`. A domain gets at most two jobs
   per run, a consolidation (`kind="consolidation"`) and then a retention
   horizon (`kind="retention_horizon"`); each job logs its own summary line.
   - *Consolidation.* When the current manifest selects a maintenance intent
     (after 16 unconsolidated L0 segments), the worker prepares a durable
     maintenance job, **persists its identity** at
     `locks/control-store-worker/<domain>/selected-job.json`, then starts,
     advances and publishes it through `DurableMaintenanceWorker`. Commits
     refuse at 32 unconsolidated L0 segments, so a domain that never sees
     this phase wedges.
   - *Retention horizon.* Once the consolidation slot ended `idle` or
     `published`, the worker prepares a `RetentionHorizon` job
     (`prepare_horizon_at`) over the consolidated head and drives it through
     the same persisted-identity path. The kernel computes the horizon from
     three inputs: the age bound (the newest manifest stamped at or before
     `now - 30 d - 1 h`, the token-retention floor plus a one-hour clock-skew
     margin, found by following `age_anchor` links from the head), the
     active snapshot and export pins naming the scope, and the checkpoints
     still inside their retention; the horizon is the minimum of them. The
     job purges only rows whose `expires_at_ms` is older than `now - 1 h`
     and tombstones at or below the horizon; live rows and outbox rows are
     never purged. It admits no plan (`idle`) when no row is purge-eligible.
     Before the head CAS the kernel recomputes the purge over a fresh replay
     of the parent; when a later commit rewrote a purged key it records the
     job `Superseded` (the refusal is permanent for the job) and refuses
     with `PreconditionFailed`. The worker re-reads the job once and reports
     it as `terminal` in the same run: the record is cleared, consolidation
     proceeds, and a fresh horizon recomputes the purge next run (see
     "Known limitations").
   - *Recovery.* If a persisted identity already exists from an earlier run,
     the worker resumes that exact job first, whatever its kind (`resume_at`
     → advance → publish, which also finishes a job whose publication already
     reached HEAD before the record was cleared) and only replays activation
     (`recover_activation_at` → `resume_at`) when the job is not directly
     resumable, for example because its selector never landed. It never
     prepares a new plan while a record exists. The replayed job fills this
     run's slot for its kind: after a replayed consolidation that `published`
     the horizon runs; after a replayed horizon a fresh consolidation runs and
     no second horizon. A `deferred` or `exhausted` job keeps its record and
     ends the domain's phase for this run; a `terminal` consolidation clears
     its record but withholds the horizon until the next run. The record
     carries an optional `kind`; a record written before the field existed
     is a consolidation.
3. **Catalog projection drain** (`phase="drain"`, `domain="catalog"`).
   `CatalogProjectionMaterializer::drain_once` materializes every pending
   catalog projection outbox record and acknowledges it, then reads the durable
   materialization status and backlog and logs applied/observed sequence, lag,
   age and pending records. A catalog restore's notice is materialized the
   same way: a catalog snapshot at the restore sequence and one restore audit
   row (`docs/guide/src/reference/system-catalog.md`). Every drained record
   commits two `projection-outbox-acks` L0 segments (status + ack), which is why
   maintenance runs first: it consolidates the ack domain before the drain
   needs the commit headroom.
4. **Catalog outbox trim** (`phase="trim"`, `domain="catalog"`). After the
   drain, whatever its outcome, `CatalogProjectionMaterializer::trim_once`
   removes the records the catalog consumer has acknowledged from the catalog
   projection outbox. Ordering contract: the kernel first retires this
   consumer's acknowledgements in the `projection-outbox-acks` root, then
   commits an exact-incarnation trim in the catalog root under the
   cooperative writer epoch, so no acknowledgement outlives its record and an
   interrupted pass redelivers rather than loses. The trim goes through the
   fixed-consumer path (`ProjectionOutboxWorker::trim_fixed_consumer`), which
   never installs the generic trim-binding key in the catalog root; the
   operator endpoint keeps refusing catalog trims. A trim commit is one
   catalog L0 segment and advances the catalog logical sequence without a
   projection intent.
5. **Garbage collection** (`phase="gc"`), for each control domain: up to
   `ARCO_CONTROL_STORE_GC_MAX_PAGES` pages of `collect_gc_page_at`, the
   conservative active collector (unreachable candidates older than seven days;
   maintenance retention pins last eight days, token/checkpoint pins 30 days,
   manifests 30 days plus a one-hour clock-skew margin). The phase ends with
   the **catalog audit sweep** (`domain="catalog-audit"`):
   `CatalogProjectionMaterializer::expire_audit_partitions` deletes the
   objects of catalog audit projection day partitions
   (`control/v1/projections/catalog-audit/dt=YYYY-MM-DD/`) whose day is
   strictly before the UTC date `ARCO_CONTROL_STORE_AUDIT_RETENTION_DAYS` days
   before now, oldest first, at most `ARCO_CONTROL_STORE_AUDIT_SWEEP_MAX_OBJECTS`
   objects per run. With the default 400 days, the partition of day `D` is
   kept through day `D + 400` and deleted from day `D + 401`. The first
   retained day partition ends the walk through the day partitions (the
   listing jumps past them), so a run with nothing to expire lists only a page
   or two. Names that are not a well-formed day partition are never deleted
   (see "Known limitations"). The sweep does not coordinate with the drain,
   neither reads the workspace retention epoch nor takes the retention lock,
   and never defers: it runs in every run, even while an epoch is in flight
   or stuck, and any error is a phase failure. Audit files are not referenced
   by workspace snapshots or exports, so the epoch does not protect them, and
   overlapping sweeps only double-count their summary fields. The kernel GC
   is scoped to `control/v1/domains/<domain>/` and the sweep to the audit
   prefix, so nothing collects the catalog snapshot directories under
   `control/v1/projections/catalog-parquet/` (see "Known limitations").

The job runs under the **API service account**. That account is the sole
writer of the `control/` prefix; do not rebind the job to a compactor service
account. The persisted job identity lives under `locks/` (an API-writable
prefix) on purpose: `control/` is the kernel's namespace and its GC treats
foreign objects there as orphans.

## Environment variables

| Variable | Required | Meaning |
| --- | --- | --- |
| `ARCO_STORAGE_BUCKET` | yes | Catalog bucket, the same one the API uses (any reference `arco_storage::from_bucket` accepts). |
| `ARCO_CATALOG_CONTROL_V1_TENANT_ID` | yes | Tenant of the control root. Must equal the API's value. |
| `ARCO_CATALOG_CONTROL_V1_WORKSPACE_ID` | yes | Workspace of the control root. Must equal the API's value. |
| `ARCO_CONTROL_STORE_MAINTENANCE_BINDING` | yes | Standard base64 of exactly 32 bytes; see the binding rule below. Supply it from the deployment's secret store. |
| `ARCO_CONTROL_STORE_GC_MAX_PAGES` | no (default 16) | GC pages collected per domain per run. |
| `ARCO_CONTROL_STORE_MAINTENANCE_MAX_ADVANCES` | no (default 4096) | `advance_at` calls per maintenance job per run; the job resumes from its persisted identity next run when exhausted. |
| `ARCO_CONTROL_STORE_AUDIT_RETENTION_DAYS` | no (default 400) | Days a catalog audit projection day partition is kept before the GC phase's sweep deletes it. An integer from 30 (`MIN_AUDIT_RETENTION_DAYS`) to 4294967295 (`u32`). |
| `ARCO_CONTROL_STORE_AUDIT_SWEEP_MAX_OBJECTS` | no (default 4096) | Audit partition objects the sweep deletes per run; a positive integer (`usize`), independent of `ARCO_CONTROL_STORE_GC_MAX_PAGES`. The next run continues where the budget ran out. |
| `ARCO_LOG_FORMAT` | no | `json` for structured logs (recommended for deployed jobs); anything else is pretty. |
| `RUST_LOG` | no | Standard `tracing` filter; defaults to `info`. |

An unset or blank limit takes its default. Zero, a non-integer, or an audit
retention below 30 days fails startup before any phase runs, for example
`ARCO_CONTROL_STORE_AUDIT_RETENTION_DAYS must be at least 30 days, got 7`.
The startup line (`control-store worker starting`) logs every effective limit:
`gc_max_pages`, `maintenance_max_advances`, `audit_retention_days`,
`audit_sweep_max_objects`.

Deploy the job only with the complete set: the worker image, the control
root's tenant and workspace, and the maintenance binding secret. Refuse a
partial set rather than deploying a job that fails every run. Schedule it only
in deployments where background automation is enabled.

## Shutdown

On `SIGTERM` or `SIGINT` the run keeps going until
`ARCO_SHUTDOWN_TIMEOUT_SECONDS` (default 30, 1 to 3600) after the signal. A
run that finishes in that window exits with its normal status. A run still
going at the deadline is abandoned: the process logs it and exits 1, so the
execution is recorded as incomplete. A watchdog thread enforces the deadline
even if the run is stuck. A second signal exits at once with status 1.

Abandoning a run is safe because it leaves the same state as a kill. Before
it activates a maintenance job, the worker persists the job's identity under
`locks/`. The next run therefore resumes that exact job first (`resume_at`),
or replays its activation when it is not directly resumable
(`recover_activation_at`); see *Recovery* above. The drain, trim and GC
phases redeliver rather than lose work. An abandoned run never leaves the
retention epoch in flight with no persisted job to replay it.

## The binding secret must never change for a live root

`ARCO_CONTROL_STORE_MAINTENANCE_BINDING` is the `DurableAuthorityBinding` for
this deployment's control root. The maintenance kernel writes it into every
durable job descriptor and rejects descriptors whose binding differs from the
worker's own, so it must:

- be generated once per control root (per provider location, bucket and
  tenant/workspace), for example `head -c 32 /dev/urandom | base64`;
- stay identical across replicas, credentials, restarts and image upgrades;
- change only when the root itself changes (a new bucket or a new
  tenant/workspace root), never as a routine rotation;
- never be derived from a persisted job or a process-local state-store binding.

Rotating it on a live root orphans every in-flight maintenance job: the
persisted identity can no longer be replayed (`recover_activation_at` rejects
the mismatched binding), and their retention pins stay in place until the
descriptor lifetime (24 h) and pin retention (8 days) expire. If a rotation has
already happened, restore the previous binding value from the secret store's
version history and re-run the job.

## Before rollout: the enrollment key must be readable

Every retention epoch claim without a hold set witness sends one HEAD request for
`retention/managed-delta-holds/v1/enrollment.json` below the workspace root. This
applies to each role that claims the epoch, not only to this worker: GC,
maintenance, catalog repair, checkpoints, snapshots, exports, restores and reader
holds. The key is missing in every workspace today, and the role must get a real
**404** for it.

- On Amazon S3, that requires `s3:ListBucket` as well as `s3:GetObject`. Without
  the list permission, S3 answers 403 for a missing key. A HEAD request carries no
  `prefix` parameter, so a list grant with an `s3:prefix` condition may still
  give 403.
- A 403, throttling or a timeout is not absence. The claim fails before it writes
  its own epoch. If the previous epoch was a stale `control_gc`, the claim may
  already have settled that one. This is safe.
- Bounded operations charge the request to their budget. One that used its exact
  budget before can now fail one operation earlier.

Before rollout, probe the missing key with the credentials of each role, for each
distinct policy, and expect 404:

```bash
aws s3api head-object --bucket "$BUCKET" \
  --key "tenant=$TENANT/workspace=$WORKSPACE/retention/managed-delta-holds/v1/enrollment.json"
```

Do not roll out to a role that gets 403.

## Running it manually

Trigger one execution through the job runner and wait for it to finish. To
bound a one-off run (for example after a large backlog) without changing the
scheduled job's configuration, override the limits for that execution only,
for example `ARCO_CONTROL_STORE_GC_MAX_PAGES=64` and
`ARCO_CONTROL_STORE_MAINTENANCE_MAX_ADVANCES=8192`. The job runner's execution
history shows each run's exit status.

Do not run two executions concurrently: they contend on the workspace
retention lock and the second one's phases will all report `deferred`. The
`catalog-audit` sweep is the exception: it takes no retention lock, never
defers, and runs in both; the two sweeps only double-count their summary
fields.

Run it from the Arco container image by naming the binary as the command
(`arco_control_store_worker`). The image includes every storage provider; see
`docs/guide/src/operations/deploying.md`.

Locally, the same binary runs against any bucket `arco_storage::from_bucket`
accepts (`s3://`, `gs://` or `az://`), with the matching feature enabled:

```bash
ARCO_STORAGE_BUCKET=s3://my-bucket \
ARCO_CATALOG_CONTROL_V1_TENANT_ID=tenant \
ARCO_CATALOG_CONTROL_V1_WORKSPACE_ID=workspace \
ARCO_CONTROL_STORE_MAINTENANCE_BINDING="${BINDING_FROM_SECRET_STORE}" \
cargo run -p arco-api --features aws --bin arco_control_store_worker
```

## Reading the summary logs

Every phase emits one structured line with `message="control-store worker
phase complete"` (or `"... phase failed"`), and the run ends with
`message="control-store worker run complete"`. Filter in Logs Explorer with
`resource.type="cloud_run_job" AND jsonPayload.fields.phase="maintenance"` (the
exact field path depends on how the JSON layer nests `tracing` fields).

| Phase | Key fields |
| --- | --- |
| `epoch` | `outcome`, `epoch`, `operation_kind`, `operation_id`, `holder_id`, `in_flight_for_secs`, `elapsed_ms` |
| `maintenance` | `domain`, `kind`, `outcome`, `job_id`, `recovered`, `advances`, `completed`, `total`, `layout_generation`, `purged_expired_rows`, `purged_tombstones`, `elapsed_ms` |
| `drain` | `outcome`, `drained_records`, `quarantined_records`, `already_acknowledged`, `pending_records`, `latest_projected_sequence`, `applied_authority_sequence`, `observed_authority_sequence`, `lag` (observed - applied), `age_secs` (since last successful materialization), `elapsed_ms` |
| `trim` | `outcome`, `trimmed_records`, `trim_sequence` (catalog logical sequence of the trim commit, when one landed), `elapsed_ms` |
| `gc` (control domains) | `domain`, `outcome`, `pages`, `objects_deleted`, `bytes_reclaimed`, `truncated`, `elapsed_ms` |
| `gc` (`domain="catalog-audit"`) | `outcome`, `partitions_examined`, `partitions_unrecognized`, `partitions_expired`, `objects_deleted`, `bytes_reclaimed`, `truncated`, `elapsed_ms` |
| `run` | `outcome` (`ok`/`error`), `failures`, `elapsed_ms` |

Epoch `outcome` values:

- `absent` / `idle`: nothing in flight. Normal.
- `in_flight`: an epoch is in flight but younger than
  `STALE_RECLAMATION_EPOCH_MIN_AGE_SECS` (600 s), or it is a `control_gc`
  epoch, which the kernel adopts on its own once stale. Maintenance and the
  control-domain GC in this run report `deferred`; the next run normally
  proceeds. The `catalog-audit` sweep does not read the epoch and runs as
  usual.
- `recoverable`: a stale `maintenance_root_publish` epoch whose `operation_id`
  matches a persisted job identity. The maintenance phase of the same run
  replays that job (`recovered=true`), which normally settles the epoch. In a
  workspace that is enrolled for managed Delta holds but has no witness in its
  epoch, the replay is refused; see "Recoverable, but the replay fails" below.
- `stuck_epoch`: a stale, non-`control_gc` epoch that no persisted job can
  replay (its holder died between claiming and settling, and the identity was
  lost or belongs to another operation). **The run exits non-zero.** Every
  maintenance activation and GC page in the workspace fails closed with
  "a retention mutation epoch is already in flight" until an operator settles
  it; see "Stuck retention epoch" below. The `catalog-audit` sweep is not
  affected: it takes no retention lock and keeps running.
- `hold_recovery_required`: a stale `managed_delta_hold_publish` epoch. **The run
  exits non-zero.** Never use the operator override for it; see "Hold recovery
  required" below.

Maintenance `kind` values (one summary line per job, at most two per domain
per run):

- `consolidation`: folds the L0 suffix into an equivalent L1 anchor.
  `purged_expired_rows` and `purged_tombstones` are absent.
- `retention_horizon`: renders L1 without expired rows and unobservable
  tombstones. A `published` entry reports `purged_expired_rows` and
  `purged_tombstones` from the certificate; both are absent unless the job
  published.

Maintenance `outcome` values:

- `idle`: the kernel admitted no plan: the manifest selects no maintenance
  intent (`consolidation`) or no row is purge-eligible (`retention_horizon`).
  Normal steady state.
- `published`: a layout was published by exact head CAS;
  `layout_generation` is the new generation. `recovered=true` means the job
  was replayed from an earlier run's persisted identity.
- `deferred`: another actor holds or consumed the source (a
  `PreconditionFailed`/`CasFailed` from recover/prepare/start/resume/advance/
  publish, or a publication consumed by a different publication). The run
  still exits `0`; a persisted identity stays in place and the next run
  replays it. Repeated `deferred` on the same domain across several runs means
  one of: the `epoch` phase reports `in_flight`/`stuck_epoch` (fix the epoch
  first), a manual execution overlapping the scheduled run, or
  a restore/snapshot workflow holding the workspace retention lock.
- `terminal`: the job reached `Failed`, `Superseded` or `Abandoned`; its
  persisted identity is cleared and the next run prepares a fresh plan. A
  `retention_horizon` whose purged set a later commit rewrote ends here in
  the run that observes the refusal (the worker re-reads a job whose
  publication was deferred and finds it `Superseded`), and consolidation
  still runs in that run. Investigate if it repeats without such a commit.
- `exhausted`: the advance budget ran out before `ReadyToPublish`. Raise
  `ARCO_CONTROL_STORE_MAINTENANCE_MAX_ADVANCES` or run the job again; the job
  resumes from durable progress via its persisted identity.

Drain `outcome` values:

- `ok`: every pending record was materialized and acknowledged.
- `deferred`: the ack domain hit commit backpressure (32 L0 segments) mid-drain.
  Already-acknowledged records are durable; the next run's maintenance phase
  consolidates the ack domain and the drain continues. A backlog of `N`
  records needs roughly `N / 15` runs. `pending_records` shows the remaining
  backlog; if it does not fall between runs, the maintenance phase for
  `projection-outbox-acks` is not publishing (check its `outcome`).

A drained record that cannot be materialized either stops the drain or is
quarantined. A retryable error (`Storage`, `CasFailed`,
`MaintenanceBackpressure` or `AmbiguousAuthorityOutcome`) leaves the record
pending and stops the drain at it: ack-domain backpressure
(`MaintenanceBackpressure`) reports `outcome="deferred"`, and any other of
these errors fails the `drain` phase. A quarantined record gets a terminal
disposition, is never acknowledged or trimmed, and counts in
`quarantined_records` and `pending_records` on every later run. The warn
line `catalog projection intent quarantined` (fields `record_id`,
`source_sequence`, `failure_code`, `error`) is logged only for
`INVALID_RESTORE_NOTICE` and `INCOMPATIBLE_PROJECTION_INTENT` quarantines;
an `INVALID_PROJECTION_INTENT` quarantine and a skipped, already-quarantined
restore notice log nothing. Failure codes:

- `INVALID_PROJECTION_INTENT`: the payload is not a projection intent.
  Before retention step 4 every restore notice ended here.
- `INVALID_RESTORE_NOTICE`: a record whose id starts with `restore:` is not
  the notice of a committed restore of the catalog domain. It is malformed,
  the authenticated authority lineage refutes it (for example a plain
  transaction, not a restore, committed it), or an object on its lineage is
  corrupt (see `docs/runbooks/state-store-corrupt-artifact.md`); the
  quarantine is not retried after repair. Nothing is written. An
  unreadable lineage (a missing manifest on the ancestry path, or a missing
  restore transaction) is not refutation: it fails the drain and the notice
  stays pending.
- `INCOMPATIBLE_PROJECTION_INTENT`: the intent's payload is not its audit
  record, or publication failed with a non-retryable error (for example
  different bytes already at an artifact path). A restore notice that fails
  at publication takes this code too.

Trim `outcome` values:

- `ok`: a trim commit landed; `trimmed_records` records left the catalog
  outbox and `trim_sequence` is the commit's catalog logical sequence.
- `idle`: no acknowledged record remained in the outbox; nothing was
  committed and the catalog sequence is unchanged.
- `deferred`: catalog commit backpressure (`MaintenanceBackpressure`),
  `PreconditionFailed` or `CasFailed` stopped the trim; logged at warn with
  the error. The acknowledgements were already retired in the ack root
  before the catalog commit, so the next drain re-materializes those records
  (at-least-once) and the following trim removes them.

Catalog audit sweep fields (`phase="gc"`, `domain="catalog-audit"`):

- `partitions_examined`: distinct partitions the run visited: every expired
  partition it reached, the first retained day partition (which ends the walk
  through the day partitions), and every unrecognized partition it reached.
- `partitions_unrecognized`: of those, names that are not a well-formed day
  directory (for example `dt=not-a-date/` or `dt=1999-02-30/`) and loose
  objects directly under the prefix. Never deleted; each is logged at warn.
- `partitions_expired`: visited partitions with at least one object deleted
  by this run.
- `objects_deleted`, `bytes_reclaimed`: objects deleted by this run and their
  listed sizes. `objects_deleted` never exceeds
  `ARCO_CONTROL_STORE_AUDIT_SWEEP_MAX_OBJECTS`.
- `truncated`: the budget ran out while an expired object remained. The next
  run continues with the oldest survivor; no cursor is persisted, and none is
  needed because deleted objects are gone.

A steady state with nothing to expire reports `partitions_examined=1` (the
oldest retained day partition) plus any unrecognized partitions it reached,
and zero deletions; an empty prefix reports all zeros.

A `phase failed` line with `outcome="error"` carries the typed error and makes
the execution exit non-zero. Maintenance failures name the job kind, for
example `maintenance[catalog]: maintenance prepare (retention_horizon) for
domain catalog: ...`; entries already finished in the same domain survive a
later step's error. An audit sweep failure is recorded as
`gc[catalog-audit]: ...`, for example `gc[catalog-audit]: expire catalog
audit partitions: storage error: catalog audit retention could not delete
<path>: ...`; its storage errors name the listing cursor or the object, and
objects deleted before the error stay deleted. Storage, integrity,
ambiguous-outcome and backpressure (outside the drain) errors are never
retried silently; see
`docs/runbooks/state-store-cas-publish-failure.md` and
`docs/runbooks/state-store-corrupt-artifact.md`.

## Metrics

The kernel emits these while the worker drives it
(`crates/arco-catalog/src/metrics.rs`):

- `arco_state_store_maintenance_published_total{domain,kind}`: durable
  maintenance publications; `kind` is `consolidation` or
  `retention_horizon`. Counted at most once per publication, by the
  invocation whose progress-selector CAS advanced the job to `Published`; a
  publication whose selector PUT persisted but reported an error is never
  counted, so the series can undercount but never overcount.
- `arco_state_store_retention_purged_rows_total{domain,reason}`: rows purged
  by published `retention_horizon` certificates; `reason` is `expired` or
  `tombstone`. Same at-most-once accounting; a zero count emits nothing.
- `arco_control_store_outbox_trimmed_records_total{domain,consumer}`:
  acknowledged outbox records removed by trim commits, emitted after the
  source trim commit succeeds; a zero count emits nothing.

The catalog audit sweep emits no metric. Its only signal is its `gc` summary
line and, on failure, the `gc[catalog-audit]` failure.

## Stuck retention epoch

Symptom: `phase="epoch"` reports `outcome="stuck_epoch"` and the run exits
non-zero; every maintenance and control-domain GC phase reports `deferred`.
The `catalog-audit` sweep does not read the epoch and keeps running.

Cause: a process died (or a PUT outcome stayed uncertain) between claiming the
workspace retention mutation epoch and settling it. The kernel adopts only
stale `control_gc` epochs automatically; publication epochs such as
`maintenance_root_publish` fail closed by design.

Remedy, in order:

1. Confirm the holder is dead: `holder_id` in the log names the lock holder;
   check the job runner's executions for the worker and any snapshot/export/restore
   operations for the workspace. Never settle an epoch whose holder may still
   be running.
2. If `operation_kind="maintenance_root_publish"`, check whether
   `locks/control-store-worker/<domain>/selected-job.json` exists for any
   domain with `job_id` equal to the epoch's `operation_id`. If it does, the
   worker reports `recoverable`, not `stuck_epoch`; simply re-run the job,
   unless the replay fails as described in the next section.
3. Otherwise establish the terminal outcome of every remote mutation that the
   holder issued: each pin, revision, selector and retained-root request must
   have completed or been definitively cancelled at the backend. Then reconcile
   the retained root. A timeout, a missing readback, a dead process or an
   expired lease is not enough evidence, because a delayed PUT may still arrive.
   If any evidence is unavailable, keep the epoch unchanged and escalate.
4. Only then settle it with the operator override
   `arco_catalog::recover_stale_retention_epoch(&storage, "<reason>")` (see
   `docs/runbooks/control-plane-repair-and-dark-launch.md` for the invocation
   pattern). It acquires the retention lease first, so it refuses while a live
   holder still owns it, and logs `arco_retention_epoch_recovered_total` with
   the discarded holder identity.
5. Re-run the job; the next `epoch` line must report `idle`.

### Recoverable, but the replay fails

Symptom: `phase="epoch"` reports `outcome="recoverable"`, but the run exits
non-zero with a `maintenance[<domain>]` failure that contains "workspace is
enrolled for managed Delta holds, but its retention mutation epoch has no hold
set witness". Every later run does the same, also after the job expires.

Cause: the worker classifies the epoch by its job ID alone. The replay needs a
fresh claim, and an enrolled workspace without a witness refuses every fresh
claim, even one with the same operation ID.

This message does not prove that state. The check behind it sees only that an
enrollment object exists. A malformed enrollment, a rewound epoch or a foreign
hold set root gives the same message. The retirement check of a managed table claims
nothing and reads all three records, so its error separates these states: `an older operation must
finish before the enrollment can` is row 6, `the enrollment is incomplete` is row 5,
and `the retention mutation epoch was rewound` covers a rewound epoch and a foreign
root. That error supports step 1 below. It does not replace steps 2 and 3.

Remedy:

1. Verify the actual state ("older operation won", row 6 of the state table in
   the #910 hold format): the enrollment is valid, the epoch is in flight without
   a witness, its number is at least the enrollment floor,
   and the hold set root is absent or the exact generation 1. In any other state,
   keep the epoch unchanged and escalate (#910).
2. Confirm the holder is dead, as in step 1 above. A live holder may still
   finish and settle its epoch by itself.
3. Establish the terminal outcome of every remote mutation and reconcile the
   retained root, as in step 3 above. If any evidence is unavailable, keep the
   epoch unchanged and escalate.
4. Settle the epoch with the operator override, as in step 4 above.
5. Finish or escalate the enrollment (#910). Until then, every claim in this
   workspace still fails, although the `epoch` line reports `idle`. Do not delete
   the enrollment object.

### Hold recovery required

Symptom: `phase="epoch"` reports `outcome="hold_recovery_required"` and the run
exits non-zero. Maintenance and control-domain GC stay blocked.

Cause: a process died while it published the managed Delta hold set. Its write
to object storage may still arrive, and no reader can tell from the epoch alone
whether it did.

Remedy: do **not** call `recover_stale_retention_epoch`. It refuses an armed
hold publication. Only managed Delta hold recovery can settle this epoch, because
it first excludes the delayed write. This build has no hold recovery and cannot
create such an epoch, so this outcome means that a newer build wrote it. Run the
newer build again, keep the epoch object unchanged and escalate (#910).

## Known limitations

- **GC cursor is not persisted.** Each run starts GC from the beginning of the
  domain prefix and collects at most `ARCO_CONTROL_STORE_GC_MAX_PAGES` pages
  (`truncated=true` in the summary when a continuation remained). A domain whose
  candidate inventory exceeds the page budget is re-listed from the start every
  run; the cost is repeated listing, not lost deletions, because every eligible
  object is reconsidered each run. Raise the page budget for one-off backlogs.
- **Persisted job identity is per domain, not per attempt.** A record older
  than the kernel's 24 h descriptor lifetime can be root-recovered but never
  resumed or published; the worker recovers it, clears the record and prepares
  a fresh plan. A record whose descriptor never landed (kill between the record
  write and the first descriptor PUT) is cleared the same way. If an expired
  record cannot even be root-recovered, the worker abandons it and the epoch it
  held surfaces as `stuck_epoch` on the next run rather than staying silent.
  Exception: in a workspace that is enrolled for managed Delta holds but has no
  witness, the worker keeps the record and the epoch stays `recoverable`; see
  "Recoverable, but the replay fails" above.
- **Cadence does not meet ADR-043's projection-lag objective.** ADR-043 requires
  projection p99 lag of at most 10 seconds with no normal interval above 60
  seconds. A 5-minute cron trigger bounds worst-case drain latency at the
  schedule period, so this job is the anti-entropy backstop behind the API's
  fail-open post-commit drain, not the lag-objective mechanism. Queue-driven
  wake (a commit-fired trigger) remains cutover work; do not tighten the cron
  below what the run duration allows, because overlapping executions contend
  on the workspace retention lock.
- **Each trimming run adds one catalog L0 segment.** A trim commit is a
  catalog transaction, folded by the next consolidation. A catalog outbox
  trimmed on every run accrues one segment per run toward the 16-segment
  maintenance intent even with no application writes.
- **A trim reads as watermark lag 1 and stale freshness until the next
  catalog mutation.** The trim commit advances the catalog logical sequence
  without a projection intent, so from the next run
  `arco_state_store_projection_watermark_lag_sequences` (committed catalog
  sequence minus latest acknowledged) reads 1 and the drain summary's
  `age_secs` keeps growing, because an empty drain materializes nothing and
  rewrites no status, until a catalog mutation is materialized.
  `ArcoProjectionWatermarkLagHigh` fires at 1000 and is unaffected;
  `pending_records` is the truthful backlog signal.
- **A horizon superseded by a later commit recomputes one run later.** When
  a commit after preparation rewrote a purged key, `publish_at` records the
  job `Superseded` (the refusal is permanent: the purged set is fixed by the
  job identity) and refuses with `PreconditionFailed`. The worker re-reads
  the job, reports `terminal` in the run that observes the refusal, clears
  its record, and runs consolidation in that same run; the purge is
  recomputed by a fresh horizon prepared on the next run, because a domain
  drives at most one horizon per run. No operator action is needed.
- **Writer clocks more than one hour behind object-store time defeat the
  skew margin.** The horizon's purge cutoff and age bound subtract a
  one-hour clock-skew margin from the job's clock. A writer whose clock lags
  by more than an hour stamps `committed_at_ms` and `expires_at_ms` values
  the margin does not cover, so its rows can be treated as expired, and its
  manifests as aged, up to that much earlier than it intended.
- **The 30-day age bound is exercised only by kernel tests until a root has
  30 days of history.** Worker tests cannot inject the kernel clock, so they
  cover the expiry purge only; the age bound is covered by the kernel's
  tests and the durable model. On a root younger than 30 days the
  `age_anchor` chain ends above the floor, the age bound is zero and the
  horizon purges no tombstones (`purged_tombstones=0`); only expired rows
  are purged.
- **A catalog root carrying generic trim-binding metadata fails the drain
  and trim phases.** The fixed-consumer drain and trim refuse such a root
  with a non-deferrable invariant violation whose message is `fixed
  projection consumer cannot use a source root with generic binding
  metadata`; the `phase failed` lines for `drain` and `trim` carry it and
  the job exits non-zero on every run until the key is removed from the
  catalog root. The worker never writes that key; it appears only if a
  generic `ProjectionOutboxWorker::trim_acked` or rebind was run against the
  catalog root, which the operator endpoint refuses for `catalog`.
  Acknowledgements an in-flight trim had already retired are redelivered by
  the next fixed drain once the root is unbound.
- **One small audit file per catalog mutation.** The materializer writes one
  single-row Parquet file under `control/v1/projections/catalog-audit/` for
  every acknowledged catalog intent and restore notice. At the pilot rate
  (1,209,600 mutations a week) that is about 173,000 files a day and about
  69 million files at the 400-day default. Compacting day partitions into larger files is a
  follow-up.
- **Audit sweep throughput is bounded by serial deletes.** The sweep deletes
  one object at a time, about 20 to 50 ms each on GCS, so a full
  4096-object run takes about 80 to 200 s: inside the 5-minute schedule and
  the 1800 s task timeout. At the default budget and cadence the sweep
  removes at most about 1.18 million objects a day (4096 x 288 runs), above
  the pilot's daily file count. A larger backlog (for example after lowering
  the retention) drains over several runs, each reporting `truncated=true`;
  raise `ARCO_CONTROL_STORE_AUDIT_SWEEP_MAX_OBJECTS` for a one-off run, and
  keep the run shorter than the schedule period. Overlapping sweeps are
  harmless (deleting a missing object succeeds) and only double-count their
  summary fields.
- **Unrecognized names under the audit prefix are never deleted.** A directory
  whose name is not `dt=` plus a canonical, existing `YYYY-MM-DD`, or an
  object directly under the prefix, stays in place. The sweep logs it at warn
  once per run (`catalog audit retention skipped an unrecognized partition;
  it is never deleted`, fields `prefix` and `partition`), counts it in
  `partitions_examined` and `partitions_unrecognized`, and visits it once:
  after its first object the listing jumps past the whole directory, so a
  large unrecognized directory costs one visit. An unrecognized name that
  sorts among the day partitions after the first retained one (for example
  `dt=2026-13-01/`) is skipped with them, uncounted and unlogged. The
  materializer never writes such names; find where they came from, then
  remove them by hand.
- **Drain the catalog outbox before deploying a different `parquet` or
  `arrow` version.** Audit files, like the catalog snapshot files, are
  accepted on redelivery only when the rewritten bytes are identical, and
  Parquet bytes are stable only within one build of the `parquet` crate (the
  file footer records its version). An intent whose file one build wrote and
  another build redelivers finds different bytes and is quarantined as
  `INCOMPATIBLE_PROJECTION_INTENT`, although its existing file still holds
  the row. Before such a deploy, run the job until the drain reports
  `pending_records` equal to `quarantined_records` (normally 0; the backlog
  counts quarantined records, which are never acknowledged) and the trim
  after it reports `ok` or `idle`: a `deferred` trim has already retired
  acknowledgements, so the next drain redelivers those records. The API (its post-commit drain and the operator
  drain) and this job materialize the same outbox, so they must run the same
  `parquet` and `arrow` versions. Accepting an existing file whose decoded
  rows match (semantic retry acceptance) remains a follow-up. Retention step
  4 re-scoped it out of that step, because a restore writes its snapshot
  files before its audit file, exactly like a mutation; the upgrade hazard
  is unchanged.
- **Catalog snapshot directories are never collected.** Every acknowledged
  catalog intent and restore notice also publishes a full catalog snapshot
  directory,
  `control/v1/projections/catalog-parquet/{sequence:020}-{manifest_id}/`.
  The kernel GC covers `control/v1/domains/<domain>/`, and the audit sweep
  covers only the audit prefix. Storage grows by one full catalog snapshot per mutation or
  restore. The retention design assumed a projection GC that ages superseded
  snapshots; none exists. Collecting superseded snapshot directories is a follow-up.
- **A keyed retry after its receipt was purged can fail with a
  projection-intent conflict until the worker drains and trims.** A keyed
  request replays its original response for at least 24 hours; its receipt
  becomes purge-eligible strictly after `occurredAtMs + 25 h` and is removed
  by the next published retention horizon. After that, a same-family request
  with the same idempotency key re-executes under the same deterministic
  operation id. While the earlier projection intent is still in the catalog
  outbox (not yet drained and trimmed), the commit fails closed with
  `CatalogError::AlreadyExists { entity: "projection intent", .. }` (which
  `ApiError` maps to 409 Conflict, `projection intent already exists:
  op-...`) and commits nothing, unless the command itself fails first (for
  example on a name conflict).
  This job's drain and trim remove the earlier intent; the retry then
  commits and stages a fresh outbox incarnation of the same id. The conflict
  can be permanent when the earlier intent was quarantined: a quarantined
  record is never acknowledged, so it is never trimmed and keeps its id. A
  transient quarantine cause clears on a later drain, which then
  acknowledges the record (restore notices excepted: a quarantined restore
  notice is never processed again); a persistent one (for example divergent
  bytes at its artifact path) keeps that (operation family, idempotency key) pair
  returning 409 until the quarantine is resolved. If the conflict persists
  across runs, check the drain's `quarantined_records` and the `drain` and
  `trim` outcomes. The audit projection records the two executions as
  separate rows with the same `operation_id` and different
  `logical_sequence` values.
- **A restore's projection appears on the next drain, not at commit.** A
  restore commits through the restore participant, not through the catalog
  API, so it wakes no post-commit drain. Its notice is materialized by the
  next drain that reaches it: normally this job's next run (every 5 minutes
  by default) or the post-commit drain the next catalog mutation wakes. A
  drain stops at the first record that fails retryably, and ack-domain
  backpressure defers it, so the notice can wait longer. Until then
  `pending_records` counts the notice, and the newest published catalog
  snapshot is the one from before the restore.
- **Restore notices quarantined before retention step 4 stay quarantined.**
  Before step 4 the materializer did not recognise a restore notice
  (`restore:{restore_id}:{attempt}:{domain}`) and quarantined it
  `INVALID_PROJECTION_INTENT`. The materializer now skips any `restore:`
  record that already carries a terminal disposition, so such a notice is
  never processed again and keeps its original code. It is never
  acknowledged or trimmed: it counts in `quarantined_records` and
  `pending_records` on every run, and its restore has no catalog snapshot at
  the restore sequence and no audit row. Later mutations materialize
  normally, and their snapshots include the restored state. Operator
  action: no tool resolves a terminal quarantine yet (the
  quarantine-resolution follow-up). Record the notice's record id and
  restore id and escalate to the owner; do not re-run the restore to
  produce the missing audit row, because a new restore rolls the catalog
  back again.
- **An intent quarantined at publication can stop every drain.** The drain
  hands every unacknowledged record to the materializer, quarantined ones
  included (only a quarantined restore notice is skipped). An intent
  quarantined `INCOMPATIBLE_PROJECTION_INTENT` at publication (for example
  for different bytes at an artifact path) is therefore resolved again on
  every drain: an authenticated ancestry walk from the head back to its
  source manifest, then a publication that fails again. The walk is capped
  at 4,096 manifests (mutations, outbox trims, consolidations and horizons
  all count) or 64 MiB of manifest bytes. Once the intent's source is beyond
  that cap, every drain aborts at that record with an ambiguous-authority
  error. Symptom: the `drain` phase fails on every run with
  `drain[catalog]: drain catalog projection outbox: ambiguous authority outcome: authenticated ancestry resolution budget exhausted`
  or
  `drain[catalog]: drain catalog projection outbox: ambiguous authority outcome: authenticated ancestry metadata budget exhausted`,
  the job exits non-zero, the API's post-commit drains log
  `best-effort catalog projection wake failed` with the same error, and no
  later record is materialized, acknowledged or trimmed, so
  `pending_records` only grows (and keyed retries keep their 409). At the
  pilot rate (about two catalog commits a second) the cap is reached within
  at most about 34 minutes of the quarantine. The same cap applies to any
  record left undrained beyond it. Remedy: none automated; resolving the
  quarantine is the operator-resolution follow-up. Treat an
  `INCOMPATIBLE_PROJECTION_INTENT` quarantine as urgent and escalate it to
  the owner as soon as `quarantined_records` reports it.
- The job maintains exactly the `catalog` and `projection-outbox-acks` domains.
  Other control domains need their own entry in `CONTROL_DOMAINS`.

## Related

- `docs/runbooks/state-store-projection-lag.md`
- `docs/runbooks/state-store-replay-budget.md`
- `docs/runbooks/state-store-restore-repair-required.md` (restore effects on receipts)
- `docs/runbooks/control-plane-repair-and-dark-launch.md`
- `docs/runbooks/gc-failure.md`
- `docs/adr/adr-043-s3-state-token-authority.md`
- `docs/guide/src/reference/system-catalog.md` (catalog audit projection)
