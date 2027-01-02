# Control-Plane Repair And Production Cutover

This runbook covers ADR-034 PI-3 operations for:

- default-on fenced orchestration compaction
- production repair automation and reconcile workflows
- production cutover verification and rollback

The read path remains pointer-first and manifest-driven throughout these procedures. Pointer CAS
remains the only commit point. Catalog and orchestration no longer write legacy mutable mirrors or
catalog commit-chain files as part of visible commits.

## Production Contract

PI-3 production behavior in the checked-in repo:

- `arco-flow-compactor` accepts only canonical fenced orchestration requests carrying
  `fencing_token` and `lock_path`
- the legacy orchestration `epoch` request alias is rejected with HTTP `400`
- partially populated orchestration request shapes are rejected with HTTP `400`
- active API and flow-service writers use the shared fenced append-and-compact path
- PI-1 and PI-2 orchestration compatibility request toggles are removed from this artifact
- if temporary compatibility fallback is required, roll back the affected services to the last
  PI-2-compatible build; there is no runtime compatibility switch in PI-3

## Provisioning a Flow workspace

An existing selected pointer needs no migration. For a new workspace, have the
allocator assign a never-used physical scope (bucket, optional prefix, tenant,
workspace). Keep push, pull, restore and repair processes stopped until the
one-time command succeeds. Use the same storage credentials/configuration and
scope as the deployment.

```bash
export ARCO_STORAGE_BUCKET=s3://my-bucket ARCO_TENANT_ID=my-tenant ARCO_WORKSPACE_ID=my-new-workspace
arco_flow_compactor provision-workspace
# For a worker-pull pilot with storagePrefix, pass the exact configured prefix:
# arco_flow_compactor provision-workspace my/pilot/prefix
```

Provisioning creates a permanent create-only
`state/orchestration/bootstrap-reservation.v1`, then creates a pending
`state/orchestration/manifest.pointer.json`. Every live first publication
must replace that pending pointer by version match. Retain both keys outside
object expiration, deletion and rollback policies. Upgrade all writers,
including inline API/controllers, before admitting traffic. Old binaries cannot
read the pending format and can recreate a deleted pointer.

This beta refuses pre-pointer (legacy) scopes and provides no migration path
for their orchestration history. Keep the old scope offline and retain it for
inspection. For new work, allocate a never-used physical scope and run
`arco_flow_compactor provision-workspace` there before starting writers.
Provisioning refuses any observed object in `state/orchestration/`. An empty
listing alone cannot establish that a physical scope is unused.

### Missing pointer or uncertain provisioning

Stop writers and destructive repairs. Preserve the ledger, snapshots and
projections. A snapshot at any ID could have been staged before the pointer
CAS or previously selected. Even an empty listing can omit that history.
Live push and pull refuse to bootstrap. Upstream push producers may already
have appended events before receiving the compaction error.

If provisioning lost its acknowledgement, inspect the exact pointer key. A
pending pointer in the independently allocated scope allows the first writer
to proceed. An already selected pointer allows normal operation. If the
pointer is absent after an uncertain write, quarantine the scope. Reserve a
different never-used scope for new work. Repeating the command cannot reclaim
an occupied reservation. Never delete the reservation, restore the pending
value or hand-select a staged snapshot to unblock a workspace.

For a push workspace with an independently retained, digest-pinned sealed cut,
follow the [fenced exact restore procedure](disaster-recovery-coordinator-orchestration.md#22-restore-a-verified-cut). Agree on the recovery point and
quiesce writers first. For worker pull, preserve the evidence and recover the
actual selected head from an independent authoritative backup before resuming.
A push cut cannot restore worker ownership. If the selected head cannot be
established, keep the workspace offline.

### HTTP routes that can return the missing-pointer refusal

A valid user JWT or task token is authoritative for the tenant and workspace
in its claims. A 409 reports the state of that signed scope. The API checks a
workspace in a run URL against the user JWT (404 on mismatch) and a task ID
in a task URL against the task token (401 on mismatch) before loading state.
Heartbeat and publication then load the token's scope before checking the run
and attempt against stored state. A valid token for a wrong attempt in an
unprovisioned scope therefore receives 409. This ordering is intentional.

The following routes can return HTTP 409 when they need the Flow pointer.
Workspace paths are relative to `/api/v1/workspaces/{workspace_id}`.

| Resource | Methods and paths |
| --- | --- |
| Runs | `POST /runs`, `GET /runs`, `GET /runs/{run_id}`, `POST /runs/{run_id}/rerun`, `POST /runs/{run_id}/cancel` |
| Manifest deployment with schedule definitions | `POST /manifests` |
| Schedules | `GET /schedules`, `GET /schedules/{schedule_id}`, `PUT /schedules/{schedule_id}`, `POST /schedules/{schedule_id}/enable`, `POST /schedules/{schedule_id}/disable` |
| Schedule ticks | `GET /schedules/{schedule_id}/ticks`, `GET /schedules/{schedule_id}/ticks/{tick_id}` |
| Sensors | `GET /sensors`, `GET /sensors/{sensor_id}`, `POST /sensors/{sensor_id}/evaluate`, `GET /sensors/{sensor_id}/evals` |
| Backfills | `POST /backfills`, `GET /backfills`, `GET /backfills/{backfill_id}`, `POST /backfills/{backfill_id}/pause`, `POST /backfills/{backfill_id}/cancel`, `POST /backfills/{backfill_id}/resume`, `GET /backfills/{backfill_id}/chunks` |
| Partitions | `GET /partitions`, `GET /assets/{asset_key}/partitions/summary` |

Under `/api/v1/tasks/{task_id}`, the routes are `POST /started`,
`POST /heartbeat`, `POST /completed`, `POST /logs`, `PUT /output`,
`GET /inputs/{input_name}`, and `GET /publication`.

Transactions with orchestration mutations can return the refusal from
`POST /api/v1/transactions/commitOrchestrationBatch` and
`POST /api/v1/transactions/commitRootTransaction`, including during
cancellation admission.

On the worker-pull pilot, user JWTs outside the configured tenant or workspace
receive 404 before any Flow state is loaded. An authorized pilot request can
receive the missing-pointer conflict on the run submission, rerun, and
cancellation routes above. The rerun route checks for pointer loss before
applying the pilot's existing legacy-write restriction. The pilot also serves
these routes:

| Pilot surface | Methods and paths |
| --- | --- |
| Control and claims | `POST /worker-pull/run`, `POST /worker-pull/api/v1/tasks/claim` |
| Accepted wakes, only with `durableWakeDraft` | `GET /worker-pull/wakes`, `GET /worker-pull/wakes/repair-plan`, `POST /worker-pull/wakes/activate`, `POST /worker-pull/wakes/deliver` |
| Claimed-task callbacks | `POST /worker-pull/api/v1/tasks/{task_id}/started`, `POST /worker-pull/api/v1/tasks/{task_id}/heartbeat`, `POST /worker-pull/api/v1/tasks/{task_id}/completed` |
| Native Delta publication | `POST /worker-pull/api/v1/tasks/{task_id}/delta/stage`, `POST /worker-pull/api/v1/tasks/{task_id}/delta/commit` |
| Managed-root revocation when it drains a pilot table | `DELETE /api/v1/workspaces/{workspace_id}/storage-governance/managed-roots/{root_id}` |

Dispatcher, sweeper, and automation reconciler each expose a `POST /run`
that can return the refusal. Timer ingest can return it from
`POST /internal/timers/fired`. The reference worker forwards the refusal
from the API on `POST /dispatch`.

On the Flow compactor, `POST /compact`, `POST /legacy/salvage-rebuild`,
`POST /export`, and enabled `POST /internal/refresh-fold-capability` can
return the refusal. `POST /internal/reconcile` returns it when full repair
finds orphan candidates without a pointer. Read-only checks still report the
inventory. `POST /restore` supports a missing destination pointer as a
recovery path. It returns the refusal if an observed pointer disappears
before its read.

## Runtime Controls

Writer and repair targeting:

- `ARCO_FLOW_COMPACTOR_URL`
  - optional on `arco_flow_automation_reconciler`, `arco_flow_dispatcher`,
    `arco_flow_sweeper`, and `arco_flow_timer_ingest`
  - when set, those services append events and compact through the remote orchestration compactor
    using the fenced request contract
  - when unset, those services use inline fenced compaction with the same visibility contract
- `ARCO_ORCH_COMPACTOR_URL`
  - optional on API deployments that emit orchestration ledger events
  - when set, API orchestration writers target the remote orchestration compactor with canonical
    fenced requests
  - API remote orchestration compaction uses the same hardened client semantics as flow-service
    writers: bounded request timeouts, transient retry handling, and automatic bearer auth for
    Cloud Run targets (or static bearer userinfo in local/test URLs)
  - when unset, API orchestration writers use inline fenced compaction with the same visibility
    contract
- `ARCO_COMPACTOR_URL`
  - catalog API writers use this to target the selected catalog compactor deployment

Repair automation configuration:

- `ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE`
  - default: `disabled` (no periodic loop)
  - supported values: `disabled`, `dry_run`, `enforce`
- `ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS`
  - default: `300`
- `ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE`
  - default: `full`
  - supported values: `current_head_only`, `full`
- `ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE`
  - default: `dry_run` (destructive enforcement is explicit opt-in)
  - supported values: `disabled`, `dry_run`, `enforce`
- `ARCO_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS`
  - default: `300`
- `ARCO_COMPACTOR_REPAIR_AUTOMATION_SCOPE`
  - default: `full`
  - supported values: `current_head_only`, `full`
- `ARCO_COMPACTOR_REPAIR_AUTOMATION_DOMAINS`
  - default: `catalog,lineage,search`

These env vars are read once during service startup. Apply changes through the deployment mechanism
for the affected service and restart or redeploy before running the probes below.

Catalog repair defaults to `dry_run`. Both `enforce` automation and explicit reconciliation
with `repairScope=full` retain every versioned snapshot. The file's modification time does
not establish when the head stopped referencing it. Abandoned writes in versioned directories
are retained too because the check cannot distinguish them from previously published files.
These findings remain visible in reports with `repairable: false` and are excluded from the
repair backlog. Use `arco_catalog_reconciler_issues_total{repairable="false"}` to see retained
findings by issue type. This counter records findings on each scan, including scans that
need no repair pass. Root read tokens reference historical snapshots without creating a
retention pin. Keeping versioned files during repair also preserves those snapshots.

There is no legacy snapshot collector. As compaction publishes new snapshots, storage under
`snapshots/` grows without a retention bound. Listing cost and reconciliation report size
also grow as more versioned files accumulate. Do not manually delete old snapshots or apply
age-based bucket expiration to these prefixes. A day-old file can still be current, and a
recently replaced file can still back a valid signed URL (#925).

Full repair can still delete unversioned orphans after the minimum object age elapses. The
default age uses the legacy browser and catalog reader URL cap of 60 minutes. The control-store
catalog read descriptor issues 15-minute URLs. The age threshold applies only to orphan cleanup.
Deletes hold the workspace retention lock and durable mutation epoch and consult the current
heads and validated retention pins. A selected executions snapshot protects the entire
`state/executions/` prefix.

Flow repair defaults to `disabled`; opt in to `dry_run` for periodic diagnostics or `enforce`
for existing repair attempts. Flow orphan deletion is not effective through either the loop or
the endpoint: each call checks a fresh report and defers deletion until that report has aged an
hour. Use report-only reconcile to observe accumulated orphans until durable quarantine and
fenced deletion are available. `current_head_only` remains for request/config compatibility.

## Preconditions

- Target the intended production tenant or workspace only after PI-3 code is deployed everywhere in
  scope.
- Set `ARCO_COMPACTOR_HOST` to the catalog compactor host and optional port. Set
  `ARCO_FLOW_COMPACTOR_ORIGIN` to the private Flow compactor origin with its scheme and without a
  trailing slash.
- Flow reconciliation always requires internal OIDC. Set `ARCO_INTERNAL_ID_TOKEN` to an ID token
  for that compactor's configured issuer and audience from an allowlisted principal.
- If the catalog compactor uses internal OIDC, fetch a token for its audience and send it as a
  bearer token with the catalog requests below.
- Confirm the compactor services are healthy:

```bash
curl -fsS http://$ARCO_COMPACTOR_HOST/ready
curl -fsS "${ARCO_FLOW_COMPACTOR_ORIGIN:?set the private Flow compactor origin}/health"
```

## Metrics To Watch

- `arco_catalog_reconciler_issues_total`
- `arco_catalog_reconciler_repairs_total`
- `arco_flow_orch_reconciler_orphans_total`
- `arco_flow_orch_reconciler_deletes_total`
- `arco_flow_orch_reconciler_deferred_paths_total`
- `arco_flow_orch_reconciler_skipped_paths_total`
- `arco_catalog_repair_automation_runs_total`
- `arco_flow_orch_repair_automation_runs_total`
- `arco_catalog_repair_backlog_count`
- `arco_flow_orch_repair_backlog_count`
- `arco_catalog_repair_backlog_age_seconds`
- `arco_flow_orch_repair_backlog_age_seconds`
- `arco_catalog_repair_completion_latency_seconds`
- `arco_flow_orch_repair_completion_latency_seconds`
- `arco_catalog_repair_repeat_findings_total`
- `arco_flow_orch_repair_repeat_findings_total`
- `arco_flow_orch_compactor_stale_fencing_rejects_total`
- `arco_flow_orch_compactor_request_contract_rejections_total`

Related active alerts in `monitoring/alerts.yaml`:

- `ArcoControlPlaneRepairIssuesDetected`
- `ArcoControlPlaneReconcilerRepairFailures`
- `ArcoControlPlaneRepairAutomationFailures`
- `ArcoControlPlaneRepairBacklogAgeHigh`
- `ArcoControlPlaneRepairBacklogCountHigh`
- `ArcoControlPlaneRepairCompletionLatencyHigh`
- `ArcoFlowStaleFenceRejects`
- `ArcoFlowCompactorCompatibilityRegression`

## Reconcile Commands

Dry-run pointer-resolved cleanup state:

```bash
curl -fsS http://$ARCO_COMPACTOR_HOST/internal/reconcile \
  -H 'Content-Type: application/json' \
  -d '{"domain":"catalog","repair":false,"repairScope":"full"}' | jq

curl -fsS http://$ARCO_COMPACTOR_HOST/internal/reconcile \
  -H 'Content-Type: application/json' \
  -d '{"domain":"lineage","repair":false,"repairScope":"full"}' | jq

curl -fsS http://$ARCO_COMPACTOR_HOST/internal/reconcile \
  -H 'Content-Type: application/json' \
  -d '{"domain":"search","repair":false,"repairScope":"full"}' | jq

curl --fail-with-body --silent --show-error \
  "${ARCO_FLOW_COMPACTOR_ORIGIN:?set the private Flow compactor origin}/internal/reconcile" \
  -H "Authorization: Bearer ${ARCO_INTERNAL_ID_TOKEN:?set the Flow compactor ID token}" \
  -H 'Content-Type: application/json' \
  -d '{"repair":false,"repairScope":"full"}'
```

Enforce catalog cleanup explicitly (the flow request below reports deferred paths; it does not
provide effective orphan deletion):

```bash
curl -fsS http://$ARCO_COMPACTOR_HOST/internal/reconcile \
  -H 'Content-Type: application/json' \
  -d '{"domain":"catalog","repair":true,"repairScope":"full"}' | jq

curl -fsS http://$ARCO_COMPACTOR_HOST/internal/reconcile \
  -H 'Content-Type: application/json' \
  -d '{"domain":"lineage","repair":true,"repairScope":"full"}' | jq

curl -fsS http://$ARCO_COMPACTOR_HOST/internal/reconcile \
  -H 'Content-Type: application/json' \
  -d '{"domain":"search","repair":true,"repairScope":"full"}' | jq

curl --fail-with-body --silent --show-error \
  "${ARCO_FLOW_COMPACTOR_ORIGIN:?set the private Flow compactor origin}/internal/reconcile" \
  -H "Authorization: Bearer ${ARCO_INTERNAL_ID_TOKEN:?set the Flow compactor ID token}" \
  -H 'Content-Type: application/json' \
  -d '{"repair":true,"repairScope":"full"}'
```

`repairScope=current_head_only` remains accepted for compatibility, but it should no longer find
new work after legacy mirror and catalog commit-record removal.

## Manual Anti-Entropy

`arco-compactor serve` runs an anti-entropy pass over the `lineage` and `executions` ledgers when it
is idle. It does not cover `catalog`. `arco-compactor anti-entropy --domain <domain>` runs one pass
by hand and accepts `catalog`, as does `POST /internal/anti-entropy`.

> **Warning: a manual `catalog` pass can revert an acknowledged update.** A writer that stalls past
> its lock can leave an event in the ledger that compaction refused for a stale fencing token. The
> event records no token, so the pass treats it as missed and applies it under a new lock. A refused
> table update replaces the whole table record, including changes acknowledged after the stalled
> writer read it (#890). Sending such an event to `POST /internal/notify` has the same effect.

A `catalog` pass is not needed to recover acknowledged API writes: a catalog request succeeds only
after its own event is compacted. The exception is Rust code that appends catalog events directly
with `EventWriter` or `Tier1Writer`: there, success means the event is stored, and the caller must
compact it.

If a catalog request failed, read the current state and send the request again. Retry a catalog
transaction with its original idempotency key. The retry does not always settle it: if the recorded
event would overwrite newer acknowledged state, the retry is refused with `412` and the transaction
stays `PREPARED`. Do not run a `catalog` pass to clear it. The pass has no such check and can apply
the event if its ledger object exists, is still above the watermark and is reached by the scan. The
object can be missing, because the transaction records the event before writing it to the ledger.
Read the current state and decide whether the change is still wanted.

If you still need a `catalog` pass:

1. Stop catalog writers for the workspace.
2. List the events in `ledger/catalog/` with IDs above `watermarkEventId` in the current catalog
   manifest. These are the events the pass can apply.
3. Compare each one with the current catalog state. Do not run the pass if any of them would undo a
   newer change or came from a request that failed and should stay failed. The pass cannot skip
   individual events.

## Orchestration Manifest Chain

The orchestration check walks the manifest chain from the snapshot that the pointer selects,
through each predecessor link, and protects every manifest it reaches and the base and L0
directories those manifests reference. Everything else under those prefixes is reported as an
orphan.

### Chains started by v0.1.0 through v0.1.4

Those builds linked the snapshot they published while no pointer existed, normally the first one,
to the retired legacy root manifest, `state/orchestration/manifest.json`, and overwrote that object
with each head they published. Before #500 the walk read the object as the oldest snapshot's
predecessor and followed its copied link back into the chain, so every pass failed: with a cycle at
the legacy root path while the object still copied the first snapshot, with a cycle at an earlier
snapshot path when it copied a later head, or with not found on the legacy root path when the
object had been removed. The walk now ends at the legacy root, whether or not the object still
exists, and protects what the object references. A legacy root that cannot be read or does not
parse fails the check and the repair.

A pending pointer can admit an initial snapshot. When the pointer is absent, the check
protects any artifacts referenced by the legacy root while writers refuse to proceed.

After upgrading a workspace that failed this way:

- Review the first dry-run report before you delete anything by hand. Once the check passes, it
  reports the orphans that accumulated while it was failing.
- Expect the flow repair backlog warnings, `ArcoControlPlaneRepairBacklogCountHigh` and
  `ArcoControlPlaneRepairBacklogAgeHigh`, to keep firing while the repair loop runs, in `enforce`
  mode too. The reconcile endpoint and the repair loop repair the report they have just created,
  and the one-hour delete quarantine defers every deletion, so these orphans do not drain (#532).

### Chain errors

Three errors make the check and the repair fail closed, so nothing is deleted while they remain.
Repair automation counts each such run as `check_failed`, so
`ArcoControlPlaneRepairAutomationFailures` fires, and logs the message in the `error` field of its
`orchestration repair automation check failed` event. The reconcile endpoint returns the message in
the body of its 500 response, which `curl -f` discards: to see it, run the dry-run command above
with `curl -sS`, without `-f`. The two chain messages name the current manifest and the hops, each
with the manifest id, revision and epoch that the manifest records. On chains longer than 16 hops
they name the first eight hops, the last eight and, for a cycle, the revisited one, and count the
rest. Do not delete or edit snapshots while investigating any of the errors.

**The pointer is missing while manifest snapshots exist:**

```
orchestration manifest pointer state/orchestration/manifest.pointer.json is missing while manifest snapshots exist: legacy root manifest state/orchestration/manifest.json (manifest_id <id>, revision <revision>, epoch <epoch>); <k> snapshots, newest first: <path>, ...
```

The error includes the eight newest observed snapshots and the legacy root, when present.
A check can report a younger snapshot during its quarantine window. An aged repair
refuses deletion if the report or live listing contains a snapshot and the pointer
has not selected one. Repair retains the typed missing-pointer conflict and includes snapshots
known to the report or current listing. Follow [the missing-pointer recovery procedure](#missing-pointer-or-uncertain-provisioning)
to establish the last selected head from independent evidence before restoring.

**The legacy root ends the chain above older snapshots:**

```
orchestration manifest chain ends at the legacy root manifest state/orchestration/manifest.json while older manifest snapshots exist: current manifest <path>, <n> hops: hop 1 <path> (manifest_id <id>, revision <revision>, epoch <epoch>) -> ... -> state/orchestration/manifest.json; <k> older snapshots outside the chain, newest first: <path>, ...
```

The last hop links to the legacy root. The message names the eight newest older snapshots and
counts the rest. Builds before v0.1.5 linked a snapshot to the legacy root only while no pointer
existed, which normally means that no older snapshot existed either. The listed snapshots are
older and the walk did not reach them: either the last hop's link was rewritten, or such a build
published without a pointer while they existed, for example after the pointer was lost. They, and
the directories only they reference, may be live history.

- If object versioning or a backup shows that the last hop's link was rewritten, restore that
  snapshot's original content.
- If the older snapshots are history from before a lost pointer and you decide that nothing needs
  them, move them out of `state/orchestration/manifests/` instead of deleting them. The directories
  that only they reference are then reported as orphans, and an enforcing repair with an aged
  report deletes them. To keep the option of moving the snapshots back, copy those directories
  too.

Then rerun the dry-run reconcile command above and confirm the check passes.

**A link revisits a manifest the walk already read:**

```
cycle detected in orchestration manifest chain at <path>: current manifest <path>, <n> hops: hop 1 <path> (manifest_id <id>, revision <revision>, epoch <epoch>) -> ... -> <path>, which is hop <i>
```

A cycle means a create-only snapshot was rewritten. An intact snapshot at
`state/orchestration/manifests/<id>.json` records manifest id `<id>`, and writers link each
snapshot to one with a smaller id, so the ids in the paths decrease along an intact chain. Find the
rewritten snapshot from the ids in the paths, not only the `manifest_id` fields:

- A hop whose path names a different id than its `manifest_id` was overwritten with another
  snapshot's content.
- Otherwise, the first hop whose link names a path with an id that is not smaller than the id in
  its own path holds the rewritten link. That is usually the looping hop, the last one named.

Restore that snapshot's original content, for example from object versioning or a backup, then
rerun the dry-run reconcile command above and confirm the check passes.

## Retention Mutation Epoch Recovery

Reconciler repair, control-store GC, catalog checkpoint publication, maintenance
root publication, workspace snapshot and export publication, workspace restore,
and managed Delta reader hold selection and release take the workspace retention
lock and claim a durable exclusion record at this key in the catalog bucket:

```
tenant=$TENANT/workspace=$WORKSPACE/retention/coordination/mutation-epoch.json
```

The record is claimed `IN_FLIGHT` and settled to `IDLE` when the operation returns. This is the
intended fail-closed boundary: while a record is `IN_FLIGHT`, every other coordinated operation
aborts without mutating anything.

### Failure mode

If the holder never settles the record — the process crashes between the claim and the settle, or a
mutation outcome stays uncertain — the record stays `IN_FLIGHT` forever. These operations then fail with:

```
a retention mutation epoch is already in flight
```

The impact is workspace-wide. Until the epoch is recovered, repair automation
retries every `*_REPAIR_AUTOMATION_INTERVAL_SECS` (default 300) and fails on each
pass. Control-store GC, checkpoint and maintenance root publication, snapshot
and export publication, restore, and reader hold selection and release are also
blocked. Only eligible `control_gc` epochs can be adopted automatically.

### Diagnosis

Read the epoch record (the key above) with your storage provider's object reader and
pretty-print it with `jq`.

A wedged workspace shows `"state": "IN_FLIGHT"` with an `operation_kind`, `operation_id`,
`holder_id`, and a `started_at` that no longer advances. Cross-check the lease, read the same
way from:

```
tenant=$TENANT/workspace=$WORKSPACE/locks/workspace-retention-gc.lock.json
```

An expired or absent lease means the recorded holder no longer owns coordination. It does not
prove that the process stopped or that previously issued remote storage requests have finished.

### Recovery

- **Only `control_gc` records recover automatically.** Control authority GC fences the
  reclamation generation and revalidates exact object versions before deletion. Later retained
  roots cannot revive those candidates, even if a DELETE completes late. After 600 seconds,
  a new retention lease holder can adopt the epoch. Adoption emits
  `metric = arco_retention_epoch_recovered_total` with the discarded holder identity.
  The new discriminator is fail closed for older readers: rolling back after writing even
  an idle `control_gc` record requires operational coordination. Old `catalog_gc` records
  are not automatically reinterpreted as the new operation kind.

- **Legacy `catalog_gc` and `catalog_repair` records require operator recovery.** These
  objects have no generation fence. A delayed DELETE can otherwise remove an object after
  a new retained reference acknowledges it. Resolve every issued DELETE at the backend and
  reconcile the affected retained closures before clearing the epoch. Old `catalog_gc` records
  are treated conservatively even if the former caller might have been control authority GC.

- **Publication records (`catalog_checkpoint_publish`, `workspace_snapshot_*`, `workspace_export_*`, `workspace_restore_apply`)
  require an explicit operator decision.** These can leave a partially published retained root, so
  they are never adopted automatically. First confirm the holder is dead (the lease check above,
  plus the owning service's process/pod state). Resolve every remote publication mutation:
  each request must complete or be definitively cancelled at the backend, and the resulting
  retained-root state must be reconciled. A missing readback, timeout, process death, or lease
  expiry is insufficient evidence; a delayed PUT may still arrive. Only then force the settlement,
  which emits the same loud audit record with your reason attached:

  ```rust
  // arco_catalog::recover_stale_retention_epoch
  let recovered = arco_catalog::recover_stale_retention_epoch(
      &storage,
      "holder dead; all remote mutations resolved during incident <id>",
  )
  .await?;
  ```

  The call acquires the retention lease itself, so a current lease owner prevents settlement.
  A former owner may still have remote requests pending; the operator must establish their terminal
  outcomes before calling recovery. A non-empty single-line reason is mandatory and is recorded
  in the audit event.

After recovery, re-run the dry-run reconcile commands above and confirm the epoch record reads
`"state": "IDLE"` before returning repair automation to `enforce`.

Control GC protects complete required-object closures in existing active snapshot/export
records. New publication and retries reserve `control/v1/` for manifest/checkpoint objects
bound to validated control authority references. Providers must keep independent projection,
archive, and compatibility artifacts outside that namespace. Existing records with other
control objects retain GC protection until release or expiry, but publication/retry rejects
the unsupported paths.

### Managed Delta hold records

A workspace that is enrolled for managed Delta holds has three records:

```
tenant=$TENANT/workspace=$WORKSPACE/retention/managed-delta-holds/v1/enrollment.json
tenant=$TENANT/workspace=$WORKSPACE/retention/managed-delta-holds/v1/current.json
tenant=$TENANT/workspace=$WORKSPACE/retention/coordination/mutation-epoch.json
```

The epoch names the exact hold set through its `hold_set_witness` field. No released binary
can enroll a workspace yet, so today the first two keys are missing everywhere.

Repair, control-store GC, the GC mark and the retirement check read all three records before
their first delete. They need a real **404** for a missing key, so apply the permission check in
`docs/runbooks/control-store-worker.md` to both keys and to every role that runs them. In a
workspace that never enrolled, the read costs at most two HEAD requests and one read of the
epoch for each traversal.

If the three records do not agree, the operation deletes nothing and fails. The message names
the disagreement, for example `a hold set exists without an enrollment`, `the enrollment is
missing` or `the hold set differs from the epoch witness`. Then:

1. Leave all three objects as they are. Never delete, restore or edit one of them to clear the
   error. The disagreement is the only evidence that holds may exist, and the next pass would
   delete files that a reader still uses.
2. Do not use the operator override above for an epoch whose `operation_kind` is
   `managed_delta_hold_publish`. That attempt needs hold recovery. The override refuses it
   when the attempt is armed, because its write may still arrive. An attempt that is only
   claimed is not refused, so check `operation_kind` yourself.
   For every other kind, all prerequisites of the override still apply: verify the actual
   state, confirm that the holder is dead, establish the terminal outcome of every remote
   mutation it issued, and reconcile the retained root. If any evidence is unavailable, keep
   the epoch unchanged and escalate. The override settles the epoch only. It does not repair a
   disagreement between the records.
3. Keep repair automation and control-store GC stopped for this workspace, and escalate (#910).

Repair and control-store GC claim the epoch before they read the hold set. Without a witness in
the epoch, that claim is refused first, with the general message `workspace is enrolled for
managed Delta holds, but its retention mutation epoch has no hold set witness`. The
retirement check of a managed table reports every disagreement as `HoldObservations::Incomplete`,
without the reason. To find the exact state, read the three objects and compare them with the
state table in the #910 hold format.

With a witness, every claim and every recovery first compares the epoch with the enrollment. The
message `the epoch witness belongs to another enrollment` means that the epoch is not later than
the enrollment, or names another one. `the enrollment is missing` means that the
epoch has a witness and the enrollment does not exist. The hold set may still exist, so inspect
all three objects. The operator override refuses both, because settling the epoch would make it look
valid. Leave all three objects as they are and escalate (#910).

A workspace epoch is at most 256 KiB, also in a workspace that never enrolled. A larger epoch
stops repair, control-store GC, the GC mark and every other operation that claims the epoch.
The operator override refuses it too, and nothing replaces it. Arco never writes one that
large. Keep the object, find out what wrote it, and escalate (#910).

The API, the compactor and the control-store worker log one line `readable retention record
versions` at start, with the fields `retention_epoch`, `hold_enrollment`, `hold_set` and
`hold_intent`. Before an enrollment, compare the lines of every deployed binary. They must all
show `4`, `1`, `1` and `1`. A binary without this line is too old to run beside a hold set. It
refuses the epoch of an enrolled workspace, so a rollback stops its collectors and every claim.

Snapshots, exports and restores never contain these records. A restore keeps the current hold
set and its witness.

GC mark seeds have version 2 since this change, because a seed names the hold set that it used.
A build from before this change cannot continue a version 2 seed, and this build does not
continue a version 1 seed. After an upgrade or a rollback, start a new mark.

### Related behavior

A repair pass that cannot delete one individual object counts it in `failed_count`, logs it with
`metric = arco_reconciler_repair_delete_failed_total`, and continues with the remaining candidates;
settlement then returns an error and leaves the durable epoch `IN_FLIGHT`. The internal
failure counts do not turn an ambiguous DELETE into a terminal outcome. Repair, GC, and
publication remain excluded until operator recovery meets the prerequisites above. A repair
with no eligible deletions may return a read-only no-op without clearing that epoch. It still
fails if the managed Delta hold records do not agree.

## Production Cutover Sequence

1. Deploy `arco-compactor` with explicit repair settings. Choose whether to opt in to the flow
diagnostic loop; the example leaves it disabled:

```bash
export ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE=enforce
export ARCO_COMPACTOR_REPAIR_AUTOMATION_SCOPE=full
export ARCO_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS=300
export ARCO_COMPACTOR_REPAIR_AUTOMATION_DOMAINS=catalog,lineage,search

export ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE=disabled
export ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE=full
export ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS=300
```

2. Restart or redeploy both compactor services.

3. Confirm health using the endpoints from [Preconditions](#preconditions).

```bash
curl -fsS http://$ARCO_COMPACTOR_HOST/ready
curl -fsS "${ARCO_FLOW_COMPACTOR_ORIGIN:?set the private Flow compactor origin}/health"
```

4. Deploy the core writer surfaces against those compactors:

- API deployment(s) with the intended `ARCO_COMPACTOR_URL`
- API deployment(s) with the intended `ARCO_ORCH_COMPACTOR_URL`, or explicitly accept the inline
  fenced orchestration fallback
- `arco_flow_automation_reconciler`
- `arco_flow_dispatcher`
- `arco_flow_sweeper`
- `arco_flow_timer_ingest`

5. Run the dry-run reconcile commands. Check that eligible unversioned catalog orphan cleanup
drains under full repair. Versioned snapshot findings are informational for cleanup purposes.
Record flow orphans separately because they require operator review.

6. Confirm green production state:

- `ArcoFlowCompactorCompatibilityRegression` stays quiet
- `ArcoFlowStaleFenceRejects` stays quiet unless a drill intentionally injects stale fencing
- `ArcoControlPlaneRepairAutomationFailures` stays quiet
- catalog repair backlog count for repairable findings returns to zero and age stays below 900 seconds
- flow orphan findings are tracked separately; flow backlog metrics are absent with the loop disabled
- repair completion p95 stays below 120 seconds
- pointer-target heads advance and readers observe the new head without relying on mutable mirrors
- catalog/orchestration visible commits do not recreate removed compatibility artifacts

7. If catalog cleanup remains pending, run the catalog enforce commands above and do not continue
expanding traffic until its backlog is clear. Review outstanding flow orphans as a separate
operational issue; do not expect flow enforcement to clear them.

## Rollback Sequence

Rollback never attempts pointer rollback after a visible CAS commit. Keep readers unchanged and
repair side effects first.

If repair automation itself is the problem but the fenced request contract is otherwise healthy:

```bash
export ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE=dry_run
export ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE=disabled
```

Redeploy the compactors, then confirm catalog backlog age and count stabilize before deciding
whether to return the catalog compactor to `enforce`. Keep flow repair automation disabled.

If the removed compatibility request path itself is the problem:

1. Pause or scale down the writer deployment that is failing.
2. Keep readers unchanged; do not attempt pointer rollback.
3. Run the dry-run reconcile commands to understand any outstanding reconciliation cleanup.
4. If a compatibility fallback is required, roll back `arco-flow-compactor` and the affected
   writers to the last PI-2-compatible release. This is a temporary escape hatch only.
5. Re-run dry-run and catalog enforce repair until catalog cleanup findings converge. Track flow
   orphans separately; flow enforcement does not currently clear them.
6. Resume traffic only after the compatibility-dependent caller is either upgraded to PI-3 fenced
   requests or the temporary rollback deployment is explicitly accepted.

## Post-Cutover Expectations

- current production traffic should use only fenced orchestration compactor requests
- any increment of `arco_flow_orch_compactor_request_contract_rejections_total` is a regression,
  not informational telemetry
- stale fencing rejects should remain zero outside of intentional drills
- catalog full repair cleans up eligible unversioned orphans and retains versioned snapshots
- flow orphan cleanup remains deferred until durable quarantine and fenced deletion are available
- legacy catalog/orchestration mirror writes and catalog commit-chain writes should remain absent
