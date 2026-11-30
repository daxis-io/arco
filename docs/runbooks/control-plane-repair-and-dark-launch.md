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

Catalog repair defaults to `dry_run`; `enforce` with `full` scope enables cleanup. Catalog
deletions hold the workspace retention lock and durable mutation epoch, consult the GC protection
set (retention pins), and skip objects younger than the minimum-age window (the maximum signed-URL
TTL). Flow repair defaults to `disabled`; opt in to `dry_run` for periodic diagnostics or `enforce`
for existing repair attempts. Flow orphan deletion is not effective through either the loop or
the endpoint: each call checks a fresh report and defers deletion until that report has aged an
hour. Use report-only reconcile to observe accumulated orphans until durable quarantine and
fenced deletion are available. `current_head_only` remains for request/config compatibility.

## Preconditions

- Target the intended production tenant or workspace only after PI-3 code is deployed everywhere in
  scope.
- If either compactor has internal OIDC enabled via `ARCO_INTERNAL_AUTH_*`, fetch an allowlisted ID
  token first and add `-H "Authorization: Bearer $ARCO_INTERNAL_ID_TOKEN"` to the reconcile
  commands below.
- Confirm the compactor services are healthy:

```bash
curl -fsS http://$ARCO_COMPACTOR_HOST/ready
curl -fsS http://$ARCO_FLOW_COMPACTOR_HOST/health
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

curl -fsS http://$ARCO_FLOW_COMPACTOR_HOST/internal/reconcile \
  -H 'Content-Type: application/json' \
  -d '{"repair":false,"repairScope":"full"}' | jq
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

curl -fsS http://$ARCO_FLOW_COMPACTOR_HOST/internal/reconcile \
  -H 'Content-Type: application/json' \
  -d '{"repair":true,"repairScope":"full"}' | jq
```

`repairScope=current_head_only` remains accepted for compatibility, but it should no longer find
new work after legacy mirror and catalog commit-record removal.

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

Without a pointer the compactor bootstraps from the legacy root, so while no manifest snapshot
exists the check protects what that object references. Once a snapshot exists, only the pointer
tells which snapshot holds the current state; see the missing pointer error below.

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

Without a legacy root the message says `legacy root manifest state/orchestration/manifest.json
absent` instead. It names the eight newest snapshots and counts the rest. Every publish creates the
pointer right after its snapshot, so a snapshot that has had no pointer for longer than the
one-hour delete quarantine means that the pointer was lost, or that a first publish stopped before
it wrote the pointer. Meanwhile compactions normally fail with `immutable manifest snapshot already
exists`, because the snapshot they would publish next exists. The legacy root can predate every
snapshot, because builds since v0.1.5 no longer update it, so the reconciler cannot tell which
snapshot holds the current state. The check reports a snapshot younger than the quarantine as an
orphan instead. While the pointer is still missing, a repair whose report has aged past the
quarantine fails the same way, without deleting anything, when the report or storage lists any
snapshot.

First check whether the workspace uses the opt-in worker-pull pilot: its snapshots then carry a
`worker_pull` section. Such a workspace does not wait for an operator after a lost pointer (#542).
Its next worker-pull request, even a worker's idle claim poll, starts over from empty state: it
publishes a snapshot with an id above every existing one and no `previous_manifest_path`, and
writes a new pointer. Accepted runs, permits and receipts are lost, the check passes again, and
the old chain is reported as orphans. So before anything else, stop the workspace's workers and
stop or scale down the API deployment that serves the pilot (the one that sets
`ARCO_FLOW_WORKER_PULL_PILOT_PATH`), or block its worker-pull and run routes. Do not just unset
the variable: that re-enables the legacy orchestration routes, which compact the workspace
outside the pilot, and moves every API root when the pilot file sets a storage prefix. Then delete
nothing and escalate; the restore below does not apply there.

A reset can also have happened already. Follow `previous_manifest_path` from the current snapshot
back to the first snapshot of its chain. Orphans with a `worker_pull` section and a lower id than
that first snapshot mean a reset, or a first proposal abandoned before its pointer write: delete
nothing and escalate.

In any other workspace, restore the pointer instead of running a repair. It must select the newest
snapshot, the first one the message names. The pointer changes on every publish, so a backup, or
any object version but the latest, is almost always older than the head. A pointer that selects
an older snapshot passes the check, but the visible orchestration state rolls back, the check
reports the newer snapshots and the directories only they reference as orphans, and compactions
keep failing with `immutable manifest snapshot already exists`. Deleting those orphans drops every
run published after the selected snapshot.

- If object versioning keeps the pointer's latest version, restore that version only when its
  `manifest_path` is the newest snapshot and its `manifest_id` is that snapshot's id.
- Otherwise select the newest snapshot once you have checked that its `manifest_id` matches the id
  in its path and that the base and L0 objects it references exist. If it fails these checks,
  escalate; never select an older snapshot. Create the pointer with that id, the snapshot's path
  and the snapshot's `epoch`:

  ```
  {
    "manifest_id": "<id>",
    "manifest_path": "state/orchestration/manifests/<id>.json",
    "epoch": <epoch>,
    "updated_at": "<current time, RFC 3339>"
  }
  ```

Then rerun the dry-run reconcile command above. Confirm that the check passes, that the pointer's
`manifest_id` is the id in its `manifest_path`, and that the report lists no orphan snapshot whose
id is greater than the id of the snapshot the pointer selects. If it lists one, the pointer is
stale: point it at the newest snapshot as above, and delete nothing. Do not delete reported
orphans while compactions fail with `immutable manifest snapshot already exists`.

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

Every operation that can mutate retention-visible state — catalog GC, reconciler repair, workspace
snapshot/export publication, and workspace restore — takes the workspace retention lock and then
claims one durable exclusion record, at this key in the catalog bucket:

```
tenant=$TENANT/workspace=$WORKSPACE/retention/coordination/mutation-epoch.json
```

The record is claimed `IN_FLIGHT` and settled to `IDLE` when the operation returns. This is the
intended fail-closed boundary: while a record is `IN_FLIGHT`, every other coordinated operation
aborts without mutating anything.

### Failure mode

If the holder never settles the record — the process crashes between the claim and the settle, or a
mutation outcome stays uncertain — the record stays `IN_FLIGHT` forever. All five operations then
fail with:

```
a retention mutation epoch is already in flight
```

This is workspace-wide and does not self-heal on its own for the publication kinds: repair
automation retries every `*_REPAIR_AUTOMATION_INTERVAL_SECS` (default 300) and re-fails on each
pass, GC deletes nothing, and no snapshot, export, or restore can be published.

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

### Related behavior

A repair pass that cannot delete one individual object counts it in `failed_count`, logs it with
`metric = arco_reconciler_repair_delete_failed_total`, and continues with the remaining candidates;
settlement then returns an error and leaves the durable epoch `IN_FLIGHT`. The internal
failure counts do not turn an ambiguous DELETE into a terminal outcome. Repair, GC, and
publication remain excluded until operator recovery meets the prerequisites above. A repair
with no eligible deletions may return a read-only no-op without clearing that epoch.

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

3. Confirm health:

```bash
curl -fsS http://$ARCO_COMPACTOR_HOST/ready
curl -fsS http://$ARCO_FLOW_COMPACTOR_HOST/health
```

4. Deploy the core writer surfaces against those compactors:

- API deployment(s) with the intended `ARCO_COMPACTOR_URL`
- API deployment(s) with the intended `ARCO_ORCH_COMPACTOR_URL`, or explicitly accept the inline
  fenced orchestration fallback
- `arco_flow_automation_reconciler`
- `arco_flow_dispatcher`
- `arco_flow_sweeper`
- `arco_flow_timer_ingest`

5. Run the dry-run reconcile commands. Catalog cleanup findings should drain under the intended
repair scope. Record flow orphan findings separately; they will not drain through current flow
enforcement.

6. Confirm green production state:

- `ArcoFlowCompactorCompatibilityRegression` stays quiet
- `ArcoFlowStaleFenceRejects` stays quiet unless a drill intentionally injects stale fencing
- `ArcoControlPlaneRepairAutomationFailures` stays quiet
- catalog repair backlog count returns to zero and age stays below 900 seconds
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
- catalog repair automation focuses on pointer-resolved orphan cleanup; flow orphan cleanup remains
  deferred until durable quarantine and fenced deletion are available
- legacy catalog/orchestration mirror writes and catalog commit-chain writes should remain absent
