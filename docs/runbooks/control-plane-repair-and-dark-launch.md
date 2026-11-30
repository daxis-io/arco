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

Repair automation defaults in PI-3:

- `ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE`
  - default: `dry_run` (destructive enforcement is explicit opt-in)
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

Repair automation mode now defaults to `dry_run`: findings are reported (metrics and logs) but
nothing is deleted until an operator explicitly sets the mode to `enforce`. When enforcement is
enabled, `full` is the recommended scope because generic orphan cleanup is the remaining
steady-state work; catalog repair deletions additionally hold the workspace retention lock and
durable mutation epoch, consult the GC protection set (retention pins), and skip any object
younger than the minimum-age window (the maximum signed-URL TTL). `current_head_only` is retained
only for request/config compatibility and should stay empty in steady state.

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

Enforce cleanup explicitly:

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

## Orchestration Manifest Chain Cycle

The orchestration check walks the manifest chain from the snapshot that the pointer selects,
through each predecessor link, and protects everything it reaches. When a link leads back to a
manifest the walk already read, the check and the repair fail with:

```
cycle detected in orchestration manifest chain at <path>: current manifest <path>, <n> hops: hop 1 <path> (manifest_id <id>, revision <revision>, epoch <epoch>) -> ... -> <path>, which is hop <i>
```

Repair automation counts the run as `check_failed`, so `ArcoControlPlaneRepairAutomationFailures`
fires, and nothing is deleted while the cycle remains. On chains longer than 16 hops the message
names the first eight, the last eight and the revisited hop, and counts the rest.

- **Chains started by v0.1.0 through v0.1.4 no longer fail this way (#500).** Those builds linked
  their first pointer-layout snapshot to the retired legacy root manifest,
  `state/orchestration/manifest.json`, and overwrote that object with each head they published.
  The walk now ends there, whether or not the object still exists, and no action is needed. Once
  the check passes again it reports any orphans that accumulated while it was failing, so the
  repair backlog metrics can rise after the upgrade.
- **Any other cycle means a create-only snapshot was rewritten.** Writers link each snapshot to the
  one the pointer selected when it was published, which has a smaller manifest id, so manifest ids
  decrease along an intact chain. The hop whose link breaks that order, usually the looping hop
  (the last one named), is the rewritten snapshot. Do not delete or edit snapshots while
  investigating. Restore that snapshot's original content, for example from object versioning or a
  backup, then rerun the dry-run reconcile command above and confirm the check passes.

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

1. Deploy `arco-compactor` and `arco-flow-compactor` with explicit PI-3 repair defaults:

```bash
export ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE=enforce
export ARCO_COMPACTOR_REPAIR_AUTOMATION_SCOPE=full
export ARCO_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS=300
export ARCO_COMPACTOR_REPAIR_AUTOMATION_DOMAINS=catalog,lineage,search

export ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE=enforce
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

5. Run the dry-run reconcile commands. Any cleanup findings should be limited to orphaned immutable
artifacts or stale directories and should drain under the intended repair scope.

6. Confirm green production state:

- `ArcoFlowCompactorCompatibilityRegression` stays quiet
- `ArcoFlowStaleFenceRejects` stays quiet unless a drill intentionally injects stale fencing
- `ArcoControlPlaneRepairAutomationFailures` stays quiet
- repair backlog count returns to zero
- repair backlog age stays below 900 seconds
- repair completion p95 stays below 120 seconds
- pointer-target heads advance and readers observe the new head without relying on mutable mirrors
- catalog/orchestration visible commits do not recreate removed compatibility artifacts

7. If any reconciliation cleanup remains pending after the deployment, run the explicit enforce
commands above and do not continue expanding traffic until the backlog is clear.

## Rollback Sequence

Rollback never attempts pointer rollback after a visible CAS commit. Keep readers unchanged and
repair side effects first.

If repair automation itself is the problem but the fenced request contract is otherwise healthy:

```bash
export ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE=dry_run
export ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE=dry_run
```

Redeploy the compactors, then confirm backlog age and count stabilize before deciding whether to
return to `enforce`.

If the removed compatibility request path itself is the problem:

1. Pause or scale down the writer deployment that is failing.
2. Keep readers unchanged; do not attempt pointer rollback.
3. Run the dry-run reconcile commands to understand any outstanding reconciliation cleanup.
4. If a compatibility fallback is required, roll back `arco-flow-compactor` and the affected
   writers to the last PI-2-compatible release. This is a temporary escape hatch only.
5. Re-run dry-run and enforce repair until cleanup findings converge.
6. Resume traffic only after the compatibility-dependent caller is either upgraded to PI-3 fenced
   requests or the temporary rollback deployment is explicitly accepted.

## Post-Cutover Expectations

- current production traffic should use only fenced orchestration compactor requests
- any increment of `arco_flow_orch_compactor_request_contract_rejections_total` is a regression,
  not informational telemetry
- stale fencing rejects should remain zero outside of intentional drills
- repair automation should focus on pointer-resolved orphan cleanup rather than removed current-head
  mirror or commit-record side effects
- legacy catalog/orchestration mirror writes and catalog commit-chain writes should remain absent
