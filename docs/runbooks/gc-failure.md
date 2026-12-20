# Runbook: GC Failure

## Overview

This runbook covers troubleshooting and recovery for garbage collection (GC) failures in the Arco catalog system. GC is responsible for cleaning up:

- **Orphaned snapshots**: Snapshot directories not referenced by any manifest
- **Old ledger events**: Events compacted beyond the retention window
- **Old snapshot versions**: Snapshots beyond the retention count

## Quick Reference

| Metric | Description | Alert Threshold |
|--------|-------------|-----------------|
| `arco_gc_run_completed` | GC run finished | No run in 24h |
| `arco_gc_errors_total` | Errors during GC | > 0 |
| `arco_gc_objects_deleted_total` | Objects deleted | - |
| `arco_gc_bytes_reclaimed_total` | Bytes reclaimed | - |

### Iceberg idempotency marker collector

The Iceberg marker collector is not wired into a scheduler. When invoked
directly, it counts `Committed` and `Failed` markers as skipped, even after
the advertised key lifetime plus grace. Retained markers remain authoritative
for replay. Expiry does not make the key reusable.

Reclamation is deferred because `StorageBackend` lacks a portable
version-conditional delete. If two collectors see the same expired marker,
one could delete it and a client could claim the key again. An unconditional
delete by the second collector would then erase the new claim. Expect terminal
markers to accumulate indefinitely. Do not delete them based on age alone.

The collector retains unresolved `InProgress` claims. An old
claim whose pointer is missing or names different metadata may still be needed
for replay, including when newer commits cover the attempted commit. Normal
commit retries can reconcile or take over the claim. On an idle table, an
unresolved marker can remain indefinitely.

When the effective pointer names the claim's exact metadata location, the
collector can finalize that same claim as committed using a version-checked
write. This requires `get_bounded_with_meta` to return the marker bytes and
their version together within the collector's 64 KiB recheck limit. The Google
Cloud Storage (GCS) and Azure Blob Storage adapters currently lack this
capability. Their exact-match claims are left for normal commit retry and
can remain indefinitely on an idle table.

The `retained_in_progress` report field and
`iceberg_gc_markers_retained_in_progress_total` metric count expired claim
observations without confirmed GC finalization, including failed checks. The
same claim can contribute on multiple runs, so the metric cannot be used as an
inventory. If the recheck sees a terminal marker, GC counts only a skip.

## Symptoms

### 1. Storage costs increasing unexpectedly

**Symptom**: Cloud storage bills growing faster than expected.

**Possible Causes**:
- GC not running (compactor not deployed)
- GC running but failing silently
- Retention policy too conservative

**Diagnosis**:
- In the log backend that collects the compactor's structured (JSON) logs,
  search for recent records whose `metric` field is `arco_gc_run_completed`.
- Search the same logs for `arco_gc_errors_total` records.
- The Prometheus series of the same names (see Quick Reference) answer both
  questions from metrics.

**Resolution**:
1. Verify compactor is deployed and healthy
2. Check retention policy configuration
3. Run manual GC with dry-run to see what would be deleted

### 2. GC Phase Failure: Orphaned Snapshots

**Symptom**: Error in logs: `gc_orphaned_snapshots failed`

**Possible Causes**:
- Storage backend connectivity issues
- Permission denied reading manifests
- Corrupted manifest JSON

**Diagnosis** (object keys are relative to the workspace root
`tenant=TENANT/workspace=WORKSPACE/` in the catalog bucket; use your storage
provider's tools to read and list them):
- Confirm the GC identity can read `manifests/root.manifest.json`.
- Review the bucket access policy that applies to the GC identity.

**Resolution**:
1. Verify the GC identity can read, write and delete objects under the
   workspace root
2. Validate manifest JSON is well-formed
3. If manifest is corrupted, restore from backup or recreate

### 3. GC Phase Failure: Compacted Ledger

**Symptom**: Error in logs: `gc_compacted_ledger failed`

**Possible Causes**:
- Ledger files have restricted permissions
- Watermark not advancing (compactor issue)

**Diagnosis** (keys relative to the workspace root, as above):
- List `ledger/executions/`.
- Read `manifests/executions.manifest.json` and check the watermark with
  `jq '.watermarkEventId, .lastCompactionAt'`.

**Resolution**:
1. If watermark is stuck, investigate compactor health
2. Ensure ledger files are accessible to GC service account

### 4. GC Phase Failure: Old Snapshots

**Symptom**: Error in logs: `gc_old_snapshots failed`

**Possible Causes**:
- Snapshot files locked by active readers
- Delete permission denied

**Diagnosis** (keys relative to the workspace root, as above):
- List the snapshot versions under `snapshots/catalog/`.
- Read `manifests/catalog.pointer.json`, find the current target with
  `jq '.manifestPath'`, then inspect that immutable manifest.

**Resolution**:
1. Verify GC service account has delete permissions
2. Wait for active readers to complete (delay_hours setting)
3. If snapshot is corrupted, it may not be deletable - contact your storage provider's support

## Manual GC Operations

### Dry Run

See what would be deleted without actually deleting:

```rust
use arco_catalog::gc::{GarbageCollector, RetentionPolicy};

let collector = GarbageCollector::new(storage, RetentionPolicy::default());
let report = collector.collect_dry_run().await?;

println!("Would delete {} objects", report.objects_to_delete);
println!("Orphaned snapshots: {:?}", report.orphaned_snapshots);
println!("Old ledger events: {} files", report.old_ledger_events.len());
println!("Old snapshot versions: {:?}", report.old_snapshot_versions);
```

### Force GC with Custom Policy

```rust
let policy = RetentionPolicy {
    keep_snapshots: 5,      // Keep last 5 versions
    delay_hours: 1,         // 1 hour delay (aggressive)
    ledger_retention_hours: 24,  // 24h ledger retention
    max_age_days: 30,       // 30 day max
};

let collector = GarbageCollector::new(storage, policy);
let result = collector.collect().await?;
```

## Retention Policy Guidelines

| Workload | keep_snapshots | delay_hours | ledger_retention_hours | max_age_days |
|----------|----------------|-------------|------------------------|--------------|
| Development | 3 | 1 | 2 | 7 |
| Production (default) | 10 | 24 | 48 | 90 |
| Compliance-heavy | 30 | 48 | 168 | 365 |

## Recovery Procedures

### Accidental Deletion Recovery

If GC accidentally deletes needed data:

1. **Stop GC immediately** - Scale down compactor
2. **Check object versioning** - If the bucket retains noncurrent object
   versions, list the versions under the workspace's `snapshots/` prefix and
   restore the needed version with your storage provider's tools
3. **Restore from manifest backup** - Commits directory has audit trail
4. **Re-compact if needed** - Ledger events may need re-processing

### Storage Runaway Prevention

If storage is growing too fast:

1. **Check for GC failures** - Ensure GC is running successfully
2. **Reduce retention** - Consider more aggressive policy
3. **Investigate data patterns** - High write volume may need partitioning
4. **Check for orphaned data** - Run dry-run to identify cleanup opportunities

## Monitoring Setup

### Recommended Alerts

```yaml
# Alert: GC not running
- alert: ArcoGCNotRunning
  expr: time() - max(arco_gc_run_completed_timestamp) > 86400
  for: 1h
  labels:
    severity: warning
  annotations:
    summary: "GC has not run in 24 hours"

# Alert: GC errors
- alert: ArcoGCErrors
  expr: increase(arco_gc_errors_total[1h]) > 0
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "GC encountered errors"

# Alert: Storage growth (arco_storage_bytes_total is refreshed by GC runs)
- alert: ArcoStorageGrowth
  expr: sum(delta(arco_storage_bytes_total[24h])) > 1e9
  for: 1h
  labels:
    severity: warning
  annotations:
    summary: "Catalog storage growing > 1GB/day"
```

## Escalation

If issues persist after following this runbook:

1. **Check recent deployments** - Any changes to compactor or GC code?
2. **Review cloud provider status** - Storage API issues?
3. **Escalate to platform team** - May need manual intervention
