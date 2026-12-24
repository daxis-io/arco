# Runbook: Storage Integrity Verification

## Overview

This runbook covers running storage integrity checks against live Arco workspaces. The `cargo xtask verify-integrity` command validates:

- **Root manifest**: Exists and points to canonical pointer/manifest entrypoints
- **Domain manifests**: Pointer-resolved catalog, lineage, executions, and search manifests are well-formed
- **Manifest history**: Catalog immutable manifest ancestry links correctly through `previous_manifest_path`
- **Snapshot files**: Checksums match, sizes are correct, no missing files
- **Lock freshness**: No stale/expired locks blocking operations

## Quick Reference

| Check | What It Validates | Severity If Failed |
|-------|-------------------|-------------------|
| Root manifest | Entry point exists | Critical |
| Domain manifests | Pointer-resolved heads readable | Critical |
| Catalog manifest history | Immutable predecessor chain integrity | Critical |
| Snapshot files | Data integrity | Critical |
| Lock freshness | No stale locks | Warning (< 1h), Error (> 1h) |

## Running Integrity Checks

### Prerequisites

1. **Credentials**: Ensure you have read access to the target bucket, with
   credentials available the way your storage provider's SDK discovers them
   (for example its standard environment variables or the host's identity)

2. **Environment**: Set the storage bucket (or pass `--bucket`) with an
   explicit scheme:
   ```bash
   export ARCO_STORAGE_BUCKET=s3://my-arco-bucket
   # or gs://my-arco-bucket, or az://my-arco-container
   ```

### Repo-Only Checks (CI Mode)

These checks run without storage access and validate local artifacts:

```bash
cargo xtask verify-integrity
```

This validates:
- Golden schema files exist and are well-formed
- ADR-006 (schema evolution policy) exists
- Schema contract tests exist and pass
- PR template has required invariant checklist
- CatalogPaths module exists

### Full Storage Checks

Run against a specific tenant/workspace:

```bash
# BUCKET is the bucket reference, for example s3://arco-production
cargo xtask verify-integrity \
  --tenant=acme-corp \
  --workspace=production \
  --bucket="$BUCKET"
```

Or using environment variable:
```bash
export ARCO_STORAGE_BUCKET="$BUCKET"
cargo xtask verify-integrity --tenant=acme-corp --workspace=production
```

### Verbose Mode

Show detailed output including active locks and manifest-history depth:

```bash
cargo xtask verify-integrity \
  --tenant=acme-corp \
  --workspace=production \
  --verbose
```

### Dry Run Mode

Report issues without failing (useful for dashboards):

```bash
cargo xtask verify-integrity \
  --tenant=acme-corp \
  --workspace=production \
  --dry-run
```

## Understanding Results

### Successful Run

```
Verifying catalog integrity...

=== Golden Schema Files ===
  namespaces.schema.json... [ok]
  tables.schema.json... [ok]
  columns.schema.json... [ok]
  lineage_edges.schema.json... [ok]

=== Workspace Integrity ===
  Scope: tenant=acme-corp, workspace=production
  Bucket: s3://arco-production
  Root manifest... [ok]
  Domain manifests... [ok]
  Catalog manifest history... [ok] 47 manifests
  Catalog snapshot... [ok]
  Lineage snapshot... [ok]
  Executions state... [ok]
  Search state... [ok]
  Lock freshness... [ok]

All integrity checks passed!
```

### Common Failures

#### 1. Root Manifest Missing

```
Root manifest... [FAIL]
Errors:
  - Root manifest: Failed to read 'manifests/root.manifest.json'
```

**Cause**: Workspace not initialized or bucket path incorrect.

**Resolution**:
1. List `tenant=TENANT/workspace=WORKSPACE/manifests/` in the bucket with your
   storage provider's tools to verify the path exists
2. If it is missing, the workspace needs initialization; contact the platform
   team for workspace bootstrap

#### 2. Catalog Manifest History Broken

```
Catalog manifest history... [FAIL]
Errors:
  - Previous manifest missing: manifests/catalog/00000000000000000041.json
  - Manifest history mismatch for 'manifests/catalog/00000000000000000042.json': parent hash mismatch: expected sha256:xxx, got sha256:yyy (concurrent modification detected)
```

**Cause**: Storage corruption, incomplete immutable-manifest upload, or manual tampering.

**Resolution**:
1. Inspect the missing or mismatched immutable manifest
   (`.../manifests/catalog/00000000000000000041.json` under the workspace root)
2. Verify the current pointer target (`.../manifests/catalog.pointer.json`)
3. If an intermediate immutable manifest is missing, check object-store versioning
   where supported and repair from a known-good predecessor or rebuild path before
   resuming writes. R2 has no object versioning and deletes are irreversible.
   Restore the missing object from a tested backup on R2. See
   [R2 S3 API compatibility](https://developers.cloudflare.com/r2/api/s3/api/#bucket-level-operations)
   and [Delete objects](https://developers.cloudflare.com/r2/objects/delete-objects/).

#### 3. Snapshot Checksum Mismatch

```
Catalog snapshot... [FAIL]
Errors:
  - Snapshot checksum mismatch for 'snapshots/catalog/v47/namespaces.parquet':
    manifest abc123, actual def456
```

**Cause**: File corruption, incomplete upload, or storage backend issue.

**Resolution**:
1. Try re-downloading the file
   (`.../snapshots/catalog/v47/namespaces.parquet`) to `/tmp/` and verify it:
   ```bash
   sha256sum /tmp/namespaces.parquet
   ```
2. Check if previous snapshot version is healthy
3. May need to re-compact from ledger events

#### 4. Stale Locks

```
Lock freshness... [FAIL]
Errors:
  - Lock 'locks/catalog.lock.json' expired 3h 45m ago (stale - consider cleanup)
```

**Cause**: Process crashed while holding lock, very old debris.

**Resolution**:
1. View the lock contents (`.../locks/catalog.lock.json`)
2. If it is safe to clean up (no active operations), delete that lock object

This applies only to the catalog domain locks this check reads. Never delete
the orchestration compaction lock record, `locks/orchestration.compaction.lock.json`
at the root of the bucket, however long ago it expired: releasing that lock
leaves an expired record on purpose, and its `sequenceNumber` is the fencing
sequence that orchestration writers, the flow compactor and the sweeper's
freshness check depend on. The `arco_flow_sweeper` storage access notes in the
[split-services topology runbook](split-services-topology.md) describe how to
clear a stuck holder and how to recover a deleted or corrupted record.

#### 5. Recently Expired Lock (Warning)

```
Warnings:
  - Lock 'locks/catalog.lock.json' expired 5m ago (likely crashed process)
```

**Cause**: Recent process crash, normal operational debris.

**Resolution**: Usually no action needed. TTL cleanup or next writer will take over. Only investigate if locks consistently appear.

## Scheduled Verification

### Recommended Schedule

| Environment | Frequency | Mode |
|-------------|-----------|------|
| Development | On-demand | Full |
| Staging | Daily | Full with --verbose |
| Production | Every 6 hours | Full |

### Automation Example

```bash
#!/bin/bash
# storage-integrity-check.sh

set -e

BUCKET="${ARCO_STORAGE_BUCKET:?set ARCO_STORAGE_BUCKET to the bucket reference}"
TENANTS=("acme-corp" "beta-inc")
WORKSPACES=("production" "staging")

for tenant in "${TENANTS[@]}"; do
  for workspace in "${WORKSPACES[@]}"; do
    echo "Checking $tenant/$workspace..."
    cargo xtask verify-integrity \
      --tenant="$tenant" \
      --workspace="$workspace" \
      --bucket="$BUCKET" \
      || echo "FAILED: $tenant/$workspace"
  done
done
```

Run the script on the schedule above with any job scheduler, for example a
cron entry `0 */6 * * *` for every six hours.

## CI Integration

The CI pipeline runs repo-only checks in the Gates job:

```yaml
# .github/workflows/ci.yml
- run: cargo xtask verify-integrity
```

Storage checks require credentials and are not run in CI. Use scheduled jobs or manual verification for storage integrity.

## Escalation

If integrity issues cannot be resolved:

1. **Gather diagnostics**:
   ```bash
   cargo xtask verify-integrity --tenant=X --workspace=Y --verbose 2>&1 | tee integrity-report.txt
   ```

2. **Check recent changes**: Any deployments, migrations, or manual operations?

3. **Check cloud provider status**: Storage API issues?

4. **Escalate to platform team** with:
   - Full integrity report
   - Tenant/workspace affected
   - Timeline of when issue was detected
   - Any recent operational changes
