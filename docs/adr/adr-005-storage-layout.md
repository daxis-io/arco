# ADR-005: Canonical Storage Layout

## Status
Accepted

## Context
Arco stores all metadata on object storage (S3, GCS, Azure Blob). Path conventions must be:
- Self-documenting (grep-friendly key=value segments)
- Consistent across all writers
- Supportive of multi-tenant isolation
- Compatible with bucket lifecycle policies

Hardcoded paths scattered across codebase lead to divergence and bugs.

## Decision

### Canonical Layout

```text
tenant={tenant}/workspace={workspace}/
├── manifests/
│   ├── root.manifest.json           # Bootstrap object - points to domain entry paths
│   ├── bootstrap.json               # Catalog provisioning/completion record
│   ├── storage-identity.json        # Optional create-only enrollment claim (ADR-048)
│   ├── catalog.pointer.json         # Tier-1 visibility pointer
│   ├── lineage.pointer.json         # Tier-1 visibility pointer
│   ├── executions.manifest.json     # Tier-2: run/task execution state
│   ├── search.pointer.json          # Tier-1 visibility pointer
│   ├── catalog/{manifest_id}.json   # Immutable Tier-1 manifests
│   ├── lineage/{manifest_id}.json
│   └── search/{manifest_id}.json
├── locks/
│   ├── catalog.lock.json            # Distributed lock per domain
│   ├── lineage.lock.json
│   ├── executions.lock.json
│   └── search.lock.json
├── commits/
│   └── {domain}/
│       └── {commit_id}.json         # Optional domain-specific receipts (for example root tx)
├── snapshots/
│   ├── catalog/
│   │   └── v{version}/
│   │       ├── namespaces.parquet   # Tier-1 Parquet snapshots
│   │       ├── tables.parquet
│   │       └── columns.parquet
│   ├── lineage/
│   │   └── v{version}/
│   │       └── lineage_edges.parquet
│   └── search/
│       └── v{version}/
│           └── token_postings.parquet
├── ledger/
│   └── {domain}/
│       └── {event_id}.json          # Tier-2 append-only events
├── sequence/
│   └── {domain}.sequence.json       # Tier-2 monotonic ingest sequencing
├── quarantine/
│   └── {domain}/
│       └── {event_id}.json          # Tier-2 dead-letter / operator review
└── state/
    └── {domain}/
        └── snapshot_v{version}_{ulid}.parquet  # Tier-2 compacted state
```

Enrolled legacy roots also retain
`tenant={tenant}/workspace={workspace}/admin/catalog-storage-allocation.json`
in an **independent registry bucket**, never under the catalog bucket's failure
boundary. The on-demand provisioner owns that record and the local identity claim;
runtime only reads them. See [ADR-048](adr-048-independent-catalog-storage-identity.md).

### Path Conventions

1. **Tenant/Workspace Prefix**: `tenant={tenant}/workspace={workspace}/`
   - Self-documenting key=value format
   - Grep-friendly for debugging
   - Enables bucket policies per tenant

2. **Domain Separation**: Each domain (`catalog`, `lineage`, `executions`, `search`) has:
   - Its own visibility entrypoint (`pointer` for catalog/lineage/search, manifest for executions)
   - Its own lock file
   - Its own immutable state history
   - Its own snapshots/ledger/state directories

3. **Version Directories**: `v{version}/` for atomic visibility
   - Write all files to version directory
   - Update manifest only after all files written
   - Old versions retained for rollback

4. **Event IDs**: ULID-based for lexicographic ordering
   - Enables efficient range queries
   - Supports watermark-based compaction

5. **Tier-2 Sequence Positions**: Monotonic, ingest-assigned ordering
   - `sequence/{domain}.sequence.json` stores a per-domain counter updated via CAS
   - `EventWriter` assigns `sequence_position` in the ADR-004 envelope
   - Compactor advances `watermark_position` from `sequence_position` to avoid permanent drops from clock skew or out-of-order ULIDs

### Single Path Module

All paths MUST be constructed through `arco_core::CatalogPaths`:

```rust
use arco_core::{CatalogDomain, CatalogPaths};

assert_eq!(CatalogPaths::ROOT_MANIFEST, "manifests/root.manifest.json");
assert_eq!(
    CatalogPaths::ledger_event(CatalogDomain::Executions, "01ARZ3NDEK"),
    "ledger/executions/01ARZ3NDEK.json"
);
assert_eq!(
    CatalogPaths::sequence_counter(CatalogDomain::Executions),
    "sequence/executions.sequence.json"
);
```

### Path Validation Rules

1. No hardcoded path strings outside `paths` module
2. All paths are relative to tenant/workspace root
3. No path traversal (`..`) allowed
4. Domain names are lowercase alphanumeric only

## Consequences

### Positive
- Single source of truth for all paths
- Self-documenting layout (grep for `tenant=acme`)
- Easy bucket lifecycle rules (prefix-based)
- Clear domain isolation

### Negative
- Migration required from existing layouts
- Path module must be updated for new features
- Slightly longer paths than minimal

### Conformance

CI validates:
1. All writers use `paths` module functions
2. No hardcoded path strings in production code
3. Unit tests assert path format consistency
4. Integration tests verify actual writes match expected paths
