# Catalog

The catalog domain is Arco's file-native catalog and metastore for open lakehouse
table formats. It tracks table identity, schemas, locations, lineage, and
search-oriented metadata today. Delta Lake is the first-class managed table
format and the default for new registrations; Iceberg and plain Parquet are
explicit catalog surfaces with support levels tied to implemented Arco-native
state.

Its product boundary is native to Arco: UC-compatible APIs are adapters over
Arco-owned state, not the source of the architecture.

Arco already proves authoritative control-plane behavior for:

- catalogs, schemas, tables, and columns
- table-format contracts for Delta Lake, Iceberg, and plain Parquet
- lineage projections
- search projections derived from current catalog state
- the initial native metastore replay/projection kernel for stable-ID object
  folding and redacted generic metastore projection rows

Broader governance scope remains narrower than the highest-level architectural
framing sometimes implies. Grants, permissions, credentials, and policy-style
metadata now have contract and early kernel coverage, but they are not yet
production-backed through writer APIs, compiled authorization, credential
vending, compatibility routes, or system tables. Use
`docs/guide/src/reference/control-plane-scope.md` when describing
implementation status.

The broader catalog product contract is documented in:

- `docs/adr/adr-037-arco-catalog-product-surface.md`
- `docs/adr/adr-038-catalog-threat-model.md`
- `docs/adr/adr-039-catalog-consistency-model.md`
- `docs/guide/src/reference/catalog-privilege-matrix.md`
- `docs/guide/src/reference/catalog-api-contract.md`
- `docs/guide/src/reference/credential-vending-security.md`

## What the Catalog Stores

- Asset identity and namespace metadata.
- Schema and contract metadata.
- Lineage edges and traversal-friendly projections.
- Search indexes optimized for metadata discovery.
- Planned product domains for grants, storage governance, credentials, volumes,
  views, functions, models, governance attachments, and access audit.

## Storage Characteristics

- Immutable files and versioned snapshots.
- Manifest-driven discovery of latest readable state.
- Append-first operational signals with compaction to query-efficient tables.

## Initialization and Missing State

Catalog initialization records its progress in `manifests/bootstrap.json` within
the tenant/workspace scope. The record starts as `"provisioning"` before creating
catalog manifests and changes conditionally to `"initialized"` only after all
domain pointers and their referenced manifests can be read. A retry can finish
interrupted provisioning without resetting existing domain state.
While the record is still `"provisioning"`, missing scaffolding is treated as an
interrupted write. Deletion during that phase is indistinguishable from a crash;
the initialized-state recovery guarantee begins at the completion transition.

Once initialized, a missing or invalid root, domain pointer, or referenced manifest
causes a recovery error. Ordinary mutation requests do not recreate empty catalog
state. Repeated initialization validates the existing manifests without rewriting
their heads. This check does not scan the Parquet data referenced by those manifests.

Existing catalogs without a bootstrap record are validated before registration or
legacy migration. A canonical pointer cannot be replaced with an older compatibility
manifest when it is missing. Legacy catalogs must have all required domain state;
incomplete unmarked initialization requires explicit recovery when known bootstrap
objects remain. If a known domain pointer, compatibility manifest, initial manifest,
or executions manifest remains (including the `core`, `execution`, and `governance`
legacy aliases) but both the root and bootstrap record are missing,
initialization also fails. These are bounded exact-key checks; initialization does
not require prefix-list permission.
Do not delete the record to bypass a recovery error, and stop older writers before
upgrading: they do not enforce this record.

The record shares the catalog's storage failure boundary. If all known bootstrap
keys, including the record, are lost, or the prefix is replaced with an empty store,
this mechanism cannot distinguish that loss from a new workspace. Detecting that
case requires an independently retained expected storage identity; this
initialization guard does not supply one.

[ADR-048](../../../adr/adr-048-independent-catalog-storage-identity.md) proposes
the independent provisioning and restore contract for detecting complete prefix
loss. The [catalog enrollment commands](../reference/catalog-storage-enrollment.md)
provide initial allocation for one legacy catalog root; replacement remains unavailable.

## Query Model

- Clients bring their own query engine for published Parquet files.
- Browser-oriented read paths use scoped signed URL workflows.
- Catalog reads are designed to remain deterministic and auditable.

Catalog reads stay pointer-first. Manifest-selected Parquet artifacts are
derived read models, not the commit point for control-plane truth.

## Security and Isolation

- Tenant/workspace scoped paths are mandatory.
- Browser URLs for workspace-wide `catalog`, `lineage` and `search` snapshots
  require metastore `SELECT` before path validation. Metastore `MANAGE` currently
  implies `SELECT`, but will no longer do so under ADR-045 section 10.4.
  Execution snapshots retain workspace-level access.
- Existence-privacy posture is defined in ADRs and can be tightened without redesigning the storage model.
- Future grants, credential vending, governed paths, and sensitive system tables
  must deny by default, redact by schema, and audit allow and deny decisions.

## Canonical References

- `docs/adr/adr-001-parquet-metadata.md`
- `docs/adr/adr-005-storage-layout.md`
- `docs/adr/adr-018-tier1-write-path.md`
- `docs/adr/adr-019-existence-privacy.md`
