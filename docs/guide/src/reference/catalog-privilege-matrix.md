# Catalog Privilege Matrix

This page is the catalog product privilege contract. It names the operations
that code and tests must enforce. The first compiled grants subsystem exists
for generic securable fixtures and UC permission adapter responses. Full
writer-backed grant persistence, route-wide enforcement, audit, and
domain-specific storage or credential checks remain planned unless a row below
states otherwise.

## Principles

- Stable object IDs, qualified by securable type, are enforcement keys. A grant
  applies only to the securable whose type and ID it names, and to that
  securable's descendants. A parent reference resolves over the typed chain
  (metastore, catalog, schema, table), so an ID shared by securables of
  different types never makes a parent ambiguous.
- Names are mutable lookup aliases.
- Deny by default for unknown principals, unknown objects, stale compiled
  permissions, ambiguous paths, and credential-provider failures.
- Owner semantics, grant option, inherited grants, and group revision have
  focused generic compiler tests. Admin override behavior must be tested before
  any domain is marked `Implemented`.
- The routes require `CREATE_CATALOG` and `CREATE_SCHEMA`, but today's compiled
  permissions ignore grants that name them. Until they are read, metastore
  `MANAGE` is what allows creating a catalog, and `MANAGE` on the catalog or the
  metastore is what allows creating a schema. No HTTP route issues these grants.
  The metastore ledger and the bootstrap's starter grants accept them, without
  an error and without an effect.
- Creating an object gives its creator no `MANAGE` on it. They get it when a
  metastore ledger record names them as owner, or through a grant.
- A grant on a catalog, schema or table is on its stable ID (ADR-054). It stays
  with the object through a rename, and ends with it: an object that is created
  again, or that takes the name later, starts without grants. A rename still
  needs the right to create the new name.
- A route resolves each name to an ID once per request and decides on that ID.
  The commit applies only to the same catalog and schema. If another object got
  the name since, the change is refused: `412` on the native and transaction
  routes, `409` on the UC and Iceberg routes.
- A catalog or schema name that leads to no object is covered by metastore
  `MANAGE` only. Everyone else gets the same refusal as for an object that they
  hold no grant on.
- Grants that were recorded on a catalog name or on `catalog.schema` match
  nothing and are not converted. See
  [granting again by ID](./catalog-authorization-operations.md#grants-recorded-on-a-catalog-or-schema-name).

## Securable Hierarchy

Privilege inheritance follows this hierarchy unless a later ADR explicitly
changes it:

```text
metastore
  catalog
    schema
      table | view | volume | function | registered model
        model version
  storage credential
    external location | managed root
  service credential
    external service connection
  share | provider | recipient | data product | business domain
```

Path-scoped requests also require storage-governance evidence. A catalog
permission alone is not sufficient to mint credentials or authorize raw path
access.

## Matrix

| Object | Operation | Required Privilege | Status |
|---|---|---|---|
| Catalog | create catalog | metastore admin or catalog create | Enforced on the native, transaction and UC routes |
| Catalog | read/list | browse or ownership/inherited read | Partial: names are listed to every principal of the workspace; UC shows `properties` and `storage_root` only with `MANAGE` |
| Catalog | update/delete | owner or manage; a `storage_root` also needs metastore `MANAGE`, and a rename to another name needs the right to create a catalog | Enforced on the UC routes, the only ones with these operations, and bound to the authorized catalog ID |
| Table | update/drop | `USE_CATALOG`, `USE_SCHEMA`, and `MANAGE` on the table; an absent table needs `MANAGE` on its schema | Enforced on native update/drop and UC delete, before any durable effect. The commit applies only to the authorized table ID, and refuses a table replaced since. A keyed `control/v1` replay, on the native, UC and Iceberg routes, is authorized on the table and the schema its receipt recorded. A receipt from before the scope's format marker does not name its caller and answers only a metastore administrator |
| Schema | create schema | catalog owner or schema create on parent catalog | Enforced on the native, transaction, UC and Iceberg routes, and bound to the authorized catalog ID |
| Schema | update/delete | `USE_CATALOG` and `MANAGE` on the schema; a `storage_root` also needs metastore `MANAGE`, and a rename to another name needs the right to create a schema in the catalog | Enforced on the native, UC and Iceberg routes, and bound to the authorized catalog and schema IDs |
| Schema | read/list | owner or inherited read | Partial: as for catalogs |
| Table | rename | the table update grants, and `CREATE_TABLE` on the schema | Enforced on the transaction and Iceberg routes, bound to the authorized table ID |
| Table | change location | none | Refused: a location is fixed at registration |
| Table | register over another table's files | none | Refused for every principal, whatever it holds |
| Table | create table | `USE_CATALOG` and `USE_SCHEMA` on the parent, plus `CREATE_TABLE` on the schema (metastore admin satisfies) | Enforced on native `/namespaces/{ns}/tables`, native `/catalogs/{c}/schemas/{s}/tables` and UC `POST /tables`, before any durable effect, and bound to the authorized catalog and schema IDs |
| Browser snapshot | Mint URLs for `catalog`, `lineage`, `search` | Metastore `SELECT` | Enforced before path validation. Metastore `MANAGE` satisfies the current compiler. ADR-045 section 10.4 will require explicit `SELECT` for administrators too. |
| Browser snapshot | Mint URLs for `executions` | Workspace access | Enforced by workspace scoping and the manifest allowlist |
| Table | read metadata, point read and listing | Visible when `BROWSE` on the metastore or catalog, or `USE_CATALOG` and `USE_SCHEMA` plus `SELECT`, `MODIFY` or `MANAGE` on the table (ADR-045 section 10.1). A hidden table answers the same `404` as a missing one. | Enforced on native and UC table point reads and listings. Governed discovery keeps its existing `BROWSE` or `SELECT` predicate in this slice. |
| Table | write data/commit | `USE_CATALOG`, `USE_SCHEMA` and `MODIFY` on the table | Enforced on Iceberg commits and on Delta stage, commit and preview backfill, before the answer depends on the table. For a table ID that no longer exists `MODIFY` on it is enough to be told so; storage authorization planned |
| View | create/read/update/delete | table-like privileges on parent schema and referenced objects | Planned |
| Volume | create/read/write/delete | volume create/read/write/manage plus storage authorization | Planned |
| Storage credential | create/update/delete | metastore admin or credential manage | Partial for Arco-native `/storage-credentials` create/list/get metadata adapter; native privilege contract, provider secret integration, update/delete, and system-table exposure remain planned |
| Service credential | create/update/delete | metastore admin or service credential manage | Planned |
| External location | create/update/delete | credential use plus external location manage | Partial for `/external-locations` create/list/get adapter over scoped metastore storage-governance validation; update/delete, broader binding lifecycle, and native privilege contract remain planned |
| External service connection | create/update/delete | service credential use plus connection manage | Planned |
| Managed root | create/update/delete | metastore admin or storage manage | Planned |
| Function | create/read/execute/delete | function create, execute, manage | Planned |
| Registered model | create/read/update/delete | model create, read, manage | Planned |
| Model version | create/read/finalize/delete | model manage plus artifact storage authorization | Planned |
| Governance attachment | attach/detach/list | object manage or governance attach privilege | Planned |
| Share | create/read/update/delete | metastore admin, share manage, or owner | Planned |
| Provider / recipient | create/read/update/delete | metastore admin, sharing manage, or owner | Planned |
| Data product / business domain | create/read/update/delete | governance manage, domain owner, or metastore admin | Planned |

Arco does not host SQL system tables. An integrating engine owns its table
names and query authorization over artifacts Arco permits it to read.

## Canonical Operation Keys

Tests generated from this document should use the operation keys below. Adding
or renaming a key is a product-contract change.

| Operation key | Applies to | Required checks |
|---|---|---|
| `catalog.create` | Catalog | metastore-scoped actor, idempotency, audit, deny hidden parents |
| `catalog.read` | Catalog, Schema, Table, View, Volume, Function, Model | object ID authorization, hidden-object existence privacy, redacted fields |
| `catalog.list` | Catalog, Schema, Table, View, Volume, Function, Model | paginated result, deterministic order, hidden-object filtering, no count leakage |
| `catalog.update` | Catalog, Schema, Table, View, Volume, Function, Model | owner/manage privilege, ETag or generation where stale writes matter, field-mask validation |
| `catalog.delete` | Catalog, Schema, Table, View, Volume, Function, Model | owner/manage privilege, tombstone semantics, deny stale preconditions |
| `data.read` | Table, View, Volume, Model version | object privilege plus storage binding, credential scope subset, audit allow and deny |
| `data.write` | Table, Volume, Model version | modify/write privilege plus storage binding, credential scope subset, idempotency where applicable |
| `grant.read` | Any securable | Partial: UC adapter can expose compiled assignment rows; manage/grant visibility and redacted ordinary-principal views remain planned |
| `grant.update` | Any securable | Planned: UC `PATCH /permissions` remains unsupported until writer-backed persistence, grant option enforcement, and audit exist |
| `credential.metadata.create` | Storage credential, service credential | metastore/admin or manage privilege, secret material separated from safe metadata, request ID, audit allow and deny |
| `credential.metadata.read` | Storage credential, service credential | manage/use visibility, redacted secret handles, hidden-object existence privacy, audit for sensitive reads |
| `credential.metadata.list` | Storage credential, service credential | paginated result, workspace/metastore scope, hidden-object filtering, no secret or handle leakage |
| `credential.metadata.update` | Storage credential, service credential | manage privilege, field-mask validation, ETag or generation where stale writes matter, audit allow and deny |
| `credential.metadata.delete` | Storage credential, service credential | manage privilege, tombstone semantics, dependent-location safety checks, audit allow and deny |
| `storage.location.create` | External location, managed root | credential use/manage privilege, canonical path ownership, overlap rejection, workspace binding, audit allow and deny |
| `storage.location.read` | External location, managed root | location read/manage privilege, redacted credential references, hidden-path existence privacy |
| `storage.location.list` | External location, managed root | paginated result, deterministic order, workspace filter, no hidden-path or overlap-detail leakage |
| `storage.location.update` | External location, managed root | location manage privilege, path recanonicalization, overlap checks, ETag or generation where stale writes matter |
| `storage.location.delete` | External location, managed root | location manage privilege, tombstone semantics, dependent-object safety checks, audit allow and deny |
| `service.connection.manage` | External service connection | service credential use plus connection manage privilege, redacted endpoint/secret metadata, audit allow and deny |
| `governance.attachment.list` | Governance attachment | object read/manage or governance visibility privilege, redacted policy payloads, no hidden-object leakage |
| `governance.attachment.update` | Governance attachment | object manage or governance attach privilege, typed attachment validation, no implicit policy enforcement |
| `credential.mint` | Table, Volume, External location, Managed root, Model version, governed path | Partial for UC table/path decisions over compiled authorization and published storage governance. Opt-in AWS S3 sessions are available for an exactly bound external table with `SELECT`. General provider tokens, revocation metadata, and volume/model vending remain planned |
| `admin.explain_access` | Any securable | safe deny reason, grant evidence visibility, no hidden policy payloads |
| `sharing.manage` | Share, provider, recipient | stable sharing object ID, owner/admin privilege, redacted recipient/provider metadata, audit allow and deny |
| `governance.domain.manage` | Data product, business domain, glossary/domain metadata | stable domain ID, owner/governance privilege, controlled vocabulary checks, no hidden policy payloads |

## Required Deny Reasons

Authorization tests should assert stable deny reasons instead of matching free
text. The initial reason-code set is:

- `unknown_principal`
- `unknown_object`
- `permission_denied`
- `stale_permissions`
- `stale_projection`
- `ambiguous_path`
- `path_not_governed`
- `credential_provider_failed`
- `credential_scope_denied`
- `redacted`

## Test Requirements

Each implemented row needs tests for direct grants, inherited grants, owner
grants, group membership revision, rename stability, revoke behavior, deny
reason, audit event, and redacted response shape.
