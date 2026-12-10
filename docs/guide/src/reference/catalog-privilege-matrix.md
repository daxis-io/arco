# Catalog Privilege Matrix

This page is the catalog product privilege contract. It names the operations
that code and tests must enforce. Compiled grants (the metastore ledger
replayed through the grant compiler) authorize catalog DDL, lineage writes,
and browser URL minting on the native API and the Unity Catalog facade; see
[Enforced catalog routes](#enforced-catalog-routes). Writer-backed grant
persistence, read and list filtering, audit, and domain-specific storage or
credential checks remain planned unless a row below states otherwise.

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
- `CREATE_CATALOG` and `CREATE_SCHEMA` exist only in the ADR-045 model library.
  Today's compiled permissions ignore grants that name them, and no route
  requires them yet.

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
| Catalog | create catalog | metastore admin (`CREATE_CATALOG` is not modeled) | Enforced on native and UC routes |
| Catalog | read/list | browse or ownership/inherited read | Partial: generic compiled grants support inheritance; route enforcement planned |
| Catalog | update/delete | owner or manage | Enforced on UC routes (the native API has no catalog update/delete) |
| Schema | create schema | catalog owner or manage (`CREATE_SCHEMA` is not modeled) | Enforced on native and UC routes |
| Schema | update/delete | `USE_CATALOG` plus schema owner or manage | Enforced on native (namespace delete) and UC routes |
| Schema | read/list | owner or inherited manage/read | Partial: generic compiled grants support inheritance; route enforcement planned |
| Table | create table | `USE_CATALOG`, `USE_SCHEMA`, and `CREATE_TABLE` on the parent schema (or schema owner) | Enforced on native and UC routes |
| Table | update/rename/drop | `USE_CATALOG`, `USE_SCHEMA`, and table owner or manage | Enforced on native and UC routes |
| Table | read metadata | select, browse, owner, or inherited read | Partial: generic compiled grants and UC permission adapter visibility exist |
| Table | write data/commit | modify or owner plus storage authorization | Planned |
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

## Enforced catalog routes

These routes evaluate the request scope's compiled permission view before any
state change or disclosure and return `403` when a requirement is unmet. The
view is compiled from the scope's metastore ledger, so an unavailable or stale
view also returns `403`.

Securables use these keys: the metastore is the scope's metastore ID, a
catalog is its name, a schema is `catalog.schema`, and a table is its stable
table ID. A native namespace `ns` is the schema `default.ns`. The compiled
hierarchy is flat, so a catalog grant does not imply privileges on its schemas
or tables. An owner holds `MANAGE`, and `MANAGE` implies every privilege on
the same object.

| Route | Requirement |
|---|---|
| Native `POST /api/v1/catalogs`, UC `POST /catalogs`, `applyCatalogDdl` create catalog | `MANAGE` on the metastore |
| Native `POST /api/v1/catalogs/{c}/schemas`, `POST /api/v1/namespaces`, UC `POST /schemas`, `applyCatalogDdl` create schema | `MANAGE` on the catalog |
| UC `PATCH`/`DELETE /catalogs/{c}` | `MANAGE` on the catalog |
| Native `DELETE /api/v1/namespaces/{ns}`, UC `PATCH`/`DELETE /schemas/{c.s}` | `USE_CATALOG` on the catalog and `MANAGE` on the schema |
| Native table registration (both paths), UC `POST /tables`, `applyCatalogDdl` register table | `USE_CATALOG`, `USE_SCHEMA`, and `CREATE_TABLE` on the schema |
| Native `PUT`/`DELETE /api/v1/namespaces/{ns}/tables/{t}`, UC `DELETE /tables/{c.s.t}`, `applyCatalogDdl` update/rename/drop table | `USE_CATALOG`, `USE_SCHEMA`, and `MANAGE` on the table |
| `POST /api/v1/lineage/edges`, metastore participants of `commitRootTransaction` | `MANAGE` on the metastore |
| `POST /api/v1/browser/urls` | `SELECT` on the metastore, because every mintable artifact is a workspace-wide snapshot |

A metastore administrator (`MANAGE` on the metastore) meets every DDL
requirement above. Catalog participants of `commitRootTransaction` require
what the matching `applyCatalogDdl` operation requires. When a table named by
an update or drop does not resolve, the request is authorized as a schema
update instead, so a not-found answer only reaches principals who could
manage the schema.

### Granting access

Grants are records in the scope's metastore ledger. To authorize a principal:

1. Record the principal as an active principal.
2. For anything other than the metastore, record the securable as a catalog
   object whose ID uses the keys above and whose owner is the owning
   principal. A grant only compiles onto a recorded securable.
3. Record a grant of the required privilege on that securable, or a `MANAGE`
   grant on the metastore for an administrator.

UC `PUT`/`DELETE /extensions/table-select-grants/{table_id}/{principal_id}`
lets a principal with `MANAGE` on a table grant or revoke `SELECT` on it.
Catalog objects created through the routes above do not yet record their
creator as owner, and group membership does not yet expand grants, so grant
to user principals directly.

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
| `credential.mint` | Table, Volume, External location, Managed root, Model version, governed path | Partial for UC table/path credential decisions over compiled authorization and published storage governance; provider token material, revocation metadata, volume/model vending, and full native product-contract parity remain planned |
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
