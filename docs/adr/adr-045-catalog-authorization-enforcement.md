# ADR-045: Catalog Authorization Enforcement

## Status

Proposed

This ADR is the design record. It does not claim that any part of it is
implemented. The phased implementation plan is
[Catalog authorization groundwork](../plans/2026-11-29-catalog-authorization-groundwork.md).

It refines the catalog threat model in
[ADR-038](adr-038-catalog-threat-model.md). It implements the catalog side of
contracts 1, 2, 3 and 7 in
[ADR-044](adr-044-tenant-level-identity-authority.md). It relies on the commit
semantics in [ADR-043](adr-043-s3-state-token-authority.md) and keeps the
existence-privacy goal of [ADR-019](adr-019-existence-privacy.md).

All current-state citations are against `main` at `28fb1fd2` unless a PR head
is named. PR heads are written `<sha>:<path>:<line>`.

## Context

### What exists

- **A grant compiler.** It compiles owner rows and direct and inherited grant
  rows into an indexed view
  (`crates/arco-catalog/src/authz/compiler.rs:201-279`). Lookups are indexed by
  principal, object ID and object type
  (`crates/arco-catalog/src/authz/compiler.rs:170-193`). Owner rows are
  `MANAGE` with grant option
  (`crates/arco-catalog/src/authz/compiler.rs:281-295`). `MANAGE` implies every
  privilege on the same object
  (`crates/arco-catalog/src/authz/privileges.rs:60-62`). Only active principals
  that are not external subjects compile
  (`crates/arco-catalog/src/authz/compiler.rs:297-302`).
- **One production permission source.** The full server wires
  `MetastorePermissionSource` (`crates/arco-api/src/server.rs:218`). It replays
  the workspace metastore ledger and caches the compiled view by ledger
  watermark (`crates/arco-uc/src/permissions.rs:125-171`).
- **Stable object IDs.** Both catalog authorities assign UUIDv7 IDs to
  catalogs, schemas and tables. The legacy authority does this in
  `crates/arco-catalog/src/writer.rs:145-149,172-174,257-259`. `control/v1` does
  it in `crates/arco-catalog/src/catalog_authority.rs:626-665`. This follows
  ADR-002 (`docs/adr/adr-002-id-strategy.md:20-27`).
- **Grant records with typed targets.** A grant carries `object_id`,
  `object_type` and an optional tenant identity cut
  (`crates/arco-catalog/src/metastore/events.rs:87-122`).
- **A single control/v1 mutation choke point.**
  `ControlCatalogAuthority::execute` loads the idempotency receipt, then calls
  `apply_command` inside the same state-store transaction
  (`crates/arco-catalog/src/catalog_authority.rs:5047-5088`). `execute_v2` does
  the same (`crates/arco-catalog/src/catalog_authority.rs:5124-5180`). A
  commit is one head CAS. On a conflict the retry layer re-reads authority and
  re-evaluates every precondition (`docs/adr/adr-043-s3-state-token-authority.md:54-59`).
- **The legacy authority is the default.** Every root without a binding
  resolves to the legacy authority
  (`crates/arco-catalog/src/catalog_authority.rs:580-589`). The legacy writer
  resolves names under a distributed lock. For example, drop acquires the lock
  at `crates/arco-catalog/src/writer.rs:6756` and resolves the table at
  `crates/arco-catalog/src/writer.rs:6791`.
- **Some guarded routes.** Managed Delta writes require table `MODIFY`
  (`crates/arco-api/src/routes/delta.rs:375-389`). Managed Delta creation
  requires schema `CREATE_TABLE` (`crates/arco-api/src/routes/delta.rs:391-405`).
  UC table creation requires schema `CREATE_TABLE`
  (`crates/arco-uc/src/routes/tables.rs:377-385`). Storage-governance routes
  have their own guards, for example
  `crates/arco-uc/src/routes/external_locations.rs:368`.

### Foundational gaps

Cross-protocol reviews of the held PRs #508 and #509 confirmed these gaps
against the code.

| ID | Gap | Evidence |
|---|---|---|
| G1 | **No supported provisioning.** No production code emits `PrincipalUpserted` or `CatalogObjectUpserted`. The only production grant writer is the UC table `SELECT` extension. It requires table `MANAGE`, rejects `control/v1` roots, and records UUIDv7 grant IDs. UC `PATCH /permissions` is unsupported. Root-transaction metastore participants return 501. Nothing bootstraps the first administrator. Catalog, schema and table creates record no owner. | Event variants `crates/arco-catalog/src/metastore/events.rs:255-276`; the only non-test emitter is `crates/arco-uc/src/routes/permissions.rs:166-172`; extension `crates/arco-uc/src/routes/permissions.rs:104-178,119-123,229`; PATCH `crates/arco-uc/src/routes/permissions.rs:392-397`; root members `crates/arco-api/src/control_plane_transactions.rs:557-559`; ownerless records `crates/arco-catalog/src/catalog_authority.rs:626-665`, `crates/arco-catalog/src/parquet_util.rs:43-104` |
| G2 | **Enforcement lives in HTTP adapters only.** gRPC `ApplyCatalogDdl` and `CommitRootTransaction` authenticate and rate-limit the caller, then call the transaction service. For legacy roots, that service runs DDL with actor `api:{tenant}` and checks no object privilege. It rejects `control/v1` roots. | `crates/arco-api/src/grpc_transactions.rs:277-307,409-440`; `crates/arco-api/src/control_plane_transactions.rs:98-118,930-937,3705-3795,2111-2128`; listener `crates/arco-api/src/server.rs:1254-1260` |
| G3 | **Authorize by ID, mutate by name.** The writer API and `FrozenCommand` take names, not IDs. Adapters that authorize a resolved ID then mutate by name are open to a concurrent replacement. Iceberg register-overwrite is a by-name drop followed by a separate register. Iceberg create compensates with a by-name drop. #509's absent-name fallback authorizes at the schema. #509's pre-checks also run before the receipt is replayed, so a completed drop or rename can return 403 on retry. | `crates/arco-catalog/src/catalog_authority.rs:977-1036,3320-3418`; Iceberg `crates/arco-iceberg/src/routes/tables.rs:353,383,401,1206-1212`; `185c8d1a:crates/arco-api/src/routes/catalog_authz.rs:64-84`; `cb0fad2c:crates/arco-iceberg/src/routes/tables.rs:951-971` |
| G4 | **Name-keyed containers and untyped matching.** Catalog grants are keyed by name and schema grants by `catalog.schema`, so they survive rename and attach to a replacement object. The compiler keys securables by bare `object_id` and matches grants without comparing types. A catalog object whose ID equals the metastore ID suppresses the synthesized metastore securable. In the pilot, the metastore ID is the workspace ID. | `crates/arco-api/src/routes/delta.rs:395`; `crates/arco-uc/src/routes/tables.rs:380`; `185c8d1a:crates/arco-uc/src/catalog_access.rs:61-110`; `crates/arco-catalog/src/authz/compiler.rs:211-215,304-311`; `crates/arco-uc/src/permissions.rs:212-232`; `crates/arco-core/src/control_plane_scope.rs:49-56` |
| G5 | **Empty group membership in production.** The production source compiles with an identity snapshot that has no memberships, so group grants authorize nobody. The tenant identity store and cross-root probes are test-only. Active grants that carry an identity cut are rejected. | `crates/arco-uc/src/permissions.rs:256-260,197-203`; `crates/arco-catalog/src/authz/mod.rs:8-9`; `crates/arco-catalog/src/state_store.rs:30-31` |
| G6 | **The Flow worker smoke flow has no identity.** It sends tenant and workspace headers only, with no bearer token. It creates a catalog, schema and table per run, then stages Delta commits that require table `MODIFY`. Nothing grants that privilege. It writes the Parquet object before the DDL. | `crates/arco-api/src/bin/arco_flow_worker.rs:230-256,288-337,705-725`; `crates/arco-api/src/routes/delta.rs:375-389` |
| G7 | **Inconsistent behavior across protocols.** #508 applies `USE_CATALOG` and `USE_SCHEMA` on discovery routes only and returns 403 for missing objects, which breaks engine existence probes. #509 leaves metadata reads and listings open. UC `GET /tables` returns storage locations to any authenticated caller. | `cb0fad2c:crates/arco-iceberg/src/routes/authz.rs:44-67`; `cb0fad2c:crates/arco-iceberg/src/routes/tables.rs:134,501`; `crates/arco-uc/src/routes/tables.rs:139,245`; native reads `crates/arco-api/src/routes/tables.rs:268,357` |

### What the held PRs showed

Both PRs evaluate the existing compiler and add no second grant authority.
Both PRs also put the check in the adapter. That placement causes G2 and G3,
and it duplicates the view-admission rule. #509 has the rule in
`185c8d1a:crates/arco-uc/src/permissions.rs:88-123`. #508 has its own copy in
`cb0fad2c:crates/arco-api/src/server.rs:445-461`. Because neither PR has a
provisioning path (G1), every newly guarded route denies every principal after
deployment, unless an operator has seeded ledger events by hand. #508's end-to-end test has to append the table's catalog-object
record by hand before the creator can load the table
(`cb0fad2c:crates/arco-api/src/server.rs:604`).

## Decision

### 1. One enforcement boundary at the mutation services

Authorization is evaluated by the service that executes the operation, inside
the same transaction or lock that reads the target. Protocol adapters only
translate requests.

- **`CatalogCaller`** (new, `arco-catalog`): a verified principal ID, the
  request scope and the request ID. Adapters build it from the verified request
  context. Outside dev posture the principal comes only from the token. In dev
  posture it may come from headers
  (`crates/arco-api/src/context.rs:72-90`). A request without a principal has
  no caller and is denied before any state is read.
- **`CatalogAuthorizer`** (new, `arco-catalog::authz`): it owns the admitted
  permission view and the single requirement model. The view-admission rule
  from #509 moves here, and #508's duplicate is deleted. The requirement model
  is `catalog_access` from #509, moved from `arco-uc` into `arco-catalog` with
  ID-based securables.
- **Where it runs.**
  - *`control/v1` DDL*: inside `execute` and `execute_v2`, after the receipt
    lookup and before `apply_command`
    (`crates/arco-catalog/src/catalog_authority.rs:5077-5087,5168-5177`). The
    boundary resolves the command's target chain in the same transaction, using
    the existing resolvers
    (`crates/arco-catalog/src/catalog_authority.rs:4278-4308`). A commit
    conflict re-runs resolution and authorization, as ADR-043 already requires
    for every precondition.
  - *Legacy DDL*: inside the `CatalogWriter` operation, under its lock, after
    the name resolves. The same applies when the legacy transaction service
    calls the writer (`crates/arco-api/src/control_plane_transactions.rs:3705-3795`).
    The HTTP and gRPC transaction endpoints are therefore covered by
    construction.
  - *ID-addressed services*: Iceberg and Delta commit coordination, credential
    vending, browser URL minting and lineage writes are already addressed by
    stable table ID or by metastore scope. They call
    `CatalogAuthorizer::authorize` before their own commit or mint. They never
    evaluate grants themselves.
- **No unauthenticated production writer.** Production constructors of
  `CatalogAuthority` and the transaction service require an authorizer. DDL
  without a caller fails with `unauthenticated_principal`. An allow-all
  authorizer exists only behind `cfg(any(test, feature = "test-utils"))`.
- **Adapters own protocol mapping.** They map typed denials and not-found
  outcomes to HTTP, gRPC, UC or Iceberg errors under section 9. They do not
  pre-resolve names in order to authorize.

### 2. Securable identity

- A securable is a typed reference, `SecurableRef { type, id }`.
  `SecurableType` covers `Metastore`, `Catalog`, `Schema` and `Table`, plus the
  existing `ExternalLocation`, `ManagedRoot` and `StorageCredential`. The enum
  is non-exhaustive. Two references are equal only when both the type and the
  ID are equal.
- The metastore ID is `ControlPlaneScope::metastore_id()`. The ID of a
  catalog, schema or table is its authority record ID (section "What exists").
- The chain is metastore, then catalog, then schema, then table. It is built
  from `schema.catalog_id` and `table.schema_id`.
- **Grants name typed IDs, never names.** The grant API resolves a name to an
  ID when the grant is admitted (section 6). The compiler matches a grant only
  when both type and ID match, which is the rule in open PR #481. The
  metastore securable is always synthesized from the scope. A catalog-object
  record can never stand in for it, which closes the suppression in
  `crates/arco-uc/src/permissions.rs:212-232`.
- **Names are aliases.** A rename keeps the ID and its grants. A drop ends the
  ID. A re-create gets a new ID and inherits nothing.
- **The implicit native `default` catalog.** Legacy schemas can have no catalog
  (`crates/arco-catalog/src/writer.rs:149`). Native registration also falls
  back to a catalog-less path when there is no `default` catalog
  (`crates/arco-catalog/src/catalog_authority.rs:3231-3248`). Before
  enforcement starts, migration creates a real `default` catalog record
  through the existing `ensure_default_catalog_locked_with_result`
  (`crates/arco-catalog/src/writer.rs:3191`). While that record is missing, a
  catalog-less namespace satisfies only metastore-level requirements.

### 3. Privilege evaluation

- **Grant index.** Grants are compiled from the metastore ledger at a
  watermark, as today. The index is keyed by effective principal and
  `SecurableRef`.
- **Hierarchy and ownership come from the authority.** The compiler no longer
  enumerates catalog, schema and table securables from metastore catalog-object
  records. Production never writes those records (G1). At decision time the
  boundary supplies the chain and each element's owner from the authority
  records it just read.
- **Decision rule.** A principal holds privilege `p` on securable `s` when, for
  some element `e` of `s`'s chain, either
  - the principal owns `e`, which gives `MANAGE` with grant option, or
  - the index holds a grant on `e` whose privilege implies `p`.

  Grants and ownership therefore both inherit downward. The privilege matrix
  already states this
  (`docs/guide/src/reference/catalog-privilege-matrix.md:22-36`). The current
  production compile is flat (`crates/arco-uc/src/permissions.rs:182-187`).
  The choice between them is open question OQ-2.
- **Usage gates are requirements on the parent.** `USE_CATALOG` is required on
  the catalog and `USE_SCHEMA` on the schema, evaluated with the same chain
  rule. A `USE_SCHEMA` grant on a catalog therefore covers its schemas, as in
  UC. Holding `USE_CATALOG` never satisfies `USE_SCHEMA`, because only
  `MANAGE` implies other privileges.
- **Metastore admin.** `MANAGE` on `METASTORE` is the root of every chain. It
  therefore satisfies every DDL, grant and read requirement in the metastore.
- **Cost.** Each requirement costs at most four indexed lookups. Listings
  share the chain prefix. Compilation is O(grants × group expansion), not
  O(securables × grants).
- **Unchanged parts.** `CompiledPermissionRow` stays in use for grant rows, so
  `GET /permissions` and `explain` keep their shape. External locations,
  managed roots and storage credentials keep their metastore-ledger records and
  owners (`crates/arco-uc/src/permissions.rs:233-254`).

The requirement each operation must meet is the same on every protocol:

| Operation | All of these are required |
|---|---|
| Create catalog | `CREATE_CATALOG` on the metastore (OQ-4). Until that privilege exists, metastore `MANAGE`. |
| Update, rename or delete a catalog; transfer its owner | `MANAGE` on the catalog |
| Create schema | `USE_CATALOG` and `CREATE_SCHEMA` on the catalog (OQ-4). Until that privilege exists, catalog `MANAGE`. |
| Update, rename or delete a schema | `USE_CATALOG` on the catalog and `MANAGE` on the schema |
| Create or register a table | `USE_CATALOG`, `USE_SCHEMA` and `CREATE_TABLE` on the schema |
| Update, rename or drop a table | `USE_CATALOG`, `USE_SCHEMA` and `MANAGE` on the table |
| Register with overwrite (replace) | the create-table requirements and `MANAGE` on the replaced table |
| Commit table data or metadata (Delta, Iceberg) | `USE_CATALOG`, `USE_SCHEMA` and `MODIFY` on the table |
| Load full table metadata, or any response with storage locations | `USE_CATALOG`, `USE_SCHEMA` and `SELECT` or `MODIFY` on the table |
| Get table metadata without storage fields | `USE_CATALOG`, `USE_SCHEMA` and one of `BROWSE`, `SELECT`, `MODIFY` or `MANAGE` on the table |
| List tables, schemas or catalogs | the usage gates on the parent, then a per-item filter. A catalog is listed when the caller holds any privilege on it. A schema is listed when the caller holds `USE_CATALOG` and any privilege on the schema. A table is listed by the get rule. |
| Vend read or write credentials | the load or commit requirement, plus the existing storage-governance evidence (`docs/guide/src/reference/catalog-privilege-matrix.md:38-40`). The provider receives the strongest decision the caller holds. |
| Read or patch permissions | `MANAGE` on the securable |
| Workspace snapshot artifacts | `SELECT` on the metastore, as in #509 |
| Storage governance | unchanged: metastore `MANAGE` |

### 4. Ownership on create, on every protocol

- Every create records `owner_principal_id = caller.principal_id` on the new
  object. This covers:
  - native catalog, schema, namespace and table routes
    (`crates/arco-api/src/routes/catalogs.rs:348,644,916`,
    `crates/arco-api/src/routes/namespaces.rs:96`,
    `crates/arco-api/src/routes/tables.rs:160`);
  - UC creates (`crates/arco-uc/src/routes/catalogs.rs:263`,
    `crates/arco-uc/src/routes/schemas.rs:271`,
    `crates/arco-uc/src/routes/tables.rs:328`);
  - Iceberg create and register
    (`crates/arco-iceberg/src/routes/tables.rs:223,1131`);
  - managed Delta ensure, which already requires the intent owner to be the
    principal (`crates/arco-api/src/routes/delta.rs:169-173`);
  - legacy transaction DDL.
- The owner is written in the same `control/v1` transaction, or in the same
  locked legacy snapshot publication, as the object. No ownerless object is
  ever visible, and nothing is dual-written to the metastore ledger.
- **Record formats.**
  - `control/v1` records reject unknown fields
    (`crates/arco-catalog/src/catalog_authority.rs:624-666`), so they move to
    V2 records with an owner. V1 records decode as unowned.
  - The legacy Parquet records (`crates/arco-catalog/src/parquet_util.rs:43-104`)
    gain a nullable `owner_principal_id` column. ADR-006 permits additive
    nullable columns (`docs/adr/adr-006-schema-evolution.md:23`).
- **Unowned objects.** Only grants and inherited ownership apply to an unowned
  object. The metastore admin can therefore always act on it.
- **Ownership transfer.** It uses the UC update routes with `owner`. It
  requires `MANAGE`, and the new owner must be an active principal.
- **Audit actor.** The principal ID replaces the `api` and `api:{tenant}`
  actors (`crates/arco-catalog/src/catalog_authority.rs:3556`,
  `crates/arco-api/src/routes/catalogs.rs:452`,
  `crates/arco-api/src/control_plane_transactions.rs:2116-2119`).

### 5. Bootstrap (ADR-044 contract 7)

- **Surface.** Bootstrap is an operator command in the server binary:
  `arco-api bootstrap-metastore --tenant T --workspace W --principal P --kind user|service_principal`.
  It uses the server's storage configuration and opens no listener. A
  declarative file of `(tenant, workspace, principal)` entries drives the same
  code for automation.
- **Explicitly rejected.** There is no HTTP bootstrap route, no lazy bootstrap
  from an environment variable, no first-caller administrator and no
  allow-all default.
- **Effects.** Bootstrap writes three things to the metastore root:
  1. `PrincipalUpserted(P)`, only when P is absent. If P exists but is not
     active, bootstrap refuses and does not reactivate it.
  2. `GrantUpserted` of `MANAGE` with grant option on `METASTORE/<metastore_id>`.
     The grant ID is deterministic: `bootstrap:` followed by a digest of tenant,
     metastore and principal.
  3. A bootstrap receipt at a fixed key, written with a `DoesNotExist`
     precondition.

  It then republishes the derived storage-governance projection, as the
  existing grant writer does (`crates/arco-uc/src/routes/permissions.rs:176`).
- **Idempotent and crash-safe.**
  1. Bootstrap writes a `prepared` receipt.
  2. It replays the ledger and appends only the missing events. Their IDs are
     deterministic.
  3. It overwrites the receipt to `committed` with a conditional write.

  A re-run with the same principal finishes or reports. A re-run with another
  principal refuses with `bootstrap_principal_mismatch`. Concurrent runs
  serialize on the receipt write and on ledger sequence reservation
  (`crates/arco-catalog/src/metastore/ledger.rs:74-160`).
- **Identity evidence.** The production tenant identity authority does not
  exist yet (G5). Until it does, the receipt records evidence kind
  `metastore_compat`, and the grant carries no identity cut, which is what the
  workspace compiler accepts (`crates/arco-uc/src/permissions.rs:197-203`).
  Once the authority exists, bootstrap validates P at a named identity cut and
  records it as a `GrantIdentityCut`
  (`crates/arco-catalog/src/metastore/events.rs:87-97`).
- **Recovery** (ADR-044 contract 5). `--recover` writes the next receipt
  generation for a new principal. It proceeds only when the recorded principal
  is disabled or deleted, and it records an audit event.
- **No administrator.** If a scope has no active metastore `MANAGE` holder,
  every mutation is denied. Clients receive the ordinary denial. Logs and
  metrics carry the internal reason `no_metastore_admin`.

### 6. Principals and grant administration

- **Principals (compatibility).**
  - `PUT /api/v1/principals/{principal_id}` upserts a user, service principal
    or workload as a `PrincipalUpserted` event
    (`crates/arco-catalog/src/metastore/events.rs:66-83`). A lifecycle
    `PATCH` disables it. Both require metastore `MANAGE`.
  - Principal IDs are token subjects and are never recycled (ADR-044
    contract 4).
  - ADR-044 already treats these records as compatibility data that its
    migration maps to tenant principals. This API is therefore not a second
    identity authority. When the tenant identity authority ships, this route
    becomes a read-through or is removed.
  - Group principals are rejected until section 8 is met.
- **Grants (UC-compatible).**
  - `GET /permissions/{securable_type}/{full_name}` and `PATCH` with
    `{"changes":[{"principal":"…","add":["SELECT"],"remove":["MODIFY"]}]}`
    for `metastore`, `catalog`, `schema` and `table`. Arco's extra response
    fields are kept (`crates/arco-uc/src/routes/permissions.rs:96-100`).
  - *Privileges*: the modeled set
    (`crates/arco-catalog/src/authz/privileges.rs:8-35`), restricted per type.
    Unmodeled UC names return 400 `privilege_not_modeled`. Modeled names on the
    wrong type return 400 `privilege_not_applicable`.
  - *Authorization*: `MANAGE` on the securable, including `MANAGE` inherited
    through ownership. Grant-option delegation is stored but not honored in
    this groundwork.
  - *Writes*: one `GrantUpserted` per principal and privilege change. The grant
    ID is a digest of metastore, type, ID, principal and privilege, so retries
    and concurrent identical requests converge. A removal writes `Deleted`
    under the same ID. A multi-change PATCH is not atomic, but a retry
    converges.
  - *Grantee*: must be an active principal that is not a group, at the ledger
    state the append is based on. Once the identity authority exists, the
    grantee is validated at a recorded identity cut (ADR-044 contract 3).
  - The API works for both catalog authorities. Today's extension rejects
    `control/v1` (`crates/arco-uc/src/routes/permissions.rs:119-123`).
- **One write path.**
  - The table `SELECT` extension
    (`crates/arco-uc/src/routes/permissions.rs:48-51`) becomes an alias over
    the grant service and is deprecated.
  - Root-transaction metastore participants keep returning 501 until they call
    the same service.

### 7. Expected-identity preconditions and replay-safe idempotency

- **Resolve, authorize and mutate in one unit.** The boundary resolves the
  named target, authorizes the resolved chain and applies the mutation in one
  `control/v1` transaction or under one legacy lock. Nothing authorized
  against one object can apply to another.
- **Expected identities.** Commands may also carry an expected identity:
  `ExpectedTarget::Id(table_id)` or `ExpectedTarget::Absent`. Adapters that
  already hold an ID pass it, for example UC routes addressed by `table_id`.
  Internal compensation passes the ID it created. A mismatch fails with a
  typed precondition error before any write.
- **Replace and compensation.**
  - Iceberg register-overwrite becomes a single `ReplaceTable { expected_id }`
    command.
  - Iceberg create compensation drops by the ID that it created, not by name.
- **Absent names.** There is no schema `MANAGE` fallback. An update or drop of
  a missing name is a not-found outcome after the parent usage checks. Section
  9 decides whether the client sees 404 or 403.
- **Replay before re-authorization.**
  - The receipt lookup already precedes `apply_command`
    (`crates/arco-catalog/src/catalog_authority.rs:5077-5083`). Receipts gain
    the authorized principal. The V1 and V2 receipts reject unknown fields
    (`crates/arco-catalog/src/catalog_authority.rs:689-724`), so this needs a
    V3 receipt.
  - A retry replays the committed response when the family, digest and
    principal match and the principal is still active. It does not
    re-evaluate object privileges. A completed drop or rename therefore
    replays after its object is gone.
  - Another principal with the same key gets `idempotency_conflict`, as a
    digest mismatch does today, and learns nothing.
  - Receipts written before the upgrade have no principal, and they expire
    within 24 hours (`crates/arco-catalog/src/catalog_authority.rs:101`).
    They replay only to a metastore admin.
  - The legacy transaction service's visible-record replay follows the same
    rule (`crates/arco-api/src/control_plane_transactions.rs:954-969`).
- **Revocation timing.** A mutation is authorized against the view at the
  watermark read when the request starts. A revocation appended later does not
  cancel an in-flight mutation. This window is documented as one request.
  Credential vending keeps its existing freshness revalidation.

### 8. Group membership via the tenant identity cut

- Group grants stay inadmissible until membership comes from a named tenant
  identity cut (ADR-044 contract 1). At that point:
  - the production source becomes identity-bound
    (`crates/arco-uc/src/permissions.rs:61-63`);
  - compiled views carry the identity cut and the metastore watermark;
  - a disabled principal is denied in every metastore.
- The grant API rejects group grantees with 501
  `group_grants_require_identity_authority`. This matches the current
  extension (`crates/arco-uc/src/routes/permissions.rs:195-202`). A group
  grant that compiles to nobody is never accepted silently.
- Token `groups` claims are never a catalog membership source. Today they gate
  only operator routes (`crates/arco-api/src/routes/control_store.rs:585`).
- The groundwork defines the seam: the compiler's `IdentitySnapshot` comes from
  the view source. The production tenant identity root is a separate
  prerequisite.

### 9. Reads, listings and the 404/403 policy

- **Reads.** Every metadata read, get and list, on every protocol, goes through
  the same requirements (section 3). Native GETs, UC GETs, Iceberg loads and
  HEADs, and listings are no longer open.
- **Field classes.** Storage locations and location-bearing properties are
  returned only to callers holding `SELECT` or `MODIFY`. A caller with
  `BROWSE` sees the rest of the metadata.
- **Listings.**
  - Listings filter before paginating.
  - Underlying page fetches are capped per request, and a short page is
    returned with a continuation token. The Iceberg and UC specs permit short
    pages.
  - Page tokens never encode hidden names.
- **Existence rule.** An object's visibility parent is its schema, its catalog
  or the metastore. A caller *can enumerate* a parent's children when either:
  - its privileges on the parent, which inherit to every child, make every
    child pass the listing filter, so listings already show every child. For
    example, `BROWSE`, `SELECT`, `MODIFY` or `MANAGE` on a schema, directly or
    through ownership, enumerates its tables; or
  - it holds the create privilege for that child type, so a create's 409
    already reveals existence.

  For a denied request on object `o`:
  1. If `o` exists and the caller holds any privilege on it (directly,
     inherited or through ownership), return 403 with a specific reason.
  2. Otherwise, if the caller can enumerate `o`'s parent, return 404 when `o`
     is missing and 403 with a specific reason when it exists.
  3. Otherwise, return 403 with the generic `PERMISSION_DENIED`. The body is
     byte-identical whether `o` exists or not, and the reason names no
     privilege or object type.

  The detailed requirement goes to audit and logs only. #509's client-visible
  reason (`185c8d1a:crates/arco-uc/src/catalog_access.rs:139-145`) can
  distinguish objects, so it becomes internal.
- **Engine probes.** `CREATE … IF NOT EXISTS` and `table_exists` from a caller
  with `CREATE_TABLE` or schema-level read get 404 for a missing table, as
  engines expect. A caller without enumerate rights gets 403. This is a
  documented divergence from catalogs that resolve names before they authorize
  (OQ-5).

### 10. Migration and backfill

`arco-api authz-migrate --dry-run|--apply` runs for each scope and is resumable
and idempotent.

- **Dry-run report.** It lists:
  - unowned objects, by type;
  - name-keyed grants and how each resolves;
  - metastore catalog-object records and whether each maps to a stable
    `(type, ID)`;
  - catalog-less namespaces;
  - inactive or missing grantees;
  - whether a bootstrap receipt exists.
- **Apply.**
  1. It creates the `default` catalog record.
  2. It rewrites each uniquely resolvable name-keyed grant to its typed ID.
     Each rewrite is a `Deleted` record for the old grant plus a new
     `GrantUpserted`, with the mapping kept in the migration receipt.
     Unresolvable or ambiguous grants are reported and left inert.
  3. It imports a catalog-object owner only when that record's type and ID
     match an authority object.
  4. It assigns owners only through an explicit `--assign-owner P`.
- **Pre-existing objects stay unowned by default (OQ-1).** The metastore admin
  administers them. No principal becomes owner implicitly.
- **Rollback boundary.** Every apply step is reversible from the receipt. The
  ledger is append-only, so a step is undone by appending its inverse events.
  Owner backfill writes are recorded per object.

### 11. Compatibility and rollout

- **Always fail closed. There is no enforcement-off switch.**
  - An off switch becomes the deployed default in practice. That is the posture
    this design rejects in Lakekeeper's `allowall` default and in UC OSS's
    disabled-by-default authorization.
  - Arco's checked routes already fail closed.
  - Dev posture keeps header identity, but enforcement still applies. Local
    tooling runs bootstrap explicitly for its dev principal.
- **Release order (OQ-9).**
  - *Release 1* ships the model, ownership recording, operator tooling and the
    grant API. Route enforcement does not change, apart from the metastore
    suppression fix and receipt replay being bound to the principal.
  - *Release 2* turns on enforcement for every mutation and read path.
  - The upgrade guide for release 2 requires a committed bootstrap and a clean
    `authz-migrate --dry-run` report before the upgrade.
- **Flow worker.**
  - The worker authenticates as a configured service principal.
  - It performs DDL before writing data.
  - It owns its per-run objects, which gives it `MODIFY` through ownership.
  - Smoke scopes grant the worker `CREATE_CATALOG`, or bootstrap it as admin
    of a disposable scope.
- **gRPC** gets the same policy as HTTP by construction (section 1).
- **Governed-read profile.** Its mount list is unchanged, and it uses the same
  boundary.
- **Public API changes.** Library signatures that gain a caller or an expected
  target, and the V2 and V3 record formats, are listed in `CHANGELOG.md` for
  each phase.

### 12. Audit

- The boundary emits one allow or deny decision per requirement. Each carries
  the principal, `SecurableRef`, privilege, internal reason, operation and
  request ID.
- Mutation receipts, grant changes, ownership transfers, bootstrap and
  migration steps record the principal.
- This replaces per-adapter emitters. Iceberg denials, which are silent today,
  become audited.

## Alternatives considered

- **Keep checks in the adapters, as in #508 and #509.** Rejected. It cannot
  cover gRPC or future adapters, it cannot bind the authorized ID to the write,
  and it duplicates admission logic.
- **Mirror ownership into the metastore ledger with `CatalogObjectUpserted` on
  every DDL.** Rejected. It is a cross-store dual write with no atomicity, so a
  crash leaves ownerless or orphan securables. The authority already holds the
  IDs and the hierarchy.
- **Keep name-keyed container grants and rewrite them on rename.** Rejected. It
  adds a cross-store update to every rename and still mis-binds on
  drop-and-recreate.
- **An external authorization engine** (for example, OpenFGA). Rejected. It is
  a second grant authority and a database dependency.
- **First-caller administrator, allow-all start, or JWT group claims.**
  Rejected. None of them is revocable, explicit or fail-closed.

## Consequences

- One policy covers native, UC, Iceberg, HTTP transactions and gRPC. A new
  adapter cannot skip it.
- Authorization depends on authority records. Reads and writes use a
  transaction or lock that they would take anyway, plus one ledger watermark
  read per request (already cached).
- **Format changes:**
  - V2 `control/v1` object records;
  - V3 receipts;
  - a nullable legacy Parquet column;
  - deterministic grant IDs for API grants.

  Readers accept the old formats. A binary rollback after release 1 must still
  read V2 and V3 records, so the reader change ships one release ahead of the
  writer, or with a documented no-rollback boundary.
- Operators must bootstrap each scope before release 2. A scope without an
  administrator denies all DDL.
- Group grants remain unavailable until the tenant identity root ships.
- Some engine `table_exists` calls by read-limited callers get 403 instead of
  404 (OQ-5).

## Open questions for the owner

Each question has a recommended answer. The plan assumes the recommendation
unless the owner decides otherwise.

1. **Who owns pre-existing objects?** Recommended: nobody. The metastore admin
   administers them, and `authz-migrate --assign-owner` is the explicit path.
   The alternative, making the bootstrap admin the implicit owner, hides an
   ownership decision in tooling.
2. **Inheritance: downward (UC and the privilege matrix) or flat (today's
   production compile)?** Recommended: downward, for grants and for ownership.
   Without it, catalog-level `SELECT` and owner-of-parent administration don't
   work. Because `MANAGE` implies every privilege
   (`crates/arco-catalog/src/authz/privileges.rs:60-62`), container owners and
   the metastore admin can read data below them. They could grant that access
   to themselves anyway. If governance needs separate administration and data
   access, that is a later split of `MANAGE`.
3. **Replay rule.** Recommended: replay only to the same, still-active
   principal, without re-authorizing the object. Full re-authorization makes
   completed drops and renames fail on retry.
4. **Add `CREATE_CATALOG` and `CREATE_SCHEMA`?** Recommended: yes, in phase 4.
   They are additive, fail closed and match UC. Without them, catalog creation
   needs metastore `MANAGE` and schema creation needs catalog `MANAGE`.
5. **404/403 policy.** Recommended: the enumerate rule in section 9. The
   alternative treats `USE_SCHEMA` or `USE_CATALOG` as revealing existence,
   which is UC-like and gives more 404s for engine probes. It weakens ADR-019.
6. **Principal provisioning.** Recommended: an explicit admin API. The
   alternative is just-in-time registration of any authenticated subject. It
   grants nothing, but it puts a ledger append on the request path and makes
   lifecycle state easy to resurrect by accident.
7. **Groups before the tenant identity root.** Recommended: reject group grants.
   The alternatives are trusting token `groups` claims, which are not revocable
   within the token lifetime, or writing metastore-local membership through the
   frozen `GroupMembership` proto
   (`proto/arco/catalog/v1/metastore.proto:296`), which creates the second
   identity authority that ADR-044 forbids.
8. **Bootstrap surface.** Recommended: a server-binary subcommand plus a
   declarative file. The alternatives are an operator-gated internal HTTP route
   or an admin principal from configuration applied lazily. Configuration
   applied lazily to every scope makes one principal the administrator of every
   workspace in a multi-tenant server.
9. **One release or two?** Recommended: two. Provisioning ships first, so
   operators can bootstrap and grant before enforcement denies traffic.
10. **Revocation timing.** Recommended: accept and document the one-request
    window. Re-checking the watermark immediately before commit narrows the
    window but does not close it, and it costs one extra read per mutation.

## Related references

- [Catalog authorization groundwork plan](../plans/2026-11-29-catalog-authorization-groundwork.md)
- [ADR-019: Existence Privacy](adr-019-existence-privacy.md)
- [ADR-038: Catalog Threat Model](adr-038-catalog-threat-model.md)
- [ADR-043: S3 StateToken Authority](adr-043-s3-state-token-authority.md)
- [ADR-044: Tenant Level Identity Authority](adr-044-tenant-level-identity-authority.md)
- [Catalog Privilege Matrix](../guide/src/reference/catalog-privilege-matrix.md)
- Held PRs: #508 (Iceberg), #509 (native and UC), #510 (Iceberg ETag, stacked on
  #508), #481 (typed grant matching)
