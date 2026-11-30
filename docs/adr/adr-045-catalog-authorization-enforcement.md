# ADR-045: Catalog Authorization Enforcement

## Status

Proposed

This ADR is the design record. It does not claim that any part of it is
implemented. The phased implementation plan is
[Catalog authorization groundwork](../plans/2026-11-29-catalog-authorization-groundwork.md).

This is revision 2. It answers the design review of revision 1. It also records
the owner's answers to the ten open questions of revision 1 under
[Decisions](#decisions). Where an answer conflicts with a code fact, the
decision says so and states the resolution.

The ADR refines the catalog threat model in
[ADR-038](adr-038-catalog-threat-model.md). It implements the catalog side of
contracts 1, 2, 3, 5 and 7 in
[ADR-044](adr-044-tenant-level-identity-authority.md). It relies on the commit
semantics in [ADR-043](adr-043-s3-state-token-authority.md) and keeps the
existence-privacy goal of [ADR-019](adr-019-existence-privacy.md).

Code citations are against `main` at `a56dafab`, unless a PR head is named. PR
heads are written `<sha>:<path>:<line>`.

## Context

### What exists

- **Grant compiler.** It compiles owner rows and direct and inherited grant
  rows into an indexed view (`crates/arco-catalog/src/authz/compiler.rs:213-291`).
  Lookups are keyed by principal, object ID and object type
  (`crates/arco-catalog/src/authz/compiler.rs:182-205`).
  - Owner rows are `MANAGE` with grant option
    (`crates/arco-catalog/src/authz/compiler.rs:293-307`).
  - `MANAGE` implies every privilege
    (`crates/arco-catalog/src/authz/privileges.rs:60-62`).
  - Owner rows and grant rows compile only for principals that are active and
    are not external subjects
    (`crates/arco-catalog/src/authz/compiler.rs:231-235,309-314`).
- **View admission.** One admission rule for compiled views is now shared:
  `admits_tenant_identity_cut` (`crates/arco-catalog/src/authz/compiler.rs:147-157`).
  It is used by UC (`crates/arco-uc/src/routes/common.rs:256`) and by native
  storage governance (`crates/arco-api/src/routes/storage_governance.rs:73`).
- **Production permission source.** `MetastorePermissionSource`
  (`crates/arco-api/src/server.rs:220`). It replays the workspace metastore
  ledger and caches the result by ledger watermark
  (`crates/arco-uc/src/permissions.rs:125-171`).
- **Metastore ledger append.** A writer:
  1. reserves the event's sequence with a `DoesNotExist` write;
  2. writes a pending watermark;
  3. writes the event;
  4. advances the latest watermark.

  A retry succeeds only when the serialized bytes match exactly
  (`crates/arco-catalog/src/metastore/ledger.rs:74-192`). While a pending
  watermark is ahead of the latest one, `latest_watermark` fails closed
  (`crates/arco-catalog/src/metastore/ledger.rs:268-306`). So until a later
  append repairs it, every permission read in the scope denies
  (`crates/arco-catalog/src/metastore/ledger.rs:320-360`). Grant writers plan
  their next sequence from `governance_mutation_view`
  (`crates/arco-catalog/src/metastore/ledger.rs:242-266`).
- **Stable object IDs.** Command constructors mint UUIDv7 IDs:
  - `control/v1`: `crates/arco-catalog/src/catalog_authority.rs:4805,4885,4962`;
  - the legacy default catalog: `crates/arco-catalog/src/writer.rs:3207`.

  ADR-002 requires the IDs to stay stable across renames
  (`docs/adr/adr-002-id-strategy.md:20-27`).
- **`control/v1` mutation choke point.** `ControlCatalogAuthority::execute`
  loads the receipt, then calls `apply_command`, in one state-store transaction
  (`crates/arco-catalog/src/catalog_authority.rs:5047-5088,5124-5180`). The
  transaction commits with one head CAS. On a conflict, the retry layer
  re-evaluates every precondition
  (`docs/adr/adr-043-s3-state-token-authority.md:54-59`).
- **The legacy authority is the default.** Unbound roots resolve to legacy
  (`crates/arco-catalog/src/catalog_authority.rs:580-589`). The legacy writer
  resolves names under its lock: drop takes the lock at
  `crates/arco-catalog/src/writer.rs:6756` and resolves the table at
  `crates/arco-catalog/src/writer.rs:6791`.
- **Receipt retention.**
  - A keyed `control/v1` request replays for *at least* 24 hours.
  - On format 9 the receipt's expiry is a purge-eligibility hint. Only
    `RetentionHorizon` maintenance purges receipts.
  - The bounded format-8 path writes receipts without expiry
    (`crates/arco-catalog/src/catalog_authority.rs:81-101`).
  - Catalog restore deletes every receipt
    (`crates/arco-catalog/src/catalog_authority.rs:103-116`).
- **Guarded consumers that exist today.**

  | Consumer | Guard | Citation |
  |---|---|---|
  | Managed Delta allocation | Requires the intent owner to be the principal. Requires `CREATE_TABLE` on schema `default.<schema>`. | `crates/arco-api/src/routes/delta.rs:169-173,395-409` |
  | Native Delta stage and commit | Table `MODIFY` | `crates/arco-api/src/routes/delta.rs:379-393` |
  | UC Delta preview | Table `SELECT` or `MODIFY` | `crates/arco-uc/src/routes/delta_commits.rs:192-200,731,983` |
  | UC table create | `CREATE_TABLE` on `catalog.schema` | `crates/arco-uc/src/routes/tables.rs:377-385` |
  | Governed-read discovery | Profile allowlist, plus `BROWSE` or `SELECT` | `crates/arco-uc/src/routes/table_reads/discovery.rs:86-99` |
  | Credential vending | Revalidates after minting | `crates/arco-uc/src/routes/credentials.rs:311-316` |
  | Storage governance | Metastore `MANAGE` | `crates/arco-uc/src/routes/external_locations.rs:333-338` |

### Gaps

| ID | Gap | Evidence |
|---|---|---|
| G1 | **No supported provisioning.** No production code emits `PrincipalUpserted` or `CatalogObjectUpserted`. The only grant writer is the UC table `SELECT` extension. That extension mints UUIDv7 grant IDs, and removes a grant by rewriting the existing row. UC `PATCH /permissions` is unsupported. Root-transaction metastore members return 501. Nothing bootstraps an administrator. Creates record no owner. | `crates/arco-catalog/src/metastore/events.rs:255-276`; `crates/arco-uc/src/routes/permissions.rs:166-172,225-247,392-397`; `crates/arco-api/src/control_plane_transactions.rs:560-561`; `crates/arco-catalog/src/catalog_authority.rs:626-665`; `crates/arco-catalog/src/parquet_util.rs:43-104` |
| G2 | **Checks live only in HTTP adapters.** gRPC `ApplyCatalogDdl` and `CommitRootTransaction` reach the legacy transaction service without any object check. That service writes actor `api:{tenant}`. It rejects `control/v1` roots. | `crates/arco-api/src/grpc_transactions.rs:277-307,409-440`; `crates/arco-api/src/control_plane_transactions.rs:932-940,2113-2130,3707-3797`; `crates/arco-api/src/server.rs:1292-1298` |
| G3 | **Authorize by ID, mutate by name.** Commands carry names. Iceberg register-overwrite is a by-name drop followed by a register. Iceberg create compensates with by-name drops. | `crates/arco-catalog/src/catalog_authority.rs:977-1036`; `crates/arco-iceberg/src/routes/tables.rs:294,353,383,401,1206-1212` |
| G4 | **Name-keyed containers and untyped matching.** Catalog and schema grants are keyed by name. The compiler matches grants by bare ID. A catalog record whose ID equals the metastore ID suppresses the metastore securable. Legacy namespaces with no parent bind to whichever catalog is *currently named* `default`. | `crates/arco-api/src/routes/delta.rs:399`; `crates/arco-uc/src/routes/tables.rs:380`; `crates/arco-catalog/src/authz/compiler.rs:223-227,316-323`; `crates/arco-uc/src/permissions.rs:212-232`; `crates/arco-catalog/src/writer.rs:3164-3177,3198` |
| G5 | **Empty group membership.** The production snapshot has no memberships. Tenant identity stores are test-only. | `crates/arco-uc/src/permissions.rs:256-260`; `crates/arco-catalog/src/authz/mod.rs:8-9`; `crates/arco-catalog/src/state_store.rs:30-31` |
| G6 | **The Flow smoke flow has no identity.** It sends no bearer token. It creates per-run objects that nothing grants. It writes data before DDL. In debug and dev posture, headers decide identity. | `crates/arco-api/src/bin/arco_flow_worker.rs:230-256,288-337,705-725`; `crates/arco-api/src/context.rs:72-87` |
| G7 | **Disclosure differs by protocol.** #508 returns 403 for missing objects. Metadata reads, inventory, lineage and listings are open. UC `GET /tables` returns storage locations. Receipt getters take only a transaction ID. | `cb0fad2c:crates/arco-iceberg/src/routes/authz.rs:44-67`; `crates/arco-uc/src/routes/tables.rs:139,245`; `crates/arco-api/src/routes/catalogs.rs:262`; `crates/arco-api/src/routes/lineage.rs:319`; `crates/arco-api/src/control_plane_transactions.rs:121-138,874-890` |
| G8 | **Durable effects before admission.** <br>• Native legacy catalog, schema and table-in-schema routes claim an idempotency marker before calling the authority. Their replay rebuilds the response from the *current* name. <br>• The legacy transaction service claims a key and stores `Prepared` before the writer runs. <br>• Root transactions claim a key and store `Prepared`, then run their children in request order. | `crates/arco-catalog/src/idempotency.rs:686-716`; `crates/arco-api/src/routes/catalogs.rs:394,412-428,695,713,1011,1029`; `crates/arco-api/src/control_plane_transactions.rs:946-1010,1022-1040,247,310,586-640` |
| G9 | **Separate commit and publication paths.** Each of these has its own replay and recovery, outside the catalog receipt: <br>• UC Delta preview reads storage and resolves the table before authorizing. <br>• Native Delta commit replays through its coordinator. <br>• Worker-pull resumes durable intents. <br>• Iceberg multi-table replay is keyed by transaction ID and request hash. <br>• Iceberg register reads the supplied metadata and returns 409 before any check. <br>• Iceberg create publishes the catalog record, the metadata file and the pointer separately. | `crates/arco-uc/src/routes/delta_commits.rs:169-200,947-983`; `crates/arco-api/src/routes/delta.rs:322-376,514-547`; `crates/arco-api/src/worker_pull_pilot/native_delta.rs:166-212,257-288,356-381`; `crates/arco-iceberg/src/coordinator.rs:229-252`; `crates/arco-iceberg/src/routes/tables.rs:294-405,1131-1172` |

### What the held PRs and the first review showed

#508 and #509 evaluate the existing compiler, so neither adds a second grant
authority. Both check in the adapter, which produces G2, G3 and G8. Neither can
provision anything (G1), so every newly guarded route would deny every
principal unless ledger events were seeded by hand.

Revision 1's review accepted the shared mutation boundary. It found that
revision 1 still let some paths write durable state or replay before admission
(G8, G9). It also found no safe transition from the permission model that
deployments use today.

## Decision

### 1. Admission: one boundary and one order

#### 1.1 Components

- **`CatalogCaller`** holds the verified principal, the request scope and the
  request ID.
  - Outside dev posture, the principal comes only from the token. In dev
    posture it comes from headers (`crates/arco-api/src/context.rs:72-87`).
  - A request without a principal has no caller.
- **Principal admission.** The caller must be known in the scope's principal
  set (section 6), `Active`, and of an eligible kind: a user, service principal
  or workload. Ownership, grants and receipt replay confer nothing on a caller
  that is not admitted (section 3.1).
- **`CatalogAuthorizer`** (in `arco-catalog::authz`) holds:
  - the admitted permission view, through the existing
    `admits_tenant_identity_cut`;
  - the single requirement model (section 3.6);
  - the visibility predicate (section 10);
  - the decision mode, either `Enforce` or `Shadow`. In release 1, consumers
    guarded today use `LegacyOrNew` (section 14.2).
- **Admission evidence** records the principal, the permission watermark, the
  identity cut (when one exists), the resolved target IDs and the decision. It
  is stored with every durable claim, prepared record, receipt and intent that
  admission produces.

#### 1.2 The admission order

Every mutating path follows these steps in order. A request that is denied at
any step leaves no durable state.

1. **Shape.** Validate the request shape without reading catalog or storage
   state. Failures return 400.
2. **Caller.** Build the caller and admit the principal. A failure is a denial.
3. **Read-only receipt lookup.** Look the key up without claiming it. If the
   receipt is committed, apply the replay rule (section 7) and stop. If the key
   is prepared or in progress, only the principal recorded in its evidence may
   poll it or drive its recovery (section 1.4). The lookup never repairs,
   re-executes or publishes on behalf of a different principal.
4. **Permission view.** Load one view for the whole request. On a deny, re-read
   the latest watermark once and evaluate again (D10).
5. **Fenced admission.** Inside the `control/v1` transaction, or under the
   legacy writer lock:
   - resolve the target chain;
   - check any expected identity;
   - evaluate visibility and the requirement.
6. **Durable effects.** Only after step 5 allows may the path write anything:
   a fresh idempotency claim or marker, a `Prepared` record, a root child, a
   staged object, a metadata file, a pointer or an intent.
7. **Commit.** The commit or receipt records the admission evidence.

#### 1.3 Applying the order to each path

| Path | Change |
|---|---|
| `control/v1` DDL | Steps 3 to 7 run inside `execute` and `execute_v2`, after `load_receipt` and before `apply_command` (`crates/arco-catalog/src/catalog_authority.rs:5077-5088,5168-5177`). A CAS retry re-runs step 5. |
| Legacy writer DDL | The writer exposes a fenced `admit(caller, command)`. It takes the writer lock, resolves the target, authorizes, and returns evidence. The writer's own idempotency record is written under the same lock, *after* admission and in the same locked publication as the mutation. |
| Native legacy routes with adapter markers (`crates/arco-api/src/routes/catalogs.rs:394,695,1011`) | The pre-authority `check_idempotency` claim (`crates/arco-catalog/src/idempotency.rs:711`) is removed. Claims move under the writer fence, as in the previous row. Replay loads the committed entity *by ID* and applies section 7. It no longer rebuilds by current name (`crates/arco-api/src/routes/catalogs.rs:412-428`). |
| Legacy transaction service (`crates/arco-api/src/control_plane_transactions.rs:946-1040`) | Order: <br>1. read-only lookup of the existing claim; <br>2. writer `admit`; <br>3. `claim_idempotency` and `store_prepared`, with the admission evidence; <br>4. writer apply, which re-checks the evidence's target IDs as expected identities. <br>If a race changes the target after `admit`, the `Prepared` record is aborted and the catalog is unchanged. |
| Root transactions (`crates/arco-api/src/control_plane_transactions.rs:188-320,586-640`) | Before the root claim at `:247` and before any child runs: <br>• every catalog child is admitted with `admit`; <br>• metastore children are rejected with 501. <br>Child execution order is unchanged after admission. An orchestration child can never publish while a later catalog child is denied. |
| HTTP and gRPC transaction endpoints | Covered by the two previous rows. gRPC parity applies to the legacy operations it supports, for as long as the listener exists. ADR-043 removes that listener at catalog cutover (`docs/adr/adr-043-s3-state-token-authority.md:74-75`). |
| Iceberg and Delta | Section 8. |
| Grant, principal and ownership administration | Sections 4.3 and 6. These run under the metastore ledger's sequence reservation, or under the catalog fence for owner transfer. |

#### 1.4 Prepared handles and recovery

- A `Prepared` record, a Flow intent or an Iceberg transaction record carries
  the admission evidence that created it.
- Through the request path, only the recorded principal may drive recovery
  (`crates/arco-api/src/control_plane_transactions.rs:1037`, the Iceberg
  coordinator's `Preparing` branch, and worker-pull `advance`). It is
  re-admitted as a principal at step 2.
- Recovery completes the frozen, admitted command. It does not re-authorize the
  object, so an admitted operation can finish after a later revoke. If the
  frozen expected identities no longer match, recovery aborts.
- Any other principal gets `idempotency_conflict`.
- Maintenance recovery that runs without a request records a system actor and
  the original evidence.

#### 1.5 Restrictions that stay

- Table commits on `control/v1` stay rejected until each one has a supported
  authority path. This covers:
  - native Delta (`crates/arco-api/src/routes/delta.rs:90,165,252,328,525`);
  - UC Delta preview (`crates/arco-uc/src/routes/delta_commits.rs:952`);
  - UC event streams and usage;
  - Iceberg commit and multi-table commit
    (`crates/arco-iceberg/src/routes/tables.rs:711`,
    `crates/arco-iceberg/src/routes/catalog.rs:168`).
- The legacy transaction service keeps rejecting `control/v1`
  (`crates/arco-api/src/control_plane_transactions.rs:932-940`).
- Production constructors require an authorizer. An allow-all authorizer exists
  only under `cfg(any(test, feature = "test-utils"))`.

### 2. Securable identity

- A securable is `SecurableRef { type, id }`. Two references are equal only
  when both type and ID are equal.
- `SecurableType` covers the metastore, catalogs, schemas and tables, and the
  existing external locations, managed roots and storage credentials. The enum
  is non-exhaustive.
- **IDs.**
  - The metastore ID is `ControlPlaneScope::metastore_id()`. It is always
    synthesized and typed. A catalog record can never stand in for it.
  - Catalog, schema and table IDs are authority record IDs.
  - The chain is built from `schema.catalog_id` and `table.schema_id`.
- **Grants name typed IDs, never names.** A rename keeps the ID and its grants.
  A drop ends the ID. Re-creating an object gives it a new ID that inherits
  nothing.
- **Namespaces with no parent.** Legacy namespaces whose `catalog_id` is null
  currently bind by name to the catalog named `default`
  (`crates/arco-catalog/src/writer.rs:3164-3177`). The rules are:
  - **Before migration**, a null-parent namespace's chain is the metastore and
    then the namespace. Requirements that name a catalog are satisfied only by
    metastore-level grants. While any null-parent namespace exists, the legacy
    writer refuses to rename or delete the `default` catalog, so the binding
    cannot move.
  - **Migration** creates `default` if it is absent and then *reparents* every
    null-parent namespace to that catalog's ID, under the writer lock with a
    snapshot-version check (section 12).
  - **After reparenting**, `default` is an ordinary catalog. Renaming,
    deleting or re-creating it follows normal rules, with no binding by name.

### 3. Privilege model

#### 3.1 Principal admission comes first

Ownership, grants and replay apply only to an admitted caller (section 1.1). A
disabled owner keeps the ownership record, but it confers nothing until the
principal is reactivated. This preserves today's active-principal filter
(`crates/arco-catalog/src/authz/compiler.rs:309-314`) on the owner branch of
the evaluator.

#### 3.2 Privilege classes and implication

The privileges are:

- **Data**: `SELECT`, `MODIFY`.
- **Management**: `MANAGE`. It covers grant and revoke, ownership transfer,
  alter, rename, drop, and metadata read. Metadata read excludes storage
  fields (section 11).
- **Creation**: `CREATE_CATALOG`, `CREATE_SCHEMA`, `CREATE_TABLE`.
- **Usage**: `USE_CATALOG`, `USE_SCHEMA`.
- **Discovery**: `BROWSE`.
- **Storage**: `READ_FILES`, `WRITE_FILES`, `CREDENTIAL_MINT`. These apply only
  to storage-governance securables, as they do today.

`Privilege::implies` changes (D2):

- `MANAGE` implies `BROWSE`, the usage privileges and the creation privileges.
- `MANAGE` never implies `SELECT`, `MODIFY` or any storage privilege.
- Every other privilege implies only itself.

#### 3.3 Applicability and inheritance

| Privilege | Grantable on | Applies to |
|---|---|---|
| `MANAGE` | metastore, catalog, schema, table | the object and every descendant (management only) |
| `BROWSE` | metastore, catalog, schema, table | the object and every descendant |
| `USE_CATALOG` | catalog | that catalog |
| `USE_SCHEMA` | catalog, schema | that schema, or every schema in the catalog |
| `CREATE_CATALOG` | metastore | the metastore |
| `CREATE_SCHEMA` | catalog | that catalog |
| `CREATE_TABLE` | catalog, schema | that schema, or every schema in the catalog |
| `SELECT` | metastore, catalog, schema, table | the tables at or below the object |
| `MODIFY` | catalog, schema, table | the tables at or below the object |

- Every other pairing is rejected with 400 `privilege_not_applicable`.
- `MODIFY` is not grantable on the metastore.
- Metastore `SELECT` is the explicit privilege for whole-workspace artifacts
  (section 10.4).
- Databricks documents that metastore privileges do not inherit. Arco inherits
  them only for the rows above, as D2 decides.

#### 3.4 Ownership

- The owner of an object holds every privilege that applies to that object,
  data included.
- The owner of a container holds `MANAGE` on every descendant. That is
  management only, not data.
- Ownership never satisfies a storage privilege on a storage-governance
  securable. A table owner's credentials follow section 11.

#### 3.5 Decision rule and cut

A caller holds privilege `p` on securable `s` when the caller is admitted and,
for some element `e` of `s`'s chain:

- the caller owns `e`, and `p` follows from section 3.4 for `s`; or
- the index holds a grant on `e` that applies to `s` (section 3.3), and the
  granted privilege implies `p`.

Usage gates are requirements on the parent itself, evaluated with the same
rule.

Each request uses one permission view at the watermark it read at admission.
On a deny, the request re-reads the latest watermark once, and evaluates again
against the replacement view (D10).

#### 3.6 Requirements

| Operation | Every listed requirement must hold |
|---|---|
| Create catalog | `CREATE_CATALOG` on the metastore. A custom storage root additionally requires metastore `MANAGE`. |
| Alter, rename or drop a catalog | `MANAGE` on the catalog |
| Create schema | `USE_CATALOG` and `CREATE_SCHEMA` on the catalog. A custom storage root additionally requires metastore `MANAGE`. |
| Alter, rename or drop a schema | `USE_CATALOG`, and `MANAGE` on the schema |
| Create or register a table | `USE_CATALOG`, `USE_SCHEMA` and `CREATE_TABLE` on the schema |
| Alter or drop a table | `USE_CATALOG`, `USE_SCHEMA`, and `MANAGE` on the table |
| Rename a table | the alter requirement, plus `CREATE_TABLE` on the destination schema |
| Register with overwrite | the create requirement, plus `MANAGE` on the replaced table |
| Transfer ownership | `MANAGE` on the object. The new owner must be an active principal. |
| Commit table data or metadata | `USE_CATALOG`, `USE_SCHEMA`, and `MODIFY` on the table |
| Load full table metadata, or any response with storage fields | `USE_CATALOG`, `USE_SCHEMA`, and `SELECT` or `MODIFY` on the table |
| Get metadata without storage fields | visibility (section 10) |
| List | the parent passes visibility, then each item is filtered by visibility |
| Vend credentials | section 11 |
| Read or patch permissions | `MANAGE` on the securable |
| Whole-workspace snapshot artifacts | `SELECT` on the metastore (section 10.4) |
| Storage governance | unchanged: metastore `MANAGE` |

Metastore `MANAGE` satisfies every DDL requirement in the metastore, which
keeps recovery possible (D2). It is audited as administrative DDL.

### 4. Ownership

#### 4.1 On create

- Every create made by an admitted caller records
  `owner_principal_id = caller.principal_id`. The owner is written in the same
  `control/v1` transaction, or the same locked legacy publication, as the
  object. This covers native, UC and Iceberg creates and registers, managed
  Delta allocation, and legacy transaction DDL.
- **Requests without a principal** can happen only in dev posture. In release
  1 they create unowned objects and emit `would_deny:unauthenticated_principal`.
  In release 2 they are denied.
- **Record formats.**
  - `control/v1` records reject unknown fields
    (`crates/arco-catalog/src/catalog_authority.rs:624-666`), so owners need
    V2 records.
  - Legacy Parquet records gain a nullable `owner_principal_id` column. ADR-006
    permits additive nullable columns (`docs/adr/adr-006-schema-evolution.md:23`).
  - V1 records decode as unowned.
  - The format rollout is in section 14.3.

#### 4.2 Unowned objects

Grants, inherited container ownership and the metastore admin still apply to
unowned objects, because the hierarchy comes from authority records.

#### 4.3 Transfer

- Ownership transfer is a fenced catalog command: `TransferOwner { expected_id, new_owner }`.
- It runs under the admission order in section 1.2. It requires `MANAGE`, and
  the new owner must be an active, eligible principal at the request's view.
- It is audited per object. It ships with the boundary in P5, not before.

#### 4.4 Audit actor

The principal ID replaces the actors `api` and `api:{tenant}`. Those appear at
`crates/arco-catalog/src/catalog_authority.rs:3555`,
`crates/arco-api/src/routes/catalogs.rs:452` and
`crates/arco-api/src/control_plane_transactions.rs:2118-2121`.

### 5. Bootstrap and administrator continuity

#### 5.1 Surface and scope

- Bootstrap is `arco-api bootstrap-metastore --tenant T --workspace W --principal P --kind user|service_principal`.
  It can also read a declarative file.
  - It is offline: it uses the server's storage configuration and opens no
    listener.
  - No HTTP route bootstraps a scope, there is no first-caller administrator,
    and no credential is written to disk.
- **Principal creation is limited to the workspace compatibility pilot**, the
  `workspace_alias` scopes where the metastore ID equals the workspace ID
  (`crates/arco-core/src/control_plane_scope.rs:49-56`).
  - There, bootstrap may write a compatibility `PrincipalUpserted` for P,
    recorded with evidence kind `metastore_compat`.
  - For any other metastore root, ADR-044 contract 7 applies
    (`docs/adr/adr-044-tenant-level-identity-authority.md:76-79`): P must
    already exist at a named tenant identity cut. Bootstrap never creates P.
  - Until that authority exists, non-pilot bootstrap fails with
    `identity_authority_required`.
- **The declarative file** (D8) may:
  - name several principals, for example a primary and a break-glass
    principal;
  - grant opt-in starter privileges (D4).

#### 5.2 Receipt protocol against the ledger

The receipt is a single object at a fixed key. It moves through the states
`prepared`, `events_committed` and `committed`. Each state change is a
conditional write against the receipt's version.

1. **Plan.**
   - Read `governance_mutation_view`.
   - Build each event with a deterministic event ID, an exact sequence and
     exact field values, including timestamps.
   - Write the receipt as `prepared` with `DoesNotExist`. It contains the full
     event values and the SHA-256 of their serialized bytes.
2. **Append.** For each event, in sequence order:
   - If the event file exists, compare its bytes with the receipt. If they
     match, call `append_event` again with the identical value. This takes the
     exact-match path, which repairs the latest watermark
     (`crates/arco-catalog/src/metastore/ledger.rs:118-131,320-360`). If they
     differ, stop with `bootstrap_event_conflict`.
   - If the event is absent and its sequence is reserved by this event ID,
     append the identical value.
   - If its sequence is reserved by another event, an ordinary grant writer
     won the race. Re-plan from a fresh `governance_mutation_view`, keeping the
     same event IDs. Overwrite the receipt conditionally with the new values,
     then append. Bootstrap never deletes another writer's reservation.
3. **Project.** Mark the receipt `events_committed`. Republish the
   storage-governance projection
   (`crates/arco-catalog/src/metastore/publish.rs:48`), as grant writers do
   (`crates/arco-uc/src/routes/permissions.rs:176`).
4. **Commit.** Mark the receipt `committed`.

A crash at any point resumes from the receipt's state:

- A lost projection response resumes at step 3.
- A crash between the pending-watermark and event writes leaves the scope
  failing closed. The next append repairs it, whether that is the bootstrap
  resume or an ordinary grant writer. Readiness reports
  `ledger_watermark_pending` until then.
- A re-run with the same inputs completes or reports.
- A re-run with another principal refuses with `bootstrap_principal_mismatch`.

#### 5.3 Recovery

`--recover --principal P2` is offline, audited, and writes the next receipt
generation. It proceeds in either of these cases:

- the recorded principal is disabled or deleted; or
- the recorded principal is active but holds no effective metastore `MANAGE`.

The operator must name the replacement principal. In the second case, P2 may be
the recorded principal itself.

#### 5.4 Continuity

- **Last-admin invariant (D8).** A grant revoke or principal disable that would
  leave the scope with no active principal holding effective metastore `MANAGE`
  returns 409 `last_metastore_admin`.
- **An existing administrator may grant metastore `MANAGE`** through the grant
  API, and the grant is audited. Bootstrap is the only path from zero
  administrators. No route creates the *first* administrator.
- **A scope with no administrator** can arise only from an out-of-band event,
  such as identity-root disable or ledger damage. In that state:
  - requirements that need metastore `MANAGE` deny;
  - delegated grants and ownership keep working;
  - readiness reports `no_metastore_admin`.

### 6. Principals and grant administration

#### 6.1 Principals

- `PUT /api/v1/principals/{principal_id}` and a lifecycle `PATCH` require
  metastore `MANAGE`. They write `PrincipalUpserted`
  (`crates/arco-catalog/src/metastore/events.rs:66-83`). This API exists only
  for the workspace compatibility pilot (D6).
- `PUT` creates a principal or updates its display fields. It never changes the
  lifecycle, so a disabled or tombstoned ID cannot be reactivated. Only an
  explicit lifecycle change can do that.
- A principal ID is bound to the verified identity configuration. The record
  stores the issuer, and the ID is the configured principal claim of that
  issuer. IDs are never recycled.
- Disabling a principal is subject to the last-admin invariant.
- Group principals are rejected (section 9).

#### 6.2 Grants

- The API is UC-compatible: `GET /permissions/{type}/{full_name}`, and `PATCH`
  with `changes: [{principal, add, remove}]`. It covers the metastore,
  catalogs, schemas and tables.
- **Validation before any write.** One invalid change rejects the whole PATCH:
  - an unmodeled privilege name returns `privilege_not_modeled`;
  - a privilege that does not apply to the type returns
    `privilege_not_applicable`;
  - an unknown or disabled grantee returns `principal_not_active`;
  - a group grantee returns 501 `group_grants_require_identity_authority`;
  - a target that does not resolve to an authority object returns
    `inert_grant`;
  - a removal that would violate the last-admin invariant returns 409.
- **Authorization.** `MANAGE` on the securable, including inherited `MANAGE`
  and ownership. Grant option is stored but not honored.
- **Identity is the tuple, not the grant ID.** A grant is identified by its
  type, ID, principal and privilege.
  - An add is a no-op while any active row matches the tuple. Otherwise it
    writes a deterministic grant ID.
  - A remove tombstones *every* active row that matches the tuple. That
    includes UUIDv7 rows written by the extension
    (`crates/arco-uc/src/routes/permissions.rs:225-247`).
  - Each change is one ledger event. A multi-change PATCH that is interrupted
    converges on retry.
- **Self-grants.** When grantor and grantee are the same principal, the audit
  reason is `privileged_self_grant`.
- **One write path.**
  - The table `SELECT` extension becomes an alias over this service.
  - Root-transaction metastore members keep returning 501.

### 7. Receipts, replay and retention

#### 7.1 Binding and replay

- **Binding.** Every receipt binds the scope, the effective principal, the
  operation family and the canonical request digest. Receipts reject unknown
  fields (`crates/arco-catalog/src/catalog_authority.rs:689-724`), so the
  binding needs a V3 receipt. The other stores listed in section 7.3 gain the
  same binding.
- **Replay** requires all of:
  - the same scope, family, digest and principal;
  - the principal is still admitted.
- **What a replay returns.**
  - It returns the completion without re-evaluating the mutation privilege. A
    retried drop or rename therefore succeeds after the object is gone.
  - A replay that would disclose protected metadata, storage fields or
    credentials requires the caller's *current* read authorization for that
    content. Without it, the replay returns completion status only.
  - A replay writes nothing. It emits a `replayed` audit decision linked to the
    original request.
- **Conflict.** Another principal with the same key gets `idempotency_conflict`,
  with no detail.

#### 7.2 Retention

- `control/v1` receipts stay replayable for at least 24 hours. Only
  maintenance purges them, and the bounded path writes no expiry
  (`crates/arco-catalog/src/catalog_authority.rs:81-101`).
- Unbound V1 and V2 receipts can therefore outlive 24 hours. Through the
  request path they replay status-only, and only to a metastore admin, as an
  audited inspection. They are never replayed on behalf of an unknown caller.
- A retry after a restore re-executes under fresh admission, because restore
  deletes receipts (`crates/arco-catalog/src/catalog_authority.rs:103-116`).

#### 7.3 Other receipt stores

These stores get the same binding and replay rule:

- legacy adapter markers;
- legacy transaction records, including the receipt getters, which now return
  the uniform read response to anyone but the recorded principal;
- the Iceberg transaction store;
- worker-pull receipts.

Delta commit replay keeps its current-admission rule (section 8.2).

### 8. Iceberg and Delta admission and publication contracts

For each operation, the contract states:

- which checks run before any storage read;
- how the operation binds its table incarnation and placement;
- which replay rule applies;
- how a retry repairs a partial publication.

The visibility rule in section 10 decides every early error.

#### 8.1 Iceberg

The publication order for create, register and replace is fixed. Each step
happens only after admission:

1. Write the immutable metadata file.
2. Write the pointer keyed by the *new* incarnation's table UUID, with
   `DoesNotExist`. A retry accepts an exact match.
3. Make the catalog commit with its expected target. The commit carries the
   owner and the metadata location.

The catalog commit is the only point at which the new table becomes visible.

- If a step fails *before* the commit, the only objects left are unreachable,
  incarnation-keyed ones. A retry with the same key reuses them, and a sweep
  reports orphans.
- If a failure happens *after* the commit, the table is fully published.

Compensation by name is removed: the drops at
`crates/arco-iceberg/src/routes/tables.rs:353,383,401,1254` go away.

| Operation | Before any storage read | Incarnation and placement | Replay | Partial publication |
|---|---|---|---|---|
| Create (`crates/arco-iceberg/src/routes/tables.rs:223`) | Shape validation and prefix check. Then fenced admission: create on the namespace chain. Then the delegation mode must be supported and its provider configured, so an unsupported mode returns 400 before any write. Then the governed location must resolve. | The new UUID and the approved placement are recorded in the catalog command | Catalog receipt. Metadata in the response needs current read access, which the owner has. | The order above |
| Register (`crates/arco-iceberg/src/routes/tables.rs:1131`) | Fenced admission: create, plus `MANAGE` on the existing table for overwrite. This runs *before* reading the supplied metadata (`:1146-1150`) and before the existence check (`:1164-1172`). Location validation (#358) follows. | The UUID from the metadata. The pointer for an existing UUID must match exactly, or the request is a conflict that section 10 classifies. | Catalog receipt | The order above. Overwrite is one `ReplaceTable { expected_id }`, so the old table stays available until the commit. |
| Commit (`crates/arco-iceberg/src/routes/tables.rs:703`) | `control/v1` stays rejected (`:711`). Visibility plus `MODIFY` by resolved UUID. | `assert-table-uuid` and the pointer CAS bind the incarnation | Iceberg requirements and the pointer CAS. No catalog receipt. | The pointer CAS is the commit point |
| Multi-table commit (`crates/arco-iceberg/src/routes/catalog.rs:160`) | `control/v1` stays rejected (`:168`). Every member is admitted *before* the transaction-record lookup (`crates/arco-iceberg/src/coordinator.rs:229-252`). | Members are bound by UUID | The record stores the principal and the members. Stored metadata locations are returned only to the same admitted principal with current `SELECT` or `MODIFY` on every member. Otherwise the replay is status-only. | `Preparing` recovery is driven only by the recorded principal or by maintenance |
| Load, HEAD and conditional load | Visibility, then the requirement, before the pointer HEAD and before ETag or 304 handling | Pointer by UUID | n/a | n/a |
| Drop and rename | Fenced admission with the expected ID | The catalog commit | Catalog receipt | A dropped table's pointer may be orphaned. Purge is unchanged. |
| Credentials | Section 11 | | | |

#### 8.2 Delta

| Operation | Before any storage read | Incarnation and placement | Replay | Partial publication |
|---|---|---|---|---|
| Managed allocation (`crates/arco-api/src/routes/delta.rs:160`) | `control/v1` rejected (`:165`). The owner must be the principal (`:169-173`). Fenced create admission. | The writer allocates the placement | The identical-intent replay is bound to the principal | n/a |
| Stage (`crates/arco-api/src/routes/delta.rs:246`) | `control/v1` rejected. Visibility plus `MODIFY`, before `reject_event_stream_target` reads storage. | `bind_delta_table` placement | Staged paths are content-addressed | An orphaned staged file is harmless |
| Commit (`crates/arco-api/src/routes/delta.rs:322`) | `control/v1` rejected. Visibility plus `MODIFY` before the storage read at `:337`. | The live table and its placement | `replay_committed` needs current admission on the live table. The finalized replay for a missing table (`:356-367`) returns the uniform not-found response. | The coordinator commit |
| UC preview commit and backfill (`crates/arco-uc/src/routes/delta_commits.rs:947`) | `control/v1` rejected (`:952`). Visibility plus `MODIFY` and usage. These run before `reject_event_stream_target` (`:177`) and before the not-found response at `:181-190`. | `table_id` plus validated `table_uri` | Registration by version needs current admission | Existing coordinator semantics |
| UC preview commit list (`crates/arco-uc/src/routes/delta_commits.rs:705`) | Visibility plus `SELECT` and usage | as above | read | n/a |
| Worker-pull stage and commit (`crates/arco-api/src/worker_pull_pilot/native_delta.rs:104,166`) | Admission as the accepted run's principal (`:356-381`). The Flow intent records the admission evidence. | Table root and analytical location must be unchanged since acceptance (`:366-372`) | Worker receipts go only to the same task credential | `ResumeSelected` (`crates/arco-api/src/routes/delta.rs:514-547`) finishes an admitted intent without re-authorizing the object. It still requires the principal to be admitted and the incarnation to be unchanged. If either fails, the intent fails closed through the existing revocation path (`native_delta.rs:42`). |

### 9. Groups

- Group grants return 501 `group_grants_require_identity_authority` until
  membership comes from a named tenant identity cut (ADR-044 contract 1).
- At that point, the production source becomes identity-bound and its views
  carry both cuts.
- Token `groups` claims are never a catalog membership source. Today they gate
  only operator routes (`crates/arco-api/src/routes/control_store.rs:585`).
- Migration inventories any existing group grants. Cutover never activates them
  without review.

### 10. Visibility and disclosure

#### 10.1 One predicate

For caller `c` and an existing object `o`:

- `meta(c, o)`: `c` holds `BROWSE` or `MANAGE` on `o`, including through
  ownership of `o` or an ancestor.
- `usage(c, o)`: `c` holds `USE_CATALOG` on `o`'s catalog when `o` is a schema
  or table, and `USE_SCHEMA` on `o`'s schema when `o` is a table.
- `any(c, o)`: `c` holds some privilege that applies to `o`'s type, or owns
  `o`.
- `visible(c, o) := meta(c, o) ∨ (usage(c, o) ∧ any(c, o))`

`BROWSE` and management do not need usage gates, as in Databricks `BROWSE`.

Listing uses `visible` and no other filter, so a point lookup and a list always
agree.

`learn(c, P, kind)` holds when either:

- `c`'s privileges on parent `P`, after inheritance, make every present and
  future child of that kind visible; or
- `c` could create a child of that kind in `P`, so a create's 409 would reveal
  existence anyway.

#### 10.2 Classification

The classification runs from the top of the chain downward. The first
ancestor that is not visible decides the response.

1. If the target exists and is visible, evaluate the requirement. The result is
   an allow or a specific 403.
2. Otherwise, if `learn(c, parent, kind)` holds, return a specific 404 when
   the target is missing, and a specific 403 when it exists.
3. Otherwise, return a uniform response by verb (D5):
   - reads (GET, HEAD, list, Iceberg load and credential loads) get 404;
   - mutations get 403.

   Within a verb class, the body and headers are byte-identical for missing
   and hidden objects. They carry no ETag or other validator, and the reason
   is generic.

A create whose target exists returns 409 only when rule 1 or rule 2 applies.

#### 10.3 Every disclosure path uses it

- **Expected-identity mismatches** on an object that is not visible return the
  uniform response, never a precondition error that names IDs.
- **Early adapter errors** that read state move after classification. This
  covers Iceberg register's 409, UC Delta's not-found response, event-stream
  target checks, and format checks such as a non-Iceberg table returning
  `table_not_found`. Only shape errors may come first.
- **HEAD and conditional responses** are computed after authorization.
  Denials never carry validators.
- **Catalog inventory** (`crates/arco-api/src/routes/catalogs.rs:262`) counts
  and lists visible items only.
- **Lineage reads** (`crates/arco-api/src/routes/lineage.rs:319`) require a
  visible root. Neighbor nodes and edges that are not visible are dropped, and
  no placeholder reveals that they exist.
- **Receipt getters** (`crates/arco-api/src/control_plane_transactions.rs:121,874`)
  answer only the recorded principal. Anyone else gets the uniform read
  response.
- **Governed-read discovery and metadata**
  (`crates/arco-uc/src/routes/table_reads/discovery.rs:50-99`) show `visible`
  ∧ `profile.admits`. Storage fields follow section 11.
- **Catalog and schema storage roots** are storage fields.
- **Listings** filter before paginating, and every list handler fails closed if
  its filter was not applied. Underlying page fetches are capped, so a short
  page is returned with a continuation token. Tokens never encode hidden
  names.
- **Timing** is measured separately from response equality.

#### 10.4 Whole-workspace snapshot artifacts

Signed browser snapshot artifacts contain the names and locations of every
object. Their contents cannot be filtered per item.

- Minting them requires metastore `SELECT`, which section 3.3 extends to every
  table.
- Management, including the metastore admin, does not satisfy this. An
  administrator who needs the artifacts grants metastore `SELECT` to
  themselves, and that grant is audited as `privileged_self_grant`.
- The guide states that these artifacts disclose the whole workspace.

### 11. Credentials and storage disclosure

- **The decision is bound to the request.** Every credential decision is bound
  to:
  - the requested operation, read or write;
  - the table incarnation;
  - the approved placement from storage governance;
  - the authority evidence: the permission watermark, the published
    storage-governance watermark and the catalog record version.

  The provider receives that bound decision.
- **Read and write requirements.** Read requires `SELECT` or ownership. Write
  requires `MODIFY` or ownership. Management never satisfies either.
- **Protocol mapping.**
  - UC table credentials carry their own operation.
  - Native Delta routes are write paths.
  - An Iceberg load maps to read. Write credentials on load are covered by an
    open owner question (the first in [Remaining owner questions](#remaining-owner-questions)).
- **Storage fields** (table location, storage root, and location-bearing
  properties) are returned only to holders of `SELECT` or `MODIFY`.
- **Preserved checks.**
  - The post-mint freshness fence stays
    (`crates/arco-uc/src/routes/credentials.rs:311-316`).
  - The governed-read profile allowlist stays.
  - An operator may cap the TTL (D10).
- **Iceberg create with delegation.**
  - The delegation mode and the storage prerequisites are validated before
    publication.
  - The creator's ownership provides `MODIFY`.
  - If the provider fails *after* the catalog commit, the table stays created
    and the response is 503 `credentials_unavailable`.
  - A retry with the same key replays the create. The owner has current read
    access, so the replay returns metadata and tries vending again. A load with
    delegation is the alternative.

### 12. Migration and backfill

`arco-api authz-migrate --dry-run|--apply`, per scope. It is resumable and
idempotent.

- **The dry-run** exits non-zero on blocking findings. It reports:
  - unowned objects and objects whose owner is disabled;
  - every name-keyed grant, with its identity evidence;
  - group grants;
  - UUID-keyed grants that duplicate a tuple;
  - catalog-object records and whether each matches an authority object by
    `(type, ID)`;
  - null-parent namespaces;
  - inactive grantees;
  - whether the bootstrap receipt and an effective administrator exist.

  The dry-run records the catalog snapshot version and the ledger watermark it
  observed.
- **Identity proof.** A name-keyed grant maps to an ID only with one of:
  - **Historical evidence.** Authority history shows that the object currently
    holding the name was created before the grant was first admitted, and that
    no drop or re-creation of the name happened in between.
  - **An operator-approved mapping file.** Each entry gives the grant ID, the
    type and ID, and the expected record versions.

  Otherwise the grant is reported and stays inert.
- **Apply** first checks that the catalog snapshot version and the ledger
  watermark still match the dry-run. If either moved, apply aborts and asks for
  a fresh dry-run. Apply then:
  1. creates `default` and reparents null-parent namespaces (section 2);
  2. reconciles grants per tuple, by tombstoning the old row and writing the
     typed tuple, and collapsing duplicates;
  3. imports owners only where type, ID and a principal that is active today
     all match;
  4. assigns owners only with `--assign-owner P`.
- **Reversal.** Each step records the exact prior state. An inverse step runs
  only while the current state still matches what the step wrote. Otherwise it
  stops and reports the drift.
- **Verification.** `authz-migrate --verify` passes when a fresh dry-run shows
  no blocking findings and no unapplied mappings.

### 13. Restore

- A catalog restore can change the owners that fresh authorization reads.
  Grants live in the metastore ledger, which is a different root and is not
  rolled back.
- **Preflight.** Restore preflight reports, before approval:
  - every object whose owner changes;
  - every restored ID whose surviving grants become effective again.
- **After restore.**
  - Fresh authorization uses the restored owners, today's principal lifecycle
    and today's grants. History never overrides current lifecycle (ADR-044
    contract 2, `docs/adr/adr-044-tenant-level-identity-authority.md:52-55`).
  - Receipts are not restored, so retries re-execute (section 7.2).
  - Durable intents that name an incarnation the restore removed fail closed.
- Backup, restore and migration evidence include the ledger watermark, the
  identity cut, and the authority token they ran against.

### 14. Compatibility and rollout

#### 14.1 No off switch

- Enforcement always fails closed, and there is no global disable.
- Any later tightening of a rule ships as a named, temporary compatibility flag
  that is strict by default and has a stated removal release.

#### 14.2 Release 1 transition for consumers guarded today

| Consumer | Today | Release 1 | Release 2 |
|---|---|---|---|
| UC table create (`crates/arco-uc/src/routes/tables.rs:377-385`) | `catalog.schema` `CREATE_TABLE` under the legacy rules | Legacy OR new: allow if the legacy rule passes or the section 3.6 rule passes | New only |
| Managed Delta allocation (`crates/arco-api/src/routes/delta.rs:395-409`) | `default.<schema>` `CREATE_TABLE` | Legacy OR new | New only |
| Native Delta stage and commit, worker-pull (`crates/arco-api/src/routes/delta.rs:379-393`) | Flat table `MODIFY` with legacy `implies` | Legacy OR new | New only |
| UC Delta preview, table reads, discovery, credentials, usage, event streams | Flat table privileges | Legacy OR new | New only |
| UC permissions GET, table `SELECT` extension | Table `MANAGE` | New, through the grant service | New |
| Storage governance | Metastore `MANAGE` | Unchanged | New (the same requirement) |
| Every route unguarded today | none | Shadow only: emits `would_deny` | Enforced |

- In release 1, "legacy OR new" never denies what is allowed today.
- It makes grants and ownership written by release 1 effective at once.
- Wherever the new rule alone would deny, it emits `would_deny`. That covers
  the `MANAGE` split, usage gates and the visibility rule.
- Release 2 removes the legacy rules, the legacy `implies`, name keys and
  flat compilation.

#### 14.3 Format rollout and the no-rollback boundary

- **Release 0** is a patch on the current release line. It contains only the
  readers: V2 object records, V3 receipts, the nullable Parquet column, and
  principal-bound fields in the other receipt stores (section 7.3). It writes
  nothing new.
- **Release 1** writes the new formats. A rollback from release 1 to release 0
  is supported. A rollback below release 0 is not, after release 1's first
  write.
- The release 1 upgrade guide names release 0 as the rollback floor. Readiness
  in release 1 refuses to start against a deployment that release 0 did not
  write. That is the version-skew check.

#### 14.4 Readiness checks

The checks follow the Polaris model (D9). Each finding has a severity and an
actionable fix.

- **SEVERE.** The server refuses to start in production unless an audited
  per-check ignore flag is set:
  - no JWT issuer or audience;
  - debug identity in a non-dev posture;
  - in release 2, a known scope without a committed bootstrap receipt or
    without an effective administrator.
- **WARN:**
  - `ledger_watermark_pending`;
  - no durable decision-audit sink;
  - unowned objects or disabled owners.
- **Known scopes** are those in the bootstrap file and in the catalog authority
  bindings. Every other scope fails closed per request.

#### 14.5 Release 2 gates, per scope

Release 2 requires, for each scope:

- `authz-migrate --verify` passes;
- an effective administrator exists, and the bootstrap receipt is `committed`;
- `authz-check --as P --op ...` passes for the representative service
  principals named in the bootstrap file. That command evaluates the release 2
  decision read-only.
- shadow `would_deny` records have been reviewed for those principals.

#### 14.6 Flow worker and dev setup

- The worker authenticates as a configured service principal and runs its DDL
  before writing data. It owns its per-run objects.
- Tests use a separately bootstrapped admin, and a worker granted only
  `CREATE_CATALOG`.
- Both entry points are covered: token-required and debug/dev. In debug/dev,
  headers decide identity even when a bearer token is present.
- Dev setup docs run `bootstrap-metastore` for the dev principal, and send
  `X-User-Id`.

### 15. Audit

- **Decision records.** The boundary emits one record per decision: `allow`,
  `deny`, `would_deny` or `replayed`. Each record carries:
  - the principal;
  - the `SecurableRef`;
  - the privilege;
  - the internal reason;
  - the watermark and identity cut;
  - the operation;
  - the request ID.
- **Durable administrative changes.** Grants, ownership, bootstrap and
  migration are ledger events, receipts or catalog records. Catalog mutations
  also feed the catalog audit projection
  (`crates/arco-catalog/src/catalog_authority.rs:1062`).
- **Decision-record retention** depends on the configured `AuditSink`. The
  only production sink is tracing-backed
  (`crates/arco-core/src/audit.rs:550,618`; `crates/arco-api/src/server.rs:217`),
  so readiness warns. A durable object-store sink is a follow-on that ADR-038
  requires.
- **Credentials.** Routine credential rotation and incident reset are separate
  operations, and both are audited.

## Decisions

These record the owner's answers to the ten open questions of revision 1. The
evidence behind them is listed under
[Comparative evidence](#comparative-evidence).

1. **D1. Ownership of pre-existing objects.**
   - **SAFE DEFAULT:** Pre-existing and imported objects stay unowned unless
     verified ownership evidence exists. The metastore admin stewards them.
     Catalog and schema grants still reach them (section 4.2).
   - **OVERRIDE:** `authz-migrate --assign-owner P [--scope]` with `--dry-run`,
     and `TransferOwner`. Every assignment is audited per object. Once groups
     exist, groups may own objects, and the docs recommend group owners.
   - **GUARDRAIL:**
     - The new owner must be active.
     - Disabling a principal never clears ownership. Ownership confers nothing
       while the principal is disabled.
     - Imported owners are matched by typed ID, never by name.
     - The dry-run and a metric list unowned objects and objects with disabled
       owners.
2. **D2. Inheritance and administrator data access.**
   - **SAFE DEFAULT:**
     - Grants inherit downward, as in section 3.3.
     - An object's owner holds every privilege on that object.
     - Container ownership, `MANAGE` and metastore `MANAGE` inherit management
       only. They never inherit `SELECT`, `MODIFY` or credential vending.
     - `Privilege::implies` changes in P1.
     - Metastore-admin DDL inside catalogs the admin does not own is kept for
       recovery, and audited.
   - **OVERRIDE:** An administrator self-grants data access through the grant
     API. There is no configuration knob.
   - **GUARDRAIL:**
     - `privileged_self_grant` audit.
     - No management privilege satisfies credential vending or location
       disclosure.
   - **Conflict:** Changing `implies` in release 1 would break grants that
     work today (review item 3). It is resolved by the "legacy OR new" rule in
     section 14.2. Release 2 enforces the split.
3. **D3. Receipts and replay.**
   - **SAFE DEFAULT:**
     - Receipts bind scope, principal, operation family and digest.
     - A replay goes only to the same principal, who must still be admitted.
     - A replay returns completion without re-evaluating the mutation
       privilege.
     - Content needs current read authorization, or the replay is status-only.
   - **OVERRIDE:** An audited, configurable receipt lifetime, never below the
     advertised retry window. A client that wants fresh evaluation uses a new
     key.
   - **GUARDRAIL:**
     - A replay writes nothing and emits a `replayed` audit decision.
     - Another principal gets `idempotency_conflict`.
     - Unbound legacy receipts replay status-only, and only to an admin.
     - Formats stay readable through the window.
   - **Conflict:** "Receipts expire after 24 h" does not match the code. The
     24 hours is a minimum window and a purge hint, and purge needs
     maintenance (`crates/arco-catalog/src/catalog_authority.rs:81-101`). The
     ADR therefore states a minimum window (section 7.2).
4. **D4. Creation privileges.**
   - **SAFE DEFAULT:**
     - Add `CREATE_CATALOG`, `CREATE_SCHEMA` and `CREATE_TABLE` with the
       applicability in section 3.3.
     - The whole PATCH is validated before any write.
     - Only the metastore admin holds the creation privileges by default.
     - The creator becomes owner.
     - Location-bearing creation stays admin-only.
   - **OVERRIDE:** Opt-in starter grants in the bootstrap file. For example,
     `USE_CATALOG` plus `CREATE_SCHEMA` on `default` for a named principal.
   - **GUARDRAIL:**
     - Usage on the parents is required.
     - A rename needs `CREATE_TABLE` at the destination.
     - Register and replace need separate authorization.
     - Unmodeled names return 400.
5. **D5. Existence disclosure.**
   - **SAFE DEFAULT:** One predicate (section 10). When the caller can neither
     see an object nor learn of its existence, the response is uniform by verb:
     reads get 404 and mutations get 403.
   - **OVERRIDE:** Grant `BROWSE` at catalog level for discoverability. There
     is no existence-mode flag.
   - **GUARDRAIL:**
     - Filter before paginating, and fail closed if a list's filter was not
       applied.
     - Detailed reasons go only to audit.
     - The same rule covers every disclosure path in section 10.3.
     - Timing is measured separately.
6. **D6. Principal provisioning.**
   - **SAFE DEFAULT:**
     - An explicit admin API, limited to the workspace compatibility pilot.
     - Unknown subjects are denied.
     - IDs are immutable and bound to the issuer.
     - Principals are disabled, never deleted or recycled.
   - **OVERRIDE:** After the tenant identity root ships, opt-in just-in-time
     registration at tenant level. It is audited, grants nothing and never
     reactivates a principal.
   - **GUARDRAIL:**
     - Grants and transfers to disabled or unknown principals are rejected.
     - A login cannot reactivate a principal.
   - **Conflict:** "Issuer-qualified subject" goes beyond the code. Today the
     API verifies one configured issuer and uses its principal claim
     (`crates/arco-api/src/context.rs:72-87`). So the record stores the issuer,
     and qualification across several issuers waits for ADR-044.
7. **D7. Groups.**
   - **SAFE DEFAULT:** Return 501 until membership comes from the identity cut.
   - **OVERRIDE:** None in the groundwork. Later, nested groups, an
     all-principals group and immutable provider IDs.
   - **GUARDRAIL:**
     - No token `groups` claims.
     - No group grant that compiles to nobody.
     - Privileged groups are protected from nesting and from rebinding.
     - Propagation is documented as bounded by the identity-cut refresh.
8. **D8. Bootstrap and recovery.**
   - **SAFE DEFAULT:** An offline command plus a declarative file, following
     the receipt protocol in section 5.2. There is no route, no first caller
     and no credential on disk.
   - **OVERRIDE:** Several principals, including break-glass. Once groups
     exist, a group. `--recover` covers both a disabled principal and an
     active principal that lost its grant.
   - **GUARDRAIL:**
     - The last-admin invariant (409).
     - The bootstrap principal can never be assumed through token exchange.
     - Readiness flags scopes without an administrator.
   - **Conflict:** Scopes are discovered from tokens, so readiness can check
     only known scopes (section 14.4). Every other scope fails closed.
9. **D9. Rollout.**
   - **SAFE DEFAULT:**
     - Two enforcement releases, after the release 0 reader patch, with no off
       switch.
     - Existing enforcement stays active through both releases.
     - Release 2 gates are in section 14.5.
   - **OVERRIDE:**
     - Release 1 runs shadow evaluation everywhere and emits `would_deny`.
     - Operators can preview impact read-only, scope by scope.
     - Later tightening uses named, temporary compatibility flags.
   - **GUARDRAIL:**
     - Polaris-style readiness checks.
     - The dry-run exits non-zero on blocking findings.
     - No inert grants.
     - Ambiguous legacy grants stay inert without an approved mapping.
     - Rollback compatibility is verified before the first new-format write.
10. **D10. Revocation timing.**
    - **SAFE DEFAULT:**
      - Each request is authorized at the watermark and cut it reads at
        admission.
      - An admitted request may finish.
      - The bounds are documented per mechanism: grants from the next request,
        groups within the identity-cut refresh, and credentials until their
        TTL.
    - **OVERRIDE:** A configurable cap on credential TTL. Revalidation at
      commit time is off.
    - **GUARDRAIL:**
      - On a deny, one re-read of the latest watermark. It replaces the cut and
        never mixes two cuts.
      - Deny if the view cannot load or is not fresh.
      - The audit record carries the watermark.

## Cross-cutting guardrails

- **Admission before any durable effect,** on every path (section 1.2).
- **Principal admission before** ownership, grants or replay confer anything.
- **Visibility.** One predicate for lookups, lists, errors, validators, lineage,
  inventory, receipts and discovery.
- **The last-admin invariant.**
- **Production readiness checks,** with severities and fixes.
- **The `privileged_self_grant` audit reason.**
- **Rejected grants.** Inert grants, grants to disabled or unknown principals,
  and group grants.
- **Management never satisfies** credential vending or location disclosure.
- **Credential rotation and incident reset** are separate, and both are
  audited.
- **Evidence includes authorization state.** Backup, restore and migration
  evidence include authorization state and identity cuts.
- **No global disable.** Temporary, named, strict-by-default compatibility
  flags only.
- **Stale denies.** A stale deny gets one re-read, and an unavailable view
  denies.

## Alternatives considered

- **Keep checks in the adapters.** Rejected, because of G2, G3 and G8.
- **Mirror ownership into the metastore ledger.** Rejected. A dual write
  without atomicity leaves ownerless or orphan securables.
- **Keep name-keyed container grants and rewrite them on rename.** Rejected.
  Re-creating a dropped name still mis-binds.
- **An external authorization engine.** Rejected. It would be a second grant
  authority and a database dependency.
- **First-caller admin, allow-all start, token groups, or management that
  implies data access** (Lakekeeper `project_admin`, Polaris
  `CATALOG_MANAGE_CONTENT`). Rejected.

## Consequences

- One policy covers native, UC, Iceberg, HTTP transactions and gRPC. A new
  adapter cannot skip admission.
- Legacy idempotency markers move under the writer fence.
- The transaction service and root transactions admit before they claim.
- Iceberg publication is reordered so that the catalog commit is the single
  point of visibility.
- Administrators must self-grant data access, which is audited.
- Release 2 removes the legacy rules. Deployments must pass the per-scope gates
  first.
- Formats change behind a release 0 reader floor.
- Group grants remain unavailable until the tenant identity root ships.

## Remaining owner questions

1. **The Iceberg write-credential signal.** The Iceberg REST load request does
   not say whether the engine will write. The safe default maps a load to read
   credentials. Options:
   - **(a)** Vend write credentials on load to `MODIFY` holders. This is
     engine-compatible but not bound to the operation.
   - **(b)** Require an explicit write-intent signal. This is bound to the
     operation, but engines must opt in.
   - **(c)** Make (a) a per-catalog opt-in, with (b) as the default.

   Recommendation: (c).
2. **The release 0 reader patch.** The review requires a rollback-compatible
   format rollout. Section 14.3 answers that with a reader-only patch on the
   current release line. Options:
   - **(a)** Accept the patch release.
   - **(b)** Accept a documented no-rollback boundary at the first write in
     release 1.

   Recommendation: (a).
3. **Durable decision audit before release 2.** ADR-038 calls for durable
   allow and deny evidence. Today only a tracing sink exists (section 15).
   Options:
   - **(a)** Gate release 2 on a durable object-store sink.
   - **(b)** Ship release 2 with a readiness WARN, and track the sink as a
     follow-on.

   Recommendation: (a), because release 2 is when denials start.

## Related references

- [Catalog authorization groundwork plan](../plans/2026-11-29-catalog-authorization-groundwork.md)
- [ADR-019](adr-019-existence-privacy.md), [ADR-038](adr-038-catalog-threat-model.md),
  [ADR-043](adr-043-s3-state-token-authority.md),
  [ADR-044](adr-044-tenant-level-identity-authority.md)
- [Catalog Privilege Matrix](../guide/src/reference/catalog-privilege-matrix.md)
- Held PRs: #508 (Iceberg), #509 (native and UC), #510 (Iceberg ETag, stacked on
  #508), #481 (typed grant matching).

### Comparative evidence

- **Unity Catalog OSS at `f59e83d35fcd4a99415711d0d6551325a156f43c`:**
  - [`AuthorizeExpressions.java`](https://github.com/unitycatalog/unitycatalog/blob/f59e83d35fcd4a99415711d0d6551325a156f43c/server/src/main/java/io/unitycatalog/server/auth/AuthorizeExpressions.java):
    parent ownership passes DDL checks but not credentials, and a metastore
    admin is denied table credentials.
  - [`docs/server/auth.md`](https://github.com/unitycatalog/unitycatalog/blob/f59e83d35fcd4a99415711d0d6551325a156f43c/docs/server/auth.md):
    `MANAGE` does not imply data; the temporary `strict-privilege-checks`
    flag; filtered listings with continuation tokens.
  - [`UnityAccessEvaluator.java`](https://github.com/unitycatalog/unitycatalog/blob/f59e83d35fcd4a99415711d0d6551325a156f43c/server/src/main/java/io/unitycatalog/server/auth/decorator/UnityAccessEvaluator.java):
    a stale deny triggers one refresh.
  - [`UnityAccessUtil.java`](https://github.com/unitycatalog/unitycatalog/blob/f59e83d35fcd4a99415711d0d6551325a156f43c/server/src/main/java/io/unitycatalog/server/auth/decorator/UnityAccessUtil.java):
    first-start admin creation, which Arco does not copy.
- **Databricks Unity Catalog:**
  - [privileges reference](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference):
    `MANAGE` does not grant data, `BROWSE` needs no `USE CATALOG`, and
    metastore privileges do not inherit.
  - [admin privileges](https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/admin-privileges):
    admins self-grant data access, and the grant is audit-logged.
  - [`TABLE_OR_VIEW_NOT_FOUND`](https://docs.databricks.com/aws/en/error-messages/table-or-view-not-found-error-class):
    no-access lookups report not-found.
- **Apache Polaris at `a0a1f1385238920d4cdc40b16673c1a657a9342d`:**
  - [access control](https://polaris.apache.org/in-dev/unreleased/managing-security/access-control/):
    `catalog_admin` is not a data reader.
  - `ProductionReadinessChecks.java` (readiness severities and the audited
    ignore flag) and `AuthBootstrapUtil.java` (offline bootstrap) at the
    [pinned tree](https://github.com/apache/polaris/tree/a0a1f1385238920d4cdc40b16673c1a657a9342d).
  - [admin tool bootstrap](https://polaris.apache.org/in-dev/unreleased/admin-tool/#bootstrapping-realms-and-principal-credentials).
- **Lakekeeper (do-not-copy patterns):**
  - [authorization configuration](https://docs.lakekeeper.io/docs/latest/configuration/#authorization):
    the `allowall` default.
  - [bootstrap](https://docs.lakekeeper.io/docs/latest/bootstrap/): first-caller
    administrator.
  - [OpenFGA roles and reconcile limits](https://docs.lakekeeper.io/docs/latest/authorization-openfga/):
    `project_admin` reads data, and a lost store needs its tuples restored.
