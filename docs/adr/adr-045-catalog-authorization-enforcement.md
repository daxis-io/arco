# ADR-045: Catalog Authorization Enforcement

## Status

Proposed

This ADR is the design record. Nothing in it is implemented yet. The phased
implementation plan is
[Catalog authorization groundwork](../plans/2026-11-29-catalog-authorization-groundwork.md).

This is revision 7. It resolves the last blocker from the re-review of
revision 6. The recovery-only transition for an orphaned ledger slot
(section 5.5) now ends with a recovery-specific exit check, not with
migration verification. Section 5.5 also records the resume contract for
that transition.

Revision 6 added the transition itself, together with its narrow exception to
marker publication (section 14.3).

Revision 5 recorded four activation decisions:

- the ledger protocol starts only after old writers drain (section 5.2);
- the bootstrap admin is bound in an explicit step after the marker
  (section 14.3);
- migrated grants stay staged until release 2 (section 12.3);
- the class B allow acknowledgement must arrive before the first durable
  effect (section 15.3).

The owner decided the last four questions on 2026-11-29 (D11 to D14 under
[Decisions](#decisions)), so no owner questions remain open. Proposed phase
criteria are listed under
[Deferred to phase acceptance criteria](#deferred-to-phase-acceptance-criteria).

Related ADRs:

- It refines the catalog threat model in
  [ADR-038](adr-038-catalog-threat-model.md).
- It implements the catalog side of contracts 1, 2, 3, 5, 6 and 7 in
  [ADR-044](adr-044-tenant-level-identity-authority.md).
- It relies on [ADR-043](adr-043-s3-state-token-authority.md).
- It keeps the existence-privacy goal of [ADR-019](adr-019-existence-privacy.md).

Code citations are against `main` at `a56dafab`, unless a PR head is named. PR
heads are written `<sha>:<path>:<line>`.

## Context

### What exists

#### Grant compiler

`compile_permissions` builds owner rows and direct and inherited grant rows into
an indexed view (`crates/arco-catalog/src/authz/compiler.rs:213-291`).

- Lookups are keyed by principal, object ID and object type
  (`crates/arco-catalog/src/authz/compiler.rs:182-205`).
- An owner row is `MANAGE` with grant option
  (`crates/arco-catalog/src/authz/compiler.rs:293-307`). `MANAGE` implies every
  privilege (`crates/arco-catalog/src/authz/privileges.rs:60-62`).
- Only active principals that are not external subjects compile
  (`crates/arco-catalog/src/authz/compiler.rs:231-235,309-314`).
- A grant whose privilege does not parse is ignored
  (`crates/arco-catalog/src/authz/grants.rs:31`).
- Securables come only from catalog-object records, and the hierarchy is flat
  (`crates/arco-uc/src/permissions.rs:182-260`).
- Grant replay keeps the latest event for each grant ID
  (`crates/arco-catalog/src/metastore/replay.rs:84-86`).

#### View admission and the production source

- `admits_tenant_identity_cut` checks the scope and shape of a view's identity
  cut (`crates/arco-catalog/src/authz/compiler.rs:147-157`).
- The source establishes freshness through a watermark read
  (`crates/arco-uc/src/permissions.rs:125-171`).
- The production source is `MetastorePermissionSource`
  (`crates/arco-api/src/server.rs:220`).
- Native storage governance calls `AuthzDecision::evaluate` directly
  (`crates/arco-api/src/routes/storage_governance.rs:74`).

#### Metastore ledger

An append follows these steps:

1. reserve the sequence. The reservation stores the event ID
   (`crates/arco-catalog/src/metastore/ledger.rs:84-111`);
2. write the pending watermark (`:147`);
3. write the event with `DoesNotExist` (`:148-162`);
4. advance the latest watermark (`:192`).

Failure and recovery behavior:

- A retry succeeds only on exact bytes (`:118-131`).
- **A writer deletes its own reservation** after a content mismatch or a
  failed write (`:133-137,155-160,176-181`).
- `latest_watermark` fails closed while the watermark is pending
  (`:268-306`), and `governance_mutation_view` calls it first (`:242-266`).
  An ordinary writer therefore cannot repair a pending watermark.
- Replay folds event files in sequence order
  (`crates/arco-catalog/src/metastore/replay.rs:166-170`).

Storage writes take a `DoesNotExist` or `MatchesVersion` precondition, but
`delete` is unconditional (`crates/arco-core/src/storage.rs:38-44,188`).

#### Object IDs and Iceberg register

- Command constructors mint UUIDv7 IDs
  (`crates/arco-catalog/src/catalog_authority.rs:4805,4885,4962`;
  `crates/arco-catalog/src/writer.rs:3207`).
- Register reads the supplied metadata first
  (`crates/arco-iceberg/src/routes/tables.rs:1144-1150`). It then:
  1. validates the destination (`:1175`);
  2. has the catalog mint the ID (`:1212`);
  3. rewrites the metadata UUID (`:1228-1232`);
  4. writes new metadata (`:1233-1250`);
  5. writes the pointer (`:1264`).

#### Mutation paths

- **`control/v1`.** One transaction loads the receipt, applies the command and
  commits the receipt atomically with a head CAS
  (`crates/arco-catalog/src/catalog_authority.rs:5047-5088,5124-5180`;
  `docs/adr/adr-043-s3-state-token-authority.md:54-59`).
- **Legacy writer.** It is the default authority
  (`crates/arco-catalog/src/catalog_authority.rs:580-589`). One lock hold
  covers resolution and publication; see drop at
  `crates/arco-catalog/src/writer.rs:6756,6791`.
- **Transaction service.**
  - It claims, writes `Prepared` and then applies
    (`crates/arco-api/src/control_plane_transactions.rs:946-1040`).
  - A root takes the root lock (`:549-556`) and holds it through child
    execution and super-manifest publication (`:586-690`).
  - A root allows one child per domain (`:227-237`).
  - On error, a root is aborted (`:327-334`).
- **Durable handles.** A handle builds one participant for each staged
  mutation, so it can hold several catalog mutations
  (`crates/arco-api/src/control_plane_transactions/handles.rs:1808-1830`). The
  handle is prepared at `:1878-1975` and committed at `:2349-2431,2462`.
- **Native Delta.**
  - `replay_committed` finalizes, which is a write
    (`crates/arco-delta/src/coordinator.rs:386-399`).
  - `replay_finalized_commit` serves the case where the placement is gone
    (`:408`).
  - Staging writes a fresh ULID path (`:505-512`).

#### Receipts, audit and identity

- **Receipts.**
  - A receipt stays replayable for at least 24 hours. It is purged only by
    maintenance (`crates/arco-catalog/src/catalog_authority.rs:81-101`).
  - Restore deletes receipts (`:103-116`).
- **Audit.**
  - `AuditSink::emit` returns nothing and `flush` has no acknowledgement
    (`crates/arco-core/src/audit.rs:508-518`).
  - `emit_checked` always returns `Ok` in best-effort mode (`:579`).
  - The only production sink writes to tracing (`:550,618`;
    `crates/arco-api/src/server.rs:217`).
- **Request IDs.** Clients may supply them
  (`crates/arco-api/src/context.rs:241`).
- **JWT.** The issuer, audience and principal claim are checked at
  `crates/arco-api/src/context.rs:153-162`. In debug and dev posture, headers
  decide identity instead (`:72-87`).

#### Guarded consumers today

| Consumer | Guard | Citation |
|---|---|---|
| Managed Delta allocation | Owner is the principal, plus `CREATE_TABLE` on `turntable.verification` | `crates/arco-api/src/routes/delta.rs:169-173,395-409`; `crates/arco-catalog/src/managed_delta.rs:18-20` |
| Native Delta stage and commit | Table `MODIFY` | `crates/arco-api/src/routes/delta.rs:379-393` |
| UC Delta preview | Table `SELECT` or `MODIFY` | `crates/arco-uc/src/routes/delta_commits.rs:192-200,731,983` |
| UC table create | `CREATE_TABLE` on `catalog.schema` | `crates/arco-uc/src/routes/tables.rs:377-394` |
| Governed-read discovery | Allowlist, plus table `BROWSE` or `SELECT` | `crates/arco-uc/src/routes/table_reads/discovery.rs:85-99` |
| UC credentials | Path authorization, then metastore-watermark revalidation before disclosure | `crates/arco-uc/src/routes/credentials.rs:300-316,518-555` |
| Storage governance | Metastore `MANAGE` | `crates/arco-uc/src/routes/external_locations.rs:333-338` |
| Worker-pull | Managed-root revocation guard | `crates/arco-api/src/worker_pull_pilot/native_delta.rs:40-70` |

The Flow smoke worker sends a caller-chosen table location
(`crates/arco-api/src/bin/arco_flow_worker.rs:339-349`).

### Gaps

| ID | Gap | Evidence |
|---|---|---|
| G1 | No provisioning: no principal or object writer, no grant API, no bootstrap, no owner | `crates/arco-catalog/src/metastore/events.rs:255-276`; `crates/arco-uc/src/routes/permissions.rs:166-172,225-247,392-397` |
| G2 | Checks live only in HTTP adapters, so gRPC is unchecked | `crates/arco-api/src/grpc_transactions.rs:277-307,409-440` |
| G3 | Authorize by ID, mutate by name | `crates/arco-catalog/src/catalog_authority.rs:977-1036`; `crates/arco-iceberg/src/routes/tables.rs:353,383,401,1206-1212` |
| G4 | Name keys, untyped matching, metastore suppression and null-parent namespaces | `crates/arco-uc/src/routes/tables.rs:380`; `crates/arco-catalog/src/authz/compiler.rs:223-227,316-323`; `crates/arco-uc/src/permissions.rs:212-232`; `crates/arco-catalog/src/writer.rs:3164-3177` |
| G5 | Group membership is empty | `crates/arco-uc/src/permissions.rs:256-260` |
| G6 | The Flow smoke flow has no identity and uses a custom location | `crates/arco-api/src/bin/arco_flow_worker.rs:230-256,339-349,705-725` |
| G7 | Disclosure differs by protocol | `crates/arco-uc/src/routes/tables.rs:139,245`; `crates/arco-api/src/routes/catalogs.rs:262`; `crates/arco-api/src/routes/lineage.rs:319` |
| G8 | Durable effects happen before admission | `crates/arco-catalog/src/idempotency.rs:686-716`; `crates/arco-api/src/routes/catalogs.rs:394,412-428`; `crates/arco-api/src/control_plane_transactions.rs:247,310,946-1040` |
| G9 | Each protocol has its own commit and publication path | `crates/arco-uc/src/routes/delta_commits.rs:169-200,947-983`; `crates/arco-api/src/routes/delta.rs:322-376,514-547`; `crates/arco-iceberg/src/coordinator.rs:229-252` |
| G10 | Ledger slots have no fenced owner, and audit is not durable | `crates/arco-catalog/src/metastore/ledger.rs:133-181`; `crates/arco-core/src/audit.rs:508-579` |

## Decision

### 1. Admission: one boundary and one order

#### 1.1 Components

- **`CatalogCaller`.** It holds the verified principal, the request scope and a
  server-issued request record ID. A client-supplied request ID is kept only
  for correlation.
- **Principal admission.** The principal must be known, `Active` and of an
  eligible kind. Ownership, grants and replay confer nothing without
  admission.
  - **New evaluator.** It also requires the principal to be bound to an issuer
    and claim (section 6.1).
  - **Release 1 legacy arm.** It admits principals as today and does not
    require a binding, so release 1 does not change legacy decisions.
  - **Release 2.** The binding is required everywhere (section 14.2).
- **`CatalogAuthorizer`.** It holds:
  - the admitted view;
  - the requirements (section 3.6);
  - visibility (section 10);
  - the decision mode: `Enforce`, `Shadow`, or `Transition` in release 1.
- **Admission evidence.** Evidence freezes:
  - the command;
  - the caller;
  - the resolved chain (ID, type, owner and parent of each element);
  - the placement;
  - the catalog snapshot version or token;
  - the permission watermark and identity cut;
  - the decision.

  Every durable record that admission produces stores this evidence.

#### 1.2 The admission order

1. **Shape.** Validate the request without reading state; a bad request gets
   400.
2. **Caller.** Admit the principal.
3. **Replay admission.** Do a read-only receipt lookup (section 7). A committed
   receipt ends the request with a replay. A prepared or in-progress receipt
   can be recovered only by its recorded principal.
4. **Permission view.** Load one view. After a deny, re-read it once
   (section 3.5).
5. **Fenced admission.** Resolve the chain, check the expected identity,
   evaluate visibility and the requirement, then freeze the evidence.
6. **Durable effects.** Only now may the path write a claim, `Prepared`, a
   handle state, a root child, an intent, a staged object, a metadata file or a
   pointer.
7. **Apply.** Apply under the writer fence, following section 1.3.
8. **Commit.** Record the evidence.

**Fences.**

- A **catalog writer fence** covers one writer call: a `control/v1` transaction
  or one legacy lock hold.
- The **root coordinator fence** is the root lock. It serializes roots.
  - **Today** the lock is taken at
    `crates/arco-api/src/control_plane_transactions.rs:549-556`, after the
    root claim at `:247`, and held through child execution and super-manifest
    publication (`:586-690`).
  - **Proposed change:** take the lock before the claim, so it covers the
    claim as well.
- **Lock order** is always root lock, then writer lock. A writer never takes
  the root lock, and no other cross-domain lock exists.

**Admission reads and payload reads.**

- Admission may read authority state: catalog records, the permission view,
  storage-governance and placement records, and the event-stream registry.
  Their outcomes reach the caller only through section 10.
- Payload reads come after admission authorizes them. Payloads are
  client-supplied metadata, staged objects and logs.

**Decision audit records** are the audit output (section 15). They are not
durable effects of the request.

#### 1.3 Apply, re-admission and recovery

**Three kinds of apply.**

| Kind | When | Rule |
|---|---|---|
| **Fresh apply, target unchanged** | Nothing durable has been applied, and the catalog snapshot version equals the evidence | Apply under the admitted evidence and *its* permission cut. No re-evaluation, because an admitted request may finish (D10). |
| **Fresh apply, snapshot moved** | Nothing durable has been applied, and the snapshot version differs | Run full re-admission under the apply fence, on the **current** catalog state and a **fresh** permission cut. The original admission's premises are void. If it allows with the same chain IDs and placement, apply and record the new evidence. Otherwise the result is `admission_conflict`. |
| **Recovery of a durable append** | The exact effect of the frozen command already exists | **Finalize only.** Verify the effect against the frozen command, then record the receipt and outcome. The mutation is never re-run, and the object is never re-authorized. A request-path driver must be the recorded principal and is re-admitted at step 2. Maintenance finalizes as a system actor. |

**`admission_conflict`** is terminal: HTTP 409 and gRPC `ABORTED`. The claim
records it, `Prepared` is aborted, and nothing is published.

**Per-path rules.**

| Path | Contract |
|---|---|
| `control/v1` DDL | Steps 3 to 8 run inside `execute` and `execute_v2` (`crates/arco-catalog/src/catalog_authority.rs:5077-5088,5168-5177`). The receipt commits atomically with the mutation. |
| Legacy writer DDL | One lock hold covers admission, the writer's idempotency record and publication. Adapter claims (`crates/arco-api/src/routes/catalogs.rs:394,695,1011`) and replay by name (`:412-428`) are removed. |
| Legacy transaction service | 1. Lookup. 2. `admit`. 3. Claim and `Prepared` with evidence. 4. Apply, using the table above. |
| Root transactions | 1. Catalog children are admitted before the root claim; metastore children get 501. 2. Under the root fence, the **catalog child runs first**. <br>**Terminal statuses:** <br>• `committed`. <br>• `admission_conflict`: no child is visible. <br>• `partially_applied`: the catalog child is visible and the orchestration child failed. <br>The root error path must not abort a root whose catalog child is visible, as it does today (`crates/arco-api/src/control_plane_transactions.rs:327-334`). It records `partially_applied` with the visible child's commit and reports it. Recovery, by the recorded principal or by maintenance, re-drives the orchestration child under the root fence and publishes the super-manifest. A visible catalog child is never undone. |
| Durable handles | **Release 2 supports at most one catalog participant per handle.** The cap counts catalog children nested in root mutations. <br>• A handle with more fails at stage or prepare with 400 `handle_catalog_participant_limit`, before any publication. In release 1 such handles are reported in shadow. <br>• Prepare admits the catalog participant and freezes its evidence through the prepare CAS. <br>• Commit runs that participant first, under the table above. <br>• If it ends in `admission_conflict`, nothing is published. <br>• If a later orchestration participant fails, the handle is `partially_applied` and is recovered like a root. |
| Work prepared before the upgrade | The request path refuses to drive it, with 409 `prepared_without_admission_evidence`. Operators drain it before release 2. |
| gRPC | Covered by the transaction-service rows. Parity holds for the legacy operations it supports, until the listener is removed (`docs/adr/adr-043-s3-state-token-authority.md:74-75`). |

#### 1.4 Restrictions that stay

- `control/v1` table commits stay rejected until each operation has an
  authority path:
  - `crates/arco-api/src/routes/delta.rs:90,165,252,328,525`;
  - `crates/arco-uc/src/routes/delta_commits.rs:952`;
  - UC event streams and usage;
  - `crates/arco-iceberg/src/routes/tables.rs:711`;
  - `crates/arco-iceberg/src/routes/catalog.rs:168`.
- The legacy transaction service keeps rejecting `control/v1`
  (`crates/arco-api/src/control_plane_transactions.rs:932-940`).
- An allow-all authorizer is compiled only for tests.

### 2. Securable identity

- **Securable references.** A securable is `SecurableRef { type, id }`. Two
  references are equal only when both type and ID are.
- **IDs.**
  - The metastore ID is synthesized from the scope.
  - Catalog, schema and table IDs are authority record IDs.
  - The chain comes from `schema.catalog_id` and `table.schema_id`.
- **Grants name typed IDs.**
  - A rename keeps the ID.
  - A drop ends it.
  - A re-created object gets a new ID.
- **Null-parent namespaces.** Before migration, the chain of a legacy namespace
  with a null parent is the metastore, then the namespace. While such
  namespaces exist, the writer refuses to rename or delete `default`.
  Migration reparents them to `default`'s ID (section 12).

### 3. Privilege model

#### 3.1 Principal admission comes first

Ownership, grants and replay apply only to an admitted caller. A disabled owner
keeps the ownership record, but it confers nothing.

#### 3.2 Classes and implication

| Class | Privileges |
|---|---|
| Data | `SELECT`, `MODIFY` |
| Management | `MANAGE`: grant, revoke, transfer, alter, rename, drop and descriptive metadata read |
| Creation | `CREATE_CATALOG`, `CREATE_SCHEMA`, `CREATE_TABLE` |
| Usage | `USE_CATALOG`, `USE_SCHEMA` |
| Discovery | `BROWSE` |
| Storage | `READ_FILES`, `WRITE_FILES`, `CREDENTIAL_MINT`, on storage-governance securables only |

The V2 `Privilege::implies` rule:

- `MANAGE` implies `BROWSE` and the usage privileges.
- `MANAGE` never implies creation, data or storage privileges (D2, D14).
- Every other privilege implies only itself.

#### 3.3 Applicability and inheritance

| Privilege | Grantable on | Applies to |
|---|---|---|
| `MANAGE` | metastore, catalog, schema, table | the object and its descendants, as management only |
| `BROWSE` | metastore, catalog | the object and its descendants, as discovery only |
| `USE_CATALOG` | catalog | that catalog |
| `USE_SCHEMA` | catalog, schema | that schema, or every schema in the catalog |
| `CREATE_CATALOG` | metastore | the metastore |
| `CREATE_SCHEMA` | catalog | that catalog |
| `CREATE_TABLE` | catalog, schema | that schema, or every schema in the catalog |
| `SELECT` | metastore, catalog, schema, table | tables at or below the object |
| `MODIFY` | catalog, schema, table | tables at or below the object |
| Storage privileges, and `MANAGE` on storage securables | storage-governance securables | Unchanged. Existing grants stay effective, and the existing storage-governance routes administer them. |

Any other pairing is `privilege_not_applicable` for a new addition. Removing an
existing row of that kind is always allowed (section 6.2).

#### 3.4 Ownership

- **An object's owner** holds every privilege that applies to the object. That
  includes data, and creation inside an owned container.
- **A container's owner** holds `MANAGE` on the container's descendants. That
  is management only.
- **Storage-governance securables.** Ownership never satisfies a storage
  privilege on them.

#### 3.5 Decision rule and cut

An admitted caller holds `p` on `s` when, for some element `e` of `s`'s chain,
either of these is true:

- the caller owns `e` and `p` follows from section 3.4;
- a grant on `e` applies to `s` and implies `p`.

Each request uses one view, at the watermark it read when it was admitted.

After a deny, the server re-reads the latest watermark once. It then re-runs
principal admission, visibility and every requirement on the replacement view.
It never mixes two cuts.

A source error, or freshness the source cannot establish, denies.

#### 3.6 Requirements

| Operation | Every listed requirement must hold |
|---|---|
| Create catalog | `CREATE_CATALOG` on the metastore. A custom storage root also needs metastore `MANAGE`. |
| Alter, rename or drop a catalog | `MANAGE` on the catalog |
| Create schema | `USE_CATALOG`, and `CREATE_SCHEMA` on the catalog. A custom storage root also needs metastore `MANAGE`. |
| Alter, rename or drop a schema | `USE_CATALOG`, and `MANAGE` on the schema |
| **Create a table in server-managed placement** | `USE_CATALOG` and `USE_SCHEMA`, plus `CREATE_TABLE` on the schema. The caller supplies no location. The server derives the placement from the schema's or catalog's approved managed root, records it, and returns the bound location. Data writes must stay under it. |
| Create a table with a client-supplied location | Everything managed creation requires, plus metastore `MANAGE` and **placement admission**. Placement admission requires the location to resolve to an approved governed placement and to pass governed-location validation (`crates/arco-uc/src/routes/tables.rs:365-394`). |
| Register existing files | Everything custom-location creation requires, plus **source admission**. The source metadata location must lie in an approved governed placement before it is opened, and every location the metadata declares must lie under the admitted placement. Registration does not open manifests or data files. Arco-vended credentials are scoped to the admitted placement, so referenced files outside it cannot be read through them (section 11). |
| Register with overwrite | Everything registration requires, plus `MANAGE` on the replaced table |
| Alter or drop a table | `USE_CATALOG` and `USE_SCHEMA`, plus `MANAGE` on the table. Location-bearing fields also need placement admission. |
| Rename a table | Everything altering requires, plus `CREATE_TABLE` at the destination |
| Transfer ownership | `MANAGE`, and an active new owner (section 4.3) |
| Commit table data or metadata | `USE_CATALOG` and `USE_SCHEMA`, plus `MODIFY` on the table |
| Load full metadata, or any response with storage fields | `USE_CATALOG` and `USE_SCHEMA`, plus `SELECT` or `MODIFY` |
| Get descriptive metadata | Visibility (section 10) |
| List | Visibility of the parent, then a visibility filter on each item |
| Vend or re-mint credentials | Section 11 |
| Read or patch permissions | `MANAGE` on the securable |
| Whole-workspace snapshot artifacts | Metastore `SELECT` (section 10.4) |
| Storage governance | Unchanged: metastore `MANAGE` |

A UC update that combines fields is one fenced command. It must meet the
requirement of every field it changes.

**Metastore `MANAGE`** satisfies alter, drop, transfer and grant requirements
throughout the metastore, and it is audited as administrative DDL. It does not
confer creation (D14):

- Bootstrap grants the admin `CREATE_CATALOG`.
- To create inside a catalog that another principal owns, the admin grants
  themselves the needed creation privilege. That self-grant is audited as
  `privileged_self_grant`, and no ownership transfer is needed.

### 4. Ownership

#### 4.1 On create

- **Recording.** Once the scope's format marker exists (section 14.3), every
  create by an admitted caller records `owner_principal_id`, in the same
  transaction or lock hold as the object. Before the marker, objects are
  created unowned in the old formats.
- **No principal.** A dev-posture create without a principal is unowned and
  emits `would_deny` in release 1. Release 2 denies it.
- **Formats.** V2 `control/v1` records
  (`crates/arco-catalog/src/catalog_authority.rs:624-666`), and a nullable
  Parquet owner column (`docs/adr/adr-006-schema-evolution.md:23`). V1 records
  decode as unowned.

#### 4.2 Unowned objects

Grants, container ownership and the metastore admin still apply to an unowned
object.

#### 4.3 Transfer

`TransferOwner { expected_id, new_owner }` is a fenced command, shipped in P5.

- It requires `MANAGE`.
- The new owner must be an active, eligible principal, bound to the current
  identity configuration.
- **Audit.**
  - A transfer to oneself is audited as `privileged_ownership_escalation`.
  - Any other transfer is audited as `ownership_transfer`.

#### 4.4 Audit actor

The principal ID replaces the `api` and `api:{tenant}` actors at:

- `crates/arco-catalog/src/catalog_authority.rs:3555`;
- `crates/arco-api/src/routes/catalogs.rs:452`;
- `crates/arco-api/src/control_plane_transactions.rs:2118-2121`.

### 5. Bootstrap, ledger slots and administrator continuity

#### 5.1 Surface and scope

`arco-api bootstrap-metastore` runs either from a command line or from a
declarative file.

- **What it is not.** It is an offline operation. No HTTP route bootstraps, no
  first caller becomes admin, and no credential lands on disk.
- **Pilot only.** It creates principals only for the workspace compatibility
  pilot (`crates/arco-core/src/control_plane_scope.rs:49-56`).
- **Other roots** need an existing tenant principal at a named identity cut
  (`docs/adr/adr-044-tenant-level-identity-authority.md:76-79`). Until that
  authority exists, bootstrap there fails with `identity_authority_required`.
- **What the admin gets.** Metastore `MANAGE` and `CREATE_CATALOG`.
- **The file** can also name break-glass principals, opt-in starter grants
  (D4) and probe principals.

#### 5.2 One owner per ledger slot

Every governance writer uses one slot-ownership protocol. That includes
bootstrap, the grant and principal services, migration and repair.

**Protocol activation needs a drain first. This is decided.**

- Old governance writers delete reservations on failure and after ambiguous
  appends (`crates/arco-catalog/src/metastore/ledger.rs:133-181`). Matching
  reservation bytes therefore cannot prove ownership while old writers share
  the scope.
- So no new-protocol reservation or adoption happens in a scope until every
  pre-release-1 governance writer for that scope has drained.
- The operator attests the drain through `authz-cutover --activate-protocol`.
  That command writes a per-scope **protocol-activation record**. See the
  activation reader rollout and rollback requirements below.
- Without that record, release-1 binaries keep using today's protocol in the
  scope. Bootstrap and the grant service refuse to run there, with
  `ledger_protocol_not_active`. This is the **mixed-writer rejection**.
- No mixed-writer protocol is defined.
- Rolling back after activation is a whole-scope swap. Release-1 governance
  writers stop before old ones start, so the two protocols never write the
  same scope at once.
- **Activation records belong to one deployment.** A whole-scope rollback
  invalidates the scope's activation record. Re-upgrading then needs a fresh
  drain and a new attestation. A record from an earlier deployment never
  certifies a later drain. How the record identifies its deployment is a
  phase criterion.

The offline admin binary has an internal reader for deployment-registry v3
evidence. Its future caller must load the reviewed deployment identity projection
and pass explicitly configured, trusted GCS clients for the independent registry
and allocated workspace storage. The reader matches both client bucket names
against that projection before reading, checks the ready ADR-048 allocation
against the local claim, and verifies the expected attempt and workspace
generation on the current steady record. One bounded GCS GET supplies both the
record and the opaque token that versions that registry object. The broader
evidence carries the reviewed identity, workspace allocation, deployment
attempt, and workspace generation.

The internal CAS prepares its registry and workspace clients from explicit
production GCS keys and reads the evidence through those clients. It can rewrite
only the same verified, canonical steady v3 bytes on
`admin/authz-deployment/current.json`, with a precondition on the observed GCS
generation. A generation mismatch refuses the write even if the object bytes
match. A lost acknowledgement leaves the outcome unconfirmed. Loopback fixtures
exercise both outcomes of a lost acknowledgement and the generation precondition.
Live GCS CAS behavior remains unqualified here.

[The arco-ops v3 producer](https://github.com/daxis-io/arco-ops/blob/30b4a78f9a63ae89b60568319ae64878573b4cba/deployment/platform/authz-deployment.py#L313-L342)
accepts `steady` and `transitioning`. Its test-only `activating` record exercises
contention. The internal hold reader consumes the v4 `activation_hold` record from
the same object. It matches the complete target binding and expected deployment
generation against the canonical embedded steady record and the current ready
allocation and local claim. The result is `HeldUnverified`. The base generation
and the generation returned by the bounded GCS GET are distinct opaque decimal
strings. The digest identifies the claimed drain evidence. The v3 reader and
same-record CAS still require steady v3.

The unwired lifecycle takes independently verified drain evidence for one exact
deployment, workspace allocation and immutable attempt. Preparation reads the
target ledger activation from the verified catalog bucket. The same
eligibility and encoding checks used by activation refuse an already-active
record, an ineligible retired predecessor or a record that would exceed the
activation size limit. The size check reserves the full decimal width of a
[GCS generation](https://docs.cloud.google.com/storage/docs/json_api/v1/objects)
and a ledger timestamp.

Acquisition wraps the unmodified canonical steady bytes and CASes their
generation. The future caller must retain the authorized request, original
evidence and expected hold bytes before dispatch. Dispatch verifies the original
hold bytes and generation against fresh deployment, allocation and drain
evidence. It repeats the ledger preflight immediately before the registry CAS.
A ledger writer can still race between that read and the registry write because
they target distinct objects. The activation path checks the ledger again under
the fresh hold. On restart the caller reads the exact hold and checks any
previously confirmed held generation before ledger work. A read of the prior
state after a lost acknowledgement leaves the result unknown.

A held activation writes ledger record version 3 with the activation attempt,
canonical hold digest and held registry generation in the activation object
itself. The ledger deployment ID remains stable across hold attempts for the
same commissioned workspace deployment. Version 1 and 2 retain their existing
wire formats, and every activation-aware reader must support version 3 before
this path can be enabled. Version 3 has no legacy boundary on first activation
or reactivation. Its exact settlement requires an all-owned prefix. A prior
version 2 boundary does not carry forward, so preflight eligibility alone gives
no evidence that settlement can traverse a legacy prefix with missing intents.

The ledger write pins its create or replace precondition before the fresh hold
check. Once the exact active record is durable, that precondition is consumed
for every earlier eligible write. The activation key must never be deleted or
rewound while such a write can still arrive. Release verifies the exact current
hold and matching active ledger record, then CASes only that hold generation to
the embedded steady bytes. A coherent read at the acknowledged release
generation is required to certify restoration. The caller can retain the
internal receipt for that check across restart. A lost acknowledgement can
leave completion uncertified even when the release actually restored steady.
Identical steady bytes at a later generation cannot certify that release.
An unknown outcome supplies no authority to reacquire or unlock, and the
internal lifecycle has no abort or expiry path.
The legacy retirement writer refuses held activations because it has no
registry fence. Retiring a version 3 activation requires its own coordinated
lifecycle.

Operator wiring still needs a cross-repo contract for trusted projection loading,
registry write authority, independently authenticated and enforced drain, durable
dispatch persistence, executor handoff and authorized recovery.

Exact settlement of an already-claimed owned event can use a legacy prefix with
an explicit version 2 first activation. While the scope is drained, this
opt-in requires a clean settled watermark and refuses an outstanding pending
append or reservation at the next slot. The activation's conditional create
records the watermark's sequence and event ID, or an explicit empty head, in
the same object. A retry for the same drain returns the stored record, including
version 1 with its original wire format and no boundary. Exact settlement
proves the contiguous persisted prefix and its boundary identity, validates
every retained intent against its event, and requires intents above the boundary.
The target must be above that boundary. Filler rejection and monotonic watermark
updates still apply. A legacy append that lands beyond the captured boundary
is outside the proof's intent exemption.

Both ledger append paths create event objects with `DoesNotExist` at the event
ID's key. The boundary check relies on that create-only history and on trusted
storage and restore procedures preserving the activation, watermarks,
reservations, events and intents as a consistent cut. For an intent-less slot,
matching the boundary event ID alone cannot detect substituted bytes at the
same key. Exact settlement rereads the full activation after proof and write
preconditions to narrow the window for a transition. Conditional writes check
their own keys, so the drain must still exclude transitions throughout settlement
and all in-flight writes.

The default activation writer continues to emit version 1. The activation-aware
reader at `692abc2a` rejects version 2 during deserialization with an unknown-field
error for `legacyBoundary`, reported as `ledger_protocol_activation_invalid`.
Upgrade every activation-aware reader, including bootstrap recovery receipt
readers, before enabling version 2. Compatibility with a selected pre-protocol
rollback binary requires release qualification under section 14.3. Production
activation and D12 are deferred.

Version 1 records require an all-owned proof with no backfill. After retirement,
a fresh drain writes a new version 1 activation. Exact settlement then remains
unavailable for a prefix with missing legacy intents, even when version 2
previously allowed proof of that prefix. Taking a new legacy cut at reactivation
could misclassify previously owned slots whose intents are missing.

**Ownership rules.**

- **The owner token.** Slot `N` has exactly one owner token: its reservation.
  The reservation names the slot's event ID. Before the format marker, it
  keeps today's byte format.
- **What publishes.** An event is published by the event file at that event
  ID's path. The file is written with `DoesNotExist`.
- **Intent first.** Before reserving, a writer records an **intent** with the
  exact event value and its digest. The intent is evidence of what the slot's
  event must be. It is not an owner token.
- **No writer deletes a reservation.** Today's writers delete their own
  reservation after a mismatch or failure
  (`crates/arco-catalog/src/metastore/ledger.rs:133-137,155-160,176-181`), and
  storage deletes are unconditional (`crates/arco-core/src/storage.rs:188`).
  A deletion can therefore remove a slot another party now depends on. Under
  this protocol:
  - a writer that loses its event path leaves the slot to recovery;
  - a writer that loses its reservation re-plans from a fresh view.

**Recovery** inspects slot `head + 1` at the start of every governance write
and in `arco-api metastore-ledger-repair`. It runs whether or not a pending
watermark exists, so it also covers a crash before the pending marker was
written.

| Slot `head + 1` holds | Action |
|---|---|
| An intent, but no reservation | **Adopt.** Reserve for the intent's event ID, then append the intent's exact bytes. An in-flight owner that reaches its own reservation finds its own event ID and digest. It proceeds, and both parties write identical bytes. Nothing is stolen. |
| A reservation and a matching intent, but no event | Append the intent's exact bytes |
| A reservation and its event | Advance the latest watermark |
| A reservation with neither an intent nor an event | **In-band:** stop with `ledger_reservation_unresolved`. <br>**Offline only, in an activated scope:** occupy the reserved event's path with a **filler event**, written with `DoesNotExist` under the reserved event ID. A paused writer that resumes then fails its exact-bytes check and can never publish. The latest watermark then advances normally. |
| A pending marker, but no reservation | The marker is stale. Reset it. |

**Filler compatibility. This is decided.**

- **Before the marker,** a filler must be **backward-readable and
  replay-neutral for old readers**. The old binary must decode it, and
  replaying it must leave state unchanged. Production has no dedicated no-op
  event: the analogous `GrantAdmissionAborted` is compiled only for tests
  (`crates/arco-catalog/src/metastore/events.rs:263-267`). A pre-marker filler
  therefore uses an existing production event variant that re-asserts a
  record exactly as it already is in replayed state.
- **When no such filler can be built,** for example at the first slot of an
  empty ledger, normal cutover cannot proceed. The only way forward is the
  explicit, offline, recovery-only transition in section 5.5. Without operator
  action, the scope stays fail-closed.
- The filler's exact encoding is a phase acceptance criterion. Its
  compatibility requirement is not.

- **A lost or ambiguous append response** is resolved by retrying the exact
  bytes.
- **Re-planning after a sequence collision.** Only the suffix that is not yet
  reserved is re-planned. Events already published keep their sequence and
  bytes.

#### 5.3 Bootstrap receipt

Bootstrap runs only in a scope where the ledger protocol has been activated
(section 5.2). Before the marker it writes the existing event format, with no
binding fields. The bootstrap admins are bound in the binding step after the
marker (section 14.3).

The receipt moves through `prepared`, then `events_committed`, then
`committed`. Each move is a conditional write. The receipt records each
event's exact value and sequence.

- **Resume.** A resume follows section 5.2. An unresolved slot stops it.
- **`events_committed`** repeats the storage-governance projection publish
  (`crates/arco-catalog/src/metastore/publish.rs:48`) until it succeeds.
- **Refusals.**
  - A different principal gets `bootstrap_principal_mismatch`.
  - An inactive existing principal is refused.
- **`--recover --principal P2`** applies when the recorded principal is
  disabled, deleted, unbound from the current identity configuration, or holds
  no effective metastore `MANAGE`.

#### 5.4 Last-admin invariant

**The admin set** is every principal that:

- is active;
- is bound to the **current identity configuration**, so it can authenticate
  now; and
- holds effective metastore `MANAGE`.

**Checking ledger events.** An event that could shrink the admin set is checked
against its post-state, using the exact predecessor state at `N - 1`. Such
events are revokes, disables and rebindings. If the post-state set would be
empty, the server returns 409 `last_metastore_admin`.

**Why this holds under concurrency.**

- **One event per slot.** Section 5.2 makes the slot reservation an exclusive
  owner token. Two changes therefore cannot both commit against the same
  predecessor.
- **Multi-change requests** append in safe prefix order:
  1. additions that grow the set;
  2. changes that keep it the same size;
  3. removals.

  Every prefix is checked, so a crash after any prefix leaves at least one
  admin.

**Changes outside the ledger.**

- **Identity configuration** is not ledger state. Readiness evaluates the admin
  set under the configured issuer and claim. A configuration that would empty
  the set is a non-waivable readiness failure for that scope (section 14.4).
- **A future identity-root disable** is a cross-root event, so readiness
  reports it.

**Creating admins.** An admin may grant metastore `MANAGE`, and the grant is
audited. Bootstrap is the only path from an empty set.

**Before the binding step** (section 14.3), the grant and principal services
are not active, so the only writes that could shrink the admin set are
bootstrap and recovery. The invariant applies from the binding step on.

#### 5.5 Recovery-only transition for an orphaned slot

**The case.** A scope with an activated ledger protocol has an orphaned slot.
The slot holds a reservation, but no intent and no event, and there is no
earlier record that a backward-readable filler could re-assert.

- The first slot of an empty ledger is the clearest example. The ledger
  writes the reservation before the event
  (`crates/arco-catalog/src/metastore/ledger.rs:83-111,147-162`), so a crash
  between those two writes leaves exactly this state.
- Normal cutover cannot proceed from here. Marker publication needs a
  resolved slot and a committed bootstrap. Bootstrap stops at the unresolved
  slot. A dedicated filler is forbidden before the marker.

**Default: fail closed.** Without operator action the scope stays as it is.
In-band writers stop with `ledger_reservation_unresolved`, readiness reports
the state, and nothing repairs it automatically.

**Decided: an explicit, audited, offline transition, used only for recovery.**

- **Preconditions.** All must hold:
  - a fresh, attested drain of every writer that serves the scope;
  - the scope is closed to serving, so requests get `scope_not_ready`;
  - every privileged API is closed, including the grant service, the
    principal API, ordinary bootstrap and migration;
  - the P1b sink is healthy;
  - the slot still matches the case above: a reservation, no intent, no
    event, and no compatible filler possible.
- **Command.** `arco-api bootstrap-metastore --recover-orphaned-slot`, run
  offline. It requires an explicit acceptance of the forward-only boundary.
- **Start of a run.**
  - The command first looks up an existing recovery receipt for the scope. If
    one exists, the run resumes it, under the resume contract below.
  - With no receipt, initiation checks the unresolved-orphan predicate: the
    slot holds a reservation, no intent, no event, and no compatible filler is
    possible.
  - Initiation then persists a **prepared recovery receipt** with
    `DoesNotExist`, **before** it writes the marker. The receipt records:
    - the exact scope;
    - the current deployment and its activation record;
    - the orphaned slot and its reserved event ID;
    - the fixed inputs: the bootstrap principals, the binding configuration
      and the attestation;
    - the operator's forward-only acceptance.
- **Steps.** The run then writes four steps, in order. The state changes of
  that one recovery receipt are conditional writes, and each step is a class A
  operation, so its `attempt` is acknowledged before its effect.
  1. **A recovery-mode format marker.** This is the ordinary marker (exact
     scope, minimum capabilities, attestation), plus the recovery reason and
     the orphaned slot. Writing it is the forward-only boundary.
  2. **The dedicated filler** for the orphaned slot, written with
     `DoesNotExist` under the reserved event ID.
  3. **The bootstrap receipt** (section 5.3). Bootstrap can now proceed past
     the slot.
  4. **The post-marker binding** of the bootstrap and break-glass admins
     (section 14.3, stage 4).
- **The resume contract.** A resumed run checks the receipt, not the orphan
  predicate. Once the filler commits, the slot is resolved by design. The run
  verifies all of the following:
  - the receipt's exact scope;
  - its deployment, which must still be current, with the drain still valid;
  - that the scope is still closed;
  - the exact effect expected at its next step.

  Any mismatch stops the run, and the scope stays closed. After a durable
  effect, a failed audit outcome or receipt checkpoint is resolved by adoption
  or reconciliation. It never turns a completed effect into a fresh write.

  | Crash boundary | Resume behavior |
  |---|---|
  | After the marker | Adopt only the exact recovery marker that the prepared receipt and the reserved event ID name. An ordinary marker, or any mismatch, stops the run. Continue to the filler. |
  | After the filler | Adopt only the exact filler at the reserved event ID. Reconcile the latest watermark if publication was interrupted. Continue to bootstrap once the slot is resolved. |
  | After bootstrap | If the bootstrap receipt is incomplete, resume it through its exact events and projection. Once it has committed, adopt it, then bind the principals it names. |
  | After the binding | Adopt the exact completed binding, or finish an interrupted binding batch. Verify the admin set against the bound issuer and claim configuration. Complete the recovery receipt, then run the recovery exit check. |

- **The recovery exit check.** This check replaces migration verification at
  the recovery exit. The scope stays closed until it passes:
  - the exact recovery marker and the exact filler are present;
  - the latest watermark is resolved past the orphaned slot;
  - the bootstrap receipt has committed, and its storage-governance
    projection has been published;
  - the bootstrap admins are bound under the current identity configuration,
    and the admin set is not empty;
  - ordinary cutover eligibility holds (section 14.3, stage 2), apart from
    the two conditions the recovery-mode exception waived. Recovery has
    since satisfied both of them.

  The scope then enters the ordinary section 14.3, stage 5. Migration,
  including reparenting, runs there.

  `authz-migrate --verify` is **not** part of the recovery exit. An empty
  metastore ledger can sit alongside a populated legacy catalog that still has
  null-parent namespaces, and only stage 5 can reparent them. Full migration
  verification stays at the release 2 gates in section 14.4: before
  activation, and again after it, before the scope is served.
- **Forward-only.** After step 1, rolling the scope back below release 1 is
  unsupported, as for any scope that has a marker. The command says this
  before it proceeds, and the recovery receipt records the operator's
  acceptance.
- **Audit.** The transition, and each step within it, is a class A
  operation. Each writes an `attempt` and an `outcome` with the reason
  `orphaned_slot_recovery`.

### 6. Principals and grants

#### 6.1 Principals

- **Pilot-only API.** `PUT /api/v1/principals/{id}` and a lifecycle `PATCH`
  exist only for the pilot, and both need metastore `MANAGE`.
- **`PUT` never changes lifecycle.**
- **Identity binding.** A principal is bound to the issuer and claim it was
  provisioned under.
  - Today's principal record has no binding field
    (`crates/arco-catalog/src/metastore/events.rs:66-83`).
  - Binding fields are written only after the marker. The first ones are the
    bootstrap admins, in the binding step (section 14.3). Existing principals
    are bound by a migration step (section 12.4).
  - When the configuration no longer matches, the new evaluator fails
    admission with `principal_identity_binding_mismatch`.
  - In release 1, the legacy arm admits unbound principals as it does today.
  - Rebinding is an audited lifecycle change, subject to section 5.4.
- **IDs are never recycled.**
- **Groups** get 501.

#### 6.2 Grants

- **API.** UC-compatible `GET` and `PATCH /permissions/{type}/{full_name}`.
- **Validation applies to additions only.** One invalid addition rejects the
  whole PATCH, with one of these reasons:
  - `privilege_not_modeled`;
  - `privilege_not_applicable`;
  - `principal_not_active`;
  - 501 for groups;
  - `inert_grant`.
- **Removals are never blocked by those checks.** An authorized caller can
  always remove:
  - existing rows that are inert, belong to a disabled principal or a group,
    or are inapplicable;
  - legacy rows, identified by grant ID through an explicit, audited legacy
    cleanup operation.
- **Authorization.** `MANAGE` on the securable.
- **Tuple identity.**
  - An add is a no-op while an active row matches the tuple.
  - A remove tombstones **the whole lineage of the tuple** before it reports
    success. That covers every active typed row for the tuple, every UUIDv7
    extension row (`crates/arco-uc/src/routes/permissions.rs:225-247`), and
    every legacy row migration linked to it (section 12.3).
  - Both evaluator arms read those tombstones at once.
- **Ordering.** Changes go through section 5.2 in safe prefix order.
- **Self-grants** carry `privileged_self_grant`.

### 7. Receipts, replay and retention

#### 7.1 Replay boundary

- **Binding.** Receipts bind the scope, principal, operation family and
  digest.
- **Replay admission (step 3)** requires a matching binding and a subject that
  is currently admitted. Any mismatch is a replay-admission failure:
  - a different principal or task credential gets `idempotency_conflict`;
  - a subject that is no longer admitted gets the uniform mutation 403.

  **No mismatch ever yields status-only disclosure.** Only a matching,
  admitted subject learns that the operation completed.
- **The content gate.** Once replay is admitted, content requires current read
  access to the **same committed incarnation**: `SELECT` or `MODIFY` with usage
  for storage-bearing content, or visibility for descriptive content. No
  operation applies a stronger gate.
- **What a replay does.** A replay writes nothing, and it emits a `replayed`
  audit record.

#### 7.2 Operations, replay and finalization

| Operation | Caller-bound replay | Admits the caller | Finalization |
|---|---|---|---|
| Catalog DDL (native, UC, Iceberg): create, alter, rename, drop, transfer | Yes. The catalog receipt commits atomically with the mutation. | Binding plus principal admission | None needed |
| Iceberg create, register, replace | Yes, through the catalog receipt. The publication intent covers the steps before the commit (section 8.1). | Same | Before the catalog commit, a retry is a fresh attempt that adopts exact objects. After it, nothing remains. |
| Iceberg multi-table commit | Yes, through the transaction record | Same | Completing a `Preparing` record is recovery by the recorded principal, under section 1.3 |
| Iceberg single-table commit | No. Iceberg requirements and the pointer CAS govern it. | n/a | n/a |
| Native Delta commit | Yes, through a **placement-independent replay index** keyed by scope, table ID and key. That index still answers after the managed placement is gone. | Same | **A separately authorized recovery.** Finalizing a committed record writes. It requires replay admission plus fresh `MODIFY` and usage on the live table, or runs under maintenance. Otherwise the bound principal gets status only, and maintenance finalizes. |
| Native Delta stage | No | n/a | n/a |
| Managed allocation | Yes, through the identical-intent record | Same | None |
| UC Delta preview commit and backfill | **No.** A retry is a new request with fresh `MODIFY` and usage. A request with a `commit_info` object is always refused with 501, also when an earlier receipt exists. Repeating a backfill report is harmless, because the recorded version never decreases. | Fresh authorization | n/a |
| Worker-pull commit | Yes, through the worker receipt | The task credential, plus the admitted accepted principal and the same table ID | Resuming an admitted intent is recovery: it re-admits the principal and re-checks the incarnation (section 8.2) |
| Legacy transactions, roots, handles | Yes | Same | Section 1.3 |
| Grant and principal changes | No receipts. Tuple and lineage convergence makes retries safe. | n/a | n/a |

#### 7.3 Status-only responses

| Operation | Status-only response |
|---|---|
| Native or UC create and alter | `{"status": "committed", "replayed": true}` |
| Drops, and Iceberg rename | 204, the same as a full replay |
| Iceberg create and register | 403, code `completed_read_access_required` |
| Iceberg multi-table commit | 204, without the extension body |
| Native Delta commit | Committed status, without paths |
| Worker-pull | Completion only |

The exact encodings are acceptance criteria (see
[Deferred to phase acceptance criteria](#deferred-to-phase-acceptance-criteria)).

#### 7.4 Credentials on replay

Credentials are never stored and never replayed. A replay that would carry
credentials does a fresh mint under every check in section 11.

- If that mint is denied, the credentials are omitted.
- If the provider fails, the response is 503.

#### 7.5 Retention

- `control/v1` receipts stay replayable for at least 24 hours, and only
  maintenance purges them.
- Unbound V1 and V2 receipts are shown to metastore admins only. They get a
  status-only, audited inspection.
- Restore deletes receipts.

### 8. Iceberg and Delta contracts

#### 8.1 Iceberg

**Register.** Five steps, in this order:

1. **Authorize.** Under the fence, check the register requirement (section 3.6)
   and **source admission**. The source metadata location must lie in an
   approved governed placement *before* it is opened.
2. **Read.** Read the source metadata. That is the payload read.
3. **Validate.**
   - The metadata's declared table location and location-bearing properties
     must pass placement admission (#358).
   - The destination placement is admitted.
4. **Freeze the publication**, before any write. It holds:
   - a **new** catalog table ID, which is never the input metadata's UUID;
   - the observed source identity, meaning its path plus a content digest or
     version;
   - the exact transformed bytes and their digest;
   - the admitted placement;
   - the expected target;
   - the caller.
5. **Publish.**

**Create, and replace without a source,** freeze the same fields, minus the
source. **Register with overwrite** follows the five register steps above,
including source admission.

**Keyed and unkeyed requests.**

- **Keyed.** The frozen publication is written as an intent with
  `DoesNotExist`. A retry by the same principal with the same digest adopts
  only exact objects. Anything else gets 409 `publication_conflict`.
- **Unkeyed.** Each attempt mints its own ID. An abandoned attempt leaves
  unreachable, ID-keyed objects, which a sweep reports.

**Publication order.**

1. Write the metadata, with `DoesNotExist`, adopting an exact match.
2. Write the pointer for the new ID in the same way.
3. **Commit to the catalog** under the fence. The commit re-checks the expected
   target and re-admits if the snapshot moved (section 1.3).
4. Mark the intent.

**The catalog commit is the single visibility point,** and its receipt commits
atomically with it:

- under `control/v1`, in the same transaction;
- under the legacy writer, in the same locked publication.

**Proving a commit after a lost response.** Suppose the commit succeeded but
the response or the intent update was lost. A keyed retry runs replay admission
(step 3) **before** any expected-target check. It finds the atomic receipt by
family and key, and replays the committed table ID. That still works after the
name has changed again. The original expectation (absent, or the old ID) is
therefore never re-evaluated against current state.

**Replace.** The old incarnation stays loadable until the commit, and the same
commit drops it. Compensation by name is removed.

**Operation table.**

| Operation | Order | Replay |
|---|---|---|
| Create (`crates/arco-iceberg/src/routes/tables.rs:223`) | 1. Shape. 2. Caller. 3. Replay lookup. 4. Fenced create admission, with placement admission if a location is given. 5. Delegation mode supported, else 400 before any write. 6. Freeze. 7. Publication. | Section 7 |
| Register (`crates/arco-iceberg/src/routes/tables.rs:1131`) | The five register steps above, then publication | Section 7 |
| Commit (`crates/arco-iceberg/src/routes/tables.rs:703`) | `control/v1` rejected (`:711`). Visibility, then `MODIFY` and usage by resolved ID. | Requirements, plus the pointer CAS |
| Multi-table commit (`crates/arco-iceberg/src/routes/catalog.rs:160`) | `control/v1` rejected (`:168`). Replay lookup first (`crates/arco-iceberg/src/coordinator.rs:229-252`). With no record, `MODIFY` and usage on every member, then prepare. | Section 7. The content gate covers every member's committed ID. |
| Load and conditional load | Visibility, then the requirement, then one pointer GET for the effective metadata, then ETag and `If-None-Match`, then 304 or 200, then credentials | n/a |
| HEAD | A separate endpoint. Visibility, then 204 or the uniform 404. | n/a |
| Drop and rename | Fenced, with the expected ID. Rename needs destination `CREATE_TABLE`. A cross-namespace rename stays 406. | Section 7 |

#### 8.2 Delta

**Reads.** Admission reads come before the decision:

- catalog records;
- placement, through `bind_delta_table`;
- the event-stream registry, through `reject_event_stream_target`.

Section 10 classifies their outcomes. Staged objects and logs are payload
reads, made after admission. Staging writes fresh ULID paths
(`crates/arco-delta/src/coordinator.rs:505-512`).

| Operation | Admission | Replay and finalization |
|---|---|---|
| Managed allocation (`crates/arco-api/src/routes/delta.rs:160`) | `control/v1` rejected. Owner equals principal. Fenced managed creation on `turntable.verification`. | Section 7.2 |
| Stage (`crates/arco-api/src/routes/delta.rs:246-268`) | `control/v1` rejected. Visibility, `MODIFY` and usage. | none |
| Commit (`crates/arco-api/src/routes/delta.rs:322-376`) | `control/v1` rejected. Replay lookup in the placement-independent index first, then fresh `MODIFY` and usage. | Immutable replay is **read-only**. Finalizing a committed record is the separately authorized recovery in section 7.2; today's `replay_committed` mixes the two (`crates/arco-delta/src/coordinator.rs:386-399`). A failed replay admission follows section 7.1: a binding mismatch gets `idempotency_conflict`, and a subject that is no longer admitted gets the uniform mutation 403. The replay index never reports a completion that is not durable, including after a lost response or after the placement has been removed. |
| UC preview commit and backfill (`post_delta_preview_commits` in `crates/arco-uc/src/routes/delta_commits.rs`) | `control/v1` rejected (`reject_table_commit_for_control_v1`). The table resolution (`require_catalog_managed_delta_table`) and the event-stream check (`reject_event_stream_target`) are admission reads. Then `MODIFY` and usage. A request with a `commit_info` object then gets 501 and writes nothing. | No caller-bound replay (section 7.2). Commit registration has no replay or finalization. |
| UC preview commit list (`get_delta_preview_commits` in `crates/arco-uc/src/routes/delta_commits.rs`) | A read: visibility, `SELECT` and usage | n/a |
| Worker-pull stage and commit (`crates/arco-api/src/worker_pull_pilot/native_delta.rs:104,166`) | Admission as the accepted run's principal (`:356-381`). The intent records the evidence. The root and location must be unchanged (`:366-372`). | Section 7.2. A binding or eligibility mismatch is a replay-admission failure. It never yields status. |
| Worker-pull resume (`crates/arco-api/src/routes/delta.rs:514-547`) | Re-admits the principal and re-checks the incarnation. **New:** if either fails, the intent is revoked. The existing guard covers only managed-root revocation (`crates/arco-api/src/worker_pull_pilot/native_delta.rs:40-70`). | n/a |

### 9. Groups

- Group grants get 501 until the tenant identity cut provides membership.
- Token `groups` claims are never used (`crates/arco-api/src/routes/control_store.rs:585`).
- Existing group grants are inventoried, and never activated.

### 10. Visibility and disclosure

#### 10.1 One rule

For an admitted caller `c` and an object `o`:

- `browse(c, o)`: `c` holds `BROWSE` on the metastore, or on `o`'s catalog.
- `gates(c, o)`: `c` holds `USE_CATALOG` on `o`'s catalog, and `USE_SCHEMA`
  on `o`'s schema when `o` is a table. `MANAGE` and ownership imply both.
- `holds(c, o)`: some privilege that applies to `o` is held directly, by
  inheritance or through ownership.
- `visible(c, o) := browse(c, o) ∨ (gates(c, o) ∧ holds(c, o))`

`visible` is closed under ancestors: if an object is visible, so is every
object above it. A name path therefore resolves from the top, and every element
must be visible.

`learn(c, P, kind)` holds when the parent `P` is visible and either of these
is true:

- every present and future child of `P` of that kind would be visible to `c`;
- `c` could create such a child.

**Visibility is never a credential check.** `browse` can make an object
visible without usage gates. Minting therefore checks usage independently
(section 11).

#### 10.2 Field classes and decision table

The field classes are:

- **identity**: ID, name, type and format;
- **descriptive**: columns, comment, and properties that carry no location;
- **storage**: locations, roots, and location-bearing properties.

| Caller holds | Point read | Parent listing | Governed discovery |
|---|---|---|---|
| Catalog or metastore `BROWSE` | identity and descriptive | listed | identity, if the profile admits it |
| Gates plus `SELECT` or `MODIFY` | all | listed | identity, if the profile admits it |
| Gates plus `MANAGE` or container ownership | identity and descriptive | listed | identity, if the profile admits it |
| `SELECT` without `USE_SCHEMA` | not visible | not listed | not listed |
| Table ownership without gates | not visible | not listed | not listed |

Governed discovery shows an object when it is visible and
`profile.admits` (`crates/arco-uc/src/routes/table_reads/discovery.rs:50-99`)
allows it.

#### 10.3 Classification and verb classes

Classification walks top-down from the root, and the first object that is not
visible decides the response:

1. **The target exists and is visible.** Evaluate the requirement. The result
   is an allow or a 403.
2. **`learn` holds for the visible parent.** A missing target gets 404, and an
   existing one gets 403.
3. **Otherwise, a uniform response by verb class.** The response is
   byte-identical for a missing object and a hidden one, and carries no
   validators.

**Status and reason are separate.** Rules 1 to 3 decide only the status. The
public body is always generic, and the detailed reason goes only to audit
(D5).

| Verb class | Operations | Uniform response |
|---|---|---|
| Read | GET, HEAD, list, Iceberg load and `loadCredentials`, UC `READ` credentials, UC Delta preview commit list, browser URL minting, transaction getters, lineage reads, inventory | 404 |
| Mutation | create, register, alter, rename, drop, commit, multi-table commit, grant changes, transfer, `READ_WRITE` credentials, every replay of a mutation (including a missing-table commit replay) | 403 |

Every disclosure path uses this classification:

- expected-identity mismatches;
- early adapter errors;
- validators;
- inventory (`crates/arco-api/src/routes/catalogs.rs:262`);
- lineage (`crates/arco-api/src/routes/lineage.rs:319`), with neighbors that
  are not visible dropped;
- receipt getters (`crates/arco-api/src/control_plane_transactions.rs:121,874`),
  which answer the recorded principal only;
- governed discovery;
- storage roots;
- listings: filter first, fail closed without a filter, cap fetches, and never
  put hidden names in tokens.

#### 10.4 Whole-workspace browser artifacts

Browser URL minting serves the `catalog`, `lineage`, `executions` and `search`
domains (`crates/arco-api/src/routes/browser.rs:131-157,341-349`).

- **`catalog`, `lineage` and `search`** need metastore `SELECT`. Management
  does not satisfy it, so an admin must grant it to themselves, and that
  self-grant is audited.
- **`executions`** keeps its current workspace-level access.

### 11. Credentials and storage disclosure

**Binding.** A decision binds:

- the operation, `read` or `write`;
- the table incarnation, meaning its ID and record version;
- the approved placement;
- the evidence:
  - the permission watermark;
  - the identity cut;
  - the workspace binding (ADR-044 contract 6,
    `docs/adr/adr-044-tenant-level-identity-authority.md:70-74`);
  - the storage-governance watermark;
  - the catalog record version.

**Checks on every mint and re-mint,** run immediately before the provider
mint. Each check is an independent conjunct:

1. principal admission;
2. **`gates(c, table)`**, checked on its own. Visibility is not used, because
   `BROWSE` satisfies visibility without usage (section 10.1);
3. `SELECT` for a read, or `MODIFY` for a write. Ownership counts; management
   never does;
4. the placement matches;
5. the governed-read allowlist admits the request.

Immediately before delivery, the server revalidates every evidence item.
Today's code checks only the metastore watermark
(`crates/arco-uc/src/routes/credentials.rs:518-555`). If anything changed, the
mint is denied or retried once (D10).

**Operations.**

- UC credentials carry their own operation.
- Native Delta writes request `write`.
- An Iceberg load, or a generic delegation, gets **read only**. Write
  credentials need an explicit write signal (D11).

**Storage fields** go only to holders of `SELECT` or `MODIFY`.

**Iceberg create with delegation.**

- The delegation mode and placement are validated before publication.
- Ownership supplies `MODIFY`.
- A provider failure after commit leaves the table in place and returns 503.
- A keyed retry replays with a fresh mint.

### 12. Migration and the release 1 bridge

`arco-api authz-migrate --plan|--apply|--verify`.

#### 12.1 Identity proof

A name-keyed grant maps to a typed ID only with one of two proofs.

- **Admission-time proof.** Retained authority history shows the typed ID the
  name resolved to at the grant's **effective admission event**. That is the
  event that last made the row active with its current target and privilege,
  not its first event. Grant replay keeps the latest event per grant ID
  (`crates/arco-catalog/src/metastore/replay.rs:84-86`).
  - The proof is ambiguous if a create, rename, drop or reparent falls within
    a clock-skew margin of that event.
  - A rename into the name never moves the grant.
- **An operator-approved exact mapping.**

A name that resolves uniquely today is never proof.

#### 12.2 Frozen plan and checkpoints

- **The plan** is content-addressed. Each step records its exact pre-state.
- **Applying a step.** Each step runs under its own protocol: section 5.2 for
  ledger steps, and the fence for catalog steps.
- **Checkpoints and resume.**
  - Every commit is checkpointed in the migration receipt, with its successor
    state.
  - Apply resumes at the first step without a checkpoint.
  - An exact existing effect is adopted.
  - A step whose pre-state moved stops apply.

#### 12.3 Representation in release 1, effect at release 2

**Decided: migrated rows are staged until release 2.** One activation rule
covers every migration-derived grant.

- **Staging.** After the marker, migration writes typed rows as **staged**.
  - Old and new binaries alike treat a staged row as inactive.
  - A staged row allows nothing in release 1 on either arm. It is not counted
    by A1 and it does not inherit.
  - Its encoding is a phase criterion. One option is a non-active lifecycle
    with migration provenance, which the old compiler already ignores
    (`crates/arco-catalog/src/authz/grants.rs:28-30`).
- **A1 applies only to grants written new through the grant service.** Those
  are explicit operator intent.
- **The legacy rows stay in place** through release 1. The legacy arm keeps
  producing exactly today's allows.
- **Lineage** links each typed tuple to its legacy rows. It is recorded
  durably in the metastore ledger, even when an identical typed row already
  existed.

**The impact report** (`--plan`) previews release 2 per principal and object.
It separates two kinds of change:

- **Additions,** such as access gained through inheritance, or through
  exact-ID binding to object X while the name now resolves to Y.
- **Removals,** such as new usage gates, the narrower `MANAGE`, or the loss of
  access to Y.

The report also separates operator-approved mappings from mechanically
inferred historical mappings.

Before release 2, operators may write explicit compensating grants through
the grant service, which take effect at once under A1. Shadow `would_deny` and
`would_allow` records show the same differences on live traffic.

**Activation at release 2.** Staged rows are activated and legacy rows retired
in **one activation step**, and only after **every release-1 writer for the
scope has drained**:

1. Release-1 binaries stop serving the scope.
2. Release-2 binaries start with the scope in the fail-closed
   `scope_not_ready` mode (section 14.4).
3. The activation step runs through the slot protocol in safe prefix order.
   Activations come first, then retirements.
4. The post-activation verify (section 12.5) runs, and only then is the scope
   served.

No release-1 worker ever serves a policy that is only partly retired. The
operator's acceptance of the impact report is part of the shadow-review
attestation (section 14.4), and inferred mappings activate only once that
report is accepted.

**Revocation is immediate on both representations.** A revoke of a tuple
tombstones every typed row for the tuple and every legacy row in its lineage
before it reports success (section 6.2).

**Unresolved and unmapped legacy rows** keep working on the legacy arm through
release 1. Before release 2, each one needs an explicit disposition: an
approved mapping, legacy cleanup (a tombstone, by grant ID), or adjudication.

#### 12.4 Other steps

- **Binding existing principals.** This step runs after the marker. It binds
  existing principals to the current identity configuration, and the operator
  approves it. The impact report lists every principal that is still unbound,
  because those principals lose new-evaluator admission at release 2.
- **Reparenting.** Migration reparents namespaces that have a null parent,
  under the lock with a version check.
- **Owner import** happens only on a typed ID with an active principal. Other
  ownership needs `--assign-owner`.
- **Existing schema-level and table-level `BROWSE` grants** are inventoried.
  `BROWSE` is no longer grantable there.
  - Release 1's legacy arm keeps honoring them, including in governed
    discovery (`crates/arco-uc/src/routes/table_reads/discovery.rs:85-99`).
  - Before release 2, each needs an explicit disposition. One option is to
    retire it. The other is to replace it with catalog `BROWSE`, which needs
    an explicit operator approval because catalog `BROWSE` also exposes the
    object's siblings.
- **Group grants and inert grants** are reported.
- **Inverse steps** run only while the state still matches.

#### 12.5 Verification

`--verify` checks the reconciled state. It requires all of the following:

- **Name-keyed rows.** No active name-keyed row lacks a disposition.
- **Namespaces.** No null-parent namespace remains.
- **Duplicates.** No tuple is duplicated.
- **Plan steps.** Every plan step is checkpointed.
- **Mapped grants.** Every mapped grant has a typed row, or its lineage ends in
  an authorized revoke made after the step. Verify treats an intentional
  cleanup as reconciled.
- **Schema-level and table-level `BROWSE`.** No such row lacks a disposition.

Verify runs twice around the release 2 activation step:

- **Before it,** every check above must pass.
- **After it** (section 12.3), verify also requires that every staged row is
  active or explicitly abandoned, and that every legacy row is tombstoned.

### 13. Restore

- **Before approval,** restore preflight reports owner changes and the grants
  that become effective again.
- **After restore,** authorization uses the restored owners together with
  today's lifecycle (ADR-044 contract 2,
  `docs/adr/adr-044-tenant-level-identity-authority.md:52-55`) and today's
  grants.
- **Receipts** are not restored.
- **Intents for removed incarnations** fail closed.
- **Evidence** includes the watermark, the identity cut and the token.

### 14. Compatibility and rollout

#### 14.1 No off switch

There is no global disable switch. Any tightening ships behind a named,
temporary, strict-by-default flag with a removal release.

#### 14.2 Release 1 transition

**Today's enforcement stays authoritative.** The new evaluator runs in shadow
everywhere and emits `would_deny` and `would_allow`. Release 1 adds exactly two
kinds of new allow:

- **A1: typed grants written through the grant service.**
  - **When:** in a scope that has passed the binding step (section 14.3).
  - **Not covered:** migration rows, which stay staged until release 2
    (section 12.3).
  - **Evaluation:** the full new rule, including the principal binding.
  - **Where:** only at the consumers guarded today.
  - **Audit:** `allow_via=typed`.
- **A2: replay status** for an admitted, bound principal (section 7).

**Still shadow only in release 1:**

- ownership;
- container management;
- every route without a guard today.

**The legacy arm** keeps every row it honors today, including:

- flat rows;
- name-keyed rows;
- schema-level and table-level `BROWSE`;
- the legacy `MANAGE` implication.

It is audited as `allow_via=legacy`, plus `would_deny` where the new rule would
deny.

**Common checks apply on both arms:**

- principal lifecycle and eligible kind;
- placement;
- the profile allowlist;
- view freshness;
- revocation tombstones.

The issuer and claim binding is checked only on the new arm in release 1. It
applies everywhere from release 2 (section 1.1).

**Ending the transition.** The transition is scope-bound. It starts at the
binding step. Release 2 removes the legacy arm, the legacy `implies`, name
keys and flat compilation, at the activation step (section 12.3).

**Release 1 newly denies exactly three things:**

1. the typed-collision fix;
2. a replay by a different principal;
3. permissions writes, which move to the grant service.

#### 14.3 Cutover cycle and release 0

A scope moves through these stages, in this order. **Nothing new is written
before the marker** apart from the compatible writes listed below.

0. **Drain and protocol activation.** Old governance writers drain. The
   operator attests the drain, and `authz-cutover --activate-protocol` writes
   the activation record (section 5.2).
1. **Offline bootstrap** (section 5.3). It runs through the slot protocol and
   writes the existing event format, with **no binding fields**. The bootstrap
   principal therefore cannot yet be admitted by the new evaluator.
2. **Eligibility.** All of these must hold:
   - the protocol-activation record exists;
   - the identity configuration is valid;
   - slot `head + 1` is resolved;
   - the bootstrap receipt has committed;
   - the P1b sink is healthy, because class A needs it.
3. **Marker publication.** `authz-cutover` writes the format-capability
   marker with `DoesNotExist`.
   - The marker is bound to the **exact scope**, meaning the tenant and the
     authority root, and to the minimum reader and writer capabilities.
   - It records the attestation.
   - **Production activation check.** A binary writes new formats only where
     the marker's scope equals the request's exact scope, and only if its
     capabilities meet the marker's minimums.
   - **Recovery-mode exception.** This exception is narrow. A recovery-mode
     marker may be published while slot `head + 1` is unresolved and no
     bootstrap receipt has committed. Three conditions must all hold:
     - it is written only by `--recover-orphaned-slot` (section 5.5);
     - it is written only for an orphaned slot that no compatible filler can
       repair;
     - it is written only while the scope is closed.

     Every other stage 2 precondition still applies. The scope then completes
     stages 2 to 4 inside that recovery receipt. It serves nothing until the
     recovery exit check passes (section 5.5), and then it enters stage 5
     normally. The full `authz-migrate --verify` stays at the release 2 gates.
4. **The binding step. This is decided.** The first governance writes after
   the marker bind the bootstrap admins and the break-glass principals to the
   current identity configuration, through the slot protocol and class A
   audit. Until this step commits, the grant service, the principal API and
   A1 stay **inactive** in the scope.
5. **Activation after binding.** These turn on:
   - the grant service, the principal API and A1;
   - the new formats: V2 and V3 records, owners, and bound receipts and
     markers;
   - the migration steps that run after the marker: staged typed rows,
     principal binding and reparenting.
6. **Release 2.** Release 2 readiness (section 14.4) is checked, then the
   release 2 activation step runs (section 12.3).

**Allowed before the marker.** Verify these writes against the selected rollback
binary during release qualification:

- bootstrap events in the existing event format, with no binding fields;
- events from existing writers, such as the table `SELECT` extension, written
  through the slot protocol;
- migration `--plan`, which is read-only;
- intents and the default version 1 protocol-activation record, which are
  separate objects (see section 5.2 for version 2 rollout);
- decision audit objects, which live under a separate root;
- reservations in today's byte format;
- fillers that meet the pre-marker compatibility rule in section 5.2.

**Pre-marker rollback requirements.** The selected rollback binary must:

- decode the event and reservation formats written before the marker;
- honor metastore-level grants and `Deleted` revokes;
- ignore privilege names it cannot parse
  (`crates/arco-catalog/src/authz/grants.rs:31`);
- preserve replay and serving behavior in the presence of intents, the
  activation record and audit objects;
- replay a pre-marker filler with no effect on state.

A qualified **rollback before the marker** must preserve the bootstrap admin
and every legacy allow and revoke. The grant service and A1 stay inactive before
the marker. Rollback is a whole-scope swap (section 5.2).

**Not allowed before the marker:**

- writes through the grant service or the principal API;
- A1;
- identity-binding fields;
- the new formats;
- owners;
- bound receipts;
- staged rows;
- reparenting;
- retirement;
- dedicated filler variants.

**After the marker the scope is forward-only, unless release 0 qualifies.**
Release 0 qualifies only if the real release-0 binary handles state that
release 1 wrote after the marker. It must:

- read that state;
- rewrite it without loss;
- refuse a bound replay to a different principal;
- republish projections;
- honor typed tuples and tombstones;
- apply revokes.

It is cut only if it qualifies (D12). Otherwise, the scope's marker is the
documented forward-only boundary.

#### 14.4 Readiness

There are three categories.

1. **Cutover eligibility,** listed in section 14.3.
2. **Post-marker migration state:**
   - the plan's progress;
   - unresolved dispositions;
   - work prepared before the upgrade;
   - unowned objects.
3. **Release 2 gates,** which are **non-waivable**:
   - a bound marker is present;
   - the admin set is non-empty under the current identity configuration;
   - ledger slots are resolved;
   - `--verify` passes before activation. After the activation step, the
     post-activation verify (section 12.5) passes before the scope is served;
   - the binding step has committed;
   - the P1b sink is healthy, with its read-back probe;
   - the representative probe principals pass;
   - a valid shadow-review attestation exists.

**Startup configuration checks.**

- In production, a missing issuer or audience, or debug identity outside dev,
  is a non-waivable startup failure.
- The audited per-check ignore flag covers only findings marked waivable, such
  as operational warnings. It never covers a security gate.

**A scope that fails a release 2 gate** is served fail-closed. Every request
there gets `scope_not_ready`, while offline commands stay available. There is
no off switch.

**The shadow-review attestation is bound to:**

- the scope;
- the release 2 evaluator and policy digest;
- the identity-configuration digest;
- the watermark and catalog version it reviewed;
- the impact report it accepted (section 12.3).

It is valid only while those digests are unchanged, and only within a bounded
validity window.

**Known scopes** come from the bootstrap file and the authority bindings. An
unknown scope fails closed.

#### 14.5 Releases

- **Release 1:** P1, P1b, P2, P3 and P4, behind a joint qualification gate.
- **Release 2:** P5 and P6. The two merge separately but deploy together. Each
  scope must pass the section 14.4 release 2 gates.

#### 14.6 Flow worker

- **Identity.** The worker authenticates as a configured service principal.
- **Placement.** It creates its tables through **server-managed placement**
  (section 3.6), with no client location, and writes data only under the bound
  location that is returned. That replaces today's custom location
  (`crates/arco-api/src/bin/arco_flow_worker.rs:339-349`).
- **Order.** It runs its DDL before writing data.
- **Least-privilege test.** The worker holds only `CREATE_CATALOG`:
  - it owns the catalog, so it can create the schema;
  - it owns the schema, so it can create the table;
  - it owns the table, so it gets `MODIFY` from ownership.
- **Coverage.** A separately bootstrapped admin, and both entry points
  (token-required, and debug or dev).

### 15. Audit

#### 15.1 Decision records

Records are `allow`, `deny`, `would_deny`, `would_allow`, `replayed`,
`attempt` and `outcome`.

- **Fields.** Each record carries:
  - a **server-issued record ID**;
  - the client request ID, for correlation only
    (`crates/arco-api/src/context.rs:241`);
  - the principal;
  - the `SecurableRef`;
  - the privilege;
  - the internal reason;
  - `allow_via`;
  - the watermark and identity cut;
  - the operation.
- **Linking attempts to outcomes.** A privileged operation writes an `attempt`
  durably *before* its effect. After the effect it writes an `outcome` that
  references the attempt, with the result `committed`, `conflict` or `failed`.
  - An attempt without an outcome reads as `unknown`, never as committed.
  - A sweep that compares durable effects with the attempts completes any lost
    outcome.

#### 15.2 Durable acceptance

A record is **accepted** only when the sink's durable write has been
acknowledged: an object-store put with `DoesNotExist` that returned success.

- **A new path.** Accepted records use a fallible, awaitable durable-record
  path, separate from today's fire-and-forget `emit`, and from `emit_checked`,
  which always returns `Ok` in best-effort mode
  (`crates/arco-core/src/audit.rs:508-518,567,579`).
- **At-least-once delivery** applies only to accepted records. Readers dedupe
  by record ID.
- **No volatile queue** is described as durable.

#### 15.3 Classes and overload

| Class | Events | Durability | Overload or sink failure |
|---|---|---|---|
| **A, privileged** | grant and principal changes, ownership transfer, bootstrap, recovery, ledger repair, migration, cutover, credential mint | Synchronous acknowledged `attempt` before the effect | Fail closed with 503 `audit_unavailable`. The effect does not happen. |
| **B, enforced mutation decisions** (release 2) | mutation `allow` and `deny` | **Decided:** an `allow` is accepted *before the mutation's first durable effect*, in one of two ways (below). Group commit may batch the acknowledgements. | Mutation `allow`: 503 `audit_unavailable`, with **no effect**. No claim, `Prepared` record, intent, staged object or mutation is written. Mutation `deny`: the deny is still returned, the record is counted as lost, and health reports `decision_audit_degraded`, which fails a release 2 gate. |
| **C, read allows** | read `allow` | Best effort, batched | Shed, and counted |
| **D, shadow and replay** | `would_deny`, `would_allow`, `replayed` | Best effort, batched | Shed first, and counted |

**How a class B allow is accepted.** One of these two must happen before the
mutation's first durable effect. A response is never flushed after a commit
in a way that could report a committed mutation as a failure.

- **Before the effect.** The sink acknowledges the `allow` record after fenced
  admission (step 5 in section 1.2) and before step 6. This is required on
  every path whose first durable effect comes before its authority commit:
  - the legacy transaction service's claim and `Prepared` record;
  - root claims and handle state;
  - Iceberg publication intents, metadata and pointers;
  - Delta staging;
  - worker-pull intents;
  - legacy writer publication.
- **Atomic with the receipt.** The `allow` record is written in the same
  authority commit as the mutation and its receipt. The sink then delivers it
  from the authority. This is allowed only where the commit is the first
  durable effect, which today means `control/v1` catalog DDL. That path already
  stages its audit record inside the commit
  (`crates/arco-catalog/src/catalog_authority.rs:726,3739,3766`).
  - A lost commit response on this path follows ADR-043's contract for
    ambiguous outcomes (`docs/adr/adr-043-s3-state-token-authority.md:54-64`):
    the outcome is reconciled from authority state.
  - The caller is never told the mutation failed while its outcome is
    uncertain.
  - The sink may deliver the record late. It reads the record from the
    durable authority record.

Either way, an `allow` that cannot be accepted means the mutation never
happens. The `outcome` record that follows the commit stays best effort, and
the sweep in section 15.1 completes any outcome that is lost.

#### 15.4 Release dependency

**P1b ships in release 1.** Class A is required for release 1's privileged
operations: bootstrap, grants, principals, migration, cutover and ledger
repair. Each of these fails closed without an acknowledged attempt.

Class B's durability activates in release 2, which is gated on the sink (D13).

#### 15.5 Retention and health

- **Retention** is configurable and defaults to 400 days
  (`crates/arco-catalog/src/catalog_authority.rs:1072`).
- **Health** writes a probe record, reads it back, and checks the
  acknowledgement latency and loss counters.

#### 15.6 Other audit sources

- Administrative changes are also durable as ledger events and receipts.
- Catalog mutations feed the catalog audit projection
  (`crates/arco-catalog/src/catalog_authority.rs:1062`).
- Rotation and reset are separate operations, and each is audited.

## Decisions

D1 to D10 are the owner's answers to the ten questions of revision 1. D11 to
D14 were decided by the owner on 2026-11-29.

1. **D1. Ownership of pre-existing objects.**
   - **SAFE DEFAULT:** they stay unowned, and the metastore admin stewards
     them.
   - **OVERRIDE:** `--assign-owner` and `TransferOwner`, both audited.
   - **GUARDRAIL:**
     - The new owner must be active.
     - A disabled owner keeps the record but confers nothing.
     - Owners are imported only by typed ID.
2. **D2. Inheritance and admin data access.**
   - **SAFE DEFAULT:**
     - Grants inherit per section 3.3.
     - An owner has every privilege on its own object.
     - Management never confers data or credentials.
     - V2 `implies` lands in P1.
   - **OVERRIDE:** audited self-grants and self-transfers.
   - **GUARDRAIL:**
     - The audit reasons `privileged_self_grant` and
       `privileged_ownership_escalation`.
     - The legacy `implies` survives only on release 1's legacy arm.
3. **D3. Receipts and replay.**
   - **SAFE DEFAULT:**
     - Receipts are bound.
     - Replay admission comes before fresh authorization.
     - Content requires current read access to the same incarnation.
   - **OVERRIDE:** an audited receipt lifetime, never below the retry window.
   - **GUARDRAIL:**
     - A mismatch never discloses status.
     - Credentials are minted fresh.
   - **Conflict:** the 24 hours is a minimum, not an expiry
     (`crates/arco-catalog/src/catalog_authority.rs:81-101`).
4. **D4. Creation privileges.**
   - **SAFE DEFAULT:**
     - The three creation privileges, named in P1.
     - Location-bearing creation and registration need an admin and
       placement admission.
     - Server-managed placement is available to `CREATE_TABLE` holders.
   - **OVERRIDE:** starter grants.
   - **GUARDRAIL:**
     - Parent usage is required.
     - A rename needs the destination create privilege.
5. **D5. Existence disclosure.**
   - **SAFE DEFAULT:** one ancestor-closed rule. Reads get a uniform 404 and
     mutations a uniform 403, with a generic public reason.
   - **OVERRIDE:** catalog `BROWSE`.
   - **GUARDRAIL:**
     - Every disclosure path uses the rule.
     - Timing is measured separately.
6. **D6. Principal provisioning.**
   - **SAFE DEFAULT:** an explicit pilot API, issuer and claim binding, and
     disable without deletion.
   - **OVERRIDE:** just-in-time registration after ADR-044.
   - **GUARDRAIL:**
     - A changed configuration fails admission until the principal is
       rebound.
     - The admin set counts only bound principals.
   - **Conflict:** only one issuer is supported today
     (`crates/arco-api/src/context.rs:153-162`).
7. **D7. Groups.**
   - **SAFE DEFAULT:** 501.
   - **OVERRIDE:** none.
   - **GUARDRAIL:** no token claims, and an inventory of group grants.
8. **D8. Bootstrap and recovery.**
   - **SAFE DEFAULT:** an offline command, using slot ownership (section 5.2).
   - **OVERRIDE:** break-glass principals and `--recover`.
   - **GUARDRAIL:**
     - The last-admin check against the post-state, under exclusive slot
       ownership. The protocol starts only after old writers drain.
     - Filler repair runs offline only. A pre-marker filler stays
       backward-readable and replay-neutral.
     - An orphaned slot that no compatible filler can repair stays
       fail-closed. The only way out is the audited, offline,
       forward-only recovery transition in section 5.5.
     - The bootstrap admin is bound only after the marker, before the grant
       service and A1 activate.
9. **D9. Rollout.**
   - **SAFE DEFAULT:**
     - Two enforcement releases.
     - Release 1 keeps today's enforcement, plus A2, and A1 for grant-service
       grants after the binding step.
     - Migrated rows stay staged until the release 2 activation step, which
       runs only after release-1 writers drain.
     - Per-scope cutover, in the stages of section 14.3.
   - **OVERRIDE:** shadow evaluation, per-scope cutover, and temporary named
     flags.
   - **GUARDRAIL:** release 2 gates are non-waivable, and a failing scope is
     served fail-closed.
10. **D10. Revocation timing.**
    - **SAFE DEFAULT:** one cut per request, and an admitted request may
      finish.
    - **OVERRIDE:** a TTL cap on credentials.
    - **GUARDRAIL:**
      - One re-read after a deny, with full re-evaluation.
      - The source must establish freshness.
      - Re-admission at apply uses a fresh cut whenever the snapshot moved
        (section 1.3).
11. **D11. Iceberg write credentials.** Decided by the owner on 2026-11-29.
    - **SAFE DEFAULT:** write credentials need an explicit write signal. An
      ordinary load, or a generic delegation, gets read credentials only.
    - **OVERRIDE:** none. A per-catalog write-on-load opt-in is deferred.
    - **GUARDRAIL:** an engine that cannot send the signal gets a qualified
      read path, and the limitation is documented.
12. **D12. Release 0.** Decided by the owner on 2026-11-29.
    - **SAFE DEFAULT:** release 0 is cut only if the real binary qualifies as
      a rollback floor (section 14.3). Otherwise, each scope's format marker
      is the documented forward-only boundary.
    - **GUARDRAIL:** writes before the marker are limited to old-format
      writes that the old binary preserves.
13. **D13. Durable decision audit.** Decided by the owner on 2026-11-29.
    - **SAFE DEFAULT:** release 2 is gated on the durable decision-audit sink
      (P1b) and its section 15 contract.
    - **GUARDRAIL:**
      - P1b also ships in release 1, because release 1's privileged
        operations need class A write-ahead (section 15.4). This strengthens
        the decision rather than changing it.
      - A class B allow is accepted before the mutation's first durable
        effect, or atomically with its receipt (section 15.3).
14. **D14. `MANAGE` does not confer creation.** Decided by the owner on
    2026-11-29.
    - **SAFE DEFAULT:** `MANAGE` implies only discovery and usage. An admin
      who creates inside another owner's catalog does so through an audited
      self-grant of the creation privilege, with no ownership transfer.
    - **GUARDRAIL:** negative tests for an inherited `MANAGE` holder, and
      positive tests for the exact creation privilege with usage.

    The reviewer of revision 3 agrees with this decision.

## Cross-cutting guardrails

- **Admission before durable effects.**
  - Replay admission is separate from fresh authorization.
  - A fresh apply is distinct from recovery.
  - The root fence and the writer fences are explicit.
- **Principal admission** comes before ownership, grants or replay. That
  includes the identity binding.
- **Visibility** has one ancestor-closed rule. Usage is checked independently
  for credentials.
- **The ledger has exclusive slot ownership,** with no reservation deletes,
  filler fencing, offline repair of unowned slots, and the last-admin check
  against the post-state. The protocol activates only after old writers
  drain, and each activation record belongs to one deployment. Mixed writers
  are rejected. An orphaned slot that cannot be filled compatibly stays
  fail-closed. The only way out is the audited, offline, forward-only
  recovery transition.
- **Activation order.**
  - The bootstrap admin is bound after the marker, before the grant service
    and A1.
  - Migrated grants stay staged until release 2.
  - Legacy retirement runs only after release-1 writers drain.
- **A class B allow** is acknowledged before the mutation's first durable
  effect.
- **Readiness** has three categories, and its release 2 gates are
  non-waivable.
- **Audit** distinguishes `privileged_self_grant` from
  `privileged_ownership_escalation`, and links attempts to outcomes.
- **Grants.** Additions are validated. Removals are always allowed, and a
  revoke suppresses the whole lineage.
- **Management never confers credentials or storage fields.**
- **Rotation and reset** are separate and audited.
- **Authorization state and identity cuts** are part of backup, restore and
  migration evidence.
- **There is no global disable,** and the marker is a forward-only boundary.

## Alternatives considered

| Option | Rejected because |
|---|---|
| Adapter checks | They cause G2, G3 and G8 |
| Mirroring ownership into the ledger | It creates orphans |
| Rewriting grants on rename | The binding is wrong again after re-creation |
| An external engine | It is a second authority and needs a database |
| Holding the writer lock across a root | It risks cross-domain lock-order cycles and lease loss. The root fence plus catalog-first ordering gives the same guarantee. |
| Partial progress across several catalog participants in one handle | It is out of scope. The one-participant limit is simpler and safe. |
| A batch grant event | It is a new format that old binaries cannot read. Safe prefix order gives the same invariant. |
| Deleting a reservation to repair | Deletes are unconditional and cannot fence a paused writer |
| An unconditional OR in release 1 | It activates ownership early |
| A volatile audit queue presented as durable | It cannot survive a crash |
| First-caller admin, allow-all, token groups, or management that implies data | Rejected outright |

## Consequences

- **Admission.** Every protocol shares one policy and one admission order.
- **Roots and handles.** Roots run their catalog child first, and a handle can
  hold at most one catalog participant.
- **Iceberg** separates source admission from the publication freeze, and the
  atomic receipt proves a commit.
- **Delta** finalization becomes an explicitly authorized recovery.
- **The ledger** gains intents, exclusive slot ownership and filler repair.
  Writers stop deleting reservations.
- **Release 1** preserves today's access on the legacy arm.
  - Only explicit grant-service grants add access, after the binding step.
  - Migrated grants and other access changes take effect at release 2, and
    are previewed before it.
  - The release 2 activation step needs a drain of release-1 writers and a
    short fail-closed interval for the scope.
- **Formats** change per scope after an attested drain. The marker is
  forward-only unless release 0 qualifies.
- **Registration and custom placement** need an admin. The Flow worker uses
  server-managed placement instead.
- **P1b** ships in release 1, and privileged operations fail closed without
  it.
- **Group grants** wait for the tenant identity root.

## Deferred to phase acceptance criteria

These are **proposed** phase criteria. They are not design choices that the
reviews have passed. They cover the encodings, provider plumbing, sizing and
fixtures that sit underneath the decisions above. Each must keep the
guarantees those decisions fix, such as backward-readability before the
marker and acknowledgement before the first effect.

- **Wire encodings.**
  - The status-only response shapes in section 7.3, including the worker-pull
    status receipt.
  - Error-body fields and codes.
- **Retry mechanics.**
  - Bounded retry counts and backoff.
  - The clock-skew margin in section 12.1.
  - The bounded validity window in section 14.4.
- **Provider-specific plumbing.**
  - `MatchesVersion` and `DoesNotExist` behavior per backend.
  - Fence-token propagation.
  - The filler event's exact mutation. Before the marker it must be
    backward-readable and replay-neutral.
  - The encoding of staged rows.
  - The shape of the protocol-activation record.
  - Adapters for the audit sink.
- **Persisted shapes and paths.**
  - Intents, the capability marker, publication intents, and the
    placement-independent Delta replay index.
  - The migration plan and mapping-file formats.
  - Audit batch layout and record shape.
  - Idempotent batch retries.
  - Retention implementation.
- **Sizes and thresholds.**
  - Audit batch size and flush interval.
  - Group-commit latency bounds.
  - Queue depth.
  - Listing page-fetch caps.
- **The catalog of readiness codes** and their fix text.
- **Fault injection and conformance tests,** including:
  - two catalog participants in one handle, with a race on the second;
  - an Iceberg response lost after the catalog commit;
  - repair racing a reserved writer;
  - an in-flight intent;
  - an old writer resuming after repair;
  - an immediate revoke while both grant representations exist;
  - `BROWSE` plus `SELECT` without usage at mint;
  - a failed audit acknowledgement;
  - a crash with queued decisions;
  - restart tests;
  - protocol conformance suites.
- **Timing measurement** for existence privacy.

## Related references

- [Catalog authorization groundwork plan](../plans/2026-11-29-catalog-authorization-groundwork.md)
- [ADR-019](adr-019-existence-privacy.md),
  [ADR-038](adr-038-catalog-threat-model.md),
  [ADR-043](adr-043-s3-state-token-authority.md),
  [ADR-044](adr-044-tenant-level-identity-authority.md)
- [Catalog Privilege Matrix](../guide/src/reference/catalog-privilege-matrix.md)
- Held PRs:
  - #508, Iceberg;
  - #509, native and UC;
  - #510, Iceberg ETag, head `838bbf48`, stacked on #508;
  - #481, typed grant matching.

### Comparative evidence

- **Unity Catalog OSS at `f59e83d35fcd4a99415711d0d6551325a156f43c`.**
  - [`AuthorizeExpressions.java`](https://github.com/unitycatalog/unitycatalog/blob/f59e83d35fcd4a99415711d0d6551325a156f43c/server/src/main/java/io/unitycatalog/server/auth/AuthorizeExpressions.java)
    and
    [`docs/server/auth.md`](https://github.com/unitycatalog/unitycatalog/blob/f59e83d35fcd4a99415711d0d6551325a156f43c/docs/server/auth.md)
    show:
    - parent ownership and admins get no credentials;
    - `MANAGE` without data;
    - `BROWSE` only on catalogs;
    - temporary strict flags.
  - [`UnityAccessEvaluator.java`](https://github.com/unitycatalog/unitycatalog/blob/f59e83d35fcd4a99415711d0d6551325a156f43c/server/src/main/java/io/unitycatalog/server/auth/decorator/UnityAccessEvaluator.java)
    shows a single refresh after a stale deny.
- **Databricks Unity Catalog.**
  - The [privileges reference](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference).
  - [Admin privileges](https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/admin-privileges).
  - [`TABLE_OR_VIEW_NOT_FOUND`](https://docs.databricks.com/aws/en/error-messages/table-or-view-not-found-error-class).
- **Apache Polaris at `a0a1f1385238920d4cdc40b16673c1a657a9342d`.**
  - [Access control](https://polaris.apache.org/in-dev/unreleased/managing-security/access-control/).
  - `ProductionReadinessChecks.java` and `AuthBootstrapUtil.java` at the
    [pinned tree](https://github.com/apache/polaris/tree/a0a1f1385238920d4cdc40b16673c1a657a9342d).
- **Lakekeeper (do not copy):**
  - the [`allowall` default](https://docs.lakekeeper.io/docs/latest/configuration/#authorization);
  - [first-caller bootstrap](https://docs.lakekeeper.io/docs/latest/bootstrap/);
  - [OpenFGA reconcile limits](https://docs.lakekeeper.io/docs/latest/authorization-openfga/).
