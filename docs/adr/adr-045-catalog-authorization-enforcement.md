# ADR-045: Catalog Authorization Enforcement

## Status

Proposed

This ADR is the design record. It does not claim that any part of it is
implemented. The phased implementation plan is
[Catalog authorization groundwork](../plans/2026-11-29-catalog-authorization-groundwork.md).

This is revision 3. It answers the re-review of revision 2. Revision 2 had
recorded the owner's answers to the ten questions from revision 1, listed
under [Decisions](#decisions). Three later questions are still open. They
appear under
[Recommended, pending owner confirmation](#recommended-pending-owner-confirmation).
Where a decision conflicts with a code fact, the decision says so and states
how the conflict is resolved.

The ADR builds on four earlier ones:

- It refines the catalog threat model in
  [ADR-038](adr-038-catalog-threat-model.md).
- It implements the catalog side of contracts 1, 2, 3, 5, 6 and 7 in
  [ADR-044](adr-044-tenant-level-identity-authority.md).
- It relies on the commit semantics in
  [ADR-043](adr-043-s3-state-token-authority.md).
- It keeps the existence-privacy goal of
  [ADR-019](adr-019-existence-privacy.md).

Code citations are against `main` at `a56dafab` unless a PR head is named. PR
heads are written `<sha>:<path>:<line>`.

## Context

### What exists

- **Grant compiler.** It compiles owner rows and direct and inherited grant
  rows into an indexed view (`crates/arco-catalog/src/authz/compiler.rs:213-291`).
  - Lookups are keyed by principal, object ID and object type
    (`crates/arco-catalog/src/authz/compiler.rs:182-205`).
  - Owner rows are `MANAGE` with grant option
    (`crates/arco-catalog/src/authz/compiler.rs:293-307`).
  - `MANAGE` implies every privilege
    (`crates/arco-catalog/src/authz/privileges.rs:60-62`).
  - Owner and grant rows compile only for principals that are active and are
    not external subjects
    (`crates/arco-catalog/src/authz/compiler.rs:231-235,309-314`).
  - Securables come only from catalog-object records, and the hierarchy is
    flat (`crates/arco-uc/src/permissions.rs:182-260`).
- **View admission.** The shared helper `admits_tenant_identity_cut` checks the
  scope and shape of a view's identity cut
  (`crates/arco-catalog/src/authz/compiler.rs:147-157`). Its callers are
  `crates/arco-uc/src/routes/common.rs:256` and
  `crates/arco-api/src/routes/storage_governance.rs:73`.
  - Freshness is established by the permission source, through its watermark
    read (`crates/arco-uc/src/permissions.rs:125-171`).
  - Native storage governance still calls `AuthzDecision::evaluate` directly
    (`crates/arco-api/src/routes/storage_governance.rs:74`).
- **Production permission source.** It is `MetastorePermissionSource`
  (`crates/arco-api/src/server.rs:220`).
- **Metastore ledger append.** A writer:
  1. reserves the event's sequence with a `DoesNotExist` write;
  2. writes a pending watermark;
  3. writes the event;
  4. advances the latest watermark.

  Its behavior on retry and failure:
  - A retry succeeds only when the serialized bytes match exactly
    (`crates/arco-catalog/src/metastore/ledger.rs:74-192`).
  - `latest_watermark` fails closed while a pending watermark is ahead of the
    latest one (`crates/arco-catalog/src/metastore/ledger.rs:268-306`).
  - `governance_mutation_view` calls `latest_watermark` before it chooses a
    sequence (`crates/arco-catalog/src/metastore/ledger.rs:242-266`). An
    ordinary writer therefore cannot reach `append_event` while the watermark
    is pending.
  - `update_latest_watermark` repairs the watermark only when the reserved
    events exist, which happens on an exact-bytes replay
    (`crates/arco-catalog/src/metastore/ledger.rs:118-131,320-390`).
- **Stable object IDs.** Command constructors mint UUIDv7 IDs
  (`crates/arco-catalog/src/catalog_authority.rs:4805,4885,4962`;
  `crates/arco-catalog/src/writer.rs:3207`). ADR-002 requires the IDs to
  survive renames (`docs/adr/adr-002-id-strategy.md:20-27`).
- **Iceberg register.** The catalog mints the table ID
  (`crates/arco-iceberg/src/routes/tables.rs:1212`). The route then:
  1. rewrites the input metadata's UUID to that ID (`:1228-1232`);
  2. writes a new metadata file keyed by the ID (`:1233-1250`);
  3. writes the pointer (`:1264`).
- **`control/v1` mutation choke point.** `ControlCatalogAuthority::execute`
  loads the receipt, then calls `apply_command`, in one state-store
  transaction (`crates/arco-catalog/src/catalog_authority.rs:5047-5088,5124-5180`).
  The commit is one head CAS. On a conflict, the retry layer re-evaluates
  every precondition
  (`docs/adr/adr-043-s3-state-token-authority.md:54-59`).
- **Legacy authority.** It is the default for every root without a binding
  (`crates/arco-catalog/src/catalog_authority.rs:580-589`). The legacy writer
  holds its lock from resolution through publication of a single call. For
  example, drop takes the lock at `crates/arco-catalog/src/writer.rs:6756` and
  resolves the table at `crates/arco-catalog/src/writer.rs:6791`.
- **Transactions.**
  - The legacy transaction service and root transactions claim a key, store
    `Prepared`, and call the writer in separate steps
    (`crates/arco-api/src/control_plane_transactions.rs:946-1040,247,310`).
  - A root transaction allows at most one child per domain
    (`crates/arco-api/src/control_plane_transactions.rs:227-237`). Each child
    commits in its own domain. The root super-manifest is published last
    (`crates/arco-api/src/control_plane_transactions.rs:586-690`).
  - Durable handles freeze their participants at prepare
    (`crates/arco-api/src/control_plane_transactions/handles.rs:1878-1975`).
    They execute them at commit
    (`crates/arco-api/src/control_plane_transactions/handles.rs:2349-2431,2462`).
- **Receipt retention.**
  - A keyed `control/v1` request replays for at least 24 hours. On format 9
    the expiry is only a purge-eligibility hint. Only maintenance purges
    receipts. The bounded format-8 path writes no expiry
    (`crates/arco-catalog/src/catalog_authority.rs:81-101`).
  - Restore deletes every receipt
    (`crates/arco-catalog/src/catalog_authority.rs:103-116`).
- **Guarded consumers today.**

  | Consumer | Guard today | Citation |
  |---|---|---|
  | Managed Delta allocation | The intent owner is the principal, plus `CREATE_TABLE` on `turntable.verification` | `crates/arco-api/src/routes/delta.rs:169-173,395-409`; `crates/arco-catalog/src/managed_delta.rs:18-20` |
  | Native Delta stage and commit | Table `MODIFY`. Staging writes a fresh ULID path. | `crates/arco-api/src/routes/delta.rs:379-393`; `crates/arco-delta/src/coordinator.rs:505-512` |
  | UC Delta preview | Table `SELECT` or `MODIFY` | `crates/arco-uc/src/routes/delta_commits.rs:192-200,731,983` |
  | UC table create | `CREATE_TABLE` on `catalog.schema` | `crates/arco-uc/src/routes/tables.rs:377-394` |
  | Governed-read discovery | Profile allowlist, plus `BROWSE` or `SELECT` | `crates/arco-uc/src/routes/table_reads/discovery.rs:86-99` |
  | UC credentials | Computes path authorization, then revalidates the metastore watermark before disclosure | `crates/arco-uc/src/routes/credentials.rs:300-316,358-419,518-555` |
  | Storage governance | Metastore `MANAGE` | `crates/arco-uc/src/routes/external_locations.rs:333-338` |
  | Worker-pull | A managed-root revocation guard closes admission | `crates/arco-api/src/worker_pull_pilot/native_delta.rs:40-70` |

### Gaps

| ID | Gap | Evidence |
|---|---|---|
| G1 | **No provisioning.** No principal or catalog-object writer, no grant API, no bootstrap, and no owner on create. | `crates/arco-catalog/src/metastore/events.rs:255-276`; `crates/arco-uc/src/routes/permissions.rs:166-172,225-247,392-397`; `crates/arco-api/src/control_plane_transactions.rs:560-561` |
| G2 | **Checks live only in HTTP adapters.** gRPC reaches the legacy transaction service unchecked. | `crates/arco-api/src/grpc_transactions.rs:277-307,409-440`; `crates/arco-api/src/server.rs:1292-1298` |
| G3 | **Authorize by ID, mutate by name.** Covers by-name register-overwrite and compensation. | `crates/arco-catalog/src/catalog_authority.rs:977-1036`; `crates/arco-iceberg/src/routes/tables.rs:294,353,383,401,1206-1212` |
| G4 | **Name-keyed containers, untyped matching, metastore suppression, and namespaces with no catalog.** | `crates/arco-api/src/routes/delta.rs:399`; `crates/arco-uc/src/routes/tables.rs:380`; `crates/arco-catalog/src/authz/compiler.rs:223-227,316-323`; `crates/arco-uc/src/permissions.rs:212-232`; `crates/arco-catalog/src/writer.rs:3164-3177,3198` |
| G5 | **Empty group membership.** | `crates/arco-uc/src/permissions.rs:256-260`; `crates/arco-catalog/src/authz/mod.rs:8-9` |
| G6 | **The Flow smoke flow has no identity.** In debug and dev posture, headers decide identity. | `crates/arco-api/src/bin/arco_flow_worker.rs:230-256,288-337,705-725`; `crates/arco-api/src/context.rs:72-87` |
| G7 | **Disclosure differs by protocol.** | `cb0fad2c:crates/arco-iceberg/src/routes/authz.rs:44-67`; `crates/arco-uc/src/routes/tables.rs:139,245`; `crates/arco-api/src/routes/catalogs.rs:262`; `crates/arco-api/src/routes/lineage.rs:319`; `crates/arco-api/src/control_plane_transactions.rs:121-138,874-890` |
| G8 | **Durable effects before admission.** Adapter markers, transaction claims and `Prepared` records, and root children are written before any check. | `crates/arco-catalog/src/idempotency.rs:686-716`; `crates/arco-api/src/routes/catalogs.rs:394,412-428,695,1011`; `crates/arco-api/src/control_plane_transactions.rs:247,310,586-640,946-1040` |
| G9 | **Separate commit and publication paths.** Delta, worker-pull and Iceberg each have their own. | `crates/arco-uc/src/routes/delta_commits.rs:169-200,947-983`; `crates/arco-api/src/routes/delta.rs:246-268,322-376,514-547`; `crates/arco-api/src/worker_pull_pilot/native_delta.rs:166-212,356-381`; `crates/arco-iceberg/src/coordinator.rs:229-252`; `crates/arco-iceberg/src/routes/tables.rs:294-405,1131-1265` |

### What the reviews showed

- **#508 and #509** evaluate the existing compiler, so neither adds a second
  grant authority. Both check in the adapter, which causes G2, G3 and G8.
- **Revision 1** was accepted for its shared boundary. Its review found paths
  that wrote durable state or replayed before admission, and no safe
  transition for deployments.
- **Revision 2** fixed most of those. Its review found five remaining
  problems:
  - an unfenced gap between legacy admission and apply;
  - conflicting Iceberg incarnation and replay rules;
  - an unconditional release-1 OR between the legacy and new rules;
  - a migration identity proof that a rename can defeat;
  - ledger-level gaps in bootstrap and the last-admin invariant, and a
    rollback floor that only decodes.

## Decision

### 1. Admission: one boundary and one order

#### 1.1 Components

- **`CatalogCaller`.** The verified principal, the request scope and the
  request ID.
  - Outside dev posture, the principal comes only from the token. The issuer
    and audience are checked, and the principal comes from the configured
    claim (`crates/arco-api/src/context.rs:153-162`).
  - In dev posture it comes from headers
    (`crates/arco-api/src/context.rs:72-87`).
- **Principal admission.** The caller must be all of these:
  - known in the scope's principal set;
  - `Active`;
  - of an eligible kind;
  - bound to the issuer and claim the principal was provisioned under
    (section 6.1).

  Ownership, grants and receipt replay confer nothing on a caller that is not
  admitted.
- **`CatalogAuthorizer`** holds the admitted permission view, the requirement
  model (section 3.6), the visibility rule (section 10) and the decision
  mode. The modes are `Enforce` and `Shadow`, plus `Transition` in release 1
  (section 14.2).
- **Admission evidence** freezes everything an admission decided:
  - the frozen command;
  - the effective caller;
  - the resolved chain: the ID, type, owner and parent of each element;
  - the target's placement fields;
  - the catalog snapshot version or authority token;
  - the permission watermark, and the identity cut when one exists;
  - the decision.

  The evidence is stored with every durable claim, `Prepared` record, handle,
  intent and receipt that admission produces.

#### 1.2 The admission order

Every mutating path follows these steps in order.

1. **Shape.** Validate the request shape without reading state. Failures
   return 400.
2. **Caller.** Build the caller and admit the principal.
3. **Replay admission.** Look up the receipt or record read-only, without
   claiming it.
   - If it is committed, apply section 7 and stop. Fresh-write
     authorization (step 5) is not evaluated.
   - If it is prepared or in progress, only the recorded principal may poll
     it or recover it (section 1.4).
   - Replay admission never repairs, executes or publishes for anyone else.
4. **Permission view.** Load one view per request. On a deny, re-read once
   (D10).
5. **Fenced admission.** Inside the `control/v1` transaction, or under the
   legacy writer lock:
   - resolve the target chain;
   - check the expected identity;
   - evaluate visibility and the requirement;
   - freeze the evidence.
6. **Durable effects.** Only after step 5 allows may the path write a claim,
   a `Prepared` record, a handle state, a root child, an intent, a staged
   object, a metadata file or a pointer.
7. **Apply.** The mutation runs under its own fence. If the path wrote
   durable state between steps 5 and 7, the apply re-admits (section 1.3).
8. **Commit.** The commit or receipt records the evidence.

**Fence lifetime.** Each fence covers exactly one writer call:

- for `control/v1`, the call's transaction;
- for the legacy writer, the call's lock hold.

No fence is held across a claim, a `Prepared` write, a handle CAS or another
domain's write. No lock is taken across domains, so there is no lock-order
cycle.

**Admission reads and payload reads.**

- Admission may read authority state: catalog records, the permission view,
  storage-governance and placement records, and the event-stream registry.
  Outcomes of those reads reach the client only through the classification in
  section 10.
- Payload reads come only after admission. Payloads include client-supplied
  metadata files, staged objects and Delta logs.

**Decision audit records** (section 15) are the audit output of a request.
They are not durable effects for the purpose of this order.

#### 1.3 Applying the order to each path

| Path | Contract |
|---|---|
| **`control/v1` DDL** | Steps 3 to 8 run inside `execute` and `execute_v2`, after `load_receipt` and before `apply_command` (`crates/arco-catalog/src/catalog_authority.rs:5077-5088,5168-5177`). A CAS retry re-runs step 5. |
| **Legacy writer DDL** | One lock hold covers resolution, admission, the writer's idempotency record and publication. Replay loads the committed entity by ID. The adapter marker claims at `crates/arco-api/src/routes/catalogs.rs:394,695,1011` and the by-name replay at `:412-428` are removed. |
| **Legacy transaction service** | 1. Read-only lookup. <br>2. `admit`, one lock hold. <br>3. Claim and `Prepared`, both carrying the evidence. <br>4. Apply, a second lock hold. <br>At apply: if the snapshot version is unchanged, proceed. If it changed, re-admit fully under the apply lock. If the re-admission allows with the same chain IDs and placement, proceed and record the new evidence. Otherwise, end with the terminal result `admission_conflict` (HTTP 409, gRPC `ABORTED`): the claim records the conflict, `Prepared` is aborted, and nothing is published. |
| **Root transactions** (`crates/arco-api/src/control_plane_transactions.rs:188-320,586-690`) | 1. Every catalog child is admitted, and metastore children are rejected with 501, before the root claim. <br>2. The root claim and `Prepared`. <br>3. **The catalog child executes before the orchestration child**, whatever the request order. There is at most one child per domain (`:227-237`), so this reorders at most two children. <br>4. The catalog child's apply re-admits as in the previous row. On `admission_conflict` nothing else runs, and the root ends `admission_conflict` with no child published. <br>5. If the orchestration child fails after the catalog child committed, the existing partial-progress handling applies: no super-manifest is written, and recovery (`:645-660`) is driven only by the recorded principal. |
| **Durable handles** | `prepare_handle` admits every catalog participant and freezes its evidence into the handle through the prepare CAS (`crates/arco-api/src/control_plane_transactions/handles.rs:1878-1975`). `commit_handle` and `drive_commit` (`:2349-2431,2462`) execute catalog participants first and re-admit at each apply. `admission_conflict` aborts the handle when no participant has published. |
| **Work prepared before the upgrade** | This covers claims, `Prepared` records and handles written without evidence. The request path never drives them: it returns 409 `prepared_without_admission_evidence`. Readiness lists them. The release 2 gate requires none in known scopes. Operators drain them before the cutover by completing them on the release they were created under, or by aborting them. |
| **gRPC** | It reaches the transaction service, so it is covered by the rows above. Parity applies to the legacy operations it supports, until ADR-043 removes the listener (`docs/adr/adr-043-s3-state-token-authority.md:74-75`). |
| **Iceberg and Delta** | Section 8. |
| **Grant, principal and owner administration** | Sections 4.3, 5.5 and 6. |

#### 1.4 Prepared handles and recovery

- Records carry the evidence that created them.
- Only the recorded principal, re-admitted at step 2, drives recovery through
  the request path.
- Recovery completes the frozen command without re-authorizing the object. It
  re-admits under the apply fence, as in section 1.3, and aborts with
  `admission_conflict` if the frozen chain or placement changed.
- Any other principal gets `idempotency_conflict`.
- Maintenance recovery records a system actor and the original evidence.

#### 1.5 Restrictions that stay

- Table commits on `control/v1` stay rejected until each one has an authority
  path. This covers native Delta (`crates/arco-api/src/routes/delta.rs:90,165,252,328,525`),
  UC Delta preview (`crates/arco-uc/src/routes/delta_commits.rs:952`), UC
  event streams and usage, and Iceberg commits
  (`crates/arco-iceberg/src/routes/tables.rs:711`,
  `crates/arco-iceberg/src/routes/catalog.rs:168`).
- The legacy transaction service keeps rejecting `control/v1`
  (`crates/arco-api/src/control_plane_transactions.rs:932-940`).
- An allow-all authorizer exists only under `cfg(any(test, feature = "test-utils"))`.

### 2. Securable identity

- **References.** A securable is `SecurableRef { type, id }`, and two
  references are equal only when both parts match. `SecurableType` covers the
  metastore, catalog, schema and table, plus the existing storage-governance
  securables.
- **IDs.**
  - The metastore ID is always synthesized from the scope.
  - Catalog, schema and table IDs are the authority record IDs.
  - The chain comes from `schema.catalog_id` and `table.schema_id`.
- **Grants name typed IDs, never names.** A rename keeps the ID. A drop ends
  it. A re-created object gets a new ID and inherits nothing.
- **Null-parent namespaces.** Before migration, the chain of a legacy
  namespace with a null parent is the metastore, then the namespace. While any
  such namespace exists, the legacy writer refuses to rename or delete
  `default`. Migration reparents those namespaces to `default`'s ID
  (section 12). After that, `default` is an ordinary catalog.

### 3. Privilege model

#### 3.1 Principal admission comes first

Ownership, grants and replay apply only to an admitted caller. A disabled
owner keeps the ownership record, but it confers nothing.

#### 3.2 Privilege classes and implication

| Class | Privileges |
|---|---|
| Data | `SELECT`, `MODIFY` |
| Management | `MANAGE`: grant and revoke, ownership transfer, alter, rename, drop, and descriptive metadata read |
| Creation | `CREATE_CATALOG`, `CREATE_SCHEMA`, `CREATE_TABLE` |
| Usage | `USE_CATALOG`, `USE_SCHEMA` |
| Discovery | `BROWSE` |
| Storage | `READ_FILES`, `WRITE_FILES`, `CREDENTIAL_MINT`, on storage-governance securables only |

The V2 `Privilege::implies` rule:

- `MANAGE` implies `BROWSE` and the usage privileges, so management
  operations stay reachable.
- `MANAGE` never implies creation, data or storage privileges (D2).
- Every other privilege implies only itself.

#### 3.3 Applicability and inheritance

| Privilege | Grantable on | Applies to |
|---|---|---|
| `MANAGE` | metastore, catalog, schema, table | the object and its descendants (management only) |
| `BROWSE` | metastore, catalog | the object and its descendants (discovery only) |
| `USE_CATALOG` | catalog | that catalog |
| `USE_SCHEMA` | catalog, schema | that schema, or every schema in the catalog |
| `CREATE_CATALOG` | metastore | the metastore |
| `CREATE_SCHEMA` | catalog | that catalog |
| `CREATE_TABLE` | catalog, schema | that schema, or every schema in the catalog |
| `SELECT` | metastore, catalog, schema, table | the tables at or below the object |
| `MODIFY` | catalog, schema, table | the tables at or below the object |
| Storage privileges, and `MANAGE` on storage securables | storage-governance securables | unchanged. Existing grants stay effective. They are administered through the existing storage-governance routes, not through this grant API. |

- Every other pairing is `privilege_not_applicable`. This applies to new
  additions only (section 6.2).
- `BROWSE` cannot be granted on a schema or a table. This follows UC OSS and
  Databricks, and it keeps visibility closed under ancestors (section 10.1).
- Metastore `SELECT` is the explicit privilege for whole-workspace snapshot
  artifacts (section 10.4).

#### 3.4 Ownership

- The owner of an object holds every privilege that applies to that object,
  including data and creation inside an owned container.
- The owner of a container holds `MANAGE` on every descendant: management
  only.
- Ownership never satisfies a storage privilege on a storage-governance
  securable.

#### 3.5 Decision rule and cut

An admitted caller holds `p` on `s` when, for some element `e` of `s`'s chain:

- the caller owns `e`, and `p` follows from section 3.4; or
- a grant on `e` applies to `s` (section 3.3), and its privilege implies `p`.

Each request uses one view, at the watermark it read at admission.

On a deny, the request re-reads the latest watermark once and builds the
replacement view. It then re-runs principal admission, visibility and *every*
requirement on that view. It never mixes two cuts.

A source error, or freshness the source cannot establish, denies.

#### 3.6 Requirements

| Operation | Every listed requirement must hold |
|---|---|
| Create catalog | `CREATE_CATALOG` on the metastore. A custom storage root also needs metastore `MANAGE`. |
| Alter, rename or drop a catalog | `MANAGE` on the catalog |
| Create schema | `USE_CATALOG`, and `CREATE_SCHEMA` on the catalog. A custom storage root also needs metastore `MANAGE`. |
| Alter, rename or drop a schema | `USE_CATALOG`, and `MANAGE` on the schema |
| Create a table in managed placement | `USE_CATALOG`, `USE_SCHEMA`, and `CREATE_TABLE` on the schema |
| Create a table with a client-supplied location (custom placement) | The managed-create requirement, plus metastore `MANAGE`, plus **placement admission**. Placement admission means the location resolves to an approved governed placement (section 11) and passes the existing governed-location validation (`crates/arco-uc/src/routes/tables.rs:365-394`). |
| Register existing files (Iceberg register; native or UC register with a location) | The custom-placement requirement, plus every source file lying under the admitted placement |
| Register with overwrite | The register requirement, plus `MANAGE` on the replaced table |
| Alter or drop a table | `USE_CATALOG`, `USE_SCHEMA`, and `MANAGE` on the table. A field that carries a location also needs placement admission. |
| Rename a table | The alter requirement, plus `CREATE_TABLE` on the destination schema |
| Transfer ownership | `MANAGE` on the object, and an active new owner (section 4.3) |
| Commit table data or metadata | `USE_CATALOG`, `USE_SCHEMA`, and `MODIFY` on the table |
| Load full metadata, or any response with storage fields | `USE_CATALOG`, `USE_SCHEMA`, and `SELECT` or `MODIFY` |
| Get descriptive metadata | visibility (section 10) |
| List | visibility of the parent, then a per-item visibility filter |
| Vend or re-mint credentials | section 11 |
| Read or patch permissions | `MANAGE` on the securable |
| Whole-workspace snapshot artifacts | metastore `SELECT` (section 10.4) |
| Storage governance | unchanged: metastore `MANAGE` |

A UC update that combines fields is one fenced command. It must meet every
listed requirement for each field it changes.

Metastore `MANAGE` satisfies alter, drop, transfer and grant requirements
throughout the metastore, so recovery is always possible. It is audited as
administrative DDL.

Creation requires a creation privilege:

- Bootstrap grants the admin `CREATE_CATALOG`.
- An admin who must create inside a catalog owned by someone else either
  transfers the ownership to themselves or grants themselves the creation
  privilege. Both are audited as privileged escalation (D2).

### 4. Ownership

#### 4.1 On create

- Every create by an admitted caller records `owner_principal_id` in the same
  transaction or lock as the object. This begins only after the scope's
  format cutover (section 14.3). Before that cutover, creates write the old
  formats and are unowned.
- A dev request without a principal creates an unowned object in release 1,
  and emits `would_deny:unauthenticated_principal`. Release 2 denies it.
- **Formats.** V2 `control/v1` records
  (`crates/arco-catalog/src/catalog_authority.rs:624-666`) and a nullable
  Parquet `owner_principal_id` column (`docs/adr/adr-006-schema-evolution.md:23`).
  V1 records decode as unowned.

#### 4.2 Unowned objects

Grants, inherited container ownership and the metastore admin still apply to
unowned objects.

#### 4.3 Transfer

`TransferOwner { expected_id, new_owner }` is a fenced catalog command. It
ships in P5.

- It requires `MANAGE`. The new owner must be an active, eligible principal
  that is bound to the current identity configuration.
- **A transfer to oneself** gives the caller data privileges they may not
  have held. It is audited as `privileged_ownership_escalation`, the
  ownership counterpart of `privileged_self_grant`.
- Other transfers are audited as `ownership_transfer`.
- A UC `PATCH` that combines `owner` with other fields follows the
  combined-field rule in section 3.6.

#### 4.4 Audit actor

The principal ID replaces `api` and `api:{tenant}`
(`crates/arco-catalog/src/catalog_authority.rs:3555`,
`crates/arco-api/src/routes/catalogs.rs:452`,
`crates/arco-api/src/control_plane_transactions.rs:2118-2121`).

### 5. Bootstrap, the ledger protocol and administrator continuity

#### 5.1 Surface and scope

`arco-api bootstrap-metastore` runs from a command line or a declarative
file.

- **What it is not.** It is offline. There is no HTTP route, no first-caller
  admin, and no credential written to disk.
- **Pilot scopes.** Principal creation is limited to the workspace
  compatibility pilot (`crates/arco-core/src/control_plane_scope.rs:49-56`),
  with evidence kind `metastore_compat`.
- **Other roots.** ADR-044 contract 7 applies
  (`docs/adr/adr-044-tenant-level-identity-authority.md:76-79`). Until the
  identity authority exists, bootstrap fails with
  `identity_authority_required`.
- **What it grants.** The admin gets metastore `MANAGE` and `CREATE_CATALOG`.
- **The declarative file** may:
  - name break-glass principals;
  - add opt-in starter grants (D4);
  - list the representative service principals for `authz-check`.

#### 5.2 Intent-then-append, for every governance writer

Bootstrap, the grant and principal services and migration all use one
append protocol. The ledger keeps its existing format.

1. **Plan.** Read `governance_mutation_view` and take sequence `N`. Build the
   event with a deterministic event ID and exact field values.
2. **Intent.** Write an intent at `ledger/metastore-intents/{N}.json` with
   `DoesNotExist`. It holds:
   - the exact event value;
   - the SHA-256 of the event's serialized bytes;
   - the writer's receipt or plan reference.

   The intent is evidence only: the sequence marker stays authoritative. An
   intent whose event ID does not own sequence `N`'s reservation is stale,
   and is deleted.
3. **Append.** Call `append_event` with the exact value
   (`crates/arco-catalog/src/metastore/ledger.rs:74-192`).
4. **Retire.** Delete the intent after the latest watermark covers `N`.

A writer that loses the reservation at `N` deletes its own intent and
re-plans from a fresh view.

#### 5.3 Pending-watermark recovery

An ordinary writer cannot repair a pending watermark, because it never
reaches `append_event` (section "What exists"). Recovery is an explicit
ledger operation, `MetastoreLedger::recover_pending`. It runs in-band at the
start of every governance write, and from the command
`arco-api metastore-ledger-repair`.

| State at the pending sequence `N` | Action |
|---|---|
| The reservation exists, and so does its event | Advance the latest watermark (`update_latest_watermark`) |
| The reservation exists, the event is missing, and an intent for `N` holds that event ID | Append the intent's exact value, then advance |
| The reservation exists, the event is missing, and there is no matching intent | **In-band:** stop with `ledger_reservation_unresolved`. **Command only:** `--abandon-reservation N` checks again that the event is missing, deletes the reservation marker with a precondition on its bytes, rewrites the pending marker to the latest watermark, and records an audit event. The abandoned writer's request never became visible. |
| No reservation exists at `N` | The pending marker is stale. Rewrite it to the latest watermark. |

Writers that do not use intents today, such as the UC table `SELECT`
extension and the storage-governance writers, fall into the third row after
a crash. After P4 they all use section 5.2.

#### 5.4 Bootstrap receipt

The receipt moves through `prepared`, `events_committed` and `committed`,
with each move a conditional write. It records each event's exact value,
digest and sequence.

- **Resuming at the first event that is not committed:**
  - If the event exists with matching bytes, re-append it. This advances the
    watermark.
  - If the reservation is ours and the event is missing, append it.
  - If the reservation belongs to another event, re-plan **only the suffix
    that is not yet reserved**. Events already appended keep their original
    sequence and bytes.
- **An unresolved reservation** stops bootstrap. The operator runs
  section 5.3 first.
- **`events_committed`** republishes the storage-governance projection
  (`crates/arco-catalog/src/metastore/publish.rs:48`) until it succeeds.
- **Refusals:** a different principal gets `bootstrap_principal_mismatch`;
  an inactive existing principal is refused.
- **`--recover --principal P2`** proceeds when the recorded principal is
  disabled or deleted, or is active but holds no effective metastore
  `MANAGE`. It writes the next receipt generation and an audit event.

#### 5.5 Last-admin invariant, enforced at the ledger

The **admin set** is the set of active principals that hold effective
metastore `MANAGE`.

- **One event at a time.** Every governance event that could shrink the admin
  set is checked on its *post-state*, before its intent is written. Such
  events are a revoke or tombstone of a metastore `MANAGE` grant, a principal
  disable, or an identity rebinding. The check uses the exact predecessor
  state returned by `governance_mutation_view` at sequence `N - 1`. If the
  post-state's admin set is empty, the event is refused with 409
  `last_metastore_admin`.
- **Concurrency.** The sequence reservation is a CAS on `N`, so two
  concurrent changes cannot both commit against the same predecessor. The
  loser re-plans against the winner's post-state and is checked again.
- **Multi-change requests.** A multi-change PATCH or a principal batch is
  appended in **safe prefix order**:
  1. additions that grow the admin set;
  2. changes that leave it unchanged;
  3. removals that shrink it.

  Every committed prefix is checked on its post-state. A crash after any
  prefix therefore never leaves zero admins. A valid swap, adding B and then
  removing A, cannot leave zero admins.
- **Remaining gap.** Disabling a principal in a future tenant identity root is
  a cross-root event that this invariant cannot serialize. Readiness reports
  the resulting `no_metastore_admin` state.
- **Granting `MANAGE`.** An existing admin may grant metastore `MANAGE`, and
  the grant is audited. Bootstrap is the only path from an empty admin set.

### 6. Principals and grant administration

#### 6.1 Principals

- `PUT /api/v1/principals/{id}` and a lifecycle `PATCH` exist for the pilot
  only, and need metastore `MANAGE`.
- `PUT` never changes the lifecycle.
- **The identity binding** is the issuer and claim the principal was
  provisioned under. A record stores its binding.
  - Admission fails with `principal_identity_binding_mismatch` when the
    configured issuer or principal claim no longer matches the record. Text
    under a different issuer or claim therefore never inherits ownership or
    grants.
  - Rebinding is an explicit, audited lifecycle change, and the last-admin
    invariant applies to it.
- IDs are never recycled.
- Group principals return 501.

#### 6.2 Grants

- **API.** The UC-compatible `GET` and `PATCH /permissions/{type}/{full_name}`.
- **Validation of additions**, before any write. One invalid addition rejects
  the whole PATCH. The reasons are:
  - `privilege_not_modeled`;
  - `privilege_not_applicable`;
  - `principal_not_active`, which also covers an unknown principal;
  - 501 `group_grants_require_identity_authority`;
  - `inert_grant`, when the target does not resolve.
- **Removals** are not subject to those checks. An authorized caller can
  always revoke or clean up an existing row that is inert, granted to a
  disabled principal, granted to a group, or not applicable.
- **Authorization.** `MANAGE` on the securable.
- **Tuple identity.** A grant is identified by its type, ID, principal and
  privilege.
  - An add is a no-op while any active row matches the tuple.
  - A remove tombstones *every* matching active row, including UUIDv7 rows
    written by the extension (`crates/arco-uc/src/routes/permissions.rs:225-247`).
- **Ordering.** Changes are appended through section 5.2 in the safe prefix
  order of section 5.5. An interrupted PATCH converges on retry.
- **Self-grants** carry the audit reason `privileged_self_grant`.

### 7. Receipts, replay and retention

#### 7.1 Replay admission is separate from fresh authorization

- **Binding.** Receipts bind the scope, the principal, the operation family
  and the digest, through the V3 receipt
  (`crates/arco-catalog/src/catalog_authority.rs:689-724`). The other stores
  in section 7.4 gain the same binding.
- **Replay admission** (step 3) needs a matching binding and an admitted
  principal. It does not evaluate the mutation privilege. A revoke, a drop or
  a rename after the commit therefore does not stop a replay.
- **The content gate.** Content goes back only when the caller has *current*
  read authorization on the **same committed incarnation**, which means the
  receipt's object ID. If that object is gone or replaced, the gate fails and
  the replay is status-only.
- A replay writes nothing, and emits a `replayed` audit decision.
- Another principal gets `idempotency_conflict`.

#### 7.2 Status-only responses, per protocol

| Operation | Full replay | Status-only |
|---|---|---|
| Native or UC create and alter | the original response | 200 or 201 with `{"status": "committed", "replayed": true}` and no object fields |
| Native, UC or Iceberg drop; Iceberg rename | 204 | 204, identical |
| Iceberg create and register | the original `LoadTableResponse`, with credentials minted fresh | 403 `ForbiddenException`, code `completed_read_access_required`. These are mutations, and the spec requires a metadata body for 200. |
| Iceberg multi-table commit | 204, with Arco's metadata-location extension | 204, without the extension |
| Native Delta commit | `{version, delta_log_path}` | `{"status": "committed", "replayed": true}` |
| UC Delta preview commit and backfill | `{}` | `{}`, identical |
| Worker-pull receipts | the receipt | the receipt without paths or versions |

#### 7.3 Credentials on replay

Credentials are never stored or replayed. A replay that would carry them
performs a **fresh mint** under every check in section 11.

- A denied mint omits the credentials.
- A provider failure returns 503 `credentials_unavailable`.

#### 7.4 Retention and other stores

- `control/v1` receipts replay for at least 24 hours, and only maintenance
  purges them (`crates/arco-catalog/src/catalog_authority.rs:81-101`).
- Unbound V1 and V2 receipts replay status-only, and only to a metastore
  admin, as an audited inspection.
- Restore deletes receipts, so a retry after a restore re-executes
  (`crates/arco-catalog/src/catalog_authority.rs:103-116`).
- These stores follow the same rules:
  - legacy writer records;
  - legacy transaction records, including the getters (section 10.3);
  - Iceberg transaction records;
  - Delta commit records;
  - worker-pull receipts.

  Delta commit records and worker-pull receipts also bind the incarnation
  (section 8.2).

### 8. Iceberg and Delta admission and publication contracts

Every early error goes through section 10. Every replay goes through
section 7.

#### 8.1 Iceberg

**Operation freeze.** At fenced admission, create, register and replace each
freeze:

- a *new* table ID. The authority's command constructor mints it, and it is
  never taken from input metadata.
- the exact metadata bytes and their SHA-256. For register, these are the
  input metadata rewritten with the new ID, as today
  (`crates/arco-iceberg/src/routes/tables.rs:1228-1250`).
- the metadata path and the pointer bytes, both keyed by the new ID;
- the admitted placement;
- the expected target: absent, or `Id(old)`;
- the caller.

**Keyed and unkeyed requests.**

- **Keyed.** The frozen operation is written as a publication intent at a
  path derived from the key, with `DoesNotExist`. That is its first durable
  effect. A retry by the same principal with the same digest adopts the
  intent. It also adopts the metadata and pointer objects, but only when
  their bytes match the frozen digests. Any other mismatch returns 409
  `publication_conflict`.
- **Unkeyed.** Each attempt mints its own ID. An interrupted attempt leaves
  unreachable, ID-keyed objects that a sweep reports.

**Publication.**

1. Write the metadata with `DoesNotExist`, adopting an exact match.
2. Write the pointer for the new ID with `DoesNotExist`, adopting an exact
   match.
3. Make the catalog commit under its fence. The commit re-checks the
   expected target and re-admits if the snapshot version moved
   (section 1.3).
4. Commit the receipt and mark the intent committed.

The catalog commit is the only point where the new table becomes visible.

- **Replace.** The old incarnation stays loadable until that commit switches
  the name. The same commit drops the old incarnation.
- **Competing attempts.** They use different IDs, so they never collide on
  storage. The catalog commit serializes them, and the loser gets a 409 that
  section 10 classifies.
- **Compensation by name** is removed
  (`crates/arco-iceberg/src/routes/tables.rs:353,383,401,1254`).

| Operation | Admission and payload order | Replay |
|---|---|---|
| Create (`crates/arco-iceberg/src/routes/tables.rs:223`) | 1. Shape. 2. Caller. 3. Replay lookup. 4. Fenced create admission, plus placement admission when a location is given. 5. The delegation mode is supported, so an unsupported mode returns 400 before any write. 6. Freeze. 7. Publication. | §7.2, with fresh credentials |
| Register (`crates/arco-iceberg/src/routes/tables.rs:1131`) | Fenced register admission (section 3.6) **before** the payload read of the supplied metadata (`:1146-1150`), and before the existence check (`:1164-1172`). Then source-location validation (#358), freeze and publication. | §7.2 |
| Commit (`crates/arco-iceberg/src/routes/tables.rs:703`) | `control/v1` stays rejected (`:711`). Visibility, then `MODIFY` and usage, by resolved ID. | Iceberg requirements and the pointer CAS |
| Multi-table commit (`crates/arco-iceberg/src/routes/catalog.rs:160`) | `control/v1` stays rejected (`:168`). **Replay lookup first:** the transaction record is read before any `MODIFY` check (`crates/arco-iceberg/src/coordinator.rs:229-252`). <br>• A committed record replays under §7. Its content gate is `SELECT` or `MODIFY`, with usage, on every member's committed ID. <br>• For a preparing record, only the recorded principal recovers. <br>• With no record, the request is fresh: `MODIFY` and usage on every member, then prepare. | §7.2 |
| Load and conditional load | Visibility, then the requirement, then a **single pointer GET** that resolves the effective metadata, then ETag and `If-None-Match`, then 304 or 200, then credentials (section 11). | n/a |
| HEAD | A separate endpoint: visibility only, then 204 or the uniform 404 | n/a |
| Drop and rename | Fenced admission with the expected ID. Rename needs destination `CREATE_TABLE`. Cross-namespace rename stays 406. | §7.2 |

#### 8.2 Delta

- **Reads.** Admission reads come before the decision: catalog records,
  placement (`bind_delta_table`), and the event-stream registry
  (`reject_event_stream_target`). Their outcomes go through section 10.
  Payload reads come after admission: staged objects and the Delta log.
- **Staging.** It writes fresh ULID paths
  (`crates/arco-delta/src/coordinator.rs:505-512`). An orphaned stage is
  harmless.

| Operation | Admission | Incarnation and placement | Replay |
|---|---|---|---|
| Managed allocation (`crates/arco-api/src/routes/delta.rs:160`) | `control/v1` rejected. The owner must be the principal (`:169-173`). Fenced create admission on `turntable.verification`. | Allocated by the writer | The identical-intent replay is bound to the principal |
| Stage (`crates/arco-api/src/routes/delta.rs:246-268`) | `control/v1` rejected. Visibility, `MODIFY` and usage. | `bind_delta_table` placement | none needed |
| Commit (`crates/arco-api/src/routes/delta.rs:322-376`) | `control/v1` rejected. Replay lookup first, then fresh `MODIFY` and usage. | The commit record binds the table ID and the placement | Under §7, with content for `MODIFY` on the same live ID. A dropped or replaced table, or a revoked `MODIFY`, gives a status-only replay to the bound principal. Any other caller, including a caller without a binding, gets the uniform mutation **403**. That replaces the not-found response at `:356-367`. |
| UC preview commit and backfill (`crates/arco-uc/src/routes/delta_commits.rs:947`) | `control/v1` rejected (`:952`). The table resolution, including the not-found response (`:181-190`), and the event-stream check (`:177`) are admission reads, classified by section 10. Then `MODIFY` and usage. | `table_id`, plus a validated `table_uri` | The version registration is idempotent. The response is `{}`. |
| UC preview commit list (`crates/arco-uc/src/routes/delta_commits.rs:705`) | A read: visibility, `SELECT` and usage | as above | n/a |
| Worker-pull stage and commit (`crates/arco-api/src/worker_pull_pilot/native_delta.rs:104,166`) | Admission as the accepted run's principal (`:356-381`). The intent records the evidence. | Root and location must be unchanged since acceptance (`:366-372`) | Receipts bind the task credential, the accepted principal and the table ID. Content needs both to match and the principal to be admitted; otherwise the replay is status-only. |
| Worker-pull resume (`ResumeSelected`, `crates/arco-api/src/routes/delta.rs:514-547`) | It re-admits the principal and re-checks the incarnation. **New behavior:** if either fails, the intent is revoked. The existing guard covers only managed-root revocation (`crates/arco-api/src/worker_pull_pilot/native_delta.rs:40-70`). | as above | n/a |

### 9. Groups

- Group grants return 501 until membership comes from the tenant identity
  cut.
- Token `groups` claims are never a catalog membership source
  (`crates/arco-api/src/routes/control_store.rs:585`).
- Existing group grants are inventoried, and cutover never activates them.

### 10. Visibility and disclosure

#### 10.1 One rule for traversal, point reads, lists and discovery

For an admitted caller `c` and an object `o`:

- `browse(c, o)`: `c` holds `BROWSE` on the metastore or on `o`'s catalog.
  `BROWSE` is grantable only there.
- `gates(c, o)`: `c` holds `USE_CATALOG` on `o`'s catalog when `o` is a
  schema or table, and `USE_SCHEMA` on `o`'s schema when `o` is a table.
  `MANAGE` and ownership imply the gates below them.
- `holds(c, o)`: some privilege that applies to `o`, held directly, by
  inheritance or through ownership.
- `visible(c, o) := browse(c, o) ∨ (gates(c, o) ∧ holds(c, o))`

**`visible` is closed under ancestors.** If `o` is visible, every ancestor is
too:

- the gate privileges are themselves held on the ancestors;
- `browse` covers the catalog and everything below it;
- the metastore is visible to every admitted caller.

So there is **one traversal rule**: a name path resolves from the top, and
every element on it must be visible. A direct grant on a table makes the
table visible only together with its gates, and the gates make its ancestors
visible. No element is "visible through a descendant".

`learn(c, P, kind)` holds when `P` is visible and either:

- every present and future child of that kind would be visible to `c`; or
- `c` could create such a child in `P`.

#### 10.2 Field classes and decision table

**Field classes:**

- **Identity**: ID, name, type and format.
- **Descriptive**: columns, comment and properties that carry no location.
- **Storage**: table location, storage roots and location-bearing
  properties.

| Caller holds | Point read | Listing of the parent | Governed discovery |
|---|---|---|---|
| Catalog or metastore `BROWSE` only | identity and descriptive fields | listed | listed if the profile admits it, identity fields only |
| Usage gates and `SELECT` or `MODIFY` | all fields | listed | listed if the profile admits it, identity fields only |
| Usage gates and `MANAGE` (or container ownership) | identity and descriptive fields | listed | listed if the profile admits it, identity fields only |
| `SELECT` on the table without `USE_SCHEMA` | not visible | not listed | not listed |
| Table ownership without usage gates | not visible | not listed | not listed |
| Nothing | not visible | not listed | not listed |

Governed discovery is `visible ∧ profile.admits`, and it returns identity
fields only (`crates/arco-uc/src/routes/table_reads/discovery.rs:50-99`).
Full metadata is a point read.

#### 10.3 Classification and verb classes

The classification runs from the top of the chain. The first element that is
not visible decides the response.

1. If the target exists and is visible, evaluate the requirement. The result
   is an allow, or a specific 403.
2. Otherwise, if `learn` holds for the visible parent, return a specific 404
   when the target is missing and a specific 403 when it exists.
3. Otherwise, return the uniform response for the verb class (D5). Within a
   class it is byte-identical for missing and hidden objects, carries no
   validator, and has a generic reason.

The verb class follows the operation, not the HTTP method:

| Class | Operations | Uniform response |
|---|---|---|
| **Read** | GET; HEAD; list; Iceberg load and `loadCredentials`; UC table-credential requests for `READ`; UC Delta preview commit list (a GET with a JSON body); browser URL minting (`POST /browser/urls`); HTTP and gRPC transaction getters; lineage reads; inventory | 404 |
| **Mutation** | create; register; alter; rename; drop; commit; multi-table commit; grant changes; transfer; `READ_WRITE` credential requests; every replay of a mutation, including a commit replay for a missing table | 403 |

Every disclosure path uses this classification:

- expected-identity mismatches;
- early adapter errors that read state;
- HEAD and conditional responses;
- catalog inventory (`crates/arco-api/src/routes/catalogs.rs:262`), which
  lists and counts visible items only;
- lineage reads (`crates/arco-api/src/routes/lineage.rs:319`), which drop
  neighbors that are not visible;
- receipt getters (`crates/arco-api/src/control_plane_transactions.rs:121,874`),
  which answer only the recorded principal;
- governed-read discovery;
- catalog and schema storage roots, which are storage fields;
- listings, which filter before paginating, fail closed when their filter is
  missing, cap the pages they fetch, and never put hidden names in a token.

Timing is measured separately.

#### 10.4 Whole-workspace browser artifacts

Browser URL minting accepts four domains: `catalog`, `lineage`, `executions`
and `search` (`crates/arco-api/src/routes/browser.rs:131-157,341-349`). Their
signed contents cannot be filtered per item.

- **`catalog`, `lineage` and `search`** need metastore `SELECT`, because they
  disclose every catalog object's names and locations. Management does not
  satisfy this. An admin grants it to themselves, and the grant is audited as
  `privileged_self_grant`.
- **`executions`** holds orchestration state, not catalog securables. It
  keeps today's workspace-level access, and this ADR does not change it.
- The guide documents what each domain discloses.

### 11. Credentials and storage disclosure

- **What a decision is bound to.** Every credential decision binds:
  - the requested operation, `read` or `write`;
  - the table incarnation, meaning its ID and record version;
  - the approved placement from storage governance;
  - the evidence: the permission watermark, the identity cut when one
    exists, the workspace binding (ADR-044 contract 6,
    `docs/adr/adr-044-tenant-level-identity-authority.md:70-74`), the
    published storage-governance watermark, and the catalog record version.
- **Checks on every mint, including a replay re-mint.** The checks are:
  - principal admission;
  - visibility, which includes the current usage gates;
  - `SELECT` for read, or `MODIFY` for write, where ownership counts and
    management never does;
  - a placement match;
  - the governed-read profile allowlist.

  They run **immediately before the provider mint**. Then, **immediately
  before delivery**, every item of the evidence is revalidated against the
  latest state, not only the metastore watermark. Today the code revalidates
  only the observed metastore watermark before disclosure
  (`crates/arco-uc/src/routes/credentials.rs:518-555`). Any change denies,
  or retries once under D10.
- **Operations by protocol.**
  - UC table credentials carry their own operation.
  - Native Delta write paths ask for `write`.
  - An Iceberg load, or a generic delegation request, asks for `read`.
    Iceberg write credentials require an explicit write signal
    ([recommendation (a)](#recommended-pending-owner-confirmation)).
- **Storage fields** go only to holders of `SELECT` or `MODIFY`.
- **Iceberg create with delegation.**
  - The delegation mode and the placement are validated before publication.
  - The creator's ownership supplies `MODIFY`.
  - A provider failure after the catalog commit leaves the table created and
    returns 503 `credentials_unavailable`.
  - A keyed retry replays the create, with a fresh mint (section 7.3).

### 12. Migration and backfill

`arco-api authz-migrate` has three modes: `--plan`, `--apply` and `--verify`.

#### 12.1 Identity proof

A name-keyed grant maps to a typed ID only with one of two kinds of proof.

- **Admission-time proof.** Retained authority history shows which typed ID
  the name resolved to **when the grant was admitted**. That is the snapshot
  or manifest in effect at the time of the grant's first ledger event.
  - If any create, rename, drop or reparent touching that name falls inside a
    clock-skew margin around that time, the proof is ambiguous.
  - The grant maps to the ID it was admitted for, even if that object has
    since been renamed. A rename into the grant's name never moves the grant.
  - If that object has since been dropped, the grant maps to a dead ID and is
    tombstoned.
- **An operator-approved exact mapping.** This is the only option when
  history is missing or the proof is ambiguous. Each entry gives the grant ID,
  the type and ID, and the expected record versions.

A current name that resolves uniquely is never proof. Unproven grants stay
inert after release 2.

#### 12.2 Frozen plan and checkpoints

- **The plan.** `--plan` writes a content-addressed plan. Each step records its
  exact expected pre-state, using the record bytes, version or sequence of
  the records it touches.
- **Applying a step.** `--apply` executes steps in order, and each step is
  checked under its own protocol:
  - ledger steps use section 5.2 against the predecessor state;
  - catalog steps run under the writer lock or the `control/v1` transaction,
    with an expected record version.
- **Checkpoints.** After a step commits, a conditional write to the migration
  receipt records it, with its successor version or sequence and its event ID.
- **Resuming.** Apply resumes at the first step without a checkpoint. A step
  whose effect already exists with the exact recorded bytes is adopted.
- **Drift.** A step whose pre-state no longer matches stops apply and
  reports. The plan is never applied against moved state.

#### 12.3 The grant rewrite order

Rewriting a grant takes two steps:

1. **Insert the typed tuple.** This is a no-op if an active row already
   matches.
2. **Tombstone the old row.** This step's pre-state is the old row's exact
   bytes.

Both rows grant the same access, so no point between the steps has less
access. An interruption after step 1 resumes at step 2.

If a concurrent grant change happens between the steps:

- **The operator revoked the typed tuple.** Step 2 still matches its
  pre-state and removes the old row, so the revoke's intent holds.
- **Someone changed the old row.** Step 2's pre-state no longer matches, so
  apply stops and reports.

#### 12.4 Other steps

- **Reparenting.** `default` is created, and namespaces with a null parent
  are reparented to it, under the lock with a version check (section 2).
- **Owner import.** Owners are imported only on a typed-ID match with an
  active principal. Other owners are assigned only with `--assign-owner`.
- **Inventory.** Group grants and inert grants are reported.
- **Reversal.** An inverse step runs only while the current state still
  matches what the step wrote.

#### 12.5 Verification

`--verify` checks **reconciled state**, not a report:

- no active name-keyed grant;
- no namespace with a null parent;
- no duplicate tuple;
- every plan step checkpointed;
- every mapped grant present as a typed row.

Release 2 is gated on `--verify`.

### 13. Restore

- Restore preflight reports two things before approval: owner changes, and
  restored IDs whose surviving grants become effective again.
- After a restore, fresh authorization uses:
  - the restored owners;
  - today's lifecycle (ADR-044 contract 2,
    `docs/adr/adr-044-tenant-level-identity-authority.md:52-55`);
  - today's grants.
- Receipts are not restored.
- Intents that name an incarnation the restore removed fail closed.
- Backup, restore and migration evidence include the ledger watermark, the
  identity cut and the authority token.

### 14. Compatibility and rollout

#### 14.1 No off switch

There is no global disable. Any later tightening ships as a named, temporary,
strict-by-default flag that states its removal release.

#### 14.2 Release 1 transition

**Release 1 keeps today's enforcement authoritative**, and runs the new
evaluator in shadow for every request. It emits `would_deny` and
`would_allow` divergence records. On top of that, it activates **exactly two
kinds** of new allows.

- **A1: typed grants from the grant service.**
  - What counts: a typed grant row written through P4's grant service or a
    migration rewrite, with recorded provenance, in a scope whose bootstrap
    receipt is committed.
  - Where it counts: only at the consumers guarded today, listed in "What
    exists".
  - How it is evaluated: with the full new rule (principal admission, typed
    matching, applicability, inheritance and usage gates).
  - Each allow is audited as `allow_via=typed`.
  - Effect: an explicitly provisioned grant works in release 1.
- **A2: replay status for the bound principal** (section 7).

These are **not** activated in release 1. They stay shadow only:

- ownership-derived allows, so a new table's owner cannot run a Delta stage
  or commit through ownership alone;
- container-owner management;
- every allow at a route that has no guard today.

What happens to today's grants and model in release 1:

- **Rows the legacy evaluator honors** stay eligible through release 1, as
  they are today. That includes flat rows backed by catalog-object records,
  name-keyed rows, and the legacy rule that `MANAGE` implies data access.
  Each allow they produce is audited as `allow_via=legacy`. Where the new
  rule would deny, it also records `would_deny`: a legacy `MANAGE` data
  access, an unresolved name-keyed grant, or a missing usage gate.
- **A migrated name-keyed grant** is honored through A1 once its typed tuple
  is inserted, before its old row is tombstoned (section 12.3). Its access is
  never interrupted.
- **An unresolved name-keyed grant** keeps working on the legacy arm until
  release 2. In release 2 it is inert. `--verify` blocks release 2 while any
  such grant remains.

**Common checks apply to both arms.** They are outside any compatibility
choice:

- principal admission;
- lifecycle;
- storage-placement and governed-location checks;
- the profile allowlist;
- view admission and freshness.

**Removal date.** Release 2 removes the legacy arm, the legacy `implies`,
name keys and flat compilation. The transition is scope-bound: it starts when
a scope's bootstrap receipt commits, which is recorded in the receipt, and it
ends at release 2.

**Release 1 can deny something allowed today in exactly three cases:**

1. P1's fix for typed collisions. A catalog named after the workspace ID no
   longer counts as the metastore.
2. P2's receipt binding. A replay by a different principal is now a conflict.
3. The permissions routes and the table `SELECT` extension. Their *writes*
   move to the grant service. Their *reads* keep the legacy-or-typed rule.

#### 14.3 Format cutover and release 0

**Per-scope format cutover.** Release 1 keeps writing the old formats in a
scope until that scope is cut over. The old formats are V1 records, V1 and V2
receipts, no owner column and unbound markers. The cutover command is
`arco-api authz-cutover --scope ... --attest-drained`.

1. **Drain.** The operator attests that no pre-release-1 binary serves the
   scope. The rolling deploy is complete, and old writers are drained.
2. **Proof of readiness.** The cutover runs readiness for the scope, with
   section 14.4's computed checks.
3. **Marker.** It writes a format-capability marker at
   `authz/format-capability.json`, with `DoesNotExist`. The marker records
   the attestation, the minimum reader version and the time.
4. **New formats.** Only after the marker exists does release 1 write the
   new formats in that scope. That includes owners, V3 receipts, bound
   markers and intents. Release 1 refuses those writes in any scope without a
   marker.

Before its marker, a scope can roll back to the earlier release, because
release 1 wrote only old formats there. **After its marker, the scope is
forward-only**, unless release 0 qualifies.

**Release 0 qualifies as a rollback floor only if** the real release-0
binary passes all of these against state that release 1 wrote after cutover:

1. **Read.** It reads every new format.
2. **Write and preserve.** It rewrites records without erasing owner fields
   or receipt bindings.
3. **Replay.** It refuses to replay a bound receipt to a different
   principal.
4. **Projection.** It republishes projections without losing new fields.
5. **Migrated grants.** It honors typed tuples, and does not resurrect
   tombstoned name-keyed rows.
6. **Revocation.** A revoke made under release 0 takes effect.

Items 2, 3 and 5 mean backporting the binding check and the typed-grant
evaluator to the current release line.

- **If that backport is small and passes all six,** release 0 is cut, and the
  upgrade guide names it as the rollback floor.
- **Otherwise,** no release 0 is cut. The documented boundary is the scope's
  capability marker: rollback below release 1 after cutover is unsupported,
  and recovery means rolling forward
  ([recommendation (b)](#recommended-pending-owner-confirmation)).

#### 14.4 Readiness

Readiness follows the Polaris model (D9).

- **Computed checks** are re-evaluated at startup and on the health interval,
  for every known scope:
  - the bootstrap receipt is committed;
  - an effective admin set is present, computed from the ledger;
  - `ledger_watermark_pending` or `ledger_reservation_unresolved`;
  - the capability marker;
  - `authz-migrate --verify`;
  - pre-upgrade prepared work (section 1.3);
  - the identity configuration, meaning the issuer, audience and debug
    posture;
  - the health of the decision-audit sink (section 15);
  - **re-runs of the representative service-principal probes**, which
    evaluate the release 2 decision read-only.
- **Operator attestations** are consumed, not computed:
  - the drain attestation, recorded in the marker;
  - the shadow-review attestation, recorded in a per-scope cutover record
    with the reviewer and the time.
- **Severity.** In production, SEVERE findings refuse startup unless an
  audited ignore flag is set for that check. SEVERE covers:
  - a missing issuer or audience;
  - debug identity outside dev;
  - in release 2, any failed computed check for a known scope.
- **Known scopes** come from the bootstrap file and the catalog authority
  bindings. A new production scope enters the inventory by being added to the
  file and bootstrapped. An unknown scope fails closed per request: with no
  admin and no grants, nothing is visible.

#### 14.5 Release 2 gates

For each scope, release 2 requires:

- every computed check passes;
- the shadow-review attestation exists;
- the durable decision-audit sink is healthy (section 15).

**P5 and P6 merge separately but deploy together as release 2.**

#### 14.6 Flow worker and dev setup

- The worker authenticates as a configured service principal. It runs its
  DDL before it writes data.
- Tests use a separately bootstrapped admin, and a worker granted only
  `CREATE_CATALOG`.
- Both entry points are tested, token-required and debug/dev. In debug/dev,
  headers decide identity.
- The dev setup docs cover the bootstrap and the `X-User-Id` header.

### 15. Audit

- **Decision records.** The boundary emits `allow`, `deny`, `would_deny`,
  `would_allow` and `replayed` records. Each record carries:
  - the principal;
  - the `SecurableRef`;
  - the privilege;
  - the internal reason;
  - `allow_via`;
  - the watermark and the identity cut;
  - the operation;
  - the request ID.
- **Durable administrative changes.** Grants, ownership, bootstrap and
  migration are durable as ledger events, receipts and records. Catalog
  mutations also feed the catalog audit projection
  (`crates/arco-catalog/src/catalog_authority.rs:1062,1072`).
- **Decision-record retention** needs a durable sink. Today only a tracing
  sink exists (`crates/arco-core/src/audit.rs:550,618`;
  `crates/arco-api/src/server.rs:217`). The durable sink's contract is
  [recommendation (c)](#recommended-pending-owner-confirmation):
  - **Delivery.** An `AuditSink` that is object-store backed and provider
    neutral. It writes immutable, append-only batches under the configured
    audit root.
    - Each record carries a dedupe key: the request ID plus the decision
      index.
    - Delivery is at least once. Readers dedupe.
    - Batches are flushed by size or interval, and a batch write is
      `DoesNotExist`.
  - **Retention.** It is configurable, and defaults to the catalog audit
    projection's retention of 400 days
    (`crates/arco-catalog/src/catalog_authority.rs:1072`).
  - **Failure.** Each class has its own behavior:

    | Class | Behavior when the sink is down |
    |---|---|
    | Privileged operations: grant changes, ownership transfer, bootstrap, recovery, migration, credential mint | Write-ahead. The decision record must be durable *before* the effect. If the sink is unavailable, these fail closed with 503 `audit_unavailable`. |
    | All other decisions | Buffered in a bounded queue. When the queue is full, the server sheds `would_deny` and `would_allow` records first, counts every drop, and reports `decision_audit_degraded`. It never sheds `deny`, or `allow` for a mutation. When the queue is full of those, mutations fail closed with 503. |
  - **Health evidence.** Readiness writes and reads back a probe record on
    the health interval, and checks queue depth and drop counters.
- **Credentials.** Routine credential rotation and incident reset are
  separate operations, and both are audited.

## Decisions

These record the owner's answers to the ten questions from revision 1, as
recorded in revision 2. Revision 3 refines how D2, D3, D6, D8, D9 and D10 are
applied.

1. **D1. Ownership of pre-existing objects.**
   - **SAFE DEFAULT:** Pre-existing objects stay unowned unless verified
     evidence exists. The metastore admin stewards them.
   - **OVERRIDE:** `--assign-owner` and `TransferOwner`, both audited. Groups
     may own objects once groups exist.
   - **GUARDRAIL:**
     - A new owner must be active.
     - A disabled principal keeps its ownership record, but the ownership
       confers nothing.
     - Owners are imported only by typed ID.
     - Unowned objects are reported.
2. **D2. Inheritance and admin data access.**
   - **SAFE DEFAULT:**
     - Grants inherit as in section 3.3.
     - An owner has every privilege on its own object.
     - Container ownership, `MANAGE` and metastore `MANAGE` inherit
       management only. They give no data or credentials.
     - The V2 `implies` rule lands in P1.
     - Metastore admins keep alter, drop and transfer rights for recovery.
   - **OVERRIDE:** Self-grants, and transfer to oneself, both through
     audited APIs.
   - **GUARDRAIL:**
     - The audit reasons `privileged_self_grant` and
       `privileged_ownership_escalation`.
     - No management privilege satisfies credentials or storage fields.
   - **Conflicts:**
     - The legacy `implies` stays on release 1's legacy arm (section 14.2),
       and release 2 removes it.
     - The synthesis lists management as grant, transfer, alter, drop and
       metadata read. The ADR adds usage, which is needed to reach the
       object. It excludes creation, so admin creation inside another
       owner's catalog needs an audited escalation. See
       [question 4](#remaining-owner-questions).
3. **D3. Receipts and replay.**
   - **SAFE DEFAULT:**
     - Receipts bind scope, principal, family and digest.
     - Replay admission is separate from fresh authorization.
     - Content needs current read access to the same incarnation. Otherwise
       the replay is status-only, per protocol (section 7.2).
   - **OVERRIDE:** An audited receipt lifetime that is never below the retry
     window.
   - **GUARDRAIL:**
     - Replays write nothing and emit an audit record.
     - Another principal gets `idempotency_conflict`.
     - Credentials are always minted fresh.
   - **Conflict:** The 24 hours is a minimum window, not an expiry
     (`crates/arco-catalog/src/catalog_authority.rs:81-101`).
4. **D4. Creation privileges.**
   - **SAFE DEFAULT:**
     - `CREATE_CATALOG`, `CREATE_SCHEMA` and `CREATE_TABLE`, defined in P1
       and administered from P4.
     - Location-bearing creation and registration of existing files need
       metastore `MANAGE` and placement admission (section 3.6).
   - **OVERRIDE:** Starter grants in the bootstrap file.
   - **GUARDRAIL:**
     - Usage is required on the parents.
     - A rename needs the create privilege at the destination.
     - Unmodeled privilege names return 400.
5. **D5. Existence disclosure.**
   - **SAFE DEFAULT:** One ancestor-closed rule (section 10). When the caller
     can neither see nor learn of an object, reads get 404 and mutations get
     403, both uniform. The verb class follows the operation.
   - **OVERRIDE:** Catalog-level `BROWSE`.
   - **GUARDRAIL:**
     - Listings filter before paginating, and fail closed without a filter.
     - Reasons go only to audit.
     - Every disclosure path uses the rule.
     - Timing is measured separately.
6. **D6. Principal provisioning.**
   - **SAFE DEFAULT:**
     - An explicit admin API, limited to the pilot.
     - Unknown subjects are denied.
     - The binding is the issuer and claim.
     - Principals are disabled, never deleted.
   - **OVERRIDE:** Just-in-time registration at tenant level, after
     ADR-044.
   - **GUARDRAIL:**
     - Reactivation and grants to inactive principals are rejected.
     - A change to the issuer or claim configuration fails admission until an
       audited rebinding.
   - **Conflict:** The code verifies one configured issuer and claim
     (`crates/arco-api/src/context.rs:153-162`). Qualification across several
     issuers waits for ADR-044.
7. **D7. Groups.**
   - **SAFE DEFAULT:** Return 501.
   - **OVERRIDE:** None for now.
   - **GUARDRAIL:**
     - No token claims.
     - No group grant that compiles to nobody.
     - Existing group grants are inventoried.
8. **D8. Bootstrap and recovery.**
   - **SAFE DEFAULT:** An offline command, following the protocol in
     sections 5.2 to 5.4.
   - **OVERRIDE:** Break-glass principals, and `--recover` for a disabled
     admin or a lost grant.
   - **GUARDRAIL:**
     - The ledger-serialized last-admin invariant (section 5.5).
     - Explicit recovery of a pending watermark (section 5.3).
     - Readiness flags a missing admin.
   - **Conflict:** Readiness can check only known scopes.
9. **D9. Rollout.**
   - **SAFE DEFAULT:**
     - Two enforcement releases, with no off switch.
     - Release 1 keeps today's enforcement, and activates only A1 and A2
       (section 14.2).
     - Per-scope format cutover.
   - **OVERRIDE:**
     - Shadow evaluation everywhere in release 1.
     - Per-scope preview and cutover.
     - Named, temporary compatibility flags.
   - **GUARDRAIL:**
     - Computed readiness, plus explicit attestations.
     - `--verify` on reconciled state.
     - A rollback floor only if release 0 qualifies; otherwise the
       forward-only boundary.
10. **D10. Revocation timing.**
    - **SAFE DEFAULT:**
      - One cut per request.
      - An admitted request may finish.
      - Bounds are documented per mechanism.
    - **OVERRIDE:** A TTL cap on credentials.
    - **GUARDRAIL:**
      - One re-read after a deny, which re-runs principal admission,
        visibility and every requirement.
      - The source must establish freshness. The shared helper checks only
        the cut's scope and shape.
      - Deny when the view cannot be established.

## Cross-cutting guardrails

- **Admission order.** Admission comes before any durable effect. Replay
  admission is separate from fresh authorization. A fence covers one writer
  call, and any gap re-admits.
- **Principal admission** comes before ownership, grants or replay confer
  anything.
- **One visibility rule** that is closed under ancestors, applied to every
  disclosure path.
- **A ledger-serialized last-admin invariant,** with safe prefix ordering.
- **Intent-then-append, with explicit pending-watermark recovery,** for every
  governance writer.
- **Production readiness** checks with severities, computed checks and
  attestations.
- **Audit reasons** `privileged_self_grant` and
  `privileged_ownership_escalation`.
- **Grant additions are rejected** when inert, granted to a disabled or
  unknown principal, or granted to a group. Removals and cleanup are always
  allowed.
- **Management never satisfies** credentials or storage fields. Credentials
  are minted fresh, against fully revalidated evidence.
- **Rotation and reset** are separate, and both are audited.
- **Authorization state and identity cuts** are part of backup, restore and
  migration evidence.
- **No global disable.** A format change is forward-only after the scope's
  marker, unless release 0 qualifies.

## Alternatives considered

- **Checks in the adapters.** Rejected, because of G2, G3 and G8.
- **Mirroring ownership into the ledger.** Rejected, because a dual write
  without atomicity leaves orphan records.
- **Rewriting name-keyed grants on rename.** Rejected, because re-creating a
  name still mis-binds.
- **An external authorization engine.** Rejected: it is a second authority,
  and it needs a database.
- **Holding the legacy lock across a whole root transaction.** Rejected. It
  spans domains, so it risks lock-order cycles and losing its lease halfway
  through. Re-admission at apply with catalog-first ordering gives the same
  guarantee.
- **A batch grant mutation event for atomic PATCH.** Rejected for now. It
  would be a new ledger format that older binaries cannot read. Safe prefix
  ordering gives the same invariant.
- **An unconditional legacy-or-new rule in release 1.** Rejected. It
  activates ownership early, and it hides the effect of the `MANAGE` split.
- **First-caller admin, allow-all, token groups, or management that implies
  data.** Rejected.

## Consequences

- One policy covers every protocol, and new adapters cannot skip admission.
- Root transactions execute catalog children first.
- Iceberg freezes a new incarnation before writing anything, and publishes
  the catalog commit last.
- **Every governance writer gains intents,** and the ledger gains an explicit
  recovery operation for a pending watermark.
- **Release 1 stays compatible.** It activates only explicitly provisioned
  typed grants, and reports everything else in shadow.
- **Formats change per scope, after an attested drain.** Each scope is
  forward-only after its cutover, unless release 0 qualifies.
- **Registration and custom placement need an admin** until external
  locations are modeled. For example, native registration with a location
  needs metastore `MANAGE`.
- **Release 2 depends on a durable decision-audit sink.**
- **Group grants** wait for the tenant identity root.

## Recommended, pending owner confirmation

These are the recommended answers to the three questions from revision 2.
The owner has not answered them yet.

- **(a) Iceberg write credentials.** Recommended: write credentials need an
  explicit write signal. An ordinary load, or a generic delegation request,
  gets read credentials only. A per-catalog write-on-load opt-in is deferred
  and is not part of this ADR. An engine that cannot send the signal gets a
  read path that is qualified, and its limitation is documented.
- **(b) Release 0.** Recommended: release 0 is cut only if it qualifies under
  section 14.3. Otherwise, the scope's capability marker is the documented
  forward-only boundary.
- **(c) Durable decision audit.** Recommended: release 2 is gated on a
  durable decision-audit sink that meets the section 15 contract. That
  contract covers delivery, retention, failure classes and health evidence.
  The plan adds it as phase P1b.

## Remaining owner questions

4. **Does `MANAGE` confer creation?** Revision 3 says no. `MANAGE` implies
   usage and `BROWSE` only, so that management operations stay reachable. A
   metastore admin therefore creates inside another owner's catalog only
   after an audited escalation.
   - The alternative is that `MANAGE` also implies creation inside its
     subtree. That is more convenient, but broader than the synthesis's list
     of management operations.

   Recommendation: no.

## Related references

- [Catalog authorization groundwork plan](../plans/2026-11-29-catalog-authorization-groundwork.md)
- [ADR-019](adr-019-existence-privacy.md), [ADR-038](adr-038-catalog-threat-model.md),
  [ADR-043](adr-043-s3-state-token-authority.md),
  [ADR-044](adr-044-tenant-level-identity-authority.md)
- [Catalog Privilege Matrix](../guide/src/reference/catalog-privilege-matrix.md)
- Held PRs:
  - #508 (Iceberg);
  - #509 (native and UC);
  - #510 (Iceberg ETag, head `838bbf48`, stacked on #508);
  - #481 (typed grant matching).

### Comparative evidence

- **Unity Catalog OSS at `f59e83d35fcd4a99415711d0d6551325a156f43c`:**
  - [`AuthorizeExpressions.java`](https://github.com/unitycatalog/unitycatalog/blob/f59e83d35fcd4a99415711d0d6551325a156f43c/server/src/main/java/io/unitycatalog/server/auth/AuthorizeExpressions.java):
    parent ownership gives no credentials, and neither does a metastore
    admin.
  - [`docs/server/auth.md`](https://github.com/unitycatalog/unitycatalog/blob/f59e83d35fcd4a99415711d0d6551325a156f43c/docs/server/auth.md):
    - `MANAGE` without data;
    - `BROWSE` only on catalogs and external locations;
    - temporary strict flags;
    - filtered listings.
  - [`UnityAccessEvaluator.java`](https://github.com/unitycatalog/unitycatalog/blob/f59e83d35fcd4a99415711d0d6551325a156f43c/server/src/main/java/io/unitycatalog/server/auth/decorator/UnityAccessEvaluator.java):
    one refresh after a stale deny.
- **Databricks Unity Catalog:**
  - [privileges reference](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference):
    `BROWSE` at catalog level without `USE CATALOG`, and `MANAGE` without
    data.
  - [admin privileges](https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/admin-privileges):
    an audited self-grant.
  - [`TABLE_OR_VIEW_NOT_FOUND`](https://docs.databricks.com/aws/en/error-messages/table-or-view-not-found-error-class).
- **Apache Polaris at `a0a1f1385238920d4cdc40b16673c1a657a9342d`:**
  - [access control](https://polaris.apache.org/in-dev/unreleased/managing-security/access-control/).
  - `ProductionReadinessChecks.java` and `AuthBootstrapUtil.java` at the
    [pinned tree](https://github.com/apache/polaris/tree/a0a1f1385238920d4cdc40b16673c1a657a9342d).
  - [admin tool bootstrap](https://polaris.apache.org/in-dev/unreleased/admin-tool/#bootstrapping-realms-and-principal-credentials).
- **Lakekeeper (do not copy):**
  - [`allowall` default](https://docs.lakekeeper.io/docs/latest/configuration/#authorization);
  - [first-caller bootstrap](https://docs.lakekeeper.io/docs/latest/bootstrap/);
  - [OpenFGA roles and reconcile limits](https://docs.lakekeeper.io/docs/latest/authorization-openfga/).
