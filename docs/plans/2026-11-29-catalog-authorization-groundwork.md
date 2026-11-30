# Catalog authorization groundwork (2026-11-29)

Status: proposed, revision 2. Nothing in this plan is implemented.

The design record is
[ADR-045: Catalog Authorization Enforcement](../adr/adr-045-catalog-authorization-enforcement.md).
References such as "ADR §8.1" and "D5" point to its sections and decisions.

The baseline is `origin/main` at `a56dafab`. This revision applies the review of
revision 1 and the owner's decisions D1 through D10.

## Goal

Make catalog authorization:

- the same on every protocol;
- admitted before any durable effect;
- possible to provision without hand-written ledger events;
- fail-closed.

The groundwork closes ADR gaps G1 through G9. The one exception is group grants
(G5), which wait for the production tenant identity root (ADR §9).

## Constraints

- **Fail closed.** There is no global disable, no first-caller administrator,
  and no allow-all outside `cfg(test)` or `test-utils`.
- **Object storage only.** Grants stay in the metastore ledger. Ownership and
  hierarchy stay in catalog authority records. There is no second grant
  authority and no database.
- **Cloud-agnostic.** Operator tooling is a set of server-binary subcommands.
  Docs stay provider-neutral.
- **Compatible releases.** Release 0, a reader patch, is the rollback floor.
  Release 1 adds no new denials to consumers that are guarded today.
  Release 2 enforces everything (ADR §14).

## Dependency order

```text
#481 (typed grant matching) ──┐
                              ▼
P1 model library: typed securables, privilege split, chain + visibility
   predicate, authorizer modes, admission evidence
                              │
                              ▼
P2 formats + ownership + callers + bound receipts
   (reader commit → release 0 patch; writer commit → release 1)
                              │
               ┌──────────────┴──────────────┐
               ▼                             ▼
P3 bootstrap, migrate, readiness,    P4 principal + grant API,
   authz-check                          release-1 transition + shadow
               └──────────────┬──────────────┘
                              ▼            ── release 1
P5 admission order on every mutating path; Delta + Iceberg mutation contracts;
   owner transfer; Flow worker
                              │
                              ▼
P6 disclosure: visibility everywhere, verb-split responses, credentials,
   Iceberg reads, #510
                                           ── release 2 (gated, ADR §14.5)
```

P3 and P4 depend only on P1 and P2. They merge in the order shown to keep the
stack linear.

## Common gates for every phase

- `cargo fmt --check`
- `cargo clippy -p <crate> --all-features --all-targets -- -D warnings` for
  each touched crate
- `cargo test -p <crate> --all-features` for each touched crate
- `cargo check --workspace --all-features`
- `cargo xtask adr-check` and `cargo xtask repo-hygiene-check`
- `mdbook build docs/guide` when the guide changes

Each PR's `CHANGELOG.md` entry names any behavior change, format change or
rollback boundary.

## P1: Model library

**Scope**

All of it lives in `crates/arco-catalog/src/authz`.

- **`securable.rs` (new).** `SecurableType`, `SecurableRef` and `SecurableChain`,
  where each chain element carries its owner.
- **`privileges.rs`:**
  - privilege classes;
  - the V2 `implies` rule, where `MANAGE` implies management, usage and
    creation but never data or storage (ADR §3.2, D2);
  - the applicability and inheritance table (ADR §3.3);
  - `legacy_implies`, kept for release 1's legacy-OR-new rule only.
- **`compiler.rs`.** #481's typed matching. A grant index keyed by effective
  principal and `SecurableRef`. Catalog, schema and table securables no longer
  need catalog-object records.
- **`decision.rs`:**
  - the chain decision rule (ADR §3.5);
  - principal admission as a prerequisite for the owner branch (ADR §3.1);
  - one re-read of the watermark after a deny (D10).
- **`visibility.rs` (new):**
  - `meta`, `usage`, `any`, `visible` and `learn`;
  - the classification in ADR §10.2, by verb class;
  - a list filter that is the same predicate.
- **`access.rs` (new).** The requirement table (ADR §3.6). Public reasons are
  either generic or specific. Internal reasons are separate.
- **`enforce.rs` (new):**
  - `CatalogCaller`;
  - `AdmissionEvidence`;
  - `CatalogAuthorizer`, with the modes `Enforce`, `Shadow` and `LegacyOrNew`.
    It reuses `admits_tenant_identity_cut` (`crates/arco-catalog/src/authz/compiler.rs:147-157`).
  - decision audit records: `allow`, `deny`, `would_deny` and `replayed`;
  - an allow-all authorizer gated by test configuration.
- **`crates/arco-uc/src/permissions.rs`.** Always synthesize a typed
  `METASTORE` securable.

**Acceptance contract**

1. **Typed matching.** A grant applies only when both type and ID match. A
   catalog record whose ID equals the metastore ID neither suppresses the
   metastore securable nor receives metastore grants. This fix also applies to
   the legacy evaluator, because it is a security fix.
2. **The `implies` split.**
   - `MANAGE`, container ownership and metastore `MANAGE` never yield
     `SELECT`, `MODIFY` or a storage privilege on a descendant.
   - An object's owner holds every privilege that applies to that object.
3. **Applicability.**
   - Each grantable pairing applies exactly as the ADR §3.3 table says.
   - Other pairings are reported as `privilege_not_applicable`.
4. **Principal admission.** A disabled or unknown caller gets nothing from
   ownership or grants. A disabled owner keeps the ownership record.
5. **Visibility.** `visible` is the only list filter. For any grant set,
   listing a parent yields exactly the children for which `visible` holds.
6. **Classification.** For a caller who can neither see nor learn of an
   object, reads produce byte-identical 404s and mutations byte-identical
   403s, whether the object is missing or hidden.
7. **Stale deny.** A deny triggers exactly one watermark re-read, and the
   decision uses the replacement view whole. An unavailable view denies.
8. **No route behavior changes** in P1, except item 1.

**Tests**

- `crates/arco-catalog/tests/permission_compilation.rs`, including #481's
  cases:
  - cross-type identical IDs;
  - three-level inheritance;
  - the applicability table;
  - the `implies` split;
  - an owner versus a container owner;
  - a disabled owner;
  - `USE_SCHEMA` granted on a catalog;
  - `USE_CATALOG` not satisfying `USE_SCHEMA`.
- `crates/arco-catalog/tests/visibility.rs` (new): a property test that the
  list filter equals the get predicate over random grant sets, plus a
  classification table test for each verb.
- The stale-deny re-read.
- In `arco-uc`, a catalog named after the workspace ID.

**Depends on** #481. Land it first, or fold its commit in with attribution.

## P2: Formats, ownership, callers and bound receipts

**Scope**

P2 lands as two commits. The first is backported as release 0.

- **Reader commit (release 0).** It decodes all of these and writes none:
  - `CatalogRecordV2`, `SchemaRecordV2` and `TableRecordV2`, each with an
    owner;
  - `IdempotencyReceiptV3`, binding scope, principal, family and digest;
  - the nullable Parquet `owner_principal_id` column
    (`crates/arco-catalog/src/parquet_util.rs`);
  - principal-bound fields in legacy idempotency markers
    (`crates/arco-catalog/src/idempotency.rs`), legacy transaction records,
    Iceberg transaction records (`crates/arco-iceberg/src/coordinator.rs`) and
    worker-pull receipts.
- **Writer commit (release 1).**
  - Adapters pass a caller through `WriteOptions.caller`.
  - Creates by an admitted caller record the owner atomically.
  - A dev request without a principal creates an unowned object and emits
    `would_deny:unauthenticated_principal`.
  - Receipts write V3, and the other stores write principal fields.
  - The audit actor becomes the principal.
  - The receipt lifetime is configurable, but never below the advertised
    window (D3).

**Acceptance contract**

1. Pre-P2 records and snapshots decode under release 0 and release 1, with no
   owner.
2. A release 0 binary reads every record that release 1 writes. That is the
   rollback test.
3. Every create, on every protocol and both authority kinds, records the
   admitted caller as owner, in the same transaction or lock.
4. A V3 receipt replays only to the same admitted principal. Another principal
   gets `idempotency_conflict`.
5. The P2 writer commit makes no change to any route's allow or deny result.
6. `CHANGELOG.md` names release 0 as the rollback floor.

**Tests**

- Decode fixtures for each old format.
- The cross-version rollback test.
- Owner recorded on native, UC and Iceberg create and register, and on managed
  Delta allocation.
- The dev case with no principal.
- Receipt binding.

**Depends on** P1, for `CatalogCaller`.

## P3: Bootstrap, migration, readiness and authz-check

**Scope**

All new modules are in `crates/arco-catalog/src/authz/admin/`.

- **`bootstrap.rs` (new):**
  - the receipt protocol in ADR §5.2, with the states `prepared`,
    `events_committed` and `committed`;
  - exact event values and digests stored in the receipt;
  - re-planning when another writer takes the sequence;
  - projection republish;
  - `--recover` for a disabled recorded principal and for an active principal
    that lost its admin grant;
  - principal creation only for workspace-alias scopes. Other scopes fail with
    `identity_authority_required`.
- **`declarative.rs` (new).** The bootstrap file: several principals, opt-in
  starter grants (D4), and representative service principals for
  `authz-check`.
- **`migrate.rs` (new).** The ADR §12 behaviors:
  - a dry-run that exits non-zero on blocking findings;
  - identity evidence or an approved mapping file;
  - version revalidation before apply;
  - `default` creation and reparenting;
  - the writer guard against renaming or deleting `default` while
    null-parent namespaces exist;
  - grant reconciliation by tuple;
  - an inventory of group and inert grants;
  - inverse steps that check the expected state;
  - `--verify`.
- **`readiness.rs` (new).** The ADR §14.4 checks, with severities and fixes.
  SEVERE findings refuse a production start unless an audited per-check ignore
  flag is set.
- **`crates/arco-api/src/main.rs`.** The subcommands `bootstrap-metastore`,
  `authz-migrate`, `authz-readiness` and `authz-check`. The last runs the
  release 2 decision read-only for a named principal and operation.
- **Guide.** `docs/guide/src/reference/catalog-authorization-operations.md`
  (new): a provider-neutral runbook.

**Acceptance contract**

1. **Bootstrap writes** the compatibility principal (pilot only), the
   deterministic metastore `MANAGE` grant, the projection and a committed
   receipt. A re-run with the same inputs changes nothing.
2. **Crash resumption.** A crash before the pending watermark, between the
   pending watermark and the event, and between the event and the latest
   watermark each resumes to exactly one principal event, one grant and one
   committed receipt.
3. **Pending watermark.** While the watermark is pending, permission reads in
   the scope deny. Readiness reports `ledger_watermark_pending`.
4. **Sequence races.** An ordinary grant writer that wins the planned
   sequence causes a re-plan. Neither writer's events are lost or changed.
5. **Projection.** A projection response lost after `events_committed` is
   repaired on resume.
6. **Refusals.** A different principal, an inactive existing principal and a
   non-pilot scope are refused. Of two concurrent runs, one wins.
7. **Recovery.** `--recover` proceeds only in the two ADR §5.3 cases, and
   writes the next generation plus an audit event.
8. **Migration identity.** Migration never maps a name-keyed grant without
   historical evidence or an approved exact mapping. In particular, a name
   whose original object was replaced stays unmapped.
9. **Revalidation.** Apply aborts if the catalog snapshot version or the
   ledger watermark moved since the dry-run.
10. **Reparenting.** It reparents every null-parent namespace under the lock.
    The writer refuses to rename or delete `default` while any null-parent
    namespace exists.
11. **Reversal.** An inverse step runs only while the expected state matches.
    Otherwise it reports drift.
12. **Readiness.** It reports every ADR §14.4 finding with a fix. The SEVERE
    ignore flag is per check and audited.

**Tests**

- Fault injection at each bootstrap write, on both sides of the watermark
  write.
- A sequence-stealing writer.
- A lost projection response.
- Recovery when the principal is active but its grant is gone.
- The replaced-name migration case.
- Version drift on apply.
- Reparenting and the `default` guard.
- An inverse step after drift.
- Readiness severities.
- A golden dry-run report.

**Depends on** P1 and P2.

## P4: Principal and grant API, and the release-1 transition

**Scope**

- **`crates/arco-catalog/src/authz/admin/grants.rs` and `principals.rs`
  (new).** ADR §6:
  - whole-PATCH validation before any write;
  - grant identity by tuple, with deterministic IDs for new rows;
  - a remove that tombstones every matching active row, including UUIDv7 rows
    from the extension;
  - rejection of inert, disabled, unknown and group grants;
  - the last-admin invariant on revoke and on disable;
  - `privileged_self_grant`;
  - a `PUT` that never changes lifecycle;
  - a pilot-only guard.
- **`crates/arco-catalog/src/authz/privileges.rs`.** `CREATE_CATALOG` and
  `CREATE_SCHEMA` (D4).
- **`crates/arco-uc/src/routes/permissions.rs`.** `PATCH`, and a `GET` served
  from the chain model. The extension becomes an alias over the grant service.
- **`crates/arco-api/src/routes/principals.rs` (new)** and its mount, plus the
  OpenAPI update.
- **The release-1 transition** (ADR §14.2):
  - Each consumer guarded today switches to `LegacyOrNew`: UC table create,
    managed Delta allocation, native Delta stage and commit, worker-pull, UC
    Delta preview, table reads, discovery, credentials, usage and event
    streams.
  - Every route that is unguarded today calls the authorizer in `Shadow` mode,
    at the adapter.
- **Guide.** Rewrite `docs/guide/src/reference/catalog-privilege-matrix.md` to
  the ADR §3.3 and §3.6 tables.

**Acceptance contract**

1. **PATCH validation.** PATCH accepts UC's `changes` shape. One invalid
   change rejects the whole request before any write, with the stable codes in
   ADR §6.2.
2. **UUID rows.** Revoking a tuple that has only a legacy UUIDv7 row leaves no
   active row. Adding a tuple that already has a UUIDv7 row writes nothing.
3. **Last admin.** Revoking metastore `MANAGE` from, or disabling, the last
   effective administrator returns 409 `last_metastore_admin`.
4. **No reactivation.** `PUT` on a disabled or tombstoned principal never
   reactivates it.
5. **Self-grants.** They carry `privileged_self_grant`.
6. **Grants and renames.** A grant survives a rename. A drop followed by
   re-creating the same name does not inherit it.
7. **Release 1 transition.** Every consumer guarded today accepts both a
   legacy grant that works today and a new typed grant. None denies a request
   that it allows today.
8. **Shadow evaluation.** Every route that is unguarded today emits
   `would_deny` exactly where the release 2 decision would deny, and its
   response is unchanged.
9. **Both authorities.** The API works for legacy and `control/v1` roots.

**Tests**

- PATCH validation.
- Upgrade and revoke of a UUID-keyed grant.
- The last-admin invariant on revoke and on disable.
- Disabled-principal `PUT`.
- The self-grant audit reason.
- A rename and re-create matrix.
- A transition matrix: each consumer with a legacy grant and with a typed
  grant.
- Shadow `would_deny` on representative unguarded routes.
- End to end: bootstrap, grant, then delegated DDL through a consumer that is
  guarded today.

**Depends on** P1 and P2. The end-to-end tests also need P3.

## P5: Admission order on every mutating path

**Scope**

- **`crates/arco-catalog/src/catalog_authority.rs`:**
  - admission inside `execute` and `execute_v2`, after the receipt lookup;
  - production constructors require an authorizer;
  - `ExpectedTarget`, `ReplaceTable { expected_id }` and
    `TransferOwner { expected_id, new_owner }`;
  - the ADR §7 replay rule.
- **`crates/arco-catalog/src/writer.rs`.** A fenced `admit`. Writer
  idempotency records are written under the lock after admission.
- **Native legacy routes**
  (`crates/arco-api/src/routes/catalogs.rs:394,695,1011`). Remove the
  adapter-level claims. Replay by committed ID.
- **`crates/arco-api/src/control_plane_transactions.rs`:**
  - read-only lookup, then `admit`, then claim and `Prepared` with evidence;
  - root transactions admit every catalog child before the root claim and
    before any child runs;
  - metastore children are rejected before the claim;
  - recovery is bound to the evidence;
  - receipt getters are bound to the principal.
- **`crates/arco-api/src/grpc_transactions.rs`** and
  **`crates/arco-api/src/routes/transactions.rs`.** Error mapping only.
- **Native and UC DDL routes.** They pass the caller and delete their
  pre-checks. Owner transfer is added on the UC update routes.
- **Delta** (ADR §8.2): `crates/arco-api/src/routes/delta.rs`,
  `crates/arco-uc/src/routes/delta_commits.rs` and
  `crates/arco-api/src/worker_pull_pilot/native_delta.rs`. Admission comes
  before storage reads, `ResumeSelected` re-admits the principal, and a missing
  table gets the uniform response on finalized replay.
- **Iceberg mutations** (ADR §8.1): create, register, register-overwrite,
  commit, multi-table commit, drop and rename.
  - Publication is reordered so the catalog commit comes last.
  - Compensation by name is removed.
  - Admission comes before reading the register metadata.
  - Multi-table records are bound to the principal.
- **`crates/arco-api/src/bin/arco_flow_worker.rs`.** A configured
  service-principal token, and DDL before the data write.
- **Mode switch.** Mutation consumers move from `LegacyOrNew` to `Enforce`,
  and shadow-only mutation routes move to `Enforce`. `control/v1` route
  restrictions are unchanged (ADR §1.5).

**Acceptance contract**

1. **No durable effect on denial.** A denied request on any mutating path
   leaves no idempotency marker, claim, `Prepared` record, root child, staged
   object, metadata file, pointer or intent. Storage snapshot diffs cover every
   path.
2. **Root transactions.** A request with an orchestration child first and a
   denied catalog child publishes nothing and claims nothing.
3. **Raced admission.** If the target changes after `admit`, the `Prepared`
   record is aborted with no catalog change.
4. **Recovery.** Only the recorded principal drives recovery. Another
   principal gets `idempotency_conflict`.
5. **Replay.**
   - A completed drop or rename replays to the same admitted principal.
   - Content needs current read authorization, or the replay is status-only.
   - A disabled principal is denied.
6. **Iceberg retries.**
   - A replace retried after a pointer-publication failure succeeds.
   - The old table stays loadable until the catalog commit.
   - No path drops by name.
7. **Iceberg register.** A denied register reads no metadata file. The storage
   read counter is zero.
8. **Iceberg multi-table replay.** For another principal it returns
   `idempotency_conflict`. For the same principal without current read access
   it is status-only.
9. **Delta.** Admission precedes every storage read. A worker-pull resume with
   a disabled principal, or with a replaced incarnation, fails closed.
10. **gRPC.** `ApplyCatalogDdl` and `CommitRootTransaction` give HTTP-identical
    decisions for the legacy operations they support.
11. **Owner transfer.** It runs under the fence, requires an active new owner,
    and is audited.
12. **Flow worker.** The smoke flow passes with a separately bootstrapped admin
    and a worker granted only `CREATE_CATALOG`. It passes on both the
    token-required entry point and the debug/dev entry point.
13. **One evaluator.** Nothing outside `arco-catalog::authz` calls
    `AuthzDecision::evaluate`. A CI grep enforces it.

**Tests**

- The no-durable-effect sweep across every mutating route and gRPC method.
- The orchestration-first root case.
- An admission race.
- Recovery by another principal.
- Replay status-only versus with content.
- The Iceberg pointer-failure retry.
- The register storage-read counter.
- Multi-table replay.
- Delta order and worker-pull resume.
- The gRPC mirror.
- Flow worker entry points.
- The `crates/arco-api/tests/catalog_object_authz.rs` suite, which comes from
  #509 at `185c8d1a` and is retargeted. It gains the #509 review gaps:
  separate parent-privilege failures, a signer call count, and marker
  assertions.

**Depends on** P1 through P4.

## P6: Disclosure and credentials

**Scope**

- **Read paths** use the visibility predicate and the verb-split
  classification (ADR §10):
  - native, UC and Iceberg get, HEAD, conditional load and list;
  - catalog inventory;
  - lineage reads, with neighbors elided;
  - HTTP and gRPC receipt getters;
  - governed-read discovery and metadata, where the predicate is intersected
    with `profile.admits`;
  - catalog and schema storage roots, treated as storage fields;
  - the browser snapshot policy (ADR §10.4).
- **Expected-identity and early adapter errors** move after classification.
- **Credentials** (ADR §11):
  - decisions bound to the operation, the incarnation, the placement and the
    evidence;
  - management never satisfies them;
  - the governed allowlist and the post-mint fence stay;
  - a TTL cap;
  - Iceberg create with delegation follows ADR §11, with unsupported
    delegation rejected before any write;
  - the Iceberg write-credential signal follows the owner's answer.
- **Iceberg public API changes**, recorded in `CHANGELOG.md`:
  `IcebergRequestContext` fields and `CredentialRequest` fields. Nested
  namespace grant IDs are mapped and documented.
- **#510**'s conditional `loadTable` validation, ported on top.
- **Docs:** `docs/iceberg-engine-compatibility.md`, the privilege matrix, and
  the release 2 upgrade guide with the per-scope gates.

**Acceptance contract**

1. **Consistent reads.** A cross-protocol read matrix gives identical results
   for identical grants. Listing agrees with point lookup.
2. **Uniform responses.** A caller who cannot see or learn of an object gets a
   byte-identical 404 on reads and a byte-identical 403 on mutations, with no
   validators.
3. **Engine probes.** `table_exists` and `CREATE … IF NOT EXISTS` behave per
   ADR §10.2.
4. **Lineage.** Lineage never returns a node or edge that is not visible.
   Inventory counts only visible items.
5. **Receipt getters** answer only the recorded principal.
6. **Discovery** applies the usage gates and the profile allowlist.
7. **Storage fields** reach only `SELECT` or `MODIFY` holders. Snapshot
   artifacts need metastore `SELECT`.
8. **Management and credentials.** Management never yields credentials. Each
   credential decision is bound to the requested operation and placement, and
   it is revalidated after minting.
9. **Iceberg create with delegation.**
   - An unsupported mode returns 400 before any write.
   - Provider failure after the commit leaves the table created.
   - A retry replays and tries vending again.
10. **#510.** Authorization precedes ETag and 304 handling.
11. **Release 2 gates.** Readiness enforces ADR §14.5 for every known scope.

**Tests**

- A byte-identical denial test for each verb class.
- The list and get equivalence.
- Lineage neighbor elision.
- The receipt getter.
- Discovery with and without usage.
- Storage-field redaction, including catalog and schema roots.
- The snapshot policy.
- The credential decision matrix.
- The delegation failure and retry.
- An iceberg-rust round trip with exact grants in
  `crates/arco-integration-tests`.
- A non-gating timing comparison.

**Depends on** P5. Release 2 needs both P5 and P6.

## How #509, #508, #510 and #481 rebase onto the groundwork

The held branches are not force-pushed. Each phase PR ports the surviving code,
with attribution in its commit messages. #508 and #509 close with a pointer
once P5 and P6 open. #510 reopens on top of P6.

### #481 (typed grant matching)

- **Survives.** Its compiler change and tests are the base of P1.

### #509 (native and UC, head `185c8d1a`)

| Component | Fate | Phase |
|---|---|---|
| Requirement constructors and `evaluate` (`185c8d1a:crates/arco-uc/src/catalog_access.rs:194-318`) | **Move** to `arco-catalog::authz::access`. They are rekeyed to `SecurableRef` and rewritten for the V2 model: no implicit data from `MANAGE`, rename needs destination create, and creation privileges are added. | P1 |
| `resolve_admitted_permissions` (`185c8d1a:crates/arco-uc/src/permissions.rs:88-123`) | **Superseded.** `main` already has `admits_tenant_identity_cut` (`crates/arco-catalog/src/authz/compiler.rs:147-157`). | P1 |
| Name-keyed `Securable::Catalog` and `Securable::Schema` (`185c8d1a:crates/arco-uc/src/catalog_access.rs:61-110`) | **Replaced** by typed IDs | P1 |
| Client-visible denial reasons (`185c8d1a:crates/arco-uc/src/catalog_access.rs:139-145`) | **Become internal.** The public response follows ADR §10.2. | P1 |
| `catalog_authz::require` and `table_access` (`185c8d1a:crates/arco-api/src/routes/catalog_authz.rs:26-84`) | **Deleted.** Fenced admission replaces them. | P5 |
| `authorize_catalog_ddl` and `authorize_root_mutations` (`185c8d1a:crates/arco-api/src/routes/transactions.rs:162,211`) | **Deleted.** The transaction service admits before claiming, for HTTP and gRPC alike. | P5 |
| Native and UC DDL guards | **Replaced.** Routes pass the caller. Adapter idempotency claims are removed. | P5 |
| Browser metastore `SELECT` | **Survives** as ADR §10.4. Under the `MANAGE` split, administrators now need an explicit grant. | P6 |
| Lineage write guard | **Survives** as an authorizer call. Lineage reads gain visibility filtering. | P5, P6 |
| `catalog_object_authz.rs` and `governed_catalog_read.rs` tests | **Survive**, retargeted, with a gRPC mirror and the #509 review gaps | P5, P6 |
| Fixture ledger seeding in `crates/arco-test-utils/src/fixtures.rs` | **Replaced** by bootstrap and grant-service helpers | P3, P4 |
| Privilege-matrix rewrite | **Survives**, updated to ADR §3 | P4 |

### #508 (Iceberg, head `cb0fad2c`)

| Component | Fate | Phase |
|---|---|---|
| `IcebergRequestContext.principal`, taken only from the verified context | **Survives**, recorded as a public API change | P5 |
| `IcebergRequestContext.permissions` and the server's copy of the admission rule (`cb0fad2c:crates/arco-api/src/server.rs:445-461`) | **Replaced** by the authorizer handle. `main`'s shared helper supersedes the copy. | P5 |
| `require`, `require_namespace` and `require_table` (`cb0fad2c:crates/arco-iceberg/src/routes/authz.rs:22-88`) | **Replaced** by fenced admission (P5) and the visibility predicate (P6). 403-for-missing becomes the verb split: read 404, mutation 403. | P5, P6 |
| Route-to-privilege table | **Survives**, adjusted: usage on every table route, `MANAGE` for namespace properties, `HEAD` under the visibility predicate | P5, P6 |
| Schema `MODIFY` required for create with delegation (`cb0fad2c:crates/arco-iceberg/src/routes/tables.rs:250-256`) | **Replaced** by ADR §11: the creator's ownership supplies `MODIFY`, and the delegation mode is validated before publication | P6 |
| Drop, rename and register-overwrite by name (`cb0fad2c:crates/arco-iceberg/src/routes/tables.rs:951-971,1241-1247`) | **Replaced** by `ExpectedTarget` and `ReplaceTable`, with the publication reorder | P5 |
| Multi-table `MODIFY` on every member | **Survives.** It moves before the transaction-record lookup, and the record gains a principal binding. | P5 |
| `CredentialRequest` request and decision, and GCS `skip_all` | **Survives.** The decision is bound to the operation instead of "strongest". | P6 |
| Listing filter before paginating | **Moves** into the shared predicate, with a page-fetch cap | P6 |
| `tests/support/authz.rs` and the module-scope test in `server.rs` | **Replaced** by bootstrap and grant helpers. The test moves into `mod tests`. | P5 |
| `commit_flow`, `credential_vending` and `governed_locations` tests | **Survive** | P5, P6 |

### #510 (Iceberg conditional load, head `b780cb72`, stacked on #508)

- **Survives entirely.** It is ported onto P6.
- The ordering rule is fixed: visibility, then authorization, then the pointer
  HEAD, then ETag and 304.
- Denials carry no validators.

## Follow-on work (outside this groundwork)

- **Tenant identity root in production.** It brings group grants, an
  identity-bound source, tenant-wide disable, and qualification across several
  issuers.
- **A durable object-store sink for decision audit records** (ADR §15).
- **Grant-option delegation.**
- **More securables:** volumes, functions, models and views.
- **`control/v1` table-commit authority paths.**
- **Delegated storage credentials,** per table.
