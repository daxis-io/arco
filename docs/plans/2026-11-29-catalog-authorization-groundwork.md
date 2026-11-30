# Catalog authorization groundwork (2026-11-29)

Status: proposed. Nothing in this plan is implemented.

The design record is
[ADR-045: Catalog Authorization Enforcement](../adr/adr-045-catalog-authorization-enforcement.md).
Section numbers below (for example "ADR §7") refer to it. The baseline is
`origin/main` at `28fb1fd2`. The plan assumes the ADR's recommended answers to
its open questions. Where an answer changes a phase, the phase says so.

## Goal

Make catalog authorization the same on every protocol, enforced where the
operation executes, provisionable without hand-written ledger events, and
fail-closed. This plan closes gaps G1 through G7 in ADR-045 except the group
half of G5. Group grants need the production tenant identity root (ADR §8),
which is a follow-on.

## Constraints

- **Fail closed.** There is no enforcement-off switch, no first-caller
  administrator and no allow-all default outside `cfg(test)` or `test-utils`.
- **Object storage only.** There is no database and no external authorization
  service. Grants stay in the metastore ledger. Ownership and hierarchy stay in
  the catalog authority records. Neither adds a second grant authority.
- **Cloud-agnostic.** Operator tooling is a server-binary subcommand with no
  provider code. Docs stay provider-neutral.
- **Stacked PRs.** Each phase is one PR, merged in order. Releases cut after P4
  and after P6 (ADR OQ-9).

## Dependency order

```text
#481 (typed grant matching) ──┐
                              ▼
P1 typed securables + chain evaluation
                              │
                              ▼
P2 ownership + callers + principal-bound receipts
                              │
               ┌──────────────┴──────────────┐
               ▼                             ▼
P3 bootstrap + migration tooling    P4 principal + grant API
               └──────────────┬──────────────┘
                              ▼            ── release 1 (no new route enforcement)
P5 mutation-boundary enforcement (DDL, gRPC, commits, Flow worker)
                              │
                              ▼
P6 read paths, listings, 404/403, Iceberg parity (+ #510)
                                           ── release 2
```

P3 and P4 depend only on P1 and P2, so they can be reviewed in parallel. They
merge in the order shown to keep the stack linear.

## Common gates for every phase

Run these on each PR, as in the repository's PR rules:

- `cargo fmt --check`
- `cargo clippy -p <crate> --all-features --all-targets -- -D warnings` for
  each touched crate
- `cargo test -p <crate> --all-features` for each touched crate
- `cargo check --workspace --all-features`
- `cargo xtask adr-check` and `cargo xtask repo-hygiene-check`
- `mdbook build docs/guide` when the guide changes

Each PR's `CHANGELOG.md` entry names its behavior change and any format or
rollback boundary.

## P1: Typed securables and chain evaluation

**Scope**

- `crates/arco-catalog/src/authz/securable.rs` (new): `SecurableType` (non-exhaustive),
  `SecurableRef { type, id }`, and `SecurableChain` with per-element owner.
- `crates/arco-catalog/src/authz/compiler.rs`:
  - adopt #481's typed matching and parent resolution;
  - build the grant index by effective principal and `SecurableRef`;
  - stop requiring catalog-object records for catalog, schema and table
    securables.
- `crates/arco-catalog/src/authz/decision.rs`: add chain evaluation with the
  ADR §3 rule. Ownership and every grant inherit downward. Usage gates are
  requirements on the named catalog or schema.
- `crates/arco-catalog/src/authz/access.rs` (new): the requirement model from
  #509's `catalog_access.rs`, rekeyed to `SecurableRef` and following the ADR
  §3 table. It returns a public reason (generic or specific) and an internal
  reason.
- `crates/arco-catalog/src/authz/enforce.rs` (new): `CatalogCaller`,
  `CatalogAuthorizer`, the single view-admission rule taken from #509's
  `resolve_admitted_permissions`, and an allow-all authorizer gated by
  `cfg(any(test, feature = "test-utils"))`.
- `crates/arco-uc/src/permissions.rs`: always synthesize a typed `METASTORE`
  securable, and re-export the permission source trait from `arco-catalog`.

**Acceptance contract**

1. A grant applies only when both object type and object ID match. A
   catalog-object record whose ID equals the metastore ID neither suppresses
   the metastore securable nor receives metastore grants.
2. Chain evaluation follows ADR §3: owner implies `MANAGE` with grant option,
   and grants and ownership inherit downward. If the owner picks flat
   evaluation (OQ-2), the evaluator considers only the target element, and
   this item's tests assert that instead.
3. `USE_CATALOG` is required on the named catalog and `USE_SCHEMA` on the
   named schema, both through the chain rule. A `USE_SCHEMA` grant on a
   catalog covers its schemas. `USE_CATALOG` never satisfies `USE_SCHEMA`.
4. A public denial reason is either generic `PERMISSION_DENIED` or specific,
   never an object ID. The internal reason keeps the unmet privilege and type.
5. No route changes which requests it allows, except the suppression fix in
   item 1.

**Tests**

- `crates/arco-catalog/tests/permission_compilation.rs`: #481's cases, plus
  cross-type identical IDs, inheritance through three levels, owner
  inheritance, `USE_SCHEMA` granted on a catalog, `USE_CATALOG` not
  satisfying `USE_SCHEMA`, and an inactive owner with an active grant.
- `crates/arco-uc/src/permissions.rs` unit tests: a catalog record named like
  the workspace ID keeps metastore admin intact.

**Depends on** #481. Land #481 first, or fold its commit into P1 with
attribution.

## P2: Ownership, callers and principal-bound receipts

**Scope**

- `crates/arco-catalog/src/catalog_authority.rs`:
  - add `CatalogRecordV2`, `SchemaRecordV2` and `TableRecordV2`, each with an
    owner, and decode V1 records as unowned;
  - add `IdempotencyReceiptV3`, which records the principal;
  - make `FrozenMutation` carry the caller;
  - write the owner in the create transaction.
- `crates/arco-catalog/src/writer.rs` and `crates/arco-catalog/src/parquet_util.rs`:
  add a nullable `owner_principal_id` column, written under the create lock.
- `crates/arco-catalog/src/write_options.rs`: add `caller`, and derive `actor`
  from it.
- `Catalog`, `Schema` and `Table` expose the owner.
- Adapters pass the caller mechanically: native, UC and Iceberg routes, managed
  Delta, and the transaction service. This phase adds no enforcement.

**Acceptance contract**

1. Every create, on every protocol and both authority kinds, records owner =
   caller principal atomically with the object (ADR §4).
2. Pre-P2 `control/v1` records and legacy Parquet snapshots decode with no
   owner.
3. A V3 receipt replays only to the same principal. Another principal gets
   `idempotency_conflict`.
4. The audit actor is the principal ID, not `api` or `api:{tenant}`.
5. `CHANGELOG.md` states the rollback boundary: a pre-P2 binary cannot read V2
   or V3 records.

**Tests**

- `catalog_authority` tests for owner on create, for each authority kind.
- Decoding fixtures for V1 records and pre-P2 Parquet snapshots.
- Receipt replay with a matching and a mismatched principal.
- `crates/arco-api/tests` owner assertions for native, UC and Iceberg create
  and register.

**Depends on** P1, for `CatalogCaller`.

## P3: Bootstrap and migration tooling

**Scope**

- `crates/arco-catalog/src/authz/admin/bootstrap.rs` (new): the receipt format
  and the prepared, append, committed algorithm with deterministic IDs (ADR
  §5), plus `--recover` generations.
- `crates/arco-catalog/src/authz/admin/migrate.rs` (new): the dry-run report,
  the apply steps and a migration receipt with the old-to-new mapping
  (ADR §10).
- `crates/arco-api/src/main.rs`: the `bootstrap-metastore` and `authz-migrate`
  subcommands. If PR #507's subcommand structure lands first, follow it.
- `docs/guide/src/reference/catalog-authorization-operations.md` (new): a
  provider-neutral runbook for bootstrap, recovery and migration.

**Acceptance contract**

1. Bootstrap writes the compatibility principal (if absent), the deterministic
   metastore `MANAGE` grant and a committed receipt. A re-run with the same
   principal changes nothing.
2. A run interrupted after any write completes on re-run with exactly one
   principal event, one grant and one receipt.
3. A different principal, or an inactive existing principal, is refused. Of two
   concurrent runs, exactly one wins.
4. `--recover` proceeds only when the recorded principal is inactive. It writes
   the next receipt generation and an audit event.
5. Nothing other than these commands creates an administrator. No HTTP route
   creates one.
6. `authz-migrate --dry-run` reports every item ADR §10 lists and writes
   nothing.
7. `--apply`:
   - creates the `default` catalog;
   - rewrites uniquely resolvable name-keyed grants and records the mapping;
   - leaves ambiguous grants inert and reported;
   - imports owners only on a `(type, ID)` match;
   - assigns owners only with `--assign-owner`;
   - is idempotent and reversible from its receipt.

**Tests**

- Fault injection after each bootstrap write.
- A concurrent-run test.
- Refusal cases.
- A recovery generation.
- A golden dry-run report.
- Name-keyed grant rewrite, ambiguous grant and re-apply cases.
- An inverse-event rollback.

**Depends on** P1 (typed grants) and P2 (the owner fields that backfill
targets).

## P4: Principal and grant administration API

**Scope**

- `crates/arco-catalog/src/authz/admin/grants.rs` and `principals.rs` (new):
  `GrantService` (resolve name to ID, deterministic grant IDs, validated
  grantee, projection republish) and `PrincipalService`.
- `crates/arco-uc/src/routes/permissions.rs`:
  - implement `PATCH`;
  - serve `GET` from the chain model;
  - make the table `SELECT` extension delegate to `GrantService`, and mark it
    deprecated.
- `crates/arco-api/src/routes/principals.rs` (new), mounted in `server.rs`, for
  `PUT` and `PATCH /api/v1/principals/{id}`. Update the OpenAPI output.
- `crates/arco-catalog/src/authz/privileges.rs`: add `CREATE_CATALOG` and
  `CREATE_SCHEMA` (OQ-4). The P1 requirement model switches to them.
- The UC catalog, schema and table update routes accept `owner` for ownership
  transfer.
- `docs/guide/src/reference/catalog-privilege-matrix.md`: rewrite it to the
  ADR §3 table.

**Acceptance contract**

1. `PATCH` accepts UC's `changes` shape for metastore, catalog, schema and
   table.
2. An unmodeled privilege returns 400 `privilege_not_modeled`. A privilege on
   the wrong type returns 400 `privilege_not_applicable`. A group grantee
   returns 501 `group_grants_require_identity_authority`.
3. Changing grants requires `MANAGE` on the securable, inherited or through
   ownership. All other callers are denied under ADR §9.
4. Identical changes converge on deterministic grant IDs. A removal is a
   `Deleted` record with the same ID.
5. A grant survives a rename. A drop followed by re-creating the same name
   does not inherit it.
6. The API works for legacy and `control/v1` roots.
7. Principal upsert and disable require metastore `MANAGE`. Disabling a
   principal removes its effect at the next watermark.
8. Ownership transfer requires `MANAGE` and an active new owner, and it is
   audited.

**Tests**

- `crates/arco-uc/tests` for each item.
- An end-to-end test: bootstrap (P3), then grant, then a delegated DDL succeeds
  through the already-guarded managed Delta and UC create routes.

**Depends on** P1 and P2. The end-to-end tests also use P3.

## P5: Mutation-boundary enforcement

**Scope**

- `crates/arco-catalog/src/catalog_authority.rs`:
  - in `execute` and `execute_v2`, authorize after the receipt lookup and
    before `apply_command`;
  - production constructors require an authorizer;
  - add `ExpectedTarget` and a `ReplaceTable { expected_id }` command;
  - apply the replay rule from ADR §7, under which pre-P2 receipts replay only
    to a metastore admin.
- `crates/arco-catalog/src/writer.rs`: authorize legacy DDL under the lock,
  after the name resolves.
- `crates/arco-api/src/control_plane_transactions.rs`: pass the caller to the
  writer. The boundary authorizes catalog members of root transactions.
  Metastore members still return 501.
- `crates/arco-api/src/grpc_transactions.rs` and
  `crates/arco-api/src/routes/transactions.rs`: map errors only. No checks run
  in the adapter.
- Native routes (`catalogs.rs`, `namespaces.rs`, `tables.rs`, `browser.rs`,
  `lineage.rs`) and UC routes (`catalogs.rs`, `schemas.rs`, `tables.rs`): call
  the boundary or the authorizer. Delete adapter pre-checks.
- `crates/arco-api/src/routes/delta.rs`: express the guards as ID-based
  requirements through the authorizer.
- Iceberg mutation routes: create, register, register-overwrite, drop, rename,
  commit and multi-table commit. They go through the boundary or the
  authorizer. Compensation drops by the expected ID.
- `crates/arco-api/src/bin/arco_flow_worker.rs`: a configured service-principal
  token, and DDL before the data write.

**Acceptance contract**

1. **Same policy everywhere.** Native, UC, Iceberg, HTTP transactions and gRPC
   `ApplyCatalogDdl` and `CommitRootTransaction` give the same allow or deny
   for the same principal, grants and operation.
2. **One evaluator.** Nothing outside `arco-catalog::authz` calls
   `AuthzDecision::evaluate`. A CI grep enforces this.
3. **Atomic resolution.** Resolution, authorization and mutation are atomic. A
   replacement committed between request start and commit is re-resolved and
   re-authorized on the conflict retry. It is never mutated under the earlier
   decision.
4. **Expected identity.** An `ExpectedTarget` mismatch fails before any write.
   Register-overwrite and create compensation never touch a different table.
5. **Replay.**
   - A completed drop or rename replays successfully to the same active
     principal.
   - Another principal gets `idempotency_conflict`.
   - A disabled principal is denied.
6. **Missing names.** A missing name follows the existence rule in ADR §9.
   There is no schema `MANAGE` fallback.
7. **No side effects on denial.** A denied request leaves no state change, no
   idempotency marker and no signer call.
8. **Flow worker.** The smoke flow passes with its own service principal, whose
   only grant is the smoke-scope bootstrap. The worker owns the per-run objects
   and therefore holds `MODIFY` on them.

**Tests**

- `crates/arco-api/tests/catalog_object_authz.rs`, taken from #509 and
  retargeted, with a gRPC mirror of every case. Add the gaps the #509 review
  listed:
  - separate parent-privilege failures;
  - a signer call count;
  - a ledger and marker assertion on denial;
  - an exact-status root-transaction success.
- A replacement-race test that injects a commit between resolution and commit,
  for `control/v1` and for the legacy lock.
- Replay tests.
- A Flow worker request-order unit test.
- Iceberg `commit_flow` and multi-table tests.
- A storage snapshot diff around the all-routes denial sweep.

**Depends on** P1 through P4.

## P6: Read paths, listings, 404/403 and Iceberg parity

**Scope**

- `crates/arco-catalog`: `CatalogReadService`, with caller-filtered get and
  list, field classes, and filtered pagination capped per request.
- Native GET and list routes.
- UC GET and list routes, with location redaction for callers without
  `SELECT` or `MODIFY`.
- Iceberg:
  - config-adjacent discovery stays public as today;
  - namespace and table list, get, head and load use the read service;
  - credential vending passes the strongest decision held, so write
    credentials need `MODIFY`.
- #510's conditional `loadTable` validation, rebased on top.
- Docs: `docs/iceberg-engine-compatibility.md`, the privilege matrix, an
  upgrade guide for release 2, and `CHANGELOG.md`.

**Acceptance contract**

1. A cross-protocol read matrix gives identical outcomes for identical grants.
2. **Existence rule (ADR §9).**
   - `CREATE TABLE IF NOT EXISTS` and `table_exists` from a caller with
     `CREATE_TABLE` or schema-level read get 404 for a missing table.
   - A caller without enumerate rights gets byte-identical 403 bodies for
     missing and existing objects.
3. **Listings.**
   - Listings filter before paging.
   - Underlying page fetches per request are capped, and a short page comes
     back with a token.
   - Tokens reveal no hidden name, on both authorities.
4. UC `GET /tables` and `GET /tables/{name}` return `storage_location` only to
   callers holding `SELECT` or `MODIFY`.
5. Iceberg load requires `USE_CATALOG`, `USE_SCHEMA`, and `SELECT` or
   `MODIFY`. `HEAD` accepts any table privilege. Namespace property updates
   require `MANAGE`.
6. Authorization precedes ETag and 304 evaluation (#510).

**Tests**

- Listing tests with hidden items on both authorities.
- The byte-identical denial test.
- A least-privilege matrix: each route with exactly its privilege as a
  non-owner grant, and with the next-weaker privilege.
- An iceberg-rust round trip in `crates/arco-integration-tests` with exact
  grants.

**Depends on** P5.

## How #509, #508 and #510 rebase onto the groundwork

The held branches are not force-pushed. Each phase PR cherry-picks or ports the
surviving code with attribution in its commit messages. When the P5 and P6 PRs
open, #508 and #509 close with a pointer to them. #510 is re-opened as a PR on
top of P6.

### #481 (typed grant matching)

- **Survives.** Its compiler change and tests become the base of P1.

### #509 (native and UC, head `185c8d1a`)

| Component | Fate | Phase |
|---|---|---|
| Requirement constructors and `evaluate` (`185c8d1a:crates/arco-uc/src/catalog_access.rs:194-318`) | **Move** to `arco-catalog::authz::access`. Securables are rekeyed from names to `SecurableRef` IDs, and the reason string becomes internal. | P1 |
| `resolve_admitted_permissions` (`185c8d1a:crates/arco-uc/src/permissions.rs:88-123`) | **Move** to `arco-catalog::authz::enforce` as the only admission rule | P1 |
| Name-keyed `Securable::Catalog` and `Securable::Schema` (`185c8d1a:crates/arco-uc/src/catalog_access.rs:61-110`) | **Replaced** by stable IDs | P1 |
| `catalog_authz::require` (`185c8d1a:crates/arco-api/src/routes/catalog_authz.rs:26-56`) | **Replaced** by boundary calls | P5 |
| `catalog_authz::table_access`, the pre-resolve with a schema fallback (`185c8d1a:crates/arco-api/src/routes/catalog_authz.rs:64-84`) | **Deleted.** It causes the TOCTOU and the replay 403. | P5 |
| `authorize_catalog_ddl` and `authorize_root_mutations` (`185c8d1a:crates/arco-api/src/routes/transactions.rs:162,211`) | **Deleted.** The boundary covers HTTP and gRPC. | P5 |
| Native catalog, namespace and table route guards; UC catalog, schema and table guards | **Replaced.** Routes pass the caller and map errors. | P5 |
| Browser metastore `SELECT` before quota and signing; lineage guard | **Survive** as `CatalogAuthorizer` calls, because they are scope-addressed | P5 |
| `crates/arco-api/tests/catalog_object_authz.rs` and `tests/support/governed_catalog_read.rs` | **Survive.** They are retargeted, with a gRPC mirror and the review's gaps added. | P5, P6 |
| `crates/arco-test-utils/src/fixtures.rs` ledger seeding | **Replaced** by bootstrap and grant-service helpers | P3, P4 |
| `catalog-privilege-matrix.md` rewrite | **Survives**, updated to the ADR §3 table | P4, P6 |

### #508 (Iceberg, head `cb0fad2c`)

| Component | Fate | Phase |
|---|---|---|
| `IcebergRequestContext.principal`, taken only from the verified context | **Survives** | P5 |
| `IcebergRequestContext.permissions` and the server's copy of the admission rule (`cb0fad2c:crates/arco-api/src/server.rs:445-461`) | **Replaced** by the authorizer handle. The copy is deleted. | P1, P5 |
| `routes/authz.rs` `require`, `require_namespace`, `require_table` (`cb0fad2c:crates/arco-iceberg/src/routes/authz.rs:22-88`) | **Replaced**: mutations by the boundary (P5), reads by the read service (P6). The 403-for-missing behavior becomes the ADR §9 rule. | P5, P6 |
| Route-to-privilege table | **Survives** with UC-aligned fixes: `USE_*` on every table route, `MANAGE` for namespace properties, any table privilege for `HEAD` | P5, P6 |
| Drop, rename and register-overwrite by name (`cb0fad2c:crates/arco-iceberg/src/routes/tables.rs:951-971,1241-1247`) | **Replaced** by boundary commands with `ExpectedTarget` or `ReplaceTable` | P5 |
| Multi-table commit checks `MODIFY` on every member before coordinator commit | **Survives** as authorizer calls | P5 |
| `CredentialRequest` carries the request and decision; GCS instrumentation uses `skip_all` | **Survives.** The decision gets stronger when write delegation is requested. | P6 |
| Listing filter before paginating | **Moves** into the read service, with a page-fetch cap | P6 |
| `tests/support/authz.rs` and the module-scope test in `server.rs` | **Replaced** by bootstrap and grant helpers. The test moves into `mod tests` and no longer appends records by hand. | P5 |
| `commit_flow`, `credential_vending`, `governed_locations` test changes | **Survive** | P5, P6 |

### #510 (Iceberg conditional load, head `b780cb72`, stacked on #508)

- **Survives entirely.** ETag validation is orthogonal to authorization.
- It is ported onto P6 after the Iceberg read path lands.
- Its tests must keep the invariant that authorization runs before ETag and
  304 evaluation.

## Follow-on work (outside this groundwork)

- **Tenant identity root in production.** This brings an identity-bound
  permission source, group grants, and tenant-wide disable (ADR §8, ADR-044
  contracts 1 and 2).
- **Grant-option delegation.**
- **More securables.** Volumes, functions, registered models and views.
- **Root-transaction metastore participants.** They go through `GrantService`.
- **Delegated storage credentials.** These are per-table and come after the
  authority and storage controls.
