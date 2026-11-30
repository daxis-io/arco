# Catalog authorization groundwork (2026-11-29)

Status: proposed, revision 3. Nothing in this plan is implemented.

The design record is
[ADR-045: Catalog Authorization Enforcement](../adr/adr-045-catalog-authorization-enforcement.md).
References such as "ADR §8.1" and "D5" point to its sections and decisions.
The baseline is `origin/main` at `a56dafab`.

## Goal

Catalog authorization should be:

- the same on every protocol;
- admitted before any durable effect;
- possible to provision without hand-written ledger events;
- fail-closed.

The groundwork closes ADR gaps G1 through G9. The one exception is group
grants (G5), which wait for the production tenant identity root.

## Constraints

- **Fail closed.** There is no global disable, no first-caller administrator,
  and no allow-all outside `cfg(test)` or `test-utils`.
- **One grant authority.** Grants stay in the metastore ledger. Ownership and
  the object hierarchy stay in the catalog authority records. There is no
  second grant authority and no database.
- **Cloud-agnostic.** Operator tooling is a set of server-binary subcommands,
  and the docs stay provider-neutral.
- **Release behavior:**
  - Release 1 keeps today's enforcement. It activates only typed grants (A1)
    and replay status (A2), as ADR §14.2 describes.
  - Formats cut over per scope, after an attested drain (ADR §14.3).
  - Release 2 enforces everywhere and is gated per scope (ADR §14.5).

## Dependency order

```text
#481 ──► P1 model library (typed securables, V2 implies, creation names,
         ancestor-closed visibility, verb classes, authorizer modes,
         transition evaluator keeping legacy inputs)
            │
            ├──► P1b durable decision-audit sink  ─────────────────────┐
            ▼                                                          │
         P2 formats (readers + writers behind the per-scope marker),   │
            owners, callers, bound receipts; release-0 qualification   │
            │                                                          │
     ┌──────┴───────┐                                                  │
     ▼              ▼                                                  │
  P3 ledger      P4 grant + principal API,                             │
  intents and    last-admin at the ledger,                             │
  repair,        transition wiring                                     │
  bootstrap,     (A1 and A2, shadow)                                   │
  migrate,       │                                                     │
  cutover,       │                                                     │
  readiness      │                                                     │
     └──────┬────┘                                                     │
            ▼  joint release-1 qualification gate ── release 1         │
         P5 admission order, fences, roots, handles,                   │
            Iceberg/Delta mutations, owner transfer, Flow              │
            │                                                          │
         P6 disclosure, credentials, Iceberg reads, #510               │
            │  (P5 and P6 merge separately)                            │
            ▼                                                          │
         release 2 = P5 + P6 + P1b, deployed together ◄────────────────┘
```

## Common gates for every phase

- `cargo fmt --check`
- `cargo clippy -p <crate> --all-features --all-targets -- -D warnings` for
  each touched crate
- `cargo test -p <crate> --all-features` for each touched crate
- `cargo check --workspace --all-features`
- `cargo xtask adr-check` and `cargo xtask repo-hygiene-check`
- `mdbook build docs/guide` when the guide changes

Each PR's `CHANGELOG.md` entry names any change to behavior, format or
rollback.

## P1: Model library

**Scope.** All of this is in `crates/arco-catalog/src/authz`, unless a
different path is given.

- **`securable.rs` (new):** `SecurableType`, `SecurableRef` and
  `SecurableChain`. Each chain element carries its ID, type, owner, parent and
  version.
- **`privileges.rs`:**
  - the classes;
  - V2 `implies`: `MANAGE` implies `BROWSE` and usage only (ADR §3.2);
  - the new privileges `CREATE_CATALOG` and `CREATE_SCHEMA`;
  - the applicability table, with `BROWSE` grantable only on the metastore or
    a catalog (ADR §3.3);
  - `legacy_implies`, kept for the transition.
- **`compiler.rs`:**
  - #481's typed matching;
  - the typed grant index;
  - the legacy compile inputs, kept for the transition arm: securables
    backed by catalog-object records, flat compilation, name keys and legacy
    `implies`.
- **`decision.rs`:**
  - the chain rule;
  - principal admission, including the identity binding;
  - the stale-deny re-read. It re-runs principal admission, visibility and
    every requirement on the replacement view.
- **`visibility.rs` (new):**
  - `browse`, `gates`, `holds`, `visible` and `learn`;
  - the field classes;
  - the verb classes, defined by operation;
  - the classification;
  - a list filter that is the same predicate.
- **`access.rs` (new):** the requirement table (ADR §3.6), including placement
  admission and the rule for updates that combine fields.
- **`enforce.rs` (new):**
  - `CatalogCaller`;
  - `AdmissionEvidence`;
  - `CatalogAuthorizer`, with the modes `Enforce`, `Shadow` and
    `Transition`. `Transition` uses the legacy arm plus A1 and A2 (ADR §14.2).
    The authorizer reuses `admits_tenant_identity_cut`
    (`crates/arco-catalog/src/authz/compiler.rs:147-157`).
  - the decision record types.
- **`crates/arco-uc/src/permissions.rs`:** a typed metastore securable that is
  always synthesized.

**Acceptance contract**

1. **Typed matching.** It holds, and the collision with a catalog named after
   the workspace ID is fixed. The fix applies on both arms.
2. **V2 `implies`.** Management, container ownership and metastore `MANAGE`
   never yield creation, data or storage privileges on descendants. An owner
   holds everything on its own object.
3. **Applicability.** Every pairing matches ADR §3.3. `BROWSE` on a schema or
   table is `privilege_not_applicable`.
4. **Ancestor closure.** `visible` is closed under ancestors. For any grant
   set, a list of children equals the get predicate.
5. **Classification.**
   - Reads give a uniform 404, and mutations a uniform 403.
   - The class follows the operation. Every row in the ADR §10.3 table has a
     test.
6. **Stale deny.** It re-reads once and re-evaluates everything on the new
   view. A source error denies.
7. **Transition arms.**
   - The legacy arm gives the same results as `main` on its existing inputs.
   - A1 counts only typed rows with provenance from the grant service.
8. **No behavior change**, except item 1.

**Tests**

- `crates/arco-catalog/tests/permission_compilation.rs`, which includes
  #481's tests.
- `crates/arco-catalog/tests/visibility.rs`, with a property test for
  ancestor closure and list-versus-get, and a decision-table test.
- A legacy-arm parity test against compiled views from `main`.
- The stale-deny test.

**Depends on** #481.

## P1b: Durable decision-audit sink

This phase is a release 2 dependency.

**Scope.** Under `crates/arco-core/src/audit.rs`:

- an object-store `AuditSink`, behind the existing trait
  (`crates/arco-core/src/audit.rs:508`). It writes immutable, append-only
  batches with `DoesNotExist`, and each record carries a dedupe key.
- a bounded queue, with failure classes and health probes (ADR §15).

Wiring goes in `crates/arco-api/src/server.rs`.

**Acceptance contract**

1. Delivery is at least once. Each record has a dedupe key, and batches are
   immutable.
2. Retention is configurable, and defaults to 400 days.
3. **Privileged operations write their audit record ahead of the effect.**
   - These are grant changes, transfers, bootstrap, recovery, migration and
     credential minting.
   - When the sink is down, they fail closed with 503 `audit_unavailable`.
4. **Shedding.** Shadow records are shed first, and every drop is counted.
   `deny` records and mutation `allow` records are never shed. When the queue
   is full of those, mutations fail closed.
5. **Health.** The probe writes a record and reads it back. Readiness reports
   `decision_audit_degraded`.

**Tests**

- Injected sink outages for each class.
- Dedupe of records delivered more than once.
- Retention configuration.
- The probe.

**Depends on** P1, for the record types.

## P2: Formats, ownership, callers and bound receipts

**Scope**

- **Reader commit:**
  - `CatalogRecordV2`, `SchemaRecordV2` and `TableRecordV2`;
  - `IdempotencyReceiptV3`;
  - the nullable owner column in Parquet;
  - binding fields in legacy writer records, legacy transaction records,
    handle records, Iceberg transaction records, Delta commit records and
    worker-pull receipts;
  - the governance intent format (ADR §5.2);
  - the format-capability marker.
- **Writer commit:**
  - `WriteOptions.caller`;
  - owner on create;
  - bound receipts and records;
  - an audit actor that names the principal;
  - a configurable receipt lifetime;
  - dev requests without a principal are unowned and record `would_deny`.

  Every new-format write is gated on the scope's capability marker. Without
  the marker, the writer emits the old formats (ADR §14.3).
- **Release 0 qualification.** On the current release line, a branch
  backports the readers. Where it is small, it also backports preservation,
  the binding check and typed-grant evaluation. That branch runs the six
  checks in ADR §14.3 with the real binary. The result decides between
  cutting release 0 and documenting the forward-only boundary
  (recommendation (b)).

**Acceptance contract**

1. **Old formats decode.** Old records decode as unowned and unbound.
2. **No marker, old formats.** A scope without a marker gets only old-format
   writes, so rolling back to the previous release works there.
3. **Atomic ownership.** With a marker, every create by an admitted caller
   records its owner atomically.
4. **Receipt binding.** A replay by a different principal is
   `idempotency_conflict`.
5. **No decision changes.** The writer commit does not change any allow or
   deny.
6. **Release 0 decision recorded.** The qualification report is checked in
   with the release decision. `CHANGELOG.md` names either the rollback floor
   or the forward-only boundary.

**Tests**

- Decode fixtures.
- Gating on the marker.
- A cross-version suite run with the real binary from the release line:
  read, mutate, replay, projection, migrated grants and revoke.
- Owner per protocol.
- The dev case without a principal.
- Receipt binding.

**Depends on** P1.

## P3: Ledger intents and repair, bootstrap, migration, cutover and readiness

**Scope**

- **`crates/arco-catalog/src/metastore/ledger.rs`:**
  - intent-then-append (ADR §5.2);
  - `recover_pending`, which handles each of the four cases (ADR §5.3);
  - abandoning a reservation with a precondition on its marker bytes.
- **`crates/arco-catalog/src/authz/admin/bootstrap.rs` (new):** the receipt
  protocol (ADR §5.4).
  - Re-planning is limited to the suffix that has not been reserved.
  - An unresolved reservation stops bootstrap.
  - The projection is republished until it succeeds.
  - `--recover` handles both cases.
  - Principals can be created only for the pilot.
- **`declarative.rs` (new):**
  - break-glass principals;
  - starter grants, using the names from P1;
  - the list of probe principals.
- **`migrate.rs` (new):** ADR §12.
  - proof at admission time, or an approved mapping;
  - a frozen, content-addressed plan;
  - each step checkpointed in the migration receipt;
  - insert the typed tuple, then tombstone the old row;
  - reparenting, and the writer guard on `default`;
  - conditional inverse steps;
  - `--verify` against reconciled state.
- **`cutover.rs` (new):** `authz-cutover --attest-drained`, which writes the
  capability marker after the computed readiness checks pass for the scope.
- **`readiness.rs` (new):**
  - the computed checks and the attestations (ADR §14.4), with severities;
  - the probe re-runs;
  - a per-check ignore flag, which is audited.
- **`crates/arco-api/src/main.rs`:** the subcommands `bootstrap-metastore`,
  `metastore-ledger-repair`, `authz-migrate`, `authz-cutover`,
  `authz-readiness` and `authz-check`.
- **Guide:** `docs/guide/src/reference/catalog-authorization-operations.md`
  (new).

**Acceptance contract**

1. **Intents.** An intent is written before its reservation. A stale intent,
   one whose event does not own the reservation, is deleted.
2. **`recover_pending`.** It handles every case in the ADR §5.3 table.
   - In-band, it stops at an unresolved reservation.
   - The repair command abandons a reservation only while its event is still
     missing.
3. **Bootstrap crashes.** A crash before the reservation, between the
   reservation and the pending marker, between the pending marker and the
   event, and between the event and the latest watermark each resume to
   exactly one set of events and one committed receipt.
4. **Sequence loss.** A collision at event k keeps events before k with
   their original sequences and bytes, and re-plans only k onward.
5. **Projection.** A lost projection response is repaired.
6. **Migration identity.** A grant whose object was renamed into the grant's
   name *after* the grant was admitted is not mapped to that object.
   Ambiguous proof needs a mapping.
7. **Migration steps.**
   - Each step is checked against its own pre-state and checkpointed.
   - A crash between the insert and the tombstone resumes at the tombstone.
   - A concurrent change to the old row stops apply.
   - A concurrent revoke of the typed tuple leaves no access.
8. **`--verify`** fails on any active name-keyed grant, null-parent
   namespace, duplicate tuple, step without a checkpoint, or mapped grant
   without a typed row.
9. **Cutover** refuses to write the marker without the drain attestation and
   passing computed checks.
10. **Readiness** computes every check in ADR §14.4, and consumes the two
    attestations.

**Tests**

- Fault injection at every boundary of the ledger and the bootstrap.
- A pending watermark from a writer that has no intent: repair and abandon.
- Re-planning a suffix.
- The rename-into-name migration case.
- Each interruption and concurrent change in the migration.
- `--verify` cases.
- Cutover refusals.
- Readiness severities.

**Depends on** P1 and P2.

## P4: Principal and grant API, last-admin at the ledger, and transition wiring

**Scope**

- **`crates/arco-catalog/src/authz/admin/grants.rs` and `principals.rs`
  (new):** ADR §6.
  - Addition-only validation.
  - Removals for cleanup.
  - Tuple identity, with every matching row tombstoned on remove.
  - Safe prefix order through intents.
  - The last-admin check on each event's post-state (ADR §5.5).
  - `privileged_self_grant`.
  - Identity binding, with audited rebinding.
  - A `PUT` that never changes lifecycle.
- **Existing governance writers move to intent-then-append.** These are the
  table `SELECT` extension and the UC storage-governance writers.
- **`crates/arco-uc/src/routes/permissions.rs`:**
  - `PATCH`;
  - `GET`, using the legacy-or-typed rule for reads;
  - the extension becomes an alias.
- **`crates/arco-api/src/routes/principals.rs` (new).**
- **Transition wiring (ADR §14.2):**
  - Each guarded consumer runs in `Transition` mode, with its legacy arm, A1
    and the shared checks. The consumers are UC table create, managed Delta
    allocation, native Delta, worker-pull, UC Delta preview, table reads,
    discovery, credentials, usage and event streams.
  - Every route without a guard today runs in `Shadow`.
  - A2 for receipts.
- **Guide:** rewrite the privilege matrix.

**Acceptance contract**

1. **PATCH validation.** One invalid *addition* rejects the whole PATCH.
   Removing an existing inert, disabled, group or inapplicable row succeeds.
2. **Legacy UUIDv7 rows.** Revoking a tuple tombstones them. An add on a
   tuple that has such a row writes nothing.
3. **Last admin.**
   - Concurrent revokes or disables of the last two admins leave exactly one.
   - A multi-change swap that crashes after any committed prefix never
     reaches zero admins.
   - The last revoke or disable returns 409.
4. **Identity binding.** A changed issuer or claim fails admission until it
   is rebound.
5. **Self-grant.** It is audited as `privileged_self_grant`.
6. **Release 1 matrix**, for every guarded consumer:
   - **current-deny, new-allow** through A1, using a typed grant;
   - **new-allow through ownership only**, which stays denied, with
     `would_allow` recorded;
   - **current-allow, new-deny**: legacy `MANAGE` data access, an unresolved
     name-keyed grant, or a missing usage gate. These stay allowed, with
     `would_deny` recorded.
   - the shared checks deny on both arms.
7. **Shadow routes.** Routes without a guard emit `would_deny` and leave
   their responses unchanged.
8. **Both authorities.** It works with legacy and `control/v1`.

**Tests**

- PATCH validation and cleanup.
- Revoking UUID rows.
- Concurrency and the crash-in-prefix case for the last admin.
- Rebinding.
- The release 1 matrix.
- Shadow routes.
- End to end: bootstrap, grant through A1, then a call through a guarded
  consumer.

**Depends on** P1 and P2. The end-to-end tests also need P3.

**Joint release-1 qualification gate (P3 and P4).** Release 1 ships only when
all of these pass together:

- migration writes, followed by projection refresh;
- consumer parity on the release 1 matrix;
- shadow evaluation;
- cutover;
- readiness, on a fixture deployment.

## P5: Admission order on every mutating path

**Scope**

- **`crates/arco-catalog/src/catalog_authority.rs`:**
  - admission inside `execute` and `execute_v2`;
  - authorizer-only constructors;
  - `ExpectedTarget`;
  - `ReplaceTable { expected_id }`;
  - `TransferOwner { expected_id, new_owner }`, with
    `privileged_ownership_escalation`;
  - pre-minted IDs for frozen Iceberg operations;
  - replay admission (ADR §7).
- **`crates/arco-catalog/src/writer.rs`:**
  - a fenced `admit`;
  - re-admission at apply against frozen evidence;
  - writer idempotency records under the lock.
- **Native legacy routes** (`crates/arco-api/src/routes/catalogs.rs:394,695,1011`):
  remove the adapter claims, and replay by ID.
- **`crates/arco-api/src/control_plane_transactions.rs`:** the ADR §1.3
  table.
  - Read-only lookup, then `admit`, then claim and `Prepared` with the
    evidence, then apply with re-admission.
  - `admission_conflict`.
  - Root transactions: pre-claim admission, and the catalog child before the
    orchestration child.
  - 409 `prepared_without_admission_evidence` for work prepared before the
    upgrade.
  - Getters bound to the recorded principal.
- **`crates/arco-api/src/control_plane_transactions/handles.rs`:** admission at
  prepare, frozen into the handle, then catalog participants first at commit,
  with re-admission.
- **gRPC and HTTP transaction routes:** error mapping only.
- **Native and UC DDL routes:** pass the caller, delete the pre-checks, and
  add owner transfer.
- **Native storage governance**
  (`crates/arco-api/src/routes/storage_governance.rs:74`): its direct
  `AuthzDecision::evaluate` moves to the authorizer.
- **Delta (ADR §8.2):**
  - admission reads first, payload reads after;
  - replay lookup before fresh `MODIFY`;
  - incarnation-bound commit records;
  - the uniform 403 for replays of a missing table;
  - worker-pull receipts bound to the principal and the ID;
  - worker-pull resume revokes its intent when the principal is no longer
    admitted. This is new behavior.
- **Iceberg mutations (ADR §8.1):**
  - the operation freeze, with a new ID minted before any write;
  - publication intents for keyed requests;
  - metadata, then pointer, then catalog commit, with a re-check;
  - compensation by name removed;
  - register admission before the payload read;
  - multi-table replay lookup before `MODIFY`.
- **Flow worker:** a service-principal token, with DDL before the data
  write.
- **Mode switch:** mutation consumers move to `Enforce`. The `control/v1`
  restrictions stay.

**Acceptance contract**

1. **No durable effect on denial.** A request denied at fenced admission
   leaves no durable effect. Decision audit records are a separate output
   and are asserted separately.
2. **A target that changes after admission** ends `admission_conflict`, with
   no catalog publication.
3. **Root ordering.** With an orchestration child first, a catalog
   replacement in the gap publishes no child. The catalog child runs first
   and ends `admission_conflict`.
4. **Handles.** A handle whose catalog participant conflicts at commit
   publishes no participant.
5. **Pre-upgrade work.** Prepared work from before the upgrade returns 409
   `prepared_without_admission_evidence`.
6. **Recovery.** Only the recorded principal drives it, and it re-admits.
7. **Replay.**
   - Replay admission is evaluated before fresh authorization.
   - After a revoke or drop, the same principal gets a status-only replay,
     as in the ADR §7.2 table.
   - Another principal gets a conflict.
8. **Iceberg incarnation.**
   - Register publishes under a new catalog ID, not the input metadata's
     UUID.
   - A keyed retry adopts only exact objects.
   - A replacement retry after the pointer write failed succeeds, and the old
     table stays loadable until the commit.
9. **Iceberg ordering.**
   - A denied register performs no payload read.
   - A multi-table replay after a revoke returns a status-only 204 to the
     same principal.
10. **Delta.**
    - A replay of a missing-table commit returns the uniform 403 to anyone
      except the bound principal, who gets status only.
    - A worker-pull resume with a disabled principal revokes the intent.
11. **Owner transfer.** It is fenced, needs an active new owner, and is
    audited as an escalation when the target is oneself.
12. **gRPC parity** for the legacy operations it supports.
13. **Flow worker.** A separate admin, plus a worker granted only
    `CREATE_CATALOG`, on both entry points.
14. **One evaluator.** Nothing outside `arco-catalog::authz` calls
    `AuthzDecision::evaluate`. A CI grep enforces it.

**Tests**

- The no-effect sweep, run separately from the audit-output assertions.
- Races between admission and apply, for the transaction service, roots and
  handles.
- The orchestration-first root.
- Pre-upgrade prepared work.
- The replay status table.
- Iceberg register incarnation, keyed adoption, and the pointer-failure
  retry.
- The register payload counter.
- Multi-table replay after a revoke.
- Delta and worker-pull.
- Owner transfer.
- The gRPC mirror.
- Flow.
- `crates/arco-api/tests/catalog_object_authz.rs`, which comes from #509 at
  `185c8d1a` and is retargeted.

**Depends on** P1 through P4.

## P6: Disclosure and credentials

**Scope**

- **Read paths:** the ancestor-closed rule, field classes and verb classes
  (ADR §10).
  - Native, UC and Iceberg get, HEAD, conditional load and list.
  - Inventory.
  - Lineage reads, with neighbors elided.
  - Getters.
  - Governed discovery: `visible ∧ profile.admits`, identity fields only.
  - Storage roots.
  - Browser domains (ADR §10.4).
- **Early adapter errors and expected-identity failures** go through
  classification.
- **Credentials (ADR §11):**
  - the bound decision;
  - full revalidation before the mint and before delivery, covering the
    permission watermark, identity cut, workspace binding,
    storage-governance watermark, catalog record version and placement;
  - fresh re-mint on replay;
  - read on load, and write only with an explicit signal (recommendation
    (a));
  - Iceberg create with delegation;
  - a TTL cap.
- **Iceberg public API changes,** recorded in `CHANGELOG.md`:
  `IcebergRequestContext` and `CredentialRequest`. Grant IDs for nested
  namespaces are mapped.
- **#510 port at head `838bbf48`:** visibility and authorization run before
  the single pointer GET.
- **Docs:** the engine compatibility guide, the privilege matrix, and the
  release 2 upgrade guide.

**Acceptance contract**

1. **One rule.** Point reads, lists, traversal and governed discovery agree
   with ADR §10.1 and §10.2 on every row of the decision table.
2. **Uniform responses.** They are byte-identical within a verb class. That
   covers POST-based reads and getters, which get 404.
3. **Lineage and inventory** expose only visible items.
4. **Storage fields.** Only `SELECT` or `MODIFY` holders get them.
5. **Browser domains.** `catalog`, `lineage` and `search` need metastore
   `SELECT`. `executions` is unchanged.
6. **Credential revalidation.** A credential mint or re-mint fails when any
   evidence item changes between the mint and delivery. Management never
   yields credentials.
7. **Iceberg write credentials.** An Iceberg load without a write signal
   gets read credentials only.
8. **Unsupported delegation** returns 400 before any write. A provider
   failure after commit leaves the table and allows a fresh-mint retry.
9. **#510.** Authorization, then a single pointer GET, then ETag and 304.
   HEAD is a separate endpoint. The delegation behavior is preserved.

**Tests**

- The decision table, across protocols.
- Byte-identical responses for each class.
- Lineage elision.
- Getters.
- Discovery.
- Storage fields.
- Browser domains.
- Each evidence item changing during a credential mint.
- The write signal.
- Delegation failure and retry.
- #510's ETag tests, retargeted.
- An iceberg-rust round trip with exact grants.
- A timing comparison, which does not gate.

**Depends on** P5.

**Release 2** is P5, P6 and P1b, deployed together, gated per scope
(ADR §14.5).

## How #509, #508, #510 and #481 rebase onto the groundwork

The held branches are not force-pushed. Each phase ports the surviving code,
with attribution. #508 and #509 close with a pointer once P5 and P6 open.
#510 reopens on P6.

### #481 (typed grant matching)

- **Survives:** the typed-match compiler change and its tests.
- **Adapted:** its parent resolution moves to typed authority chains. #481
  rejects an ambiguous bare parent ID. With typed chains, that case cannot
  arise.
- **Stays in P1:** the fix for metastore synthesis, which #481 leaves in UC.

### #509 (native and UC, head `185c8d1a`)

| Component | Fate | Phase |
|---|---|---|
| Requirement constructors and `evaluate` (`185c8d1a:crates/arco-uc/src/catalog_access.rs:194-318`) | **Move** to `arco-catalog::authz::access`, rewritten for the V2 model and the ADR §3.6 table | P1 |
| `resolve_admitted_permissions` (`185c8d1a:crates/arco-uc/src/permissions.rs:88-123`) | **Superseded** by `main`'s `admits_tenant_identity_cut`. Caller eligibility, source freshness and storage-specific checks stay in the authorizer. | P1 |
| Name-keyed securables (`185c8d1a:crates/arco-uc/src/catalog_access.rs:61-110`) | **Replaced** by typed IDs | P1 |
| Client-visible denial reasons (`185c8d1a:crates/arco-uc/src/catalog_access.rs:139-145`) | **Become internal** | P1 |
| `catalog_authz::require` and `table_access` (`185c8d1a:crates/arco-api/src/routes/catalog_authz.rs:26-84`) | **Deleted.** Fenced admission replaces them. | P5 |
| `authorize_catalog_ddl` and `authorize_root_mutations` (`185c8d1a:crates/arco-api/src/routes/transactions.rs:162,211`) | **Deleted.** The transaction service admits before it claims, with catalog children first. | P5 |
| Native and UC DDL guards | **Replaced** | P5 |
| Native storage-governance evaluator (`crates/arco-api/src/routes/storage_governance.rs:74`, already on `main`) | **Converted** to the authorizer, for the grep gate | P5 |
| Browser metastore `SELECT` | **Survives** for `catalog`, `lineage` and `search`. `executions` is unchanged (ADR §10.4). | P6 |
| Lineage guard | **Survives.** Reads gain visibility. | P5, P6 |
| `catalog_object_authz.rs` and `governed_catalog_read.rs` tests | **Survive**, retargeted | P5, P6 |
| Fixture seeding | **Replaced** by bootstrap and grant helpers | P3, P4 |

### #508 (Iceberg, head `cb0fad2c`)

| Component | Fate | Phase |
|---|---|---|
| `IcebergRequestContext.principal` | **Survives**, recorded as a public API change | P5 |
| `permissions` field and the server's copy of admission (`cb0fad2c:crates/arco-api/src/server.rs:445-461`) | **Replaced** by the authorizer handle | P5 |
| `require`, `require_namespace` and `require_table` (`cb0fad2c:crates/arco-iceberg/src/routes/authz.rs:22-88`) | **Replaced.** 403-for-missing becomes the verb split. | P5, P6 |
| Route-to-privilege table | **Survives.** Table routes need the usage gates, or `BROWSE` at catalog level. HEAD is a read under the ancestor-closed rule. Namespace properties need `MANAGE`. | P5, P6 |
| Drop and register-overwrite by name (`cb0fad2c:crates/arco-iceberg/src/routes/tables.rs:951-971,1241-1247`) | **Replaced** by `ExpectedTarget`, `ReplaceTable` and the operation freeze | P5 |
| Rename handler (`cb0fad2c:crates/arco-iceberg/src/routes/catalog.rs:87-110`; cross-namespace 406 at `:96`) | **Survives.** Its check moves into fenced admission, with destination `CREATE_TABLE`. The 406 stays. | P5 |
| Multi-table checks (`cb0fad2c:crates/arco-iceberg/src/routes/catalog.rs:411-433`, already before coordinator replay) | **Survive** as fresh-write checks. The new work is receipt ownership and the replay-first order before them (ADR §8.1). | P5 |
| Create with delegation needs schema `MODIFY` (`cb0fad2c:crates/arco-iceberg/src/routes/tables.rs:250-256`) | **Replaced** by ADR §11 | P6 |
| `CredentialRequest` decision | **Survives**, bound to the operation and fully revalidated | P6 |
| Listing filter | **Moves** into the shared predicate | P6 |
| Test support | **Replaced.** The module-scope test moves. | P5 |

### #510 (Iceberg conditional load, head `838bbf48`, stacked on #508)

- **Port head `838bbf48`**, not `b780cb72`.
- Its `load_table` authorizes first (`838bbf48:crates/arco-iceberg/src/routes/tables.rs:507`).
  It then resolves the effective metadata, including pending metadata,
  through a **single pointer GET** (`:523`). ETag and `If-None-Match` follow,
  and then the 304 (`:565`).
- **HEAD is a separate endpoint** (`:655`).
- **Kept:** that single-GET order and the delegation behavior.
- **Adapted:** only the authorization step. It becomes visibility plus the
  ADR §3.6 load requirement, which must run before the pointer GET. Denials
  carry no validators.

## Follow-on work (outside this groundwork)

- The production tenant identity root, which brings group grants,
  tenant-wide disable, and qualification across several issuers.
- Grant-option delegation.
- Volumes, functions, models and views.
- `control/v1` authority paths for table commits.
- Delegated storage credentials per table.
- A per-catalog option for write credentials on load, if the owner wants it
  (recommendation (a) defers it).
