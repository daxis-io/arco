# Catalog authorization groundwork (2026-11-29)

Status: proposed, revision 7. None of this plan is implemented yet.

The design record is
[ADR-045: Catalog Authorization Enforcement](../adr/adr-045-catalog-authorization-enforcement.md).
References such as "ADR §8.1" or "D5" point to its sections and decisions. The
baseline is `origin/main` at `a56dafab`.

The owner decided every open question: D11 to D14 were settled on 2026-11-29.
Mechanisms the ADR leaves to implementation are listed in its "Deferred to
phase acceptance criteria" section. Each phase below turns the relevant ones
into acceptance tests.

## Goal

Catalog authorization should work the same way on every protocol. It should:

- admit a request before any durable effect;
- be provisionable without hand-written ledger events;
- fail closed.

This closes ADR gaps G1 to G10. The exception is group grants (G5), which wait
for the production tenant identity root.

## Constraints

- **Fail closed.** No global disable, no first-caller admin, and no allow-all
  outside tests.
- **One grant authority.** Grants stay in the metastore ledger. Ownership and
  hierarchy stay in the catalog authority. There is no database.
- **Cloud-agnostic.** Tooling runs as server-binary subcommands. The docs stay
  provider-neutral.
- **Release 1** keeps today's enforcement, plus A2 (ADR §14.2).
  - A1 adds access only for grant-service grants, and only after a scope's
    binding step.
  - Migrated grants stay staged until release 2 (ADR §12.3).
  - Scopes cut over in the stages of ADR §14.3. Those stages are: drain and
    protocol activation, offline bootstrap, eligibility, the marker, the
    binding step, activation, and then release 2.
  - Privileged operations need the durable audit sink.
- **Release 2** enforces everywhere. Its gates are non-waivable (ADR §14.4).

## Dependency order

```text
#481 ──► P1 model library
            │
            ▼
         P1b durable decision-audit sink (release 1: class A write-ahead;
            │                              release 2: class B activation)
            ▼
         P2 formats (readers, and writers behind the marker), owners,
            │  callers, bound receipts; release-0 qualification (D12)
     ┌──────┴───────┐
     ▼              ▼
  P3 ledger slots,   P4 grant + principal API,
  bootstrap,         lineage revoke, last-admin,
  migration,         transition wiring
  cutover,
  readiness
     └──────┬────┘
            ▼  joint release-1 qualification gate ── release 1 = P1, P1b, P2, P3, P4
         P5 admission, fences, roots, handles, Iceberg and Delta mutations,
            │  owner transfer, managed placement, Flow
         P6 disclosure, credentials, Iceberg reads, #510
            ▼  (merged separately)
         release 2 = P5 + P6, deployed together, per-scope gates
```

## Common gates for every phase

- `cargo fmt --check`
- `cargo clippy -p <crate> --all-features --all-targets -- -D warnings`
- `cargo test -p <crate> --all-features`
- `cargo check --workspace --all-features`
- `cargo xtask adr-check`
- `cargo xtask repo-hygiene-check`
- `mdbook build docs/guide`, when the guide changes

Every phase also needs a `CHANGELOG.md` entry for any change to behavior,
format or rollback.

## P1: Model library

**Scope** (all in `crates/arco-catalog/src/authz` unless noted):

- **`securable.rs` (new).** Typed references and chains.
- **`privileges.rs`.**
  - Privilege classes.
  - V2 `implies`: `MANAGE` implies only `BROWSE` and usage (D14).
  - `CREATE_CATALOG` and `CREATE_SCHEMA`.
  - The applicability table, with `BROWSE` limited to the metastore and
    catalogs.
  - `legacy_implies`, kept for the transition.
- **`compiler.rs`.**
  - Typed matching from #481.
  - The typed index.
  - The legacy compile inputs, kept for the legacy arm.
- **`decision.rs`.**
  - The chain rule.
  - Principal admission, including the identity binding.
  - A stale-deny re-read that reruns every check.
- **`visibility.rs` (new).**
  - `browse`, `gates`, `holds`, `visible` and `learn`.
  - Field classes.
  - Verb classes.
  - The classification, where status and public reason are separate.
- **`access.rs` (new).** The ADR §3.6 table, covering:
  - server-managed placement;
  - placement admission;
  - source admission;
  - combined-field updates.
- **`enforce.rs` (new).**
  - `CatalogCaller`, with a server-issued record ID.
  - `AdmissionEvidence`.
  - `CatalogAuthorizer`, with three modes: `Enforce`, `Shadow` and
    `Transition`.
  - The decision record types.
  - It reuses `admits_tenant_identity_cut`
    (`crates/arco-catalog/src/authz/compiler.rs:147-157`).
- **`crates/arco-uc/src/permissions.rs`.** A typed metastore securable that is
  always synthesized.

**Acceptance contract**

1. **The typed-collision fix** applies on both arms.
2. **V2 `implies`.**
   - Management never yields creation, data or storage on a descendant.
   - An owner holds everything on its own object.
   - An inherited `MANAGE` holder cannot create.
   - The exact creation privilege, with usage, can.
3. **Applicability** matches ADR §3.3. A new `BROWSE` grant on a schema or a
   table is rejected with `privilege_not_applicable`. Existing rows of that
   kind can still be removed.
4. **Ancestor closure.** `visible` is ancestor-closed, and list equals get.
5. **Classification** returns a uniform read 404 and a uniform mutation 403.
   The public reason is always generic.
6. **Stale-deny re-read.** It reruns principal admission, visibility and every
   requirement.
7. **Legacy-arm parity** with `main`. A1 counts only typed rows that carry
   provenance.
8. **No behavior change**, except item 1.

**Tests**

- Permission compilation, including #481's cases.
- `crates/arco-catalog/tests/visibility.rs`:
  - a property test for closure, and for list equal to get;
  - the decision table.
- Legacy parity.
- Stale-deny.
- Negative and positive creation tests.

**Depends on** #481.

## P1b: Durable decision-audit sink

This phase is needed by release 1 for class A, and by release 2 for class B.

**Scope.** In `crates/arco-core/src/audit.rs`:

- A fallible, awaitable durable-record path, separate from the
  fire-and-forget `emit` and `emit_checked`
  (`crates/arco-core/src/audit.rs:508-518,567,579`).
- An object-store sink: immutable batches written with `DoesNotExist`, and
  server-issued record IDs.
- Linking between `attempt` and `outcome` records, plus a sweep for outcomes
  that were lost.
- The class A to D policies (ADR §15.3).
- Group commit for class B.
- Retention, defaulting to 400 days.
- The read-back health probe.

The sink is wired in at `crates/arco-api/src/server.rs`.

**Acceptance contract**

1. **Accepted means acknowledged.** A record counts as accepted only after the
   durable put is acknowledged. At-least-once delivery applies only to
   accepted records.
2. **Class A fails closed.** Without an acknowledged `attempt`, the effect does
   not happen, and the response is 503 `audit_unavailable`.
3. **Outcomes.** An `attempt` with no `outcome` reads as `unknown`. The sweep
   completes lost outcomes from durable effects.
4. **Class B** (once activated):
   - a mutation `allow` is accepted **before the mutation's first durable
     effect**, or atomically with its receipt on `control/v1` (ADR §15.3);
   - a missing acknowledgement gives 503 `audit_unavailable`, with no claim,
     `Prepared` record, intent, staged object or mutation written;
   - a mutation `deny` is still returned, counted as lost, and reported as
     degraded.
5. **Classes C and D** are shed under overload, with D shed first. Every drop
   is counted.
6. **Record IDs** are server-issued. The client request ID is used only for
   correlation.
7. **Health** writes and reads back a probe.

**Tests.** Phase acceptance criteria cover:

- **A lost acknowledgement on both audit paths.** This is a highest-value
  check.
  - *Pre-effect path:* an `allow` whose acknowledgement is lost or rejected
    leaves no durable effect.
  - *Atomic `control/v1` path:* a committed receipt always has its audit
    record. A lost CAS response is reconciled as an ambiguous outcome under
    ADR-043, and is never reported as a failure. Delayed sink delivery from
    the authority record still arrives.
- recovery of an acknowledged class A attempt whose effect was interrupted;
- sink outages, for each class;
- crashes with queued decisions;
- adoption after an ambiguous put;
- dedupe;
- restart;
- the probe.

**Depends on** P1.

## P2: Formats, ownership, callers and bound receipts

**Scope**

- **Reader commit.** It covers:
  - V2 records;
  - V3 receipts;
  - the owner column;
  - binding fields in every store (ADR §7);
  - the placement-independent Delta replay index;
  - intents;
  - the format-capability marker.
- **Writer commit.** It adds:
  - `WriteOptions.caller`;
  - an owner on create;
  - bound records;
  - a principal actor;
  - the receipt lifetime;
  - dev creates without a principal, which stay unowned and emit `would_deny`.

  Every new-format write requires the scope's marker. The production activation
  check (ADR §14.3) checks that the marker binds the exact scope and that the
  binary meets its minimum capabilities.
- **Release-0 qualification (D12).** Run the six ADR §14.3 checks with the real
  release-0 binary against post-marker state. Cut release 0 only if it
  qualifies. Otherwise, document the marker as the forward-only boundary.

**Acceptance contract**

1. **Decoding.** Old records decode.
2. **Before the marker,** only old formats are written.
3. **After the marker,** owners are recorded atomically.
4. **Binding.** A replay by a different principal is `idempotency_conflict`.
5. **Writer commit.** It changes no allow or deny decision.
6. **The release-0 decision** is checked in, with its qualification report.
   The [P2 real-process qualification report](../reports/2026-12-07-adr045-release-zero.md)
   records failures for both historical candidates. D12 remains with the owner.

**Tests**

- Decode fixtures.
- Marker gating and the activation check.
- **The real-binary rollback suite**, a highest-value check, covering:
  - read;
  - mutate;
  - replay;
  - projection;
  - migrated tuples and tombstones;
  - revoke.
- Owner per protocol.
- Binding.

**Depends on** P1.

## P3: Ledger slots, bootstrap, migration, cutover and readiness

**Scope**

- **`crates/arco-catalog/src/metastore/ledger.rs`** gets the slot-ownership
  protocol (ADR §5.2):
  - **protocol activation**: an attested drain of old governance writers, and
    the per-scope activation record. Without the record, new-protocol
    reservation and adoption are refused with `ledger_protocol_not_active`;
  - write the intent, then reserve;
  - writers never delete a reservation. This removes the deletes at `:133-181`;
  - recovery of slot `head+1` runs in every governance write and in the repair
    command, whether or not a pending marker exists;
  - adopt in-flight intents;
  - filler repair runs offline, in an activated scope;
  - before the marker, a filler must be backward-readable and replay-neutral;
  - an activation record belongs to one deployment. After a whole-scope
    rollback, re-upgrading needs a fresh drain and a new record.
  - after a collision, re-plan only the suffix.
- **`admin/bootstrap.rs` (new):**
  - the receipt states;
  - projection repeat;
  - `--recover`, including for an unbound recorded principal;
  - `--recover-orphaned-slot` (ADR §5.5), an offline, audited, recovery-only
    transition. It needs a fresh attested drain, a closed scope and an
    explicit forward-only acceptance.
    - It looks up an existing receipt first, and resumes from it under the
      resume contract.
    - On initiation it checks the unresolved-orphan predicate, then persists a
      prepared recovery receipt with its fixed inputs **before** it writes the
      marker.
    - Under that receipt it writes, in order:
      1. a recovery-mode marker that records the reason;
      2. the dedicated filler;
      3. the bootstrap receipt;
      4. the binding of the bootstrap admins.
    - Each boundary resumes as the ADR §5.5 resume table describes.
    - The scope stays closed until the **recovery exit check** passes. That
      check covers the exact marker and filler, a resolved watermark, a
      committed and projected bootstrap, a current binding with a non-empty
      admin set, and ordinary eligibility.
    - The scope then enters stage 5. Full `--verify` stays at the release-2
      gates;
  - the pilot-only rule for creating principals.
- **`admin/declarative.rs` (new):** break-glass principals, starter grants and
  probe principals.
- **`admin/migrate.rs` (new)** implements ADR §12:
  - admission-time proof at the effective admission event, or an approved
    mapping;
  - a frozen plan, checkpointed per step;
  - **staged typed rows only, in release 1**, written after the marker. They
    are inactive on both arms and in the old binary. Lineage is recorded even
    when the typed row already exists;
  - an impact report that separates release-2 additions from removals, and
    approved mappings from inferred ones;
  - principal binding, after the marker;
  - dispositions for unresolved legacy rows and for schema- and table-level
    `BROWSE`;
  - reparenting, plus a guard on `default`;
  - the **release-2 activation step**. It activates staged rows and then
    tombstones legacy rows, in safe prefix order. It runs only after every
    release-1 writer for the scope has drained, with the scope fail-closed
    until the post-activation verify passes;
  - `--verify` against the reconciled state, which recognizes an authorized
    revoke.
- **`admin/cutover.rs` (new):** the stages in ADR §14.3.
  - `--activate-protocol` writes the activation record, after the drain.
  - The marker binds the exact scope, the minimum capabilities and the
    attestation.
  - The **binding step** binds the bootstrap and break-glass admins after the
    marker. It must commit before the grant service, the principal API or A1
    activate.
- **`admin/readiness.rs` (new):**
  - the three categories in ADR §14.4;
  - non-waivable release-2 gates;
  - an attestation bound to digests and a validity window;
  - the `scope_not_ready` fail-closed mode.
- **`crates/arco-api/src/main.rs`** gets the subcommands:
  - `bootstrap-metastore`;
  - `metastore-ledger-repair`;
  - `authz-migrate`;
  - `authz-cutover`;
  - `authz-readiness`;
  - `authz-check`.
- **Guide:** `docs/guide/src/reference/catalog-authorization-operations.md`
  (new).

Every privileged command uses the class A write-ahead from P1b.

**Acceptance contract**

1. **One validated event per slot.**
   - Adopting an in-flight intent produces identical bytes.
   - A paused writer that resumes after filler repair cannot publish.
   - A lost or ambiguous append is resolved by retrying with exact bytes.
   - A crash before the pending marker is recovered.
2. **No reservation deletes,** on any path.
3. **Bootstrap** resumes from every crash point. An unresolved slot stops it.
   A collision re-plans only the suffix.
4. **Migration identity.**
   - A rename into a grant's name after admission does not map.
   - A reactivated row uses its effective admission event.
5. **Release-1 migration access.** It changes no access on either arm, because
   staged rows allow nothing. Release 1 never allows both object X, from
   history, and object Y, the name's current target. The impact report lists
   every change release 2 will make.
6. **Revokes.** A revoke during migration suppresses every representation:
   legacy, staged and typed. That holds both before and after the staged
   rows are inserted. `--verify` then accepts the revoke as reconciled.
6a. **Mixed writers.** In a scope without the activation record, release-1
    bootstrap and the grant service refuse to run. A pre-marker filler
    decodes and replays as no change in the real release-0 binary.
6b. **Orphaned-slot recovery.**
    - With no operator action, an orphaned slot that no compatible filler can
      repair leaves the scope fail-closed.
    - `--recover-orphaned-slot` refuses to run unless:
      - a fresh drain has been attested;
      - the scope is closed;
      - the operator has accepted the forward-only boundary.
    - A restart looks up the recovery receipt first. The orphan predicate is
      checked only on initiation.
    - A resume checks the receipt's scope, its deployment and the exact
      effect expected next. A mismatch stops the run, and the scope stays
      closed.
    - Each of the four boundaries adopts the exact effect and continues, as
      the ADR §5.5 table describes.
    - The scope stays closed until the recovery exit check passes. It then
      enters stage 5, where migration, including reparenting, can run.
    - `--verify` is not part of the recovery exit. It is enforced at the
      release-2 gates.
    - The recovery-mode exception is the only way to publish a marker while
      the slot is unresolved.
6c. **Re-upgrade.** After a whole-scope rollback, the old activation record
    cannot certify a new drain. Re-upgrading needs a fresh drain and a new
    record.
6d. **Activation order.**
    - Before the binding step, the grant service and A1 are inactive.
    - The activation step refuses to run while a release-1 writer still
      serves the scope.
    - The scope is not served until the post-activation verify passes.
7. **`--verify`** fails while any of these remains: an undisposed legacy row,
   an undisposed `BROWSE` row, a null-parent namespace, a duplicate, or a step
   that was never checkpointed. After the release-2 activation step it also
   fails while any staged row is neither active nor explicitly abandoned, or
   while any legacy row is still active.
8. **Cutover.**
   - Stage 1 eligibility does not require the marker.
   - The marker binds the exact scope and the minimum capabilities.
   - Post-marker writes are refused without the marker.
9. **Readiness.**
   - Release-2 gates cannot be waived.
   - A failing scope is served `scope_not_ready`.
   - An attestation expires when its digest or window changes.

**Tests.** Phase acceptance criteria cover:

- **mixed-writer rejection**, a highest-value check;
- **the empty-ledger orphan**: the first slot is reserved but has no intent
  and no event. Tests cover:
  - the fail-closed default;
  - the recovery transition, end to end;
  - a loss at each of its four boundaries, both before and after each
    effect's receipt checkpoint. This includes a loss after the filler is
    written but before the watermark advances, and a partial bootstrap or
    binding batch.

  Run these next to the successful compatible-filler test;
- **an empty metastore ledger with a populated legacy catalog** that still has
  a null-parent namespace. Run it alongside the four crash-boundary tests.
  - Recovery passes its exit check and enters stage 5.
  - Reparenting then runs in stage 5.
  - The scope serves nothing while recovery is incomplete.
  - The ordinary release-2 `--verify` gates are still enforced;
- **recovery rejections**:
  - a recovery receipt whose deployment or expected event has changed;
  - a slot that a compatible filler could repair;
  - an existing event or intent;
  - a missing current drain, closed-scope fence, forward-only approval or
    audit acknowledgement;
- **a fresh drain after rollback and re-upgrade**: an activation record from
  the earlier deployment is rejected;
- **revocation during staged migration**: a revoke while rows are staged
  suppresses every representation, and the staged row never activates;
- **a revoke during migration**, both before and after staged insertion, a
  highest-value check;
- the binding-step order;
- activation with a release-1 writer still live, which must be refused;
- a pre-marker filler, read by the real release-0 binary;
- an in-flight intent;
- repair racing a reserved writer;
- an old writer resuming after repair;
- every bootstrap crash point;
- the rename-into-name migration case;
- a revoke between the insert and retirement steps;
- verify after cleanup;
- the cutover order;
- readiness waivability.

**Depends on** P1, P1b and P2.

## P4: Principal and grant API, lineage revoke, last-admin and transition wiring

**Scope**

- **`admin/grants.rs` and `admin/principals.rs` (new),** implementing ADR §6:
  - validation applies to additions only;
  - removals always work, including legacy cleanup by grant ID;
  - a revoke tombstones the tuple's whole lineage before it reports success;
  - safe prefix order, through the slot protocol;
  - the last-admin invariant, with the admin set counting only principals
    bound to the current configuration;
  - `privileged_self_grant`;
  - binding and rebinding.
- **Existing governance writers** move onto the slot protocol: the table
  `SELECT` extension and the UC storage-governance writers.
- **`crates/arco-uc/src/routes/permissions.rs`:** `PATCH`, and a `GET` that
  covers both legacy and typed rows. The extension becomes an alias.
- **`crates/arco-api/src/routes/principals.rs` (new).**
- **Transition wiring** (ADR §14.2):
  - guarded consumers run in `Transition` mode;
  - every other route runs in `Shadow`;
  - A2 is wired.
- **Guide:** the privilege-matrix rewrite.

Every privileged route uses the class A write-ahead.

**Acceptance contract**

1. **PATCH validation.** An invalid addition rejects the whole PATCH. Cleanup
   removals succeed.
2. **Revokes.** A revoke immediately suppresses typed rows, UUIDv7 extension
   rows, and linked legacy rows on both arms.
3. **The last admin survives:**
   - concurrent revokes and disables;
   - a crash at any prefix;
   - a configuration rebinding. A rebinding that would leave no admin is
     refused.
4. **Bindings.** A changed issuer or claim fails admission.
5. **Self-grants** are audited as `privileged_self_grant`.
6. **The release-1 matrix** holds for every guarded consumer:
   - current deny, new allow through A1, which covers grant-service grants
     only, after the binding step. A staged migration row never allows;
   - an allow that only ownership would give stays denied, with `would_allow`;
   - current allow, new deny stays allowed, with `would_deny`. This covers
     legacy `MANAGE` data, unresolved name rows, table `BROWSE` and missing
     usage;
   - common checks deny on both arms.
7. **Shadow routes** are unchanged and emit `would_deny`.
8. **Authority coverage.** It works on both the legacy and `control/v1`
   authorities.

**Tests**

- PATCH validation.
- Lineage revoke while both representations exist.
- Last-admin concurrency and crash prefixes.
- Rebinding.
- The release-1 matrix.
- End to end through A1.

**Depends on** P1, P1b and P2. The end-to-end tests also need P3.

**Joint release-1 qualification gate (P3 + P4).** Release 1 ships only after
all of these pass on a fixture deployment:

- staged migration rows and the impact report;
- lineage revoke;
- consumer parity;
- shadow evaluation;
- the cutover stages, including protocol activation and the binding step;
- mixed-writer rejection;
- readiness;
- class A audit.

## P5: Admission order on every mutating path

**Scope**

- **`crates/arco-catalog/src/catalog_authority.rs`:**
  - admission in `execute` and `execute_v2`;
  - `ExpectedTarget`, `ReplaceTable`, and `TransferOwner` (which emits
    `privileged_ownership_escalation`);
  - pre-minted IDs for frozen Iceberg operations;
  - replay admission;
  - receipts atomic with the commit.
- **`crates/arco-catalog/src/writer.rs`:**
  - a fenced `admit`;
  - the three apply kinds from ADR §1.3: fresh-unchanged, fresh-moved with a
    fresh cut, and finalize-only recovery;
  - writer idempotency records written under the lock.
- **Native legacy routes:** remove the adapter claims, and replay by ID.
- **`crates/arco-api/src/control_plane_transactions.rs`:**
  - transaction-service ordering;
  - roots run the catalog child first, under the explicit root fence;
  - the terminal statuses `committed`, `admission_conflict` and
    `partially_applied`. A root whose catalog child is visible is never
    aborted (`:327-334`);
  - the getters are bound;
  - work prepared before the upgrade gets 409.
- **`crates/arco-api/src/control_plane_transactions/handles.rs`:**
  - at most one catalog participant per handle, enforced with
    `handle_catalog_participant_limit`;
  - admission at prepare;
  - the catalog participant runs first;
  - `partially_applied` recovery.
- **Native and UC DDL routes:**
  - the caller is passed through;
  - owner transfer;
  - **server-managed placement creation.** The caller gives no location. The
    server derives placement from the managed root and returns the bound
    location.
- **Native storage governance** (`crates/arco-api/src/routes/storage_governance.rs:74`)
  moves to the authorizer.
- **Delta** (ADR §8.2):
  - admission reads come before payload reads;
  - the replay lookup uses the placement-independent index;
  - immutable replay is read-only;
  - finalization is a separately authorized recovery. That splits today's
    `replay_committed` (`crates/arco-delta/src/coordinator.rs:386-399`);
  - UC preview has no caller-bound replay;
  - worker-pull mismatches are admission failures;
  - a worker-pull resume revokes its intent when the principal or the
    incarnation fails its check.
- **Iceberg** (ADR §8.1):
  - register follows its five steps: authorize the source, read it, validate
    it, freeze the publication, then publish;
  - publication intents for keyed requests;
  - metadata, then the pointer, then the catalog commit;
  - a keyed retry runs replay lookup before the expected-target check, so the
    atomic receipt proves a lost commit;
  - multi-table looks up its replay record before checking `MODIFY`;
  - compensation by name is removed.
- **Flow worker** (`crates/arco-api/src/bin/arco_flow_worker.rs`):
  - a service-principal token;
  - managed-placement creation, replacing the custom location at `:339-349`;
  - data written only under the returned location;
  - DDL runs before data.
- **Modes:** mutation consumers switch to `Enforce`. The `control/v1`
  restrictions stay.

**Acceptance contract**

1. **No durable effect on denial.** Audit records are a separate output.
2. **Fresh apply.**
   - On an unchanged target, it applies under the admitted cut.
   - On a moved snapshot, it re-admits on a fresh cut, or ends
     `admission_conflict`.
   - Recovery only finalizes an exact durable effect.
3. **Roots.**
   - With orchestration listed first and a catalog conflict, no child is
     published.
   - An orchestration failure after a visible catalog child is
     `partially_applied`, and recovery completes the root.
4. **Handles.**
   - A handle with two catalog participants is rejected before any
     publication. The count includes catalog children nested in roots.
   - The apply-race test runs on a one-catalog handle, and its conflict
     publishes nothing.
5. **Replay.**
   - Replay admission comes before fresh authorization.
   - A mismatch never discloses status.
   - Status-only replies follow ADR §7.3.
6. **Iceberg register.**
   - The source is authorized before it is read.
   - Publication uses a new ID.
   - A keyed retry after a lost post-commit response replays the commit.
   - A pre-commit pointer failure is retried successfully.
7. **Iceberg multi-table.** A replay after a revoke returns a status-only 204.
8. **Delta.**
   - Immutable replay writes nothing.
   - Finalization requires fresh `MODIFY` with usage, or maintenance.
   - Replay works after the placement is gone.
   - A worker-pull mismatch is a conflict or the uniform 403.
9. **Owner transfer** is fenced and audited. A transfer to oneself counts as
   an escalation.
10. **Flow.**
    - A worker granted only `CREATE_CATALOG` completes through
      managed placement and owner-derived `MODIFY`.
    - Native and UC creation both return the same approved placement that the
      data writes later use.
    - A separate admin bootstraps.
    - Both entry points work.
11. **The evaluator grep gate** passes.
12. **Class B audit acknowledgement before the first effect.** On every
    mutating path, a failed `allow` acknowledgement gives 503 with no durable
    effect: no claim, `Prepared` record, intent, staged object, pointer or
    mutation. This is a highest-value check.

**Tests.** Phase acceptance criteria cover:

- two catalog participants in one handle, rejected before publication;
- **an Iceberg response lost after the catalog commit**, a highest-value
  check;
- **a lost audit acknowledgement on both paths**, a highest-value check:
  - on the pre-effect path, nothing is written;
  - on the atomic `control/v1` path, the receipt and audit record commit
    together, and a lost commit response is reconciled as ambiguous, never
    as a failure;
- a pre-commit pointer failure;
- a register source read before admission;
- Delta finalization after a revoke;
- a worker binding mismatch;
- the Flow least-privilege run;
- a gRPC mirror;
- `crates/arco-api/tests/catalog_object_authz.rs`, taken from #509 at
  `185c8d1a`.

**Depends on** P1 to P4.

## P6: Disclosure and credentials

**Scope**

- **Read paths follow ADR §10**, covering:
  - native, UC and Iceberg reads;
  - inventory;
  - lineage, with neighbors elided;
  - getters;
  - governed discovery;
  - storage roots;
  - browser domains.
- **Credentials follow ADR §11:**
  - **`gates(c, table)` is an independent conjunct on every mint and re-mint;**
  - the bound decision is revalidated in full before mint and again before
    delivery;
  - replay re-mints fresh credentials;
  - an Iceberg load gets read credentials, and write credentials need an
    explicit signal (D11);
  - Iceberg create with delegation;
  - a TTL cap.
- **Iceberg public API changes** go in `CHANGELOG.md`.
- **The #510 port** at head `838bbf48`.
- **Docs.**

**Acceptance contract**

1. **One rule.** Point reads, lists, traversal and discovery agree on every
   decision-table row.
2. **Uniform responses** are byte-identical within a verb class. The public
   reason is generic.
3. **Lineage and inventory** expose only visible objects.
4. **Storage fields** go only to holders of `SELECT` or `MODIFY`.
5. **Browser domains.**
   - `catalog`, `lineage` and `search` need metastore `SELECT`.
   - `executions` is unchanged.
6. **Minting without usage.** A caller holding `BROWSE` and `SELECT` but no
   `USE_SCHEMA` is denied at mint and at re-mint.
7. **Evidence changes.** Any change in the evidence between mint and delivery
   denies the credential.
8. **Iceberg loads.** A load without a write signal gets read credentials only.
9. **#510.** Authorization runs first, then a single pointer GET, then the
   ETag check and 304. HEAD stays a separate endpoint.

**Tests**

- The decision table.
- Byte-identical responses.
- Lineage elision.
- `BROWSE` plus `SELECT` without usage at mint.
- Evidence changes during minting.
- The write signal.
- #510's ETag tests.
- An iceberg-rust round trip.

**Depends on** P5. Release 2 is P5 plus P6, deployed together.

## How #509, #508, #510 and #481 rebase onto the groundwork

The held branches are not force-pushed. Each phase ports the code that
survives, with attribution. #508 and #509 close with a pointer once P5 and P6
open. #510 reopens on top of P6.

### #481 (typed grant matching)

- **Survives:** typed matching, and its tests.
- **Adapted:** parent resolution now runs over typed authority chains, so an
  ambiguous bare parent ID cannot arise.
- **P1 keeps:** the metastore synthesis fix.

### #509 (native and UC, head `185c8d1a`)

| Component | Fate | Phase |
|---|---|---|
| Requirement constructors and `evaluate` (`185c8d1a:crates/arco-uc/src/catalog_access.rs:194-318`) | **Move** to `arco-catalog::authz::access`, rewritten for V2 and ADR §3.6 | P1 |
| `resolve_admitted_permissions` (`185c8d1a:crates/arco-uc/src/permissions.rs:88-123`) | **Superseded** by `admits_tenant_identity_cut` on `main` | P1 |
| Name-keyed securables (`185c8d1a:crates/arco-uc/src/catalog_access.rs:61-110`) | **Replaced** | P1 |
| Client-visible denial reasons (`185c8d1a:crates/arco-uc/src/catalog_access.rs:139-145`) | **Become internal** | P1 |
| `catalog_authz::require` and `table_access` (`185c8d1a:crates/arco-api/src/routes/catalog_authz.rs:26-84`) | **Deleted** | P5 |
| `authorize_catalog_ddl` and `authorize_root_mutations` (`185c8d1a:crates/arco-api/src/routes/transactions.rs:162,211`) | **Deleted** | P5 |
| Native and UC DDL guards | **Replaced** | P5 |
| Native storage-governance evaluator (`crates/arco-api/src/routes/storage_governance.rs:74`) | **Converted** | P5 |
| Browser metastore `SELECT` | **Survives** for `catalog`, `lineage` and `search` | P6 |
| Lineage guard | **Survives** | P5, P6 |
| `catalog_object_authz.rs` and `governed_catalog_read.rs` tests | **Survive**, retargeted | P5, P6 |
| Fixture seeding | **Replaced** by bootstrap and grant helpers | P3, P4 |

### #508 (Iceberg, head `cb0fad2c`)

| Component | Fate | Phase |
|---|---|---|
| `IcebergRequestContext.principal` | **Survives** | P5 |
| The `permissions` field, and the server's copy of admission (`cb0fad2c:crates/arco-api/src/server.rs:445-461`) | **Replaced** | P5 |
| `require`, `require_namespace` and `require_table` (`cb0fad2c:crates/arco-iceberg/src/routes/authz.rs:22-88`) | **Replaced** | P5, P6 |
| The route-to-privilege table | **Survives**, adjusted: gates or catalog `BROWSE` for reads, `MANAGE` for namespace properties | P5, P6 |
| Drop and register-overwrite by name (`cb0fad2c:crates/arco-iceberg/src/routes/tables.rs:951-971,1241-1247`) | **Replaced** by the operation freeze and the register order | P5 |
| Rename handler (`cb0fad2c:crates/arco-iceberg/src/routes/catalog.rs:87-110`; the 406 at `:96`) | **Survives**, moved into fenced admission | P5 |
| Multi-table checks (`cb0fad2c:crates/arco-iceberg/src/routes/catalog.rs:411-433`) | **Survive** as fresh-write checks, after the replay lookup | P5 |
| Create with delegation requiring `MODIFY` (`cb0fad2c:crates/arco-iceberg/src/routes/tables.rs:250-256`) | **Replaced** by ADR §11 | P6 |
| `CredentialRequest` decision | **Survives**, with an independent gates check | P6 |
| Listing filter | **Moves** into the shared rule | P6 |
| Test support | **Replaced** | P5 |

### #510 (Iceberg conditional load, head `838bbf48`, stacked on #508)

- **Port head `838bbf48`.** `load_table` authorizes first
  (`838bbf48:crates/arco-iceberg/src/routes/tables.rs:507`). It then makes a
  single pointer GET for the effective metadata (`:523`), then checks the ETag
  and `If-None-Match`, then returns 304 (`:565`).
- **HEAD stays a separate endpoint** (`:655`).
- **Keep** that order and the delegation behavior.
- **Adapt only the authorization step:** visibility, plus the load requirement,
  before the GET.

## Follow-on work (outside this groundwork)

- The tenant identity root, which brings group grants, tenant-wide disable and
  qualification across multiple issuers.
- Grant-option delegation.
- More securables: volumes, functions, models and views.
- `control/v1` table-commit paths.
- Delegated per-table credentials.
- Partial progress across several catalog participants in one handle.
- A per-catalog write-on-load opt-in. D11 defers this.
