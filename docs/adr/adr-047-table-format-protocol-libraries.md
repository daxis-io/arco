# ADR-047: Upstream Libraries for Table-Format Protocols

## Status

Proposed

Records the owner's decisions of 2026-12-05 and 2026-12-06. This ADR does not
authorize a cutover before the gates below pass.

### Related ADRs

- [ADR-029][adr-029] preserves Iceberg multi-table atomicity.
- [ADR-030][adr-030] defines the Delta storage and no-listing contract.
- [ADR-036][adr-036] keeps query execution outside Arco.
- [ADR-043][adr-043] defines the object-storage state authority.
- [ADR-045][adr-045] defines catalog authorization and replay.

## Context

At Arco main `3400e18d`, the Iceberg crate has about 13,000 non-test lines
covering REST, metadata and the Arco machinery behind them. That is the size
of the crate, not a deletion estimate. Arco also encodes Delta actions and
replays Delta logs itself. The iceberg-rust crates are only used by the Rust
REST integration-test client. Lakekeeper, `deltalake-core` and `delta_kernel`
are not production dependencies. [Iceberg test dependencies][iceberg-test],
[Delta action writer][delta-writer], [Delta replay][delta-replay].

The Iceberg source review found defects in the current path.

- The spec's `add-spec` action is serialized as `add-partition-spec`, so
  conforming partition-evolution requests fail to decode.
  [Arco update enum][arco-updates], [REST spec fixture][iceberg-wire].
- Commits read and reserialize metadata through a partial model. They can
  drop statistics, identifier field IDs, field docs, snapshot-ref retention
  and v3 fields such as `next-row-id`. [Metadata model][arco-metadata],
  [Commit read][metadata-read], [Commit write][metadata-write].
- The pinned upstream `TableUpdate` has 23 variants. Arco has 15. Eight
  variants are absent, and `add-spec` is present under the wrong name.
  The `assert-create` requirement is also missing.
  [Arco requirements and updates][arco-updates],
  [iceberg-rust requirements and updates][upstream-updates].
- Create copies the supplied schema without reassigning field IDs and
  initializes `last-partition-id` to zero even for a supplied partition spec.
  [Create metadata][arco-create].

## Decision

Use upstream libraries for the Iceberg and Delta protocols and their format
implementations. Arco remains the sole commit authority.

- **Iceberg.** iceberg-rust owns the metadata model, serialization,
  requirements and updates. Lakekeeper is the target for the REST protocol.
  Arco owns the authoritative catalog and metadata-pointer publication,
  including atomic multi-table visibility under [ADR-029][adr-029].
- **Delta.** Adopt `deltalake-core` and Delta Kernel for the Delta format,
  with DataFusion off per [ADR-036][adr-036]. Kernel owns snapshot semantics
  and builds the actions for new writes. An upstream engine codec writes the
  bytes to staging. Arco owns no Delta codec. Its coordinator owns version
  reservation, create-only log publication, finalization and recovery.
  [Kernel action assembly][kernel-actions], [Engine JSON interface][kernel-json].

For both formats, Arco owns ordering, conditional publication, crash
recovery, idempotency receipts and caller-bound replay where applicable. It
also owns [ADR-045][adr-045] authorization (admission order, visibility,
format markers, grants and owners), tenant and workspace isolation, storage
placement and location governance, and the object-storage state kernel.
Libraries do not get a separate grant store, replay authority or writer.

## Decisions

The owner decided on 2026-12-05 to make exactly two final fixes to Arco's
hand-written Iceberg protocol code. Preserve unmodeled table-metadata fields
on commit and accept `add-spec`. Both are being made in a separate PR and
marked throwaway. Then freeze hand-written Iceberg protocol development.
Missing update actions, `assert-create`, staged create, field-ID reassignment
and other gaps keep today's behavior until iceberg-rust replaces the relevant
code. Unsupported requests keep their current rejection.

ADR-045 authorization enforcement on the Iceberg surface is security work
and proceeds through the freeze. Hold the ETag work in [#510][pr-510].

On 2026-12-06, after the Rust 1.88 probes, the owner made two further decisions.

1. **Adopt the iceberg-rust metadata layer now.** Pin the published crates.io
   versions of `iceberg`, `iceberg-property-macro` and `iceberg-catalog-rest`
   to `0.11.0`. Vendor those releases through `[patch.crates-io]` with only
   `rust-version` lowered from `1.95` to `1.88` in their manifests. Keep all
   source unchanged. Remove the overrides and vendored copies when Arco's
   Rust 1.95 upgrade lands, and use the registry releases directly. Start
   I1–I3 now, without waiting for Phase 0 or Lakekeeper. The resolved Arco
   graph must build on the pinned toolchain and pass `deny.toml` before merge.
2. **Ship both interim fixes anyway.** Preserve unmodeled metadata fields on
   commit and accept `add-spec` in the separate throwaway PR. Keep that
   protection until I2 lands and replaces both paths.

## Target architecture

**Iceberg.** First put iceberg-rust inside Arco's existing REST layer. Use
`TableRequirement::check`, `TableUpdate::apply` and `TableMetadataBuilder` to
compute proposed metadata inside Arco's commit path. Both Iceberg reviews
require this step. The target after the spike is Lakekeeper's REST layer
over an Arco catalog backend and authorizer. Route requests into the same
authority and publish through the same state kernel. Arco's backend must
resolve the effective committed pointer and apply Arco's placement,
visibility and credential rules. In a no-go, retain Arco's REST layer with
iceberg-rust underneath it. [iceberg-rust catalog APIs][upstream-updates],
[Lakekeeper extension points][lakekeeper-extension].

The metadata adapter does not pass Arrow or Parquet types across the
boundary. Iceberg's Arrow and Parquet 58 can temporarily coexist with
Arco's 54. Retire the 54/58 split with the Arrow upgrade by aligning Arco
and the upstream Iceberg dependency on one Arrow/Parquet line. Phase 0
targets the line that the then-current iceberg-rust release uses (58 for
0.11.0), unless Iceberg has moved up by then.
That is separate from retiring the manifest overrides at Rust 1.95.

**Delta.** Give Kernel a root- and version-bound view of coordinator-finalized
log objects verified against their recorded digests. A version pin alone does
not prevent Kernel from listing. The adapter must constrain discovery to the
verified log view, preserving [ADR-030][adr-030]'s no-listing rule (Context
item 5 and Mode A). The coordinator publishes the exact action bytes for the
admitted attempt. A retry neither re-encodes staged bytes nor advances the
attempted version on its own.
[Finalized log digests][delta-digests],
[Kernel log discovery][kernel-log-discovery],
[Kernel action assembly][kernel-actions].

## Known blockers

- The published iceberg-rust 0.11.0 manifests declare Rust 1.95. The probes
  below show the metadata and REST client crates compiling on 1.88 with the
  manifest-only override and compatible dependency resolution. That removes
  the Rust and Arrow uplift as prerequisites for I1–I3. The integration still
  needs an Arco build and dependency-policy checks.
  [Iceberg 0.11 manifest][iceberg-011].
- Iceberg 0.8.0 builds on 1.88, but `deny.toml` confines its `opendal` and
  `reqsign` chain to tests. It resolves `quick-xml` below 0.41, affected by
  RUSTSEC-2026-0194 and RUSTSEC-2026-0195. Iceberg-rust 0.9 moved OpenDAL to
  a separate storage crate. Upgrading the core and REST client to 0.9 or
  later drops that `opendal`, `reqsign` and `quick-xml` below 0.41 chain
  from Arco's lockfile.
  Verify the resolved lockfile before retiring the test-only exceptions.
  [Arco toolchain][arco-rust], [Iceberg 0.8 manifest][iceberg-08],
  [Iceberg 0.9 core manifest][iceberg-09], [Arco test-only bans][arco-bans].
- Phase 0 still gates production Delta Kernel and Lakekeeper. [#565][pr-565]
  landed Rust 1.95. At `994001fe` Arco still uses Arrow/Parquet 54.3.1 and
  patched `object_store` 0.11.2. The next Delta platform PR must move these
  to the 60.2.0 and 0.14.2 lines tested below and qualify them for production.
  Re-check the vendored `arrow-data` and `object_store` security patches,
  and the `thrift-0.17.1` backport for GHSA-2f9f-gq7v-9h6m with the
  Parquet upgrade. Verify that the fixes and provider behavior carry over.
  [Dependency versions][arco-deps], [Vendor patches][arco-patches].
- The isolated D1 test pins the official delta-io crates `delta_kernel` and
  `delta_kernel_default_engine` at exactly 0.30.1. Both crates.io archives
  come from [the same upstream commit][d1-release] and declare Rust 1.88.
  On Arco's Rust 1.95 the engine uses Arrow/Parquet 60.2.0 and
  `object_store` 0.14.2. The lock resolves `quick-xml` 0.41.0 and the
  test graph contains one Kernel implementation and no DataFusion.
- Full delta-rs has a different dependency tree. The inspected
  [development manifest][delta-d1-deps] aliases the Kernel and engine to
  the distinct `buoyant_kernel` and `buoyant_kernel_engine` fork on the
  0.30.x line. Published [`deltalake-core` 1.1.5][delta-core-release]
  selects the 0.28.x fork, Arrow 59 and `object_store` 0.13.2.
  Before introducing full delta-rs, qualify its resolved graph against
  the single upstream Kernel requirement.
- The inspected Lakekeeper revision needs axum 0.8 and
  `--cfg tracing_unstable`. Its crates are not on crates.io. Its workspace
  relies on three git forks (iceberg-rust, Azure SDK and SQLx, the last for
  optional Postgres). This conflicts with Arco's `unknown-git = "deny"`
  policy. [Lakekeeper manifest][lakekeeper-cargo],
  [Build guard][lakekeeper-build], [Arco source policy][arco-deny].
- Lakekeeper's Azure SDK fork pulls in `quick-xml` 0.40.1, which hits the
  same bans. Lakekeeper also re-exports its forked `iceberg` 0.10.1. Its
  types are distinct from registry `iceberg` types, even at the same version.
  [Locked Azure SDK dependency][lakekeeper-azure],
  [Locked Iceberg fork][lakekeeper-iceberg], [Lakekeeper exports][lakekeeper-exports].
- Lakekeeper's `CatalogStore` has 143 methods and assumes interactive
  transactions. An Arco backend must map supported operations to real
  object-storage guarantees. It must not simulate a transaction by
  independently publishing each table. [Lakekeeper backend][lakekeeper-backend].
- Lakekeeper runs replay lookup alongside authorization and checks the
  authorization result before returning a replay. ADR-045 sections 1.2 and 7
  require principal admission, then bound replay admission, then fresh
  authorization and a fenced decision before any durable effect. The
  existing backend and authorizer traits cannot impose that order. Any
  required handler change needs an upstream seam, not a local fork.
  [Lakekeeper commit handler][lakekeeper-commit], [ADR-045][adr-045].

## Phased plan

Land [PR #540][pr-540] before merging any phase other than I1, which changes
no runtime behavior. Every phase, including the platform uplift and the
Delta phases, must pass the PyIceberg, Spark and Trino suite. For Delta changes, also run the `read_native_delta_snapshot.py`
interop fixture and the `delta_engine_smoke` API harness. These are a
regression floor alongside the format and authority checks in each phase.
[Python Delta fixture][delta-python-check], [Delta smoke harness][delta-smoke-check].

Start I1–I3 in order without waiting for Phase 0. Phase 0 remains a
prerequisite for production Delta adoption (D1–D3) and the Lakekeeper spike
and cutover (I4–I5). D1 can qualify the verified view in a separate Cargo
workspace while the platform PR is pending.

- **Phase 0 — Platform uplift.** Adopt Rust 1.95 and the compatible
  Arrow/Parquet and `object_store` versions above. Re-review the security
  patches and qualify provider behavior. Move to axum 0.8 if Lakekeeper
  remains the REST target.
- **I1 — Metadata compatibility.** Adopt the 0.11.0 pin with the manifest-only
  override while Arco is on Rust 1.88, and move the Rust REST integration-test
  client to the same pin. Qualify the dependency resolution on Arco's pinned
  toolchain and run its dependency-policy checks. Prove that iceberg-rust parses every
  metadata shape Arco has written, covering create, register, commit,
  takeover and multi-table histories. Include old empty spec/order arrays
  and partition-ID cases. Round-trip metadata with field docs, identifier
  fields, statistics, ref retention and v3 fields.
- **I2 — Commit metadata.** Move single- and multi-table commits to
  `check` / `apply` / `build`. Land [#534][pr-534] before I2. Keep Arco's
  authority, recovery-sensitive filenames and guardrails for location changes,
  reserved `arco.` properties and effective storage properties. Check GC and
  reconciler parity when the builder trims the metadata log. Prove files that
  retention or recovery still need remain reachable before switching writers.
  [Builder log trimming][metadata-builder-trim], [GC keep-list][arco-gc],
  [Reconciler history walk][arco-reconciler].
- **I3 — Create and register.** Use `from_table_creation` for new metadata on
  ordinary create. Use `assert-create` where absence is required. Register
  through the same library metadata and requirement layer without reassigning
  IDs in existing metadata. Keep source and placement admission. Delete the
  replaced local types. Keep staged create rejected until ADR-045 defines its
  admission, publication and replay contract. Section 7.2 gives single-table
  commits no caller-bound replay. Neither I3 nor I5 enables staged create by
  virtue of library or router support alone.
  [Current staged-create rejection][arco-staged-create], [ADR-045][adr-045].
- **I4 — Lakekeeper spike.** Time-box to two to three weeks. Start with
  config, list and load for one scope, then exercise single- and multi-table
  publication and replay. Proceed only if all conditions hold.

  1. ADR-045 admission and replay order can be enforced without forking
     Lakekeeper's handlers, or upstream accepts a seam for it. The seam must
     be usable before cutover.
  2. Arco can consume the crates without git forks while retaining its
     source policy. Lakekeeper and Arco must use the same iceberg-rust
     package and version from crates.io so I1–I3 carry into I5.
  3. Unimplemented backend methods can safely return HTTP 501 without
     weakening a supported operation or advertising unsupported capabilities.
  4. ADR-029 multi-table atomicity holds, including effective-pointer
     visibility and retry after a lost response. Per-table publication is
     not an atomicity substitute.
  5. Arco's scope-bound format-capability markers are enforced at admission
     and publication.
  6. Lakekeeper's grant and role APIs are disabled or routed through
     ADR-045. They do not manage separate authorization state.

- **I5 — REST cutover, only if I4 passes.** Move scopes to Lakekeeper's
  router with one writer per scope. Prove parity for client configuration,
  filtered discovery, conditional loads and credential vending. Retire
  Arco's replaced handlers after parity. Roll back only where the old
  reader and writer are qualified for the persisted formats.
- **D1 — Qualify Kernel over the finalized log view.** Kernel determines
  snapshot version, protocol, schema and active files. Test those results
  against the fixture history. Record differences from legacy replay as
  diagnostics. Agreement with legacy replay is never a cutover requirement.
  Arco must independently enforce root, version, digest, byte, path, feature
  and disclosure bounds. Reject missing or changed objects and exclude
  unfinalized objects from discovery. A converted path fails closed on
  unsupported history or a Kernel error, without legacy replay.
  The [isolated Rust test][delta-d1-test] builds Kernel snapshots from the
  same coordinator-pinned objects consumed by governed reads. It replays a
  delta-rs-generated removal and excludes the next valid removal until
  finalized. Each log read consumes the remaining prefix byte budget.
  Production still admits only its append-only read profile and runs its
  existing replay.

  Supply the private in-memory store to the engine itself. Its JSON handler
  reads directly from that store. The storage and Parquet handlers can also
  fetch presigned URLs via HTTP. This qualification uses a fixed `memory:///`
  root, copies only numbered JSON commits and stops at scan metadata. Data
  paths are outputs. The test never sends them to a file reader. Checkpoints,
  sidecars and data-file execution remain outside this cutover gate. D2
  must qualify any additional I/O path against the same authorization,
  digest and aggregate byte bounds before admitting it.
  [Engine construction][d1-engine], [JSON reads][d1-json],
  [Storage reads][d1-storage], [Parquet reads][d1-parquet].

  The [D1 workflow][d1-workflow] runs this suite when its inputs change.
  To reproduce it from the root, run

  ```sh
  cargo shared test --locked --manifest-path experiments/delta-kernel-read/Cargo.toml --test finalized_snapshot
  ```

- **D2 — Reader cutover.** Replace Arco's reader and local schema and protocol
  decoding. Keep the finalized-version, digest, path, limit and disclosure
  checks and the Python delta-rs interoperability fixture.
- **D3 — Writer cutover.** Migrate Arco-owned writers to Kernel-built
  actions one at a time. First persist the exact staged action bytes with
  the worker-pull intent before publication. Recovery must reuse those bytes,
  not re-encode the `add` action as it does today before byte comparison.
  Keep in-flight staged bytes, receipt compatibility and recovery through
  the coordinator. [Current worker-pull byte comparison][delta-writer].

Delta checkpoint publication, retention changes and new table features
are deferred. Adopting a parser or builder does not enable a feature.

## What does not change

The ADR-045 rollout phases and guarantees carry over unchanged. The
format-capability groundwork in [#531][pr-531] is merged. The writer work
in [#534][pr-534] and the authorization hardening work are in flight.
Keep marker gates, caller and owner binding, frozen admission evidence,
visibility, durable audit and replay and recovery semantics at the authority
boundary. Move protocol adapter calls as needed without narrowing those
guarantees or adding a receipt contract where ADR-045 does not have one.
This decision does not enable metadata commits on the `control/v1` Iceberg
pilot. [Current engine compatibility limits][engine-limits].

ADR-030, ADR-036 and ADR-043 do not need amending. At I5, re-anchor the
per-route table in ADR-045 section 8.1 to the Lakekeeper routes and Arco
authority calls, with no change to its authorization contract.

## Interim policy

The only new interim Iceberg protocol fixes are in one separate PR, marked
throwaway. Preserve unmodeled table-metadata fields on commit and accept
`add-spec`. After those two fixes, do no further development in the
hand-written Iceberg protocol code. Leave missing actions, `assert-create`,
staged create, field-ID reassignment and other gaps at today's behavior and
keep existing rejections until the library replaces the relevant code.
Both fixes still ship and stay in place until I2 lands. The freeze does not
block ADR-045 authorization enforcement.

Temporarily vendoring the published iceberg-rust 0.11.0 crates is allowed
with the `rust-version`-only manifest change above. A git dependency or
source fork is not allowed. Remove the override at Rust 1.95. The
vendored pin must pass Arco's dependency policy before it ships.

Keep the four existing [#540][pr-540] fixes as engine-CI enablers. They
are not additions to the final interim fix PR.

| Fix | Retirement gate |
| --- | --- |
| Preserve unmodeled table-metadata fields on commit | I2 commit metadata parity |
| Accept `add-spec` | I2 update decoding and builder parity |
| `-1` selects the last schema, spec or sort order added in a commit | I2 builder parity |
| Default unpartitioned spec and unsorted order on create | I3 creation parity |
| Empty delegation header opts out of credential vending | I5 router parity. Permanent Arco REST code if I4 is a no-go and I5 does not run. |
| Case-insensitive `purgeRequested=False` parsing | I5 router parity. Permanent Arco REST code if I4 is a no-go and I5 does not run. |

Keep their regression tests. Re-evaluate held authorization work
[#508][pr-508] against the target and carry forward authorization and
visibility regressions. [#510][pr-510] is parked. I5 still needs
conditional-load parity, including effective committed metadata and cache
behavior for delegated loads.

## Alternatives considered

- **iceberg-rust without Lakekeeper.** Smallest safe first step and the
  fallback if I4 fails. It leaves Arco maintaining its own REST handlers,
  wire types and compatibility behavior.
- **Full or metadata-only iceberg-rust fork.** Neither is chosen. The
  probe report estimates 8–15 engineering days for a full Arrow 54
  backport and another 2–4 days per upstream release. A metadata-only fork
  is estimated at 5–10 days plus substantial ongoing synchronization.
  Neither cost is needed for the manifest-only pin.
- **Stock Lakekeeper as a separate Postgres service.** Rejected. It adds a
  database and creates a second catalog authority for Iceberg state and
  authorization.
- **Custom Lakekeeper binary out of process with an Arco backend (C2).**
  Isolates the Lakekeeper build and web stack without adding a catalog
  authority. It still must pass I4 and would add an authenticated network
  hop, including timeout and unknown-commit outcomes to qualify.
- **Full delta-rs transactions with a custom `LogStore`.** Keep this
  option for workloads that need richer optimistic concurrency, such as
  file-level conflict checks. Predicate-level checks are DataFusion-gated
  and not part of the DataFusion-off adoption. A custom store must delegate
  the exact-version attempt to Arco and preserve bound-request retry
  semantics. Overriding the final write alone is not sufficient.
  [Predicate conflict check][delta-conflict].

## Consequences

Arco stops duplicating format behavior and can use upstream fixes and
validation. It still owns release qualification. Stricter Iceberg validation
can reject files or commits that worked with the local model. Prove legacy
compatibility before replacing the reader or writer. Round-tripping cannot
recover metadata already lost by an earlier commit.

The dependency uplift affects the workspace and provider stack. Qualify
the resolved Arrow versions and the single Kernel package before cutover.
Lakekeeper's pre-1.0 embedding API and the size of its
backend contract may cost more to maintain than the REST code they
replace. A no-go leaves the Iceberg metadata migration and the Delta
migration intact. Neither path warrants weakening admission, inventing
atomicity, or allowing a second writer.

## Evidence

- **Iceberg library adoption**, 2026-12-05. Two independent source reviews
  agree on using iceberg-rust first and retaining Arco's authority. One
  recommends a gated Lakekeeper spike without committing to a cutover.
  The other recommends Lakekeeper over an Arco backend as the end state.
  The current failure modes and the upstream seams can be checked in the
  pinned code. [Arco commit path][metadata-write],
  [iceberg-rust source][iceberg-source], [Lakekeeper source][lakekeeper-source].
- **Rust 1.88 compile probes**, available for the 2026-12-06 decision.
  Isolated `cargo +1.88 check -p iceberg` and
  `cargo +1.88 check -p iceberg-catalog-rest` passed on upstream `v0.11.0`
  and main at `ea17ba2d`, with no source changes. The probes lowered only
  `rust-version` and resolved 1.88-compatible `uuid`, `fastnum`, `roaring`
  and `aes` releases. The tested 0.11.0 dependency trees had no `opendal`,
  `reqsign` or `quick-xml`, and resolved Arrow/Parquet 58.4.2 and Thrift
  0.23.0, versions patched for the advisories behind Arco's older backports.
  These were upstream crate checks, not an Arco workspace build, policy
  pass or runtime test. [Iceberg 0.11 manifest][iceberg-011],
  [Probed upstream main][iceberg-source], [Arco backports][arco-patches].
- **Arco Delta library adoption**, 2026-12-05. The source review recommends
  Kernel snapshots and action construction with Arco publication, reserving
  full delta-rs transactions for workloads that need them. Arco's finalized
  digest view is the contract the adapter must preserve.
  [Arco finalized log digests][delta-digests], [delta-rs source][delta-source],
  [Delta Kernel source][kernel-source].

The source reviews do not establish runtime qualification. The compile
probes establish only the tested crate and resolver compatibility above:
they ran in iceberg-rust's own workspace and lockfile, checked library
targets only, and included no Arco workspace build, `cargo deny` run or
runtime test.

[adr-029]: adr-029-iceberg-multi-table-transactions.md
[adr-030]: adr-030-delta-uc-metastore.md
[adr-036]: adr-036-engine-boundaries.md
[adr-043]: adr-043-s3-state-token-authority.md
[adr-045]: adr-045-catalog-authorization-enforcement.md
[arco-bans]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/deny.toml#L72-L91
[arco-create]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/routes/tables.rs#L315-L335
[arco-deny]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/deny.toml#L95-L99
[arco-deps]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/Cargo.toml#L128-L153
[arco-gc]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/gc.rs#L1160-L1176
[arco-metadata]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/types/table.rs#L115-L327
[arco-patches]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/Cargo.toml#L176-L185
[arco-reconciler]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/reconciler.rs#L644-L666
[arco-rust]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/rust-toolchain.toml#L1-L4
[arco-staged-create]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/routes/tables.rs#L230-L237
[arco-updates]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/types/commit.rs#L16-L203
[d1-workflow]: ../../.github/workflows/delta-kernel-read.yml
[d1-release]: https://github.com/delta-io/delta-kernel-rs/tree/89bb0848322b2ccf868954ab2f9446e5f2ddfe22
[d1-engine]: https://github.com/delta-io/delta-kernel-rs/blob/89bb0848322b2ccf868954ab2f9446e5f2ddfe22/default-engine/src/lib.rs#L312-L339
[d1-json]: https://github.com/delta-io/delta-kernel-rs/blob/89bb0848322b2ccf868954ab2f9446e5f2ddfe22/default-engine/src/json.rs#L212-L226
[d1-storage]: https://github.com/delta-io/delta-kernel-rs/blob/89bb0848322b2ccf868954ab2f9446e5f2ddfe22/default-engine/src/filesystem.rs#L97-L125
[d1-parquet]: https://github.com/delta-io/delta-kernel-rs/blob/89bb0848322b2ccf868954ab2f9446e5f2ddfe22/default-engine/src/parquet.rs#L285-L310
[delta-d1-test]: ../../experiments/delta-kernel-read/tests/finalized_snapshot.rs
[delta-d1-deps]: https://github.com/delta-io/delta-rs/blob/0a8c4492998b5c064f65089f00aeb27612b71804/Cargo.toml#L23-L47
[delta-core-release]: https://github.com/delta-io/delta-rs/blob/a034fe030d65baddf2c412330374953295672498/Cargo.toml#L23-L47
[pr-565]: https://github.com/daxis-io/arco/pull/565
[delta-conflict]: https://github.com/delta-io/delta-rs/blob/b01ecf3136b05ec1648b45d55f67c7576d4baa46/crates/core/src/kernel/transaction/conflict_checker.rs#L532-L586
[delta-digests]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-delta/src/coordinator.rs#L124-L156
[delta-python-check]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-api/tests/fixtures/read_native_delta_snapshot.py
[delta-replay]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-uc/src/routes/table_reads/delta.rs#L542-L731
[delta-smoke-check]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-integration-tests/tests/delta_engine_smoke.rs#L498-L511
[delta-source]: https://github.com/delta-io/delta-rs/tree/b01ecf3136b05ec1648b45d55f67c7576d4baa46
[delta-writer]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-api/src/worker_pull_pilot/native_delta.rs#L276-L304
[engine-limits]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/docs/iceberg-engine-compatibility.md#L129-L142
[iceberg-08]: https://github.com/apache/iceberg-rust/blob/v0.8.0/Cargo.toml#L36-L42
[iceberg-09]: https://github.com/apache/iceberg-rust/blob/v0.9.0/crates/iceberg/Cargo.toml
[iceberg-011]: https://github.com/apache/iceberg-rust/blob/v0.11.0/Cargo.toml
[iceberg-source]: https://github.com/apache/iceberg-rust/tree/ea17ba2d5e45b744b7ab9726bd5f6655ad285161
[iceberg-test]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-integration-tests/Cargo.toml#L43-L46
[iceberg-wire]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/tests/fixtures/iceberg-rest-openapi.yaml#L2867-L2878
[kernel-actions]: https://github.com/delta-io/delta-kernel-rs/blob/d7e2a54c21ab2bc1ce00f2f8bc9da50edce2685f/kernel/src/transaction/imperative/mod.rs#L93
[kernel-json]: https://github.com/delta-io/delta-kernel-rs/blob/d7e2a54c21ab2bc1ce00f2f8bc9da50edce2685f/kernel/src/lib.rs#L919-L954
[kernel-log-discovery]: https://github.com/delta-io/delta-kernel-rs/blob/d7e2a54c21ab2bc1ce00f2f8bc9da50edce2685f/kernel/src/log_segment/mod.rs#L563
[kernel-source]: https://github.com/delta-io/delta-kernel-rs/tree/d7e2a54c21ab2bc1ce00f2f8bc9da50edce2685f
[lakekeeper-azure]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/Cargo.lock#L1158-L1174
[lakekeeper-backend]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/crates/lakekeeper/src/service/catalog_store.rs#L431-L1831
[lakekeeper-build]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/crates/lakekeeper/src/lib.rs#L14-L23
[lakekeeper-cargo]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/Cargo.toml
[lakekeeper-commit]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/crates/lakekeeper/src/server/tables.rs#L1432-L1468
[lakekeeper-exports]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/crates/lakekeeper/src/lib.rs#L47-L51
[lakekeeper-extension]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/docs/docs/customize.md#L11-L46
[lakekeeper-iceberg]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/Cargo.lock#L3303-L3307
[lakekeeper-source]: https://github.com/lakekeeper/lakekeeper/tree/b56846715f36dbe574db62cdf2dbe93cb8958c80
[metadata-builder-trim]: https://github.com/apache/iceberg-rust/blob/ea17ba2d5e45b744b7ab9726bd5f6655ad285161/crates/iceberg/src/spec/table_metadata_builder.rs#L1212-L1237
[metadata-read]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/commit.rs#L685-L701
[metadata-write]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/commit.rs#L488-L494
[pr-508]: https://github.com/daxis-io/arco/pull/508
[pr-510]: https://github.com/daxis-io/arco/pull/510
[pr-531]: https://github.com/daxis-io/arco/pull/531
[pr-534]: https://github.com/daxis-io/arco/pull/534
[pr-540]: https://github.com/daxis-io/arco/pull/540
[upstream-updates]: https://github.com/apache/iceberg-rust/blob/ea17ba2d5e45b744b7ab9726bd5f6655ad285161/crates/iceberg/src/catalog/mod.rs#L446-L787
