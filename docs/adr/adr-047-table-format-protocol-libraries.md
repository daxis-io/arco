# ADR-047: Upstream libraries for table-format protocols

## Status

Proposed

Records the owner's decision of 2026-12-05. This ADR does not authorize a
cutover before the gates below pass.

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
- The review reported seven missing update actions. The pinned enums show
  eight absent variants when counted individually, including both
  encryption-key actions, in addition to the misnamed `add-spec`.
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
- **Delta.** Adopt the delta-rs stack (`deltalake-core` and `delta_kernel`) for
  the Delta format. Kernel owns snapshot semantics and builds the actions for
  new writes, using upstream codecs such as `deltalake-core`'s action encoder
  to produce the bytes. Arco's coordinator owns version reservation,
  create-only log publication, finalization and recovery. This does not
  adopt delta-rs as a second transaction coordinator.
  [delta-rs action encoder][delta-encoder].

For both formats, Arco owns ordering, conditional publication, crash
recovery, idempotency receipts and caller-bound replay where applicable. It
also owns [ADR-045][adr-045] authorization (admission order, visibility,
format markers, grants and owners), tenant and workspace isolation, storage
placement and location governance, and the object-storage state kernel.
Libraries do not get a separate grant store, replay authority or writer.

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

**Delta.** Give Kernel a root- and version-bound view of coordinator-finalized
log objects verified against their recorded digests. A version pin alone
does not make bucket listing an authority for managed reads. The adapter
must constrain discovery to the verified log view. The coordinator publishes
the exact action bytes for the admitted attempt. A retry neither re-encodes
staged bytes nor advances the attempted version on its own.
[Finalized log digests][delta-digests],
[Kernel log discovery][kernel-log-discovery],
[Kernel action assembly][kernel-actions].

## Known blockers

- Rust must move from 1.88 to 1.95. Move Arrow and Parquet from 54 to 59 or 60,
  and `object_store` from 0.11.2 to 0.13 or 0.14, using a compatible set.
  Re-evaluate the vendored `arrow-data` and `object_store` security patches
  against the selected versions. A newer version alone does not prove the
  fixes and provider behavior carry over. [Arco toolchain][arco-rust],
  [Dependency versions][arco-deps], [Vendor patches][arco-patches].
- The inspected Lakekeeper revision needs axum 0.8 and
  `--cfg tracing_unstable`. Its crates are not on crates.io. Its workspace
  relies on three git forks (iceberg-rust, Azure SDK and SQLx, the last for
  optional Postgres). This conflicts with Arco's `unknown-git = "deny"`
  policy. [Lakekeeper manifest][lakekeeper-cargo],
  [Build guard][lakekeeper-build], [Arco source policy][arco-deny].
- Lakekeeper's `CatalogStore` has 143 methods and assumes interactive
  transactions. An Arco backend must map supported operations to real
  object-storage guarantees. It must not simulate a transaction by
  independently publishing each table. [Lakekeeper backend][lakekeeper-backend].
- Lakekeeper runs replay lookup alongside authorization and checks the
  authorization result before returning a replay. ADR-045 §1.2 and §7
  require principal admission, then bound replay admission, then fresh
  authorization and a fenced decision before any durable effect. The
  existing backend and authorizer traits cannot impose that order. Any
  required handler change needs an upstream seam, not a local fork.
  [Lakekeeper commit handler][lakekeeper-commit], [ADR-045][adr-045].

## Phased plan

Every phase, including the platform uplift and the Delta phases, is gated
on the [PR #540 engine CI][pr-540] for PyIceberg, Spark and Trino. Those
checks are a regression floor, not a substitute for the format and authority
checks in each phase.

- **Phase 0 — Platform uplift.** Adopt Rust 1.95 and the compatible
  Arrow/Parquet and `object_store` versions above. Re-review the security
  patches and qualify provider behavior. Move to axum 0.8 if Lakekeeper
  remains the REST target.
- **I1 — Metadata compatibility.** Prove that iceberg-rust parses every
  metadata shape Arco has written, covering create, register, commit,
  takeover and multi-table histories. Include old empty spec/order arrays
  and partition-ID cases. Round-trip metadata with field docs, identifier
  fields, statistics, ref retention and v3 fields.
- **I2 — Commit metadata.** Move single- and multi-table commits to
  `check` / `apply` / `build`. Keep Arco's authority, recovery-sensitive
  filenames and guardrails for location changes, reserved `arco.` properties
  and effective storage properties.
- **I3 — Create and register.** Use `from_table_creation` for new metadata on
  create and staged create, and `assert-create` where absence is required.
  Register through the same library metadata and requirement layer without
  reassigning IDs in existing metadata. Keep source and placement admission.
  Delete the replaced local types.
- **I4 — Lakekeeper spike.** Time-box to two to three weeks. Start with
  config, list and load for one scope, then exercise single- and multi-table
  publication and replay. Proceed only if all four conditions hold.

  1. ADR-045 admission and replay order can be enforced without forking
     Lakekeeper's handlers, or upstream accepts a seam for it. The seam must
     be usable before cutover.
  2. Arco can consume the crates without git forks while retaining its
     source policy.
  3. Unimplemented backend methods can safely return HTTP 501 without
     weakening a supported operation or advertising unsupported capabilities.
  4. ADR-029 multi-table atomicity holds, including effective-pointer
     visibility and retry after a lost response. Per-table publication is
     not an atomicity substitute.

- **I5 — REST cutover, only if I4 passes.** Move scopes to Lakekeeper's
  router with one writer per scope. Prove parity for client configuration,
  filtered discovery, conditional loads and credential vending. Retire
  Arco's replaced handlers after parity. Roll back only where the old
  reader and writer are qualified for the persisted formats.
- **D1 — Shadow replay.** Compare Kernel with Arco's current replay over
  digest-pinned, finalized logs. Compare schema, protocol, active files and
  governed output. Test missing or changed objects and an unfinalized next
  version. Keep the current reader if Kernel cannot use the verified view.
- **D2 — Reader cutover.** Replace Arco's reader and local schema and protocol
  decoding. Keep the finalized-version, digest, path, limit and disclosure
  checks and the Python delta-rs interoperability fixture.
- **D3 — Writer cutover.** Migrate Arco-owned writers to Kernel-built
  actions one at a time. Keep in-flight staged bytes, receipt compatibility
  and recovery through the coordinator.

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

## Interim policy

Do not add new hand-rolled protocol features. Fix existing hand-rolled
code only to stop correctness or data-loss bugs until replacement. List
each such fix as throwaway in its PR and name the phase or gate that
replaces it.

Keep the four [#540][pr-540] fixes as throwaway engine-CI enablers:

| Fix | Retirement gate |
| --- | --- |
| `-1` selects the last schema, spec or sort order added in a commit | I2 builder parity |
| Default unpartitioned spec and unsorted order on create | I3 creation parity |
| Empty delegation header opts out of credential vending | I5 router parity |
| Case-insensitive `purgeRequested=False` parsing | I5 router parity |

Keep their regression tests. Re-evaluate held work [#508][pr-508] and
[#510][pr-510] against the target. Carry forward authorization, visibility
and conditional-load regressions. Reassess route-local checks and ETag
code against the chosen adapter, including effective committed metadata
and cache behavior for delegated loads.

## Alternatives considered

- **iceberg-rust without Lakekeeper.** Smallest safe first step and the
  fallback if I4 fails. It leaves Arco maintaining its own REST handlers,
  wire types and compatibility behavior.
- **Stock Lakekeeper as a separate Postgres service.** Rejected. It adds a
  database and creates a second catalog authority for Iceberg state and
  authorization.
- **Full delta-rs transactions with a custom `LogStore`.** Keep this
  option for workloads that need richer optimistic concurrency, such as
  file- or predicate-level conflict checks. A custom store must still
  delegate the exact-version attempt to Arco and preserve bound-request
  retry semantics. Overriding the final write alone is not sufficient.

## Consequences

Arco stops duplicating format behavior and can use upstream fixes and
validation. It still owns release qualification. Stricter Iceberg validation
can reject files or commits that worked with the local model. Prove legacy
compatibility before replacing the reader or writer. Round-tripping cannot
recover metadata already lost by an earlier commit.

The dependency uplift affects the workspace and provider stack. Keep
incompatible Arrow and Kernel types behind the adapter and qualify the
resolved versions. Lakekeeper's pre-1.0 embedding API and the size of its
backend contract may cost more to maintain than the REST code they
replace. A no-go leaves the Iceberg metadata migration and the Delta
migration intact. Neither path warrants weakening admission, inventing
atomicity, or allowing a second writer.

## Evidence

- **Iceberg library adoption**, 2026-12-05
  (`.polly/reviews/iceberg-library-adoption.md`). The first report
  recommends iceberg-rust now with a gated Lakekeeper spike. The earlier,
  independent report recommends a Lakekeeper end state over an Arco
  backend, with iceberg-rust as the interim step. Both retain Arco
  authority. [iceberg-rust source][iceberg-source],
  [Lakekeeper source][lakekeeper-source].
- **Arco Delta library adoption**, 2026-12-05
  (`.polly/reviews/delta-library-adoption.md`). Recommends Kernel snapshots
  and action construction with Arco publication, and reserves full
  delta-rs transactions for workloads that need them.
  [delta-rs source][delta-source], [Delta Kernel source][kernel-source].

The research notes are local. The source links above pin the code they
assessed. The reports are source reviews, not compatibility builds or
runtime qualification.

[adr-029]: adr-029-iceberg-multi-table-transactions.md
[adr-045]: adr-045-catalog-authorization-enforcement.md
[arco-create]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/routes/tables.rs#L315-L335
[arco-deny]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/deny.toml#L95-L99
[arco-deps]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/Cargo.toml#L128-L153
[arco-metadata]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/types/table.rs#L115-L327
[arco-patches]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/Cargo.toml#L176-L185
[arco-rust]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/rust-toolchain.toml#L1-L4
[arco-updates]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/types/commit.rs#L16-L203
[delta-digests]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-delta/src/coordinator.rs#L124-L156
[delta-encoder]: https://github.com/delta-io/delta-rs/blob/b01ecf3136b05ec1648b45d55f67c7576d4baa46/crates/core/src/kernel/transaction/mod.rs#L531
[delta-replay]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-uc/src/routes/table_reads/delta.rs#L542-L731
[delta-source]: https://github.com/delta-io/delta-rs/tree/b01ecf3136b05ec1648b45d55f67c7576d4baa46
[delta-writer]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-api/src/worker_pull_pilot/native_delta.rs#L276-L304
[engine-limits]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/docs/iceberg-engine-compatibility.md#L129-L142
[iceberg-source]: https://github.com/apache/iceberg-rust/tree/ea17ba2d5e45b744b7ab9726bd5f6655ad285161
[iceberg-test]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-integration-tests/Cargo.toml#L43-L46
[iceberg-wire]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/tests/fixtures/iceberg-rest-openapi.yaml#L2867-L2878
[kernel-actions]: https://github.com/delta-io/delta-kernel-rs/blob/d7e2a54c21ab2bc1ce00f2f8bc9da50edce2685f/kernel/src/transaction/imperative/mod.rs#L93
[kernel-log-discovery]: https://github.com/delta-io/delta-kernel-rs/blob/d7e2a54c21ab2bc1ce00f2f8bc9da50edce2685f/kernel/src/log_segment/mod.rs#L563
[kernel-source]: https://github.com/delta-io/delta-kernel-rs/tree/d7e2a54c21ab2bc1ce00f2f8bc9da50edce2685f
[lakekeeper-backend]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/crates/lakekeeper/src/service/catalog_store.rs#L431-L1831
[lakekeeper-build]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/crates/lakekeeper/src/lib.rs#L14-L23
[lakekeeper-cargo]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/Cargo.toml
[lakekeeper-commit]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/crates/lakekeeper/src/server/tables.rs#L1432-L1468
[lakekeeper-extension]: https://github.com/lakekeeper/lakekeeper/blob/b56846715f36dbe574db62cdf2dbe93cb8958c80/docs/docs/customize.md#L11-L46
[lakekeeper-source]: https://github.com/lakekeeper/lakekeeper/tree/b56846715f36dbe574db62cdf2dbe93cb8958c80
[metadata-read]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/commit.rs#L685-L701
[metadata-write]: https://github.com/daxis-io/arco/blob/3400e18d7df141be9f43412c3ef1a9eaa07c7bce/crates/arco-iceberg/src/commit.rs#L488-L494
[pr-508]: https://github.com/daxis-io/arco/pull/508
[pr-510]: https://github.com/daxis-io/arco/pull/510
[pr-531]: https://github.com/daxis-io/arco/pull/531
[pr-534]: https://github.com/daxis-io/arco/pull/534
[pr-540]: https://github.com/daxis-io/arco/pull/540
[upstream-updates]: https://github.com/apache/iceberg-rust/blob/ea17ba2d5e45b744b7ab9726bd5f6655ad285161/crates/iceberg/src/catalog/mod.rs#L446-L787
