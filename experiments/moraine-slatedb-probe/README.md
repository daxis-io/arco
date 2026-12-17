# Moraine SlateDB read probe (opt-in experiment)

A small, opt-in probe of one idea: serve a hot Arco catalog read — the
table-name lookup inside one schema — from a projection held in SlateDB, and
answer only when the projection can prove it reflects the revision the caller
asked for. In every other case the read falls back to the exact Arco read at
the caller's `StateToken`.

The same projection logic also runs over an in-process `BTreeMap`, so the
benchmark compares three read paths over the same state and the same lookup
mix: direct Arco, BTreeMap projection, and SlateDB projection.

This directory is a separate, nested Cargo workspace with its own
`Cargo.lock`. It is not a member of the root workspace, nothing depends on
it, and root CI does not build it. It changes no product code.

## Bounded HEAD journal and immutable packs

`src/journal.rs` and `tests/journal_pack.rs` are the first local slice of the
bounded-journal proposal. They keep the Arco authority shape: a prepared
mutation publishes only through a conditional HEAD version check. The selected
HEAD contains a bounded inline tail and authenticated references to contiguous
immutable packs. Admission enforces both the inline-entry count and a 64 KiB
encoded HEAD limit. An uploaded pack that loses the HEAD check remains
unselected and cannot affect the selected logical state.

The deterministic tests cover exact revision reads through tombstones and
renames, receipt replay after a simulated lost acknowledgment, changed-payload
rejection, same-HEAD writer races, cross-root plan rejection, bounded-tail and
encoded-byte backpressure, stale pack selection and cleanup, pack integrity
failure, consolidation after repeated pack cycles, and serialized reopening of
the same object-store-shaped state. The seeded history test runs 12 seeds
and 40 mutations per seed against a reference model, including random packing
and consolidation. Serialized snapshots validate the selected history before
another authority handle opens them. This is a logical contract harness, not an
S3 implementation and not a product format. It intentionally does not model
Arco's full format-9 rows, projection outbox, retention pins, or provider
request/byte costs yet. The read path is deliberately a simple full-history
reference implementation; no read-amplification claim is made here.

Run it with:

```sh
M=experiments/moraine-slatedb-probe/Cargo.toml
cargo shared test --locked --manifest-path "$M" --test journal_pack
```

The local randomized and serialized-fault slice is covered by this test. The
`catalog_semantics.rs` test then binds those expectations to the real Arco
format-9 `ControlCatalogAuthority`: exact pre/post rename reads, stable table
IDs, name-collision no-ops, idempotent replay, changed-payload rejection, and
projection-intent provenance. These tests use `MemoryBackend` only; they are
not S3 qualification.

`ObjectJournalAuthority` is the next storage seam. It persists the same
bounded HEAD and immutable-pack model through `ScopedAuthorityStore`: an
eligible commit is one conditional HEAD PUT after its read/validation phase,
and packing is one create-only pack PUT followed by one conditional HEAD PUT.
`tests/object_journal.rs` verifies initialization, exact reads across packing,
reopen, changed-payload replay rejection, and stale semantic-token rejection
on `MemoryBackend`. This is an object-store contract test, not yet the matched
provider campaign and not a format-9 catalog adapter.

`catalog_journal.rs` adds the smallest catalog-shaped arm used by
`tests/catalog_campaign.rs`: schema/name indexes, stable table rows,
idempotency receipts, and minimal projection intents are committed together.
The contract campaign runs the same create, rename, and replay sequence
through stock `ControlCatalogAuthority` and the journal arm over separately
metered `MemoryBackend` stores. Its request and payload-byte counts are local
API measurements; they are not a matched performance result, transport count,
or S3 result.

`examples/catalog_journal_s3.rs` and `scripts/tests/catalog_journal_loopback.py`
are the next provider-rehearsal slice. The Rust actor uses Arco's real
`S3StorageBackend` and exposes both the stock `ControlCatalogAuthority`
(`control/v1`) arm and the catalog-shaped journal arm. The Python fixture is a
contained HTTP object store with conditional PUTs, range GETs, ETags, and a
request/byte trace. It runs create, rename, idempotent replay, exact historical
read, and pack/read-after-pack for the journal, plus create, rename, and replay
for stock.

Build and run it with:

```sh
T=/private/tmp/arco-catalog-journal-loopback-target
CARGO_TARGET_DIR="$T" cargo build --offline \
  --manifest-path experiments/moraine-slatedb-probe/Cargo.toml \
  --example catalog_journal_s3
python3 -B scripts/tests/catalog_journal_loopback.py \
  "$T/debug/examples/catalog_journal_s3" \
  --trace experiments/moraine-slatedb-probe/runs/2026-12-15-catalog-journal-normal.json \
  --fault-trace experiments/moraine-slatedb-probe/runs/2026-12-15-catalog-journal-faults.json
```

The December 15, 2026 rehearsal passed with actor SHA-256
`540768d4aa0094f0a646be347a5dc05a4b9064b1e0d059f252cf5909781ff21b`.
Journal create and rename each applied one HEAD PUT; replay applied zero PUTs;
packing applied one pack PUT plus one HEAD PUT; stock create and rename each
applied five PUTs; stock replay applied zero PUTs. The retained normal trace had
471 HTTP attempts and 98,151 request-body bytes. These are loopback protocol counts,
not S3 latency, durability, price, or a matched performance result. The arms
also intentionally have different physical formats, so this is a contract and
request-shape gate. Real provider qualification still needs scoped staging S3,
lost-response and concurrency faults, retention/GC, and the matched workload
and drain accounting described below.

The actor also accepts a guarded `staging` mode. `scripts/tests/catalog_journal_staging.py`
creates a fresh target description from a private target reference, admits the prefix
through the existing scoped-role runner, and executes the journal sequence in fresh
processes: create, rename, receipt replay, exact reads before and after packing, and a
read-only cleanup-candidate pass. It does not claim lost-response injection or deletion
and GC qualification. Run it only with a new reserved prefix and private evidence path:

```sh
T=/private/tmp/arco-catalog-journal-staging-target
CARGO_TARGET_DIR="$T" cargo build --locked --manifest-path \
  experiments/moraine-slatedb-probe/Cargo.toml --example catalog_journal_s3
python3 -B scripts/tests/catalog_journal_staging.py \
  "$T/debug/examples/catalog_journal_s3" \
  --base-target /private/path/to/private-target.json \
  --prefix conformance/s3/moraine-one-put-<fresh-id> \
  --evidence /private/path/to/new-evidence
```

The staging actor requires runner-issued temporary credentials, `/dev/null` AWS
configuration files, and no proxy overrides. An optional endpoint diagnostic is accepted
only when it is the canonical regional AWS endpoint; it must not be used to hide a
production endpoint mismatch. The staging role is limited to the fresh prefix. The
source revision and actor digest are recorded in the evidence.

The December 15 staging run passed the journal sequence with the canonical endpoint and
left two selected objects after packing: one HEAD and one pack. An initial default-endpoint
arm timed out without a retained command-level receipt; its object outcome is unresolved.
The follow-up acceptance gate passed three independent fresh-prefix runs, 10 trials each,
without an endpoint override. The runner now bounds each actor process and persists a
structured timeout receipt plus a post-timeout scoped listing. See
`runs/2026-12-15-catalog-journal-staging.md` for the exact source, prefixes, evidence,
and gate boundaries.

The follow-up fault rehearsal also passed in the contained fixture and is
retained in `runs/2026-12-15-catalog-journal-faults.json`: an applied
but dropped journal HEAD response replayed with zero PUTs; a same-HEAD race
produced one applied winner and one 412 loser; and a pack uploaded before a
successor commit remained unselected after its HEAD CAS lost, while a fresh
reader recovered the successor's exact revision. A read-only cleanup-candidate
pass listed the orphan and excluded selected pack IDs. GC is not implemented by
this prototype, so orphan deletion and retained-token protection remain
explicit provider gates rather than claimed results.

Run that focused contract with:

```sh
cargo shared test --locked \
  --manifest-path experiments/moraine-slatedb-probe/Cargo.toml \
  --test object_journal
cargo shared test --locked \
  --manifest-path experiments/moraine-slatedb-probe/Cargo.toml \
  --test catalog_campaign
```

The first separately bounded matched stock `control/v1` versus journal-and-pack
campaign on real S3 is recorded in
[`runs/2026-12-15-catalog-journal-campaign.md`](runs/2026-12-15-catalog-journal-campaign.md).
It used one fresh root per arm, four sequential create/rename pairs, unique
receipts, exact-read checks before and after each pack, and a 45-second actor
bound. From the clean source identity, the journal arm completed eight
foreground mutations at 1,358 ms p50 and 1,633 ms p95, with 229 observed
HTTP attempts and five final objects (19,342 bytes). Stock completed the same
eight mutations at 11,596 ms p50 and 18,355 ms p95, with 1,964 attempts and
45 final objects (192,518 bytes). These are a four-pair pilot, not p99,
throughput, price, or production qualification; final object bytes are not
transfer bytes and the arms have different physical formats.

The same campaign shape also reached the prototype's explicit selected-pack
bound on a seven-pair run: the fifth pack was rejected with typed
`selected pack read path reached its bound` backpressure. That is useful
evidence that the current prototype is bounded, not evidence that the bound is
appropriate for production. The object-store arm now has a consolidation path
that creates one immutable replacement pack and selects it through the same
conditional HEAD authority; its exact-history/reopen gate is green locally.
The clean eight-pair S3 follow-up was prepared but blocked before prefix
admission because the configured AWS SSO token had expired and refresh failed.
That boundary is recorded in
[`runs/2026-12-15-catalog-journal-consolidation.md`](runs/2026-12-15-catalog-journal-consolidation.md).
After re-authentication, the eight-pair retry passed with consolidation every
three pairs; see
[`runs/2026-12-17-catalog-journal-consolidation.md`](runs/2026-12-17-catalog-journal-consolidation.md).
The real-S3 lost-acknowledgment and same-HEAD race gate also passed; see
[`runs/2026-12-17-catalog-journal-s3-faults.md`](runs/2026-12-17-catalog-journal-s3-faults.md).
The completed two-worker hot-root pilot also passed its drain gate; see
[`runs/2026-12-17-catalog-journal-sustained.md`](runs/2026-12-17-catalog-journal-sustained.md).
It still needs deletion/GC with retained tokens and a fair on-demand SlateDB
writer arm. The four-worker stress gate exceeded the 45-second stock actor
bound and is recorded separately in that report.

## Writer lifecycle comparison

`tests/writer_lifecycle.rs` is a separate opt-in experiment for the remaining
ADR question: is an on-demand fenced SlateDB writer fast enough for many mostly
idle metastores with occasional writes?

It compares two local profiles over the same number of roots and mutations:

- Arco's real format-9 `ControlCatalogAuthority`, either through the existing
  handle or through a newly constructed authority handle for every mutation;
- a narrow synthetic SlateDB writer that stores a durable revision head,
  request-id receipt, and table value, either reusing one fenced writer or
  opening, durably writing, and closing for every mutation.

The SlateDB side is intentionally not called an Arco adapter. Its synthetic
revision is not an Arco `StateToken`; the test only gives both paths the
minimum comparable lifecycle, durability, idempotency, and reopen checks.

Run the semantic contract test with:

```sh
M=experiments/moraine-slatedb-probe/Cargo.toml
cargo shared test --locked --manifest-path "$M" --test writer_lifecycle
```

Run a small release lifecycle sample with:

```sh
M=experiments/moraine-slatedb-probe/Cargo.toml
WRITER_ROOTS=16 WRITER_MUTATIONS=4 \
  CARGO_TARGET_DIR=experiments/moraine-slatedb-probe/target-writer-lifecycle-release \
  cargo test --locked --release --manifest-path "$M" \
  --test writer_lifecycle -- --ignored --nocapture --test-threads=1
```

For the local durability diagnosis, rerun the same workload with a shorter
SlateDB WAL flush interval:

```sh
M=experiments/moraine-slatedb-probe/Cargo.toml
SLATEDB_FLUSH_INTERVAL_MS=1 WRITER_ROOTS=16 WRITER_MUTATIONS=4 \
  CARGO_TARGET_DIR=experiments/moraine-slatedb-probe/target-writer-lifecycle-release \
  cargo test --locked --release --manifest-path "$M" \
  --test writer_lifecycle -- --ignored --nocapture --test-threads=1
```

`SLATEDB_FLUSH_INTERVAL_MS` is a diagnostic control only; unset means
`Settings::default()` (100 ms in SlateDB 0.16.0).

The existing `warm_reused_writer.slatedb` report field remains the combined
request-to-durable-acknowledgement measurement. The additional fields split
submission and durability waiting for diagnosis.

The benchmark reports separate SlateDB open/fence, durable-acknowledgement, and
close phases for the on-demand profile. The reused-writer SlateDB profile also
splits request submission from the `WriteHandle::await_durable` wait. Arco's
corresponding cold measurement is a fresh `ControlCatalogAuthority` handle plus
its real mutation; it does not pretend that handle construction is a writer
open/fence/close equivalent. Both warm measurements stop after durable mutation
acknowledgement. `WRITER_ROOTS` defaults to 16 and `WRITER_MUTATIONS` to 4; the
current bounds are 1--64 roots and 1--16 mutations per root.

This first lifecycle slice uses `object_store::memory::InMemory` and
`arco_core::MemoryBackend`. It makes no S3 latency, request-count, pricing,
concurrent-process, crash-campaign, or idle-compute claim. Those are required
before this result can inform the ADR-043 throughput and maintenance gate; the
in-memory probe cannot reopen that accepted decision by itself.

## What is projected

One `(state scope, schema id)` pair. The projection copies the authority's
own keys byte-for-byte, so its keys can be checked against the authority:

| Key | Value |
| --- | --- |
| authority name-index key (tag 2, table kind, schema id, name) | stable table id |
| authority object key (tag 1, table kind, table id) | authority row bytes (`TableRecordV1` JSON) |
| `0xF0 'w'` | watermark: exact revision (scope, logical sequence, manifest id), schema id, rebuild base, `needs_rebuild` flag |
| `0xF0 'l' <sequence>` | manifest id of each revision applied since the last rebuild |

Every change — seed, rebuild, advance, and the needs-rebuild mark — is one
atomic batch (a SlateDB `WriteBatch`, or one write-lock section for the
BTreeMap) that includes the watermark. Every lookup reads the watermark, the
lineage entry, the index entry and the row from one snapshot (one
`DbSnapshot`, or one read guard).

The key encoders are private to `arco-catalog`, so `src/keys.rs` re-derives
them (`catalog_authority.rs` lines 50-65 and 4600-4663 at the base commit).
The tests check the derived keys against the real authority: the index entry
must hold the id the catalog API returned, and the row under the object key
must carry that id, the schema id and the looked-up name.

## Read rules

A lookup names a schema, a table name, and a freshness requirement.

| Requirement | Projection answers when | Otherwise |
| --- | --- | --- |
| `Exact(token)` | watermark revision == the token's revision (same scope, sequence **and** manifest id) | exact Arco read at `token` |
| `AtLeast(token)` | watermark sequence >= the token's, **and** the lineage records the token's manifest id at its sequence | exact Arco read at `token` |

The projection never infers an exact revision from a higher watermark. It
also never answers for another scope, another schema, an unseeded backend,
a backend marked `needs_rebuild`, or data that fails validation. A negative
answer from the projection ("no such table") is authoritative for the
watermark revision because the projection holds the schema's whole name
index. Every fallback is counted by reason.

A projection backend that cannot open a snapshot or read from it is not an
error for the caller: the lookup is a counted `projection_unavailable`
fallback to the exact Arco read. An error from that Arco read (or from any
other fallback) is returned as an error, never turned into an empty answer.
A token of another scope is refused by the projection and then rejected by
Arco's `read_at`, so that lookup also fails closed with an error.

## Revision feed

The exact-revision oracle is the state store's retained reader,
`ControlMvpStateStore::read_at(token)`. The catalog API's `get_table` reads
the current head and is used only as a cross-check of returned ids.

There is no Arco change feed to consume. The catalog projection audit outbox
is not one, and the probe never reads it. Instead, a controlled single-writer
fixture (`src/oracle.rs`) is the feed:

- the real `ControlCatalogAuthority` (format 9 production path) and a separate
  `ControlMvpStateStore` handle on one scoped `MemoryBackend`;
- a no-op projection notifier, so no projection drain commits behind the
  fixture's back;
- one in-process lock: every fixture mutation (registration, rename,
  layout maintenance) takes it, pins the current head, and requires it to be
  exactly the head the fixture itself last published.
  `rename_after(expected_pre, ..)` also requires it to be exactly the
  caller's expected pre (scope, sequence and manifest id). A mismatch fails
  before anything commits. This only sees drift that is already visible when
  the head is pinned; see [Single-writer assumption](#single-writer-assumption);
- `rename_table` returns a `Table`, not a token, so the writer pins the head
  with `current_state_token()` immediately before and after the one commit.

Each mutation issues a `RevisionAdvance`: the pinned pre and post tokens and
every table name the mutation can change, which the fixture derives from the
mutation itself (a rename: old and new name; a registration: its name). The
type is opaque. Its fields are private and it has no public constructor or
setter, so callers cannot forge one, substitute its pre token, or drop a
touched name (three `compile_fail` doctests in `src/oracle.rs`). That post
descends from pre rests on the single-writer assumption below, not on
sequence numbers; the one-step sequence check is only a sanity check.

Every value the projection writes is read from the authority at exactly
`post`: each touched name's index entry is inserted or deleted, each
affected row is rewritten or deleted, and the batch is rejected (and the
projection marked) if a row at `post` shows the touched names were
incomplete.

## Single-writer assumption

Only the fixture may write the authority throughout a run, the measured
benchmark runs included, and that covers layout maintenance (the fixture
runs it under its own lock). The probe relies on this; it does not enforce
it.

- **What is detected.** When the fixture pins `pre` it compares the full
  current head (scope, sequence and manifest id) with the head it last
  published. Outside drift that is already visible at that moment stops the
  mutation before it commits, and stops all later issuance
  (`outside_write_visible_at_the_pre_pin_stops_issuance`).
- **What is not detected.** A same-sequence republish, for example an
  outside layout-maintenance publication, that lands after that check and
  before the fixture's catalog mutation (or before it pins `post`). The
  mutation then commits on top of the republished manifest, `post` is still
  exactly one sequence after `pre`, and the issued advance claims
  `pre -> post` although `post`'s parent is the republished manifest.
- **Why that invalidates lineage.** Applying that advance records `pre`'s
  manifest in the projection's lineage as an ancestor of `post`, which is
  false. `AtLeast(pre)` reads would then be admitted on ancestry that does
  not exist. If the republish were not layout-only, the touched-name delta
  would be applied against the wrong parent state. The probe cannot tell a
  layout-only republish from any other publication at the same sequence.
- **Partly detected.** An outside commit that advances the sequence in that
  window fails the one-step check on `post`, so the fixture stops issuing.
  This happens only after the fixture's own commit has landed.
- **What production would need.** Commit evidence that names the exact
  parent manifest a commit was published on, or a conditional publication
  that commits only if the head is still exactly the expected `pre` token.
  The probe has neither. It makes no multi-writer safety or concurrent-write
  detection claim.

## Gaps and rebuilds

An advance is applied only if the watermark is exactly its `pre` (scope,
sequence and manifest id) and `post` is the next sequence. An advance whose
`post` is the watermark is a no-op, and one older than the watermark is
ignored (`Superseded`). Anything else is a gap: the projection is durably
marked `needs_rebuild` in one write, every read falls back (even reads the
stale data could answer), and further advances are refused until
`rebuild_at(token)` replaces the whole projection in one atomic batch.
`ReadRouter::catch_up(advance)` applies an advance or, on a gap, rebuilds at
exactly its post token.

Arco layout maintenance republishes the **same** logical sequence under a new
manifest id. The probe treats that as a lineage change, not an advance: exact
reads of the republished head fall back, and the next issued advance has the
republished head as its pre, so it is a gap. A pre-maintenance token cannot
stand in for it: `rename_after` refuses it before committing, and an advance
cannot be built from it. `catch_up` then rebuilds. A real deployment would
need either a rebuild after each maintenance publication or an
authority-provided proof that a republished manifest is layout-only.

## Toolchain and SlateDB version

The probe builds with the repository toolchain, `rust-toolchain.toml` channel
1.88 (this directory carries a copy so it also applies when Cargo runs from
here), and declares `rust-version = "1.88"`.

The brief asked for SlateDB 0.18.1. It does not build on Rust 1.88
(`rustc 1.88.0 (6b00bc388 2025-06-23)`), and neither does 0.17.0:

```text
# slatedb = "=0.18.1"
error[E0658]: use of unstable library feature `file_lock`
 --> .../slatedb-common-0.18.1/src/vfs.rs:8:5
  |
8 | use std::fs::TryLockError;
...
error: could not compile `slatedb-common` (lib) due to 5 previous errors

# slatedb = "=0.17.0"
error[E0658]: use of unstable library feature `duration_constructors`
    --> .../slatedb-0.17.0/src/config.rs:1458:5
     |
1458 |     Duration::from_mins(15)
error: could not compile `slatedb` (lib) due to 1 previous error
```

`File::try_lock`/`TryLockError` are stable from Rust 1.89 and
`Duration::from_mins` from Rust 1.91. No SlateDB release declares a
`rust-version`, so Cargo's MSRV-aware resolver cannot steer around either.
The probe therefore pins **SlateDB 0.16.0** (`default-features = false`), the
newest release that builds on 1.88. It is on the same object_store 0.14 line
and has the `Db`, `DbSnapshot` and `WriteBatch` API the probe uses
(`Db::snapshot` is `async` in 0.16; 0.18 made it synchronous). Nothing here
was measured on 0.18.1. The root workspace, its lockfile and its toolchain
are unchanged.

The nested lockfile started as a copy of the root `Cargo.lock`, so the Arco
crates resolve to the root's versions except where SlateDB's requirements
moved a shared crate. The root's `thrift` and `arrow-data` 54 security patches
are reapplied in this workspace's `[patch.crates-io]`; the root's
`object_store` 0.11.2 patch is omitted because nothing here uses object_store
0.11.

## Running

From the repository root (the `cargo shared` helper only sets
`CARGO_TARGET_DIR` to the shared target):

```sh
M=experiments/moraine-slatedb-probe/Cargo.toml
cargo shared check  --locked --tests --manifest-path $M
cargo shared test   --locked --manifest-path $M
cargo shared clippy --locked --all-targets --manifest-path $M -- -D warnings
cargo shared fmt    --manifest-path $M -- --check
# Opt-in benchmark (release profile, prints a JSON report):
CARGO_TARGET_DIR=experiments/moraine-slatedb-probe/target-read-probe-release \
cargo test --locked --release --manifest-path $M --test rename_read \
  -- --ignored --nocapture --test-threads=1
```

Benchmark size knobs (environment): `PROBE_TABLES` (default 1024),
`PROBE_RENAMES` (default 16, at most 16), `PROBE_SAMPLES` (default 2000),
`PROBE_WARMUP` (default 200).

## Tests

`tests/rename_read.rs` (each projection test runs for both backends where
marked):

| Test | Contract |
| --- | --- |
| `index_key_encoding_matches_authority_ids_and_rows` | derived index/object keys resolve to the ids the catalog API returned and to rows with the right id, schema id and name, before and after a rename |
| `{btreemap,slatedb}_frozen_projection_falls_back_then_catches_up` | frozen pre-rename projection: exact hits at the old revision; new-revision reads fall back and agree with Arco (new resolves, old does not); after catch-up, hits including authoritative negatives; exact old revision falls back to the old pinned state; at-least old is served by the newer snapshot |
| `{btreemap,slatedb}_revision_gap_fails_closed_until_atomic_rebuild` | a skipped revision marks the projection, all reads fall back, advances are refused, one atomic rebuild restores hits; lineage before the rebuild base is unknown |
| `foreign_scope_and_uncovered_schema_never_hit` | other-scope tokens fail closed; other-scope advances and rebuilds are refused without changes; other schemas fall back |
| `layout_maintenance_republish_is_a_lineage_change_not_an_advance` | same sequence + new manifest id is not the projected revision; the next commit is a gap |
| `slatedb_flushed_reopen_keeps_index_and_watermark_coherent` | after flush, close and reopen on the same in-memory object store: watermark, index, rows and lineage are coherent and hits resume; a needs-rebuild mark also survives the flushed reopen |
| `{btreemap,slatedb}_issued_renames_are_complete_and_never_silently_negative` | a rename chain and a swap through a temporary name: every issued rename names both entries; after each one the new name is a projection hit, the old name an authoritative negative, and every name ever used answers as Arco does |
| `{btreemap,slatedb}_substituted_pre_maintenance_token_is_refused` | after maintenance republishes the watermark's sequence, `rename_after(pre-maintenance token)` is refused without committing; the genuine advance (republished pre) is a gap, reads fall back, `catch_up` rebuilds and hits resume |
| `outside_write_visible_at_the_pre_pin_stops_issuance` | a write by a second authority that has already landed when the fixture pins `pre`: the fixture issues nothing, even when given the true current head. It does not cover a write racing the pin |
| `{btreemap,slatedb}_unavailable_projection_falls_back_to_exact_arco` | injected snapshot and read failures: positive, negative and at-least lookups are counted `projection_unavailable` fallbacks that agree with Arco; hits resume afterwards |
| `arco_failures_propagate_through_every_fallback` | with Arco storage reads failing, an unavailable projection and a behind projection both return the Arco error, never an empty answer; correct answers once storage recovers |

Unit tests in `src/keys.rs` and `src/projection.rs` cover key round-trips
(including escaped NUL bytes) and the admission table. Doctests in
`src/oracle.rs` show that a `RevisionAdvance` cannot be built, or have its pre
token or touched names changed, outside the crate.

[`runs/2026-12-06-review-fixes-protection-absent.md`](runs/2026-12-06-review-fixes-protection-absent.md)
records the tests failing with each protection removed.

## Benchmark

See [`runs/`](runs/) for the receipt of each run: exact commit, base, command,
toolchain, and the raw JSON report.

### Commit `a6312401` (after the review fixes)

Receipt:
[`runs/2026-12-06-review-fixes-release-1024-tables.md`](runs/2026-12-06-review-fixes-release-1024-tables.md),
two runs at `a6312401`, release profile, Rust 1.88, SlateDB 0.16.0, on a
shared host under load (load average about 33-38 at run start, 16 cores).
Same state and lookup mix as below; every answer asserted equal to the
exact Arco read.

| Path, `Exact(t_R)`, warm | p50 µs (run 1 / 2) | p95 µs (run 1 / 2) | Fallbacks |
| --- | --- | --- | --- |
| Arco `read_at` per lookup | 422.0 / 410.3 | 566.4 / 470.0 | n/a |
| Arco, pinned reader reused | 255.3 / 235.8 | 283.5 / 292.9 | n/a |
| BTreeMap projection | 1.0 / 1.2 | 1.8 / 1.7 | 0 |
| SlateDB projection | 3.9 / 4.1 | 5.0 / 5.5 | 0 |
| SlateDB projection after flushed reopen | 59.6 / 60.0 | 97.1 / 100.8 | 0 |

- Frozen projections asked for `t_R`: 2000/2000 `watermark_behind`
  fallbacks per backend per run, p50 about 415 µs.
- Catch-up about 0.5-0.6 ms per advance (p50). Fresh-backend builds of 1024
  tables: about 44 ms at `t0`, about 140 ms at `t_R`.
- Caught-up SlateDB: `Exact(t0)` 500/500 `exact_mismatch` fallbacks (p50
  about 128 µs); `AtLeast(t0)` 500/500 hits at `t_R` (p50 5.1 µs).
- Two runs do not bound the noise; tails and single-sample timings differ
  most (Arco `read_at` p99 2030.5 vs 555.6 µs, SlateDB open 1660.2 vs
  535.4 µs).

### Old commit `01474adf` (before the review fixes)

Receipt:
[`runs/2026-12-06-release-1024-tables.md`](runs/2026-12-06-release-1024-tables.md),
two runs at the old commit `01474adf`, release profile, Rust 1.88, SlateDB
0.16.0, on a shared host under load (load average 20-30 on 16 cores). The
code has changed since (opaque issued advances, serialized fixture writer,
`projection_unavailable` fallback), so these numbers describe that commit.

State: 1024 tables in one schema (313 KB of row JSON), then 16 pinned
renames (`t0` = sequence 1026 -> `t_R` = 1042). Every path runs the same
2000-lookup mix (40% renamed-new, 40% renamed-old, 10% unrenamed, 10%
never registered) and every answer is asserted equal to the exact Arco read.

| Path, `Exact(t_R)`, warm | p50 µs (run 1 / 2) | p95 µs (run 1 / 2) | Fallbacks |
| --- | --- | --- | --- |
| Arco `read_at` per lookup | 411 / 403 | 461 / 450 | n/a |
| Arco, pinned reader reused | 220 / 201 | 285 / 279 | n/a |
| BTreeMap projection | 1.1 / 1.2 | 1.7 / 1.6 | 0 |
| SlateDB projection | 3.9 / 4.0 | 4.9 / 5.0 | 0 |
| SlateDB projection after flushed reopen | 64.1 / 56.6 | 308.5 / 88.5 | 0 |

- Two runs do not bound the noise. They show p50s within 13% of each other
  and much wider tails: the post-reopen p95 is 308.5 vs 88.5 µs (3.5x) and
  its p99 1015.1 vs 107.1 µs (9.5x).
- Frozen projections asked for `t_R`: all 2000 lookups fall back
  (`watermark_behind`) at about the cost of a direct `read_at` (p50 about
  410 µs).
- Catch-up: about 0.5 ms per advance for either backend (16 advances),
  dominated by the Arco reads at `post`. Building all 1024 tables into a
  fresh, empty backend: about 43 ms at `t0` and about 140 ms at `t_R` for
  either backend (an in-place rebuild also deletes the old projection's
  keys; that is not timed).
- First read: Arco on a fresh store handle about 0.9 ms. SlateDB on an
  empty in-memory store: open about 1.6 ms, fresh-backend build about
  43 ms, first read about 33 µs. After a flushed close, reopen about 0.23 ms
  and first read about 0.36 ms.
- On the caught-up SlateDB projection, `Exact(t0)` falls back every time
  (`exact_mismatch`, p50 127 µs at Arco's shorter `t0` L0 suffix) while
  `AtLeast(t0)` is served from `t_R` (p50 5 µs).
- After the reopen, reads come from SST blocks in the in-memory object
  store. With default features off SlateDB 0.16 has no block or meta cache,
  so that path's p50 is about 15x the memtable path's.

## What this probe does not show

- **No live object-store, network, or Turntable performance claim.** Arco runs
  on `arco_core::MemoryBackend` and SlateDB on an in-memory `object_store`,
  both in-process. Real object-store latency, request costs, cache sizing,
  and multi-process behaviour are untested.
- **No crash semantics.** Only a clean flush, close and reopen on the same
  in-memory store is tested. Reads use SlateDB's default
  `DurabilityLevel::Memory`, so a read may observe a batch that is not yet
  durable.
- **No durable history across arbitrary revisions.** The projection holds one
  revision; older exact reads always fall back to Arco. The lineage only
  admits `AtLeast` reads for revisions applied since the last rebuild.
- **The revision feed is a single-writer test fixture.** One in-process
  writer pins tokens around each mutation and derives the touched names.
  Arco has no change feed for this. Only the fixture may write the
  authority. Outside drift visible when `pre` is pinned is detected. A
  same-sequence republish racing the fixture's mutation is not, and would
  make the issued lineage false (see
  [Single-writer assumption](#single-writer-assumption)). No multi-writer
  safety, concurrent-write detection, or ancestry proof from Arco is
  claimed.
- **Small data, few mutation kinds.** One schema and about a thousand
  tables. Renames and creates are applied as advances (creates only in the
  maintenance test); drops are not exercised. Layout maintenance ran 64
  times while seeding the benchmark, never inside the measured window.
- **One writer per projection.** Applies are serialized in-process; SlateDB's
  own writer fencing is not exercised.
