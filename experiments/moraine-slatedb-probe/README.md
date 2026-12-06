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

A token of another scope is refused by the projection and then rejected by
Arco's `read_at`, so the lookup fails closed with an error.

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
- `rename_table` returns a `Table`, not a token, so the fixture pins the head
  with `current_state_token()` immediately before and after each mutation and
  requires the post token to be exactly one logical sequence later.

An advance is `(pre token, post token, touched names)`. The touched names come
from the fixture (a rename touches the old and the new name). Every value the
projection writes is read from the authority at exactly `post`: each touched
name's index entry is inserted or deleted, each affected row is rewritten or
deleted, and the batch is rejected (and the projection marked) if a row at
`post` shows the touched names were incomplete.

## Gaps and rebuilds

An advance is applied only if the watermark is exactly `pre` and `post` is the
next sequence. Anything else is a gap: the projection is durably marked
`needs_rebuild` in one write, every read falls back (even reads the stale data
could answer), and further advances are refused until `rebuild_at(token)`
replaces the whole projection in one atomic batch. Replaying an already
applied advance is a no-op.

Arco layout maintenance republishes the **same** logical sequence under a new
manifest id. The probe treats that as a lineage change, not an advance: exact
reads of the republished head fall back, and the next commit is a gap that
needs a rebuild. A real deployment would need either a rebuild after each
maintenance publication or an authority-provided proof that a republished
manifest is layout-only.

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
cargo shared test --locked --release --manifest-path $M --test rename_read \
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

Unit tests in `src/keys.rs` and `src/projection.rs` cover key round-trips
(including escaped NUL bytes) and the admission table.

## Benchmark

See [`runs/`](runs/) for the receipt of each run: exact commit, base, command,
toolchain, and the raw JSON report.

Results and the exact command of each run are in `runs/`.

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
- **The revision feed is a test fixture.** A single in-process writer pins
  tokens around each mutation and supplies the touched names. Arco has no
  change feed for this, and concurrent writers would break the pinning.
- **Small data.** One schema, about a thousand tables, renames only.
  Creates and drops go through the same apply path but are exercised only
  by the maintenance test (creates).
- **One writer per projection.** Applies are serialized in-process; SlateDB's
  own writer fencing is not exercised.
