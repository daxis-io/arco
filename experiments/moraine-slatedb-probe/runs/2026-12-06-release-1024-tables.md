# Receipt: release benchmark, 1024 tables, 16 renames (old commit)

**Old measurement.** These numbers were measured at the old commit
`01474adf`, before the review fixes in this PR (opaque issued advances,
serialized fixture writer, counted `projection_unavailable` fallback). The
numbers and raw JSON are kept unchanged. Labels below were corrected after
the fact: the timed "rebuilds" build a projection into a fresh, empty
backend, and the run-to-run comparison is quantified. See the README for the
newest receipt.

Two runs of the same command at the same clean commit. Raw reports (JSON
keys `*_rebuild_at_*` are the fresh-backend builds):
[`run1.json`](2026-12-06-release-1024-tables.run1.json),
[`run2.json`](2026-12-06-release-1024-tables.run2.json).

## Provenance

| Field | Value |
| --- | --- |
| Measured commit | `01474adf92ec0e8793d12299fb258043bb94fecf` (probe code; `git status` clean before each run) |
| Base | `7540acf55ffaa543246b4e3b0dfea9f4cde1fe79` (parent of the measured commit) |
| Branch | `polly/moraine-slatedb-read-probe` |
| Toolchain | `rustc 1.88.0 (6b00bc388 2025-06-23)`, `cargo 1.88.0 (873a06493 2025-05-10)`, host `aarch64-apple-darwin`, LLVM 20.1.5 |
| Profile | this workspace's `release` profile: opt-level 3, no LTO, `debug = "line-tables-only"` |
| SlateDB | 0.16.0, `default-features = false` (see README for why not 0.18.1) |
| Machine | Apple M4 Max, 16 cores, 64 GiB, macOS (Darwin 25.6.0) |
| Host load | shared host running other cargo builds: 1/5/15-min load average 20.2/20.5/22.4 at run 1 start, 30.7/30.1/26.5 at run 2 start |
| Run 1 | started 2026-12-06T02:37:29Z, release build 1 m 57 s, test 67.6 s |
| Run 2 | started 2026-12-06T02:40:57Z, test 55.6 s |

## Command

From the repository root, with no `PROBE_*` environment variables set
(defaults: 1024 tables, 16 renames, 2000 samples, 200 warm-up lookups):

```sh
cargo shared test --locked --release \
  --manifest-path experiments/moraine-slatedb-probe/Cargo.toml \
  --test rename_read -- --ignored --nocapture --test-threads=1
```

`cargo shared` only sets `CARGO_TARGET_DIR` to the repository's shared
target directory.

## State and revision feed

- One catalog, one schema, 1024 tables registered one commit each (1026
  commits including catalog and schema), with layout maintenance published
  whenever the authority requested it (64 publications). Table rows total
  313,472 bytes of authority JSON.
- `t0` = logical sequence 1026. Then 16 renames, each pinned
  `pre`/`post`, to `t_R` = sequence 1042. 18 commits sit in the L0 suffix
  at `t_R` (2 at `t0`).
- Lookup mix (same names, same order, every path): 40% renamed-new names
  (hit), 40% renamed-old names (negative), 10% unrenamed names (hit), 10%
  never-registered names (negative). Every path's answer is asserted equal
  to the exact Arco read.

## Results (microseconds unless noted; run 1 / run 2)

Warm, `Exact(t_R)`, 2000 samples per path:

| Path | p50 | p95 | Projection hits | Fallbacks |
| --- | --- | --- | --- | --- |
| Arco `read_at(t_R)` per lookup | 411.3 / 402.9 | 461.0 / 450.1 | n/a | n/a |
| Arco, one pinned reader reused | 220.0 / 200.8 | 284.8 / 279.2 | n/a | n/a |
| BTreeMap projection | 1.1 / 1.2 | 1.7 / 1.6 | 2000 / 2000 | 0 / 0 |
| SlateDB projection | 3.9 / 4.0 | 4.9 / 5.0 | 2000 / 2000 | 0 / 0 |

Frozen projections (still at `t0`) asked for `Exact(t_R)`:

| Path | p50 | p95 | Fallbacks |
| --- | --- | --- | --- |
| BTreeMap router | 410.1 / 408.1 | 467.1 / 448.1 | 2000 `watermark_behind` (both runs) |
| SlateDB router | 406.3 / 422.4 | 469.6 / 481.3 | 2000 `watermark_behind` (both runs) |

Catch-up and rebuild:

| Operation | Run 1 | Run 2 |
| --- | --- | --- |
| BTreeMap apply, per advance (16), p50 / p95 | 504.9 / 769.5 | 492.7 / 858.9 |
| SlateDB apply, per advance (16), p50 / p95 | 498.7 / 723.4 | 508.1 / 837.0 |
| BTreeMap fresh-backend build at `t0` (1024 tables, 2050-op batch) | 44.5 ms | 43.5 ms |
| SlateDB fresh-backend build at `t0` | 43.4 ms | 41.9 ms |
| BTreeMap fresh-backend build at `t_R` | 141.7 ms | 136.9 ms |
| SlateDB fresh-backend build at `t_R` | 149.8 ms | 139.2 ms |

Old revision on the caught-up SlateDB projection (500 samples):

| Requirement | p50 | p95 | Served |
| --- | --- | --- | --- |
| `Exact(t0)` | 127.3 / 127.2 | 145.3 / 141.2 | 500 `exact_mismatch` fallbacks to Arco at `t0` |
| `AtLeast(t0)` | 5.0 / 5.0 | 6.4 / 6.2 | 500 projection hits at `t_R` |

Cold and restart:

| Measurement | Run 1 | Run 2 |
| --- | --- | --- |
| Arco first read, fresh store handle (cold per-handle cache), at `t0` | 909.6 | 963.0 |
| BTreeMap first read after fresh-backend build | 6.9 | 6.5 |
| SlateDB open (empty in-memory store) | 1628.5 | 1566.2 |
| SlateDB first read after fresh-backend build | 31.6 | 35.8 |
| SlateDB flush / close | 30.6 / 2385.1 | 18.1 / 1519.7 |
| SlateDB reopen on the same in-memory store | 227.0 | 236.6 |
| SlateDB first read after reopen | 353.8 | 368.1 |
| SlateDB warm after reopen, p50 / p95 (2000 hits, 0 fallbacks) | 64.1 / 308.5 | 56.6 / 88.5 |

## Reading the numbers

- Two runs on a loaded, shared host do not bound the noise; they only show
  how far these two runs differ. Across the 68 timing fields of the raw
  reports the median run-1/run-2 ratio is 1.04. The p50s differ by at most
  13% (post-reopen 64.1 vs 56.6 µs; Arco reused reader 220.0 vs 200.8 µs).
  Tails differ much more: post-reopen p95 is
  308.5 vs 88.5 µs (3.5x) and p99 1015.1 vs 107.1 µs (9.5x); maxima differ
  by up to 21x (Arco `read_at` 11890.8 vs 555.8 µs). Close took 2385.1 vs
  1519.7 µs and flush 30.6 vs 18.1 µs.
- The SlateDB warm-hit path costs about 4 µs here. It reads the watermark,
  index entry and row from one `DbSnapshot` held in the memtable.
- A fallback costs about the same as a direct Arco `read_at`, so the router
  adds little. Catch-up per advance (about 0.5 ms) is dominated by opening
  the Arco reader at `post` and reading the touched names and rows.
- Exact Arco reads get slower as the L0 suffix grows: about 127 µs at `t0`
  (2 suffix commits) and about 405 µs at `t_R` (18). The fresh-backend build
  cost grows the same way (about 43 ms vs 140 ms for 1024 tables). Those
  builds write into an empty backend, so they exclude deleting an existing
  projection's keys, which an in-place `rebuild_at` also does.
- After the flushed close and reopen, SlateDB reads come from SST blocks in
  the in-memory object store. With default features off there is no block
  or meta cache, so p50 rises to about 60 µs.

## Not claimed

These are in-process numbers on in-memory object stores (Arco
`MemoryBackend`, SlateDB `object_store::memory::InMemory`) on a shared,
loaded host. They make no live object-store, network, or Turntable
performance claim. They say nothing about crash recovery or durable
multi-revision history.
