# Receipt: release benchmark after the review fixes, 1024 tables, 16 renames

Two runs of the same command at the same clean commit. Raw reports:
[`run1.json`](2026-12-06-review-fixes-release-1024-tables.run1.json),
[`run2.json`](2026-12-06-review-fixes-release-1024-tables.run2.json).
The earlier receipt for the old commit `01474adf` is
[`2026-12-06-release-1024-tables.md`](2026-12-06-release-1024-tables.md).

## Provenance

| Field | Value |
| --- | --- |
| Measured commit | `a6312401be60032649e53c688ca00f025add3bf4` (review fixes; `git status` clean before the runs) |
| Base | `7540acf55ffaa543246b4e3b0dfea9f4cde1fe79` (`a6312401` -> `73867b83` -> `01474adf` -> base) |
| Branch | `polly/moraine-slatedb-read-probe` |
| Toolchain | `rustc 1.88.0 (6b00bc388 2025-06-23)`, `cargo 1.88.0 (873a06493 2025-05-10)`, `aarch64-apple-darwin` |
| Profile | this workspace's `release` profile: opt-level 3, no LTO, `debug = "line-tables-only"` |
| SlateDB | 0.16.0, `default-features = false` |
| Machine | Apple M4 Max, 16 cores, 64 GiB, macOS (Darwin 25.6.0) |
| Host load | shared host running other cargo builds: 1/5/15-min load average 37.5/26.4/24.2 at run 1 start, 33.1/27.1/24.6 at run 2 start |
| Run 1 | started 2026-12-06T03:39:40Z, incremental release build 19 s, test 64.8 s |
| Run 2 | started 2026-12-06T03:41:04Z, test 56.5 s |

## Command

From the repository root, with no `PROBE_*` environment variables set
(1024 tables, 16 renames, 2000 samples, 200 warm-up lookups):

```sh
cargo shared test --locked --release \
  --manifest-path experiments/moraine-slatedb-probe/Cargo.toml \
  --test rename_read -- --ignored --nocapture --test-threads=1
```

## What changed since the old receipt

- Lookups: the projection read now maps a backend error to a counted
  `projection_unavailable` fallback instead of returning it. On the measured
  paths no backend error occurs, so the operations per lookup are unchanged.
- Ingestion: every fixture mutation, including the maintenance check, takes
  one lock and reads the head first; a commit also reads it afterwards.
  Seeding therefore does three extra head reads per commit (two around the
  registration, one in the maintenance check). Renames read the head before
  and after, as they did already. Seeding is not a measured path.
- The report's build timings are now named `*_fresh_backend_build_*`: they
  build a projection into a fresh, empty backend.

## Results (microseconds unless noted; run 1 / run 2)

State as before: one schema, 1024 tables (313,472 bytes of row JSON, 1026
seed commits, 64 maintenance publications), `t0` = sequence 1026, 16 issued
renames to `t_R` = 1042, 18 commits in the L0 suffix at `t_R`. Same lookup
mix (40% renamed-new, 40% renamed-old, 10% unrenamed, 10% never
registered), every answer asserted equal to the exact Arco read.

Warm, `Exact(t_R)`, 2000 samples per path:

| Path | p50 | p95 | p99 | Projection hits | Fallbacks |
| --- | --- | --- | --- | --- | --- |
| Arco `read_at(t_R)` per lookup | 422.0 / 410.3 | 566.4 / 470.0 | 2030.5 / 555.6 | n/a | n/a |
| Arco, one pinned reader reused | 255.3 / 235.8 | 283.5 / 292.9 | 337.5 / 353.8 | n/a | n/a |
| BTreeMap projection | 1.0 / 1.2 | 1.8 / 1.7 | 2.0 / 2.1 | 2000 / 2000 | 0 / 0 |
| SlateDB projection | 3.9 / 4.1 | 5.0 / 5.5 | 5.4 / 12.9 | 2000 / 2000 | 0 / 0 |
| SlateDB after flushed reopen | 59.6 / 60.0 | 97.1 / 100.8 | 113.5 / 135.4 | 2000 / 2000 | 0 / 0 |

Frozen projections (still at `t0`) asked for `Exact(t_R)`:

| Path | p50 | p95 | Fallbacks |
| --- | --- | --- | --- |
| BTreeMap router | 416.1 / 413.4 | 473.5 / 494.2 | 2000 `watermark_behind` (both runs) |
| SlateDB router | 416.3 / 414.0 | 486.2 / 502.2 | 2000 `watermark_behind` (both runs) |

Catch-up and fresh-backend builds:

| Operation | Run 1 | Run 2 |
| --- | --- | --- |
| BTreeMap apply, per advance (16), p50 / p95 | 525.7 / 804.1 | 564.3 / 861.3 |
| SlateDB apply, per advance (16), p50 / p95 | 559.3 / 1210.2 | 537.9 / 943.3 |
| BTreeMap fresh-backend build at `t0` (1024 tables, 2050-op batch) | 45.2 ms | 44.7 ms |
| SlateDB fresh-backend build at `t0` | 44.1 ms | 43.7 ms |
| BTreeMap fresh-backend build at `t_R` | 138.8 ms | 140.1 ms |
| SlateDB fresh-backend build at `t_R` | 141.4 ms | 145.1 ms |

Old revision on the caught-up SlateDB projection (500 samples):

| Requirement | p50 | p95 | Served |
| --- | --- | --- | --- |
| `Exact(t0)` | 127.5 / 129.6 | 146.4 / 159.0 | 500 `exact_mismatch` fallbacks to Arco at `t0` |
| `AtLeast(t0)` | 5.1 / 5.1 | 6.7 / 6.5 | 500 projection hits at `t_R` |

Cold and restart:

| Measurement | Run 1 | Run 2 |
| --- | --- | --- |
| Arco first read, fresh store handle (cold per-handle cache), at `t0` | 921.9 | 871.4 |
| BTreeMap first read after fresh-backend build | 18.1 | 9.1 |
| SlateDB open (empty in-memory store) | 1660.2 | 535.4 |
| SlateDB first read after fresh-backend build | 26.6 | 22.2 |
| SlateDB flush / close | 12.4 / 1347.6 | 19.3 / 1560.9 |
| SlateDB reopen on the same in-memory store | 189.9 | 236.2 |
| SlateDB first read after reopen | 156.0 | 205.6 |

## Reading the numbers

- Two runs on a loaded, shared host do not bound the noise. These two
  differ little at p50 and much more in single-sample measurements and
  tails: Arco `read_at` p99 2030.5 vs 555.6 µs, SlateDB-hit p99 5.4 vs
  12.9 µs, SlateDB open 1660.2 vs 535.4 µs.
- The old receipt's post-reopen p95 differed 308.5 vs 88.5 µs between its
  two runs. Here it is 97.1 vs 100.8 µs. Four runs over two commits are
  still not a noise bound.
- The same pattern as before: warm hits about 1 µs (BTreeMap) and about
  4 µs (SlateDB, memtable) against about 410-420 µs for an Arco `read_at`
  at an 18-commit L0 suffix. Fallbacks cost about a `read_at`. Catch-up is
  about 0.5 ms per advance. Building 1024 tables into a fresh backend takes
  about 44 ms at `t0` and about 140 ms at `t_R`; an in-place rebuild also
  deletes the old projection's keys, which is not timed.

## Not claimed

These are in-process numbers on in-memory object stores (Arco
`MemoryBackend`, SlateDB `object_store::memory::InMemory`) on a shared,
loaded host. They make no live object-store, network, or Turntable
performance claim. They say nothing about crash recovery or durable
multi-revision history. The revision feed is the probe's single-writer
test fixture, not an Arco change stream. Only the fixture wrote the
authority during these runs. No multi-writer safety or concurrent-write
detection is claimed (see the README's "Single-writer assumption").
