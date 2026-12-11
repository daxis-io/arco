# Writer lifecycle flush diagnosis

Date: 2026-12-11

Branch: `codex/slatedb-writer-benchmark`

Base: `629200c3 Add SlateDB writer lifecycle benchmark`

Both runs used the dedicated release target, 16 roots, 4 mutations per root,
one fixed execution order, SlateDB 0.16.0, `object_store::memory::InMemory`,
and 64 samples per measured path.

Commands:

```sh
WRITER_ROOTS=16 WRITER_MUTATIONS=4 \
  CARGO_TARGET_DIR=experiments/moraine-slatedb-probe/target-writer-lifecycle-release \
  cargo test --locked --release --manifest-path experiments/moraine-slatedb-probe/Cargo.toml \
  --test writer_lifecycle -- --ignored --nocapture --test-threads=1

SLATEDB_FLUSH_INTERVAL_MS=1 WRITER_ROOTS=16 WRITER_MUTATIONS=4 \
  CARGO_TARGET_DIR=experiments/moraine-slatedb-probe/target-writer-lifecycle-release \
  cargo test --locked --release --manifest-path experiments/moraine-slatedb-probe/Cargo.toml \
  --test writer_lifecycle -- --ignored --nocapture --test-threads=1
```

| Path | Default 100 ms p50 / p95 (us) | Diagnostic 1 ms p50 / p95 (us) |
| --- | ---: | ---: |
| SlateDB warm submission | 47.2 / 59.9 | 26.4 / 36.9 |
| SlateDB warm durability wait | 101,288.2 / 103,435.5 | 2,529.6 / 2,558.9 |
| SlateDB warm request-to-durable-ack | 101,337.9 / 103,495.4 | 2,556.8 / 2,587.6 |
| SlateDB cold open/fence | 153.0 / 187.5 | 147.3 / 162.8 |
| SlateDB cold durable acknowledgement | 1,372.4 / 1,488.0 | 1,362.8 / 1,448.3 |
| SlateDB cold close | 210.5 / 270.0 | 194.3 / 258.5 |
| Arco fresh authority mutation | 1,342.5 / 1,780.3 | 1,265.2 / 1,702.1 |
| Arco warm mutation | 949.6 / 1,163.4 | 897.0 / 1,145.3 |

Interpretation: in this fixture, SlateDB submission and writer open/fence are
small. The default 100 ms WAL flush cadence dominates the warm durability wait;
reducing it to 1 ms removes the roughly 100 ms tail and leaves a roughly 2.5 ms
durability path. This is a local mechanism diagnosis, not a live-S3 latency or
cost result. The mutation bodies also differ: Arco performs full format-9 table
registration while SlateDB writes three synthetic keys.
