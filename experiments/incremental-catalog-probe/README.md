# Indexed catalog state experiments

This package runs production catalog records through `arco-indexed-state` and
measures the storage work. It is not published and no product code depends on it.
The engine and its own tests are in `crates/arco-indexed-state`. The stored format
is in `docs/spec/indexed-catalog-format-v1.md`.

## Tests

| File | What it shows |
|---|---|
| `production_schema.rs` | The production schema interpreter gives the same responses, rows and errors as on the present transaction, up to 100,000 schemas |
| `commit_records.rs` | Schema, name, receipt and outbox row are published together, and a retry returns the original result after packing, consolidation and checkpoints |
| `semantic_parity.rs` | Values, generations, expiry and ranges match an independent model at every revision |
| `cache_pressure.rs` | Requests and cache use of 48 creates with maintenance |

```sh
cargo test --locked --manifest-path experiments/incremental-catalog-probe/Cargo.toml
```

Each `ARCO_*_REPORT` variable in the workflow file names a report that a test writes.
Counts from the memory backend are work, not latency.

A row above 2,048 bytes is refused by this engine but accepted by the present store.
One test shows the difference.

## HTTP shape

`scripts/loopback.py` and `scripts/fold_cost.py` run the real S3 adapter against a
local fixture and check every request. They need no cloud access.

```sh
cargo build --locked --manifest-path experiments/incremental-catalog-probe/Cargo.toml --example loopback
python3 experiments/incremental-catalog-probe/scripts/loopback.py --executable <target>/debug/examples/loopback
```

The adapter trusts a success reply as proof of the stored bytes only for S3 itself
with signed bodies. The fixture has a custom endpoint, so every immutable upload is
followed by one read. HEAD is never read back.

## Regional diagnostic

`examples/s3_diagnostic.rs` measures the same commits on S3. It needs temporary
credentials, the exact regional endpoint, a reserved dated prefix, and the source
commit in `ARCO_INDEXED_BUILD_SHA` at build time. It refuses any other host, prefix
or method, and never deletes. It is not run in CI and its results do not qualify
throughput, failover or production use.
