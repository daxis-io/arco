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
| `commit_load/` | Latency, group sizes, queue and requests of grouped commits under random arrivals, in simulated time |

```sh
cargo test --locked --manifest-path experiments/incremental-catalog-probe/Cargo.toml
```

Each `ARCO_*_REPORT` variable in the workflow file names a report that a test writes.
Counts from the memory backend are work, not latency.

A row above 2,048 bytes is refused by this engine but accepted by the present store.
One test shows the difference.

## Load of grouped commits

`commit_load/` sends schema creates to one committing server at a given rate,
whatever its speed, and prints one JSON line that starts with `commit-load` for each
history, rate and upkeep policy. Latency counts from the arrival. Either the writer
waits for the checkpoint, or the checkpoint runs beside it through the same engine
call. An overlap can then force either side to try again.

The counts at the end of the window are one view. The group in progress then goes on,
and the report also says how its commands settled. An unknown outcome is not a known
failure, because the write may have been applied. Each figure per change names its
scope: groups saved inside the window, or the whole run with that last group.

The result says how the engine's requests add up, not how fast a store or a server
is. A short run that does not keep up with its load shows only that. It gives neither
a capacity nor a steady state. These things are simpler than in a real server:

- The default delays are invented, and the engine's CPU time counts as zero.
- Storage identity checks, permission loading, tenant reads and HTTP are missing, and
  a reply from storage proves the upload.
- Each run starts with an empty cache. The report lists the groups in order with their
  immutable reads, so that the warm-up can be seen.
- The tree is loaded in bulk with pages 12 of 16 full. Small filler commits then bring
  HEAD to the wanted number of packs.
- There is one server, one parent catalog, and only creates. Their names are scattered
  over the old names on purpose, and their identifiers grow.
- The receipt and the audit intent have about the present sizes, but filler as
  contents. Their keys have the present form, but come from a hash of the identifier.
- The server looks at the number of packs in HEAD without a counted or delayed read.
- After a conflict it tries again at once and without limit. A new try can take in
  later arrivals and end at another command. The production writer waits between tries
  and gives up after a fixed time.
- Commands that arrive after a group has started wait for the next one, and every
  group reads HEAD first.

```sh
ARCO_COMMIT_LOAD_RATE=10 ARCO_COMMIT_LOAD_SECONDS=60 cargo test --locked --manifest-path \
  experiments/incremental-catalog-probe/Cargo.toml --test commit_load load_on_a_small
```

`ARCO_COMMIT_LOAD_SAMPLES` names a JSON file with an array of milliseconds for each of
`RangeGet`, `CreatePut` and `ConditionalPut`. Keep measured files out of the repository.
`RATE`, `SECONDS` (used with `RATE`), `SEED`, `CHECKPOINT_AT` (packs in HEAD), `LARGE` (schemas) and
`OUTSIDE_MS` have the same prefix. The last one is a fixed time before each group for
the missing parts. `LARGE` is 20,000 by default to keep CI short, and at most 100,000,
where the trees start with the same five levels but many more pages. Timers have a resolution of one millisecond.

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
