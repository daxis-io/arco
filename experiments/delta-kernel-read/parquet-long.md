# Native Delta long admission across Arrow 54 and 60

The worker validates a proposed Parquet file against the coordinator-finalized
Delta schema before appending it. For a Delta `long`, Arco must preserve the
integer stored in an INT64 column with an Arrow duration hint. The unit belongs
to the embedded Arrow schema. The Delta value is the original integer, with
no unit conversion. [Append admission](../../crates/arco-uc/src/routes/table_reads/delta.rs)

Both fixtures contain one nullable INT64 named `amount`, the raw value 42,
and **identical** `ARROW:schema` metadata specifying `duration[us]`. They differ
in their Parquet annotations. The test requests a Delta long from the official
Kernel default engine in an in-memory store. [Kernel test](tests/parquet_long.rs)

| Parquet logical / converted type | Default Arrow 54.3.1 | Default Arrow 60.2.0 | Kernel 0.30.1 footer and requested long | Arco admission |
| --- | --- | --- | --- | --- |
| Absent / NONE | Int64 | Duration(Microsecond) | Long, reads 42 | Accept |
| UTC timestamp in microseconds / TIMESTAMP_MICROS | Timestamp | Timestamp | Timestamp, rejects long projection | Reject with `native_delta_parquet_schema_mismatch` |

Arrow 60 restores a Duration hint only after the Parquet primitive and its
annotation resolve to Int64. Arrow 54 lacks that hint conversion. Kernel
skips the embedded Arrow schema when reading the footer and the data. Arco
uses the existing Arrow type check with this one compatibility case.
[Arrow 54 conversion](https://github.com/apache/arrow-rs/blob/e62b212cfae174e2b1f2c8e5df3c94323d98b852/parquet/src/arrow/schema/primitive.rs#L26-L100)
· [Arrow 60 conversion](https://github.com/apache/arrow-rs/blob/5d46410e46b2f5c09fc5dbdef856efcc28541c85/parquet/src/arrow/schema/primitive.rs#L16-L35)
· [Kernel reader options](https://github.com/delta-io/delta-kernel-rs/blob/89bb0848322b2ccf868954ab2f9446e5f2ddfe22/kernel/src/engine/mod.rs#L14-L22)
· [Kernel footer and data reads](https://github.com/delta-io/delta-kernel-rs/blob/89bb0848322b2ccf868954ab2f9446e5f2ddfe22/default-engine/src/parquet.rs#L422-L492)

## Fixture provenance

PyArrow 26.0.1 reproduces the 494-byte duration file reported in [#581](https://github.com/daxis-io/arco/pull/581).
Its SHA-256 is `2b35f8f91c45dbe3c6e86eb567af6dfd746c2676b3a5b9aea53ad0b8935b04e6`.
The 505-byte timestamp control has SHA-256 `28d5009e00ccb04bc500d8bac4e3afa1b66bea1b521f59476941a62a2124d5fb`.
This PyArrow code reproduces both files in an empty directory.

```python
import pyarrow as pa
import pyarrow.parquet as pq

def table(dtype):
    return pa.table({"amount": pa.array([42], type=dtype)})

pq.write_table(table(pa.duration("us")), "duration-us.parquet")
hint = pq.read_metadata("duration-us.parquet").metadata[b"ARROW:schema"]
timestamp = table(pa.timestamp("us", tz="UTC"))
with pq.ParquetWriter("timestamp-us.parquet", timestamp.schema) as writer:
    writer.add_key_value_metadata({"ARROW:schema": hint})
    writer.write_table(timestamp)
```

## Reproduction

The workspace runs both tests below on Arrow/Parquet 54.3.1. The unit test
calls the production matcher directly with all four Arrow duration units
and a UTC timestamp control. Removing only the duration alternative makes
that test fail. The integration test still exercises worker admission with
the original Parquet bytes and rejects the annotated control. On 54.3.1,
the duration fixture is inferred as Int64, so that test alone cannot
detect removal of the duration alternative.

```sh
cargo shared test --locked -p arco-uc --lib routes::table_reads::delta::tests::delta_long_accepts_arrow_duration_but_not_timestamp -- --exact
cargo shared test --locked -p arco-uc --test native_delta_parquet
```

The 60.2.0 admission check is a manual trial, not a workspace CI gate.
In a temporary copy of the review candidate based on `f9214676`, native
Delta append admission used
`arrow_schema::DataType` and `parquet_reader::arrow::arrow_reader::ParquetRecordBatchReaderBuilder`,
with `arrow-schema = "=60.2.0"` and `parquet-reader = { package = "parquet",
version = "=60.2.0", default-features = false, features = ["arrow"] }` in
the copy's UC dependencies. The same `native_delta_parquet` integration
test rejected the duration row without the duration alternative. With
the alternative restored, it accepted the duration row and still rejected
the annotated timestamp control.

The isolated official Kernel test requires the qualification manifest
from [#580](https://github.com/daxis-io/arco/pull/580). It does not run in
the production workspace. The experiment lock includes
the `arco-delta` dependencies at `300b8a54`. At `6ea0c6aa` that crate also
depends on `arco-catalog`, so use the complete pinned source for this check.
Run these commands from this branch with the #580 commit available locally.

```sh
probe=$(mktemp -d)
git archive 300b8a5468606498b7304d06da9e8d4963d58528 | tar -x -C "$probe"
cp experiments/delta-kernel-read/tests/parquet_long.rs "$probe/experiments/delta-kernel-read/tests/"
cp -R crates/arco-uc/tests/fixtures/delta-long "$probe/crates/arco-uc/tests/fixtures/"
manifest="$probe/experiments/delta-kernel-read/Cargo.toml"
cargo shared update --manifest-path "$manifest" -p serde_json --precise 1.0.157
cargo shared test --locked --manifest-path "$manifest" --test parquet_long
cargo deny --manifest-path "$manifest" --locked check --config "$PWD/deny.toml"
```

[#596](https://github.com/daxis-io/arco/pull/596) updated the production
workspace lock to `serde_json` 1.0.157 for RUSTSEC-2026-0649 and
RUSTSEC-2026-0650. The workspace advisories check passed on reviewed
head `f9214676`. This does not update the separate #580 experiment lock
at `300b8a54`, which pins `serde_json` 1.0.156. Updating only that pin
in the temporary Kernel checkout passed the test and repository policy
checks in the original qualification.

Production descriptor and bundle reads still use Arco's append-only replay.
#580 owns the finalized, digest-verified history test with a removal and a
physically present future commit. [ADR-047](../../docs/adr/adr-047-table-format-protocol-libraries.md)
gates the production switch on Phase 0 dependency, security and provider
qualification and the [#540 engine suite](https://github.com/daxis-io/arco/pull/540).
