# Scan local Iceberg metadata before switching writers

From the repository root, pass one or more local, uncompressed table metadata JSON files.
The scan uses the iceberg-rust version in `Cargo.lock` (0.11.0).

```sh
cargo shared run --locked --quiet -p arco-iceberg --example scan_metadata -- table.metadata.json
```

Each output line identifies the supplied path and, for readable files, the SHA-256 of the
exact bytes passed to `iceberg::spec::TableMetadata`. Files are reported in argument order.
`ACCEPTED` means the reader parsed those bytes. `REFUSED` gives the reader error or the
I1 corpus diagnostic for that error. `UNREADABLE` means the file could not be read.
The command exits successfully only if at least one file was supplied and every file parsed.

This command reproduces the historical refusals alongside a valid control.

```sh
corpus=crates/arco-iceberg/tests/fixtures/metadata-corpus
cargo shared run --locked --quiet -p arco-iceberg --example scan_metadata -- \
  "$corpus/register-v3.metadata.json" \
  "$corpus/register-schemaless.metadata.json" \
  "$corpus/commit-empty-summary.metadata.json" \
  "$corpus/create-unpartitioned.metadata.json"
```

Expect exit 1. The first three files lack the v3 `next-row-id`, the current schema,
and snapshot 5's `summary.operation`, respectively. The unpartitioned v2 control parses.
For the v3 diagnostic the corpus retries with an in-memory copy. The original bytes
determine the verdict and the scan leaves every input untouched.

This local check covers only the supplied bytes. Provider inventory, metadata referenced by
these files, round-trip preservation, GC and rollback compatibility, and the production
writer switch remain outside its scope.
