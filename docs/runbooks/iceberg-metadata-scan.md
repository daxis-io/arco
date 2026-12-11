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

This command scans all 21 frozen I1 fixtures in filename order.

```sh
corpus=crates/arco-iceberg/tests/fixtures/metadata-corpus
cargo shared run --locked --quiet -p arco-iceberg --example scan_metadata -- \
  "$corpus"/*.metadata.json
```

Expect exit 1 with 17 accepted files and these four refusals.

| Fixture | Refusal |
| --- | --- |
| `commit-upgrade-to-v3` | Missing v3 `next-row-id`. |
| `register-v3` | Missing v3 `next-row-id`. |
| `register-schemaless` | Missing current schema ID 0. |
| `commit-empty-summary` | Missing snapshot 5's `summary.operation`. |

The v3 diagnostic retries with an in-memory copy. The original bytes
determine the verdict and the scan leaves every input untouched.

The scanner applies strict upstream parsing to each supplied document.
[Arco REST loads](../iceberg-engine-compatibility.md#published-metadata-reads)
apply separate compatibility rules. This local check covers only the supplied bytes. Provider inventory, metadata referenced by
these files, round-trip preservation, GC and rollback compatibility, and the production
writer switch remain outside its scope.
