# Frozen Iceberg metadata corpus

Table metadata files exactly as Arco's own routes wrote them at commit
`b6a71f36`, before the interim field-preservation fix and before Arco moved
its metadata writers onto iceberg-rust (ADR-047). Each file is named after the
scenario in `tests/metadata_corpus.rs` that wrote it, and the test checks every
file with iceberg-rust against the expectation of the same name.

These are the "written before adoption" shapes, and also what Arco wrote
before the interim stopgap (#566). Since that fix, the live scenarios keep
the fields these files lack, and `commit-upgrade-to-v3` is refused, so its
frozen file has no live counterpart. Tables created by earlier Arco
releases hold files like these, so they must keep parsing after the writers
change. Keep these historical files as captured.

To inspect what the current routes write, dump the live corpus into a new
scratch directory. The test creates the `live` directory and fails if it
already exists.

```sh
scratch=$(mktemp -d) || exit 1
ARCO_ICEBERG_METADATA_CORPUS_DUMP="$scratch/live" \
  cargo shared test --locked -p arco-iceberg --all-features --test metadata_corpus -- arco_written_metadata_matches_iceberg_rust --exact
```

Table UUIDs, idempotency-key hashes and `last-updated-ms` values come from
the historical capture.

`register-schemaless.metadata.json` was added later, by running the corpus test
on a branch whose `crates/*/src` was still identical to `b6a71f36`. The
other 20 files from that run had the same JSON shape (keys and value types) as
the files here.
