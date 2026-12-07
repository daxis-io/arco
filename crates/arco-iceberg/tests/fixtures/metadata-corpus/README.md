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
change. Do not regenerate them once the writers have moved: the live scenarios
then write different shapes, and the historical ones would be lost.

They were produced with:

```sh
ARCO_ICEBERG_METADATA_CORPUS_DUMP="$PWD/crates/arco-iceberg/tests/fixtures/metadata-corpus" \
  cargo test -p arco-iceberg --test metadata_corpus arco_written_metadata_matches_iceberg_rust
```

Table UUIDs, idempotency-key hashes and `last-updated-ms` values come from
that run.

`register-schemaless.metadata.json` was added later, from the same command
run on a branch whose `crates/*/src` was still identical to `b6a71f36`. The
other 20 files from that run had the same JSON shape (keys and value types) as
the files here.
