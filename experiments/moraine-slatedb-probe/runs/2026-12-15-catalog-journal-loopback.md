# Catalog journal S3-adapter loopback rehearsal

Date: 2026-12-15

This is a provider-protocol rehearsal, not a provider qualification or
performance result. The actor uses the real `arco-storage-s3` `S3StorageBackend`
against the contained HTTP fixture in
`scripts/tests/catalog_journal_loopback.py`. The fixture implements conditional
PUT, ETag, HEAD, GET, and range GET behavior and records every attempt.

Source checkout: `codex/slatedb-writer-benchmark` at the commit containing this
note. The executable was built from the nested workspace with Rust 1.88 and
`--offline` into `/private/tmp/arco-catalog-journal-loopback-target`.

```sh
CARGO_TARGET_DIR=/private/tmp/arco-catalog-journal-loopback-target \
  cargo build --offline \
  --manifest-path experiments/moraine-slatedb-probe/Cargo.toml \
  --example catalog_journal_s3
python3 -B scripts/tests/catalog_journal_loopback.py \
  /private/tmp/arco-catalog-journal-loopback-target/debug/examples/catalog_journal_s3 \
  --trace /private/tmp/catalog-journal-loopback-20261215-v3.json
```

Executable SHA-256:

```text
d57fb5c02a4602c23a45ee2064b1fa6815c42d395a3dd86cda1281b471158f51
```

The campaign passed these semantic gates:

- journal create, rename, and stable table identity;
- journal idempotent replay with zero PUTs;
- exact read before packing;
- pack publication followed by exact read after packing;
- stock `control/v1` create, rename, stable table identity, and replay;
- no unexpected proxy or non-loopback AWS environment was accepted by the actor.

Observed request shape:

| Arm/operation | Applied PUTs | HEAD | GET | Notes |
| --- | ---: | ---: | ---: | --- |
| Journal create | 1 | 6 | 3 | one conditional HEAD publication |
| Journal rename | 1 | 6 | 3 | one conditional HEAD publication |
| Journal replay | 0 | 6 | 3 | read-only |
| Journal pack | 2 | 2 | 1 | pack create plus HEAD publication |
| Stock create | 5 | 77 | 15 | transaction, segment, index, manifest, HEAD |
| Stock rename | 5 | 118 | 19 | same stock artifact family |
| Stock replay | 0 | 25 | 13 | read-only |

The full trace contained 478 attempts and 98,151 request-body bytes. Counts are
fixture observations only. The stock and journal physical formats are not byte
matched, and the fixture does not model provider latency, durability, pricing,
concurrent writers, lost responses, retention/GC, or background drain. Those
remain required gates before any S3 or ADR-043 conclusion.
