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
  --trace experiments/moraine-slatedb-probe/runs/2026-12-15-catalog-journal-normal.json \
  --fault-trace experiments/moraine-slatedb-probe/runs/2026-12-15-catalog-journal-faults.json
```

Executable SHA-256:

```text
540768d4aa0094f0a646be347a5dc05a4b9064b1e0d059f252cf5909781ff21b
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
| Stock create | 5 | 75 | 14 | transaction, segment, index, manifest, HEAD |
| Stock rename | 5 | 116 | 18 | same stock artifact family |
| Stock replay | 0 | 25 | 13 | read-only |

The retained normal trace contains 471 attempts and 98,151 request-body bytes.
Counts are fixture observations only. The stock and journal physical formats
are not byte matched, and the fixture does not model provider latency,
durability, pricing, retention/GC, or background drain. Those remain required
gates before any S3 or ADR-043 conclusion.

## Fault rehearsal

The same actor and fixture then ran fresh roots for three fault cases. Their
raw traces and actor outcomes are retained in
`2026-12-15-catalog-journal-faults.json`.

- Applied journal HEAD followed by a dropped response: the process failed as
  unresolved, and replay of the same request returned the original result with
  zero PUTs.
- Two writers prepared from one HEAD: the winner applied one conditional HEAD
  PUT; the loser received 412 and did not apply a mutation; replay of the
  winner was read-only.
- Packer versus successor commit: the pack object PUT applied, the packer's
  HEAD CAS received 412, the successor committed, and a fresh reader recovered
  the successor's exact revision. The uploaded pack's object ID was absent from
  the selected HEAD. A read-only cleanup-candidate pass listed that pack as an
  orphan candidate and excluded selected pack IDs.

This does not prove provider retention or garbage collection. The prototype
has no safe conditional-delete operation, so orphan deletion and retained-token
protection remain staging gates.
