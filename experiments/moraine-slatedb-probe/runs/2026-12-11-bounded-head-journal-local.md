# Bounded HEAD journal local contract

Date: 2026-12-12

Branch: `codex/slatedb-writer-benchmark`

Parent: `bc93596b Diagnose SlateDB durability flush tails`

This is a deterministic in-memory contract slice for the proposed bounded HEAD
journal and immutable packs. It does not qualify S3, implement format-9 rows,
deliver projection outbox entries, or establish retention and GC behavior.

Implemented in `src/journal.rs`:

- conditional publication against an explicit HEAD storage version and witness;
- bounded inline journal tail with typed count and encoded-byte backpressure
  before publication;
- hash-chained exact revision witnesses;
- idempotent request receipts and changed-payload rejection;
- contiguous immutable packs selected only by a matching HEAD update;
- orphan pack visibility and scoped orphan deletion;
- pack integrity verification before reads and subsequent commits;
- cross-root prepared-plan rejection and selected-history validation before
  successor publication;
- pack consolidation so repeated pack/checkpoint cycles restore write progress;
- exact replay through packed and inline entries, including tombstones;
- serialized store snapshots and validation before a fresh authority handle
  opens them;
- seeded reference-model histories with randomized packing and consolidation;
- stale pack upload, pending publication, and lost-ack recovery boundaries;
- selected-pack and consolidated-pack exact reads after serialized reopen;

The separate `tests/catalog_semantics.rs` contract runs the same table
register/replay/collision/rename sequence through the journal and the real
`ControlCatalogAuthority`, comparing name-to-stable-ID state at equivalent
cuts. It also checks format-9 token and projection-intent provenance.

The new `ObjectJournalAuthority` persists the bounded HEAD and immutable packs
through `ScopedAuthorityStore`. Its focused `tests/object_journal.rs` contract
passed 2/2 on `MemoryBackend`: one conditional HEAD publication per eligible
commit, create-only pack upload followed by conditional pack selection, exact
reads before and after packing, reopen, and changed-payload replay rejection.
This is the storage seam required before a provider campaign; it is not yet a
format-9 catalog adapter or real-S3 result.

Focused semantic command:

```sh
cargo shared test --locked \
  --manifest-path experiments/moraine-slatedb-probe/Cargo.toml \
  --test catalog_semantics
```

That semantic test passed 1/1. The journal-focused command above passed 11/11.

Focused command:

```sh
cargo shared test --locked \
  --manifest-path experiments/moraine-slatedb-probe/Cargo.toml \
  --test journal_pack
```

The focused suite passed 11/11 tests:

- exact revisions survive packing and reopen;
- bounded-tail backpressure has no partial commit;
- lost acknowledgment replays the original result;
- only one prepared writer publishes from one HEAD;
- stale packs remain unselected and can be explicitly cleaned up;
- cross-root plans and publication over corrupted history fail closed;
- oversized HEAD candidates are rejected without a partial commit;
- consolidation restores progress after the selected-pack bound;
- serialized reopen preserves selected state and lost-ack replay;
- selected and consolidated packs remain readable after serialized reopen;
- 12 seeded histories of 40 mutations each match the reference model.

The full nested suite also passed after this change: 8 unit tests, 11 journal
tests, 1 catalog-semantics test, 16 projection tests, 3 writer lifecycle tests,
1 doc test, and 3 compile-fail doctests. Existing opt-in benchmarks remained
ignored.

This is still not a durability or provider result. The second authority handle
is restored from serialized state, but this is still not a provider or process
crash result. Pack upload-before-selection is represented logically, but crash
timing, S3 conditional requests, retention/GC and drained request or byte cost
remain unqualified.
