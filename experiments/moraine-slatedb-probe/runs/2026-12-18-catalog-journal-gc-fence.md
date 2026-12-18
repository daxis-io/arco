# Catalog journal fenced GC lifecycle

Date: 2026-12-18

This phase implements the journal-specific lifecycle boundary identified by the
retention/GC gate. It is a prototype correctness result, not provider
qualification and not a production cutover.

## Identity

- Source commit: `d43ca88f`
- Authority format: `journal/v2/head.json`
- Pack prefix: `journal/v2/packs/`
- Local deterministic suite: 13 journal-pack tests
- Object-store-shaped suite: 5 object-journal tests
- Full experiment package: passed; existing opt-in benchmarks remained ignored

## What changed

The commit path and lifecycle path are separate capabilities:

- `ObjectJournalAuthority` may read and conditionally publish authority state.
- `ObjectJournalGc` may inventory and delete packs, but only through a
  persisted HEAD fence.

The new format boundary is intentionally isolated under `journal/v2`. The old
`journal/` writer path cannot decode or overwrite this HEAD as part of this
experiment. Existing v1 staging evidence remains historical evidence; a v2
trial requires a fresh prefix and a compatible fleet.

The v2 HEAD now carries a format marker, monotonic GC epoch, and a bounded
candidate manifest. Pack identities include the GC epoch. This prevents a pack
path deleted in one GC epoch from being reused by a later selected pack, which
also protects against a delayed delete completing after release.

GC inventory uses bounded `list_page_meta` pages. The prototype caps one scan
at 1,024 objects and one persisted candidate set at 256 objects. It validates
that every selected pack exists and matches its digest and revision bounds
before arming the fence.

Writers and packers reject new work while the fence is selected. Prepared local
plans carry the observed GC epoch and fail closed after a GC cycle. The fence
can be recovered by a new GC owner after the original in-memory lease is
dropped. Release refuses to clear the fence while any candidate remains
visible.

## Verified behavior

The deterministic suite proves retained exact reads, selected-pack protection,
stale-plan rejection, conditional fence arming, writer backpressure, orphan
reclamation, and post-GC progress. The object-store-shaped suite additionally
proves selected-pack integrity validation, a stale GC plan losing a HEAD race,
lease recovery after owner restart, writer blocking, deletion of an unselected
pack, exact read preservation, and writer resumption.

Fresh verification on this source:

```text
cargo shared clippy --locked --manifest-path experiments/moraine-slatedb-probe/Cargo.toml --tests -- -D warnings
Finished `dev` profile; exit 0

cargo shared test --locked --manifest-path experiments/moraine-slatedb-probe/Cargo.toml
8 unit tests, 1 catalog campaign, 1 catalog semantics test,
13 journal-pack tests, 5 object-journal tests, 16 rename/read tests,
3 writer-lifecycle tests, and doctests passed.
The existing opt-in benchmark tests were ignored.
```

## Provider boundary still open

No real-S3 deletion run was performed in this phase because the AWS SSO device
authorization was not completed. The following remain provider gates:

- ambiguous or delayed DELETE behavior, including versioned-bucket historical
  versions and delete markers;
- restart and resume against real S3 after zero and partial candidate deletes;
- stale in-flight publishers and provider-visible request ordering;
- real inventory pagination and object-count/byte budgets; and
- a fresh v2 hosted campaign with the actor and trace identity recorded.

The lifecycle code therefore establishes a safe prototype contract and passes
local/provider-shaped tests, but it does not claim that S3 historical versions
were reclaimed or that a real provider can meet the fence timing and recovery
budgets. No customer cutover or ADR-043 change follows from this phase.
