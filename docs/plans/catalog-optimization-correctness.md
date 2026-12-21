# Catalog optimization correctness gates

Performance changes must retain observable catalog behavior and fail-closed
authority checks. A byte, request or latency result alone does not pass this
gate. This document names the regression coverage for the incremental experiment
and the existing production catalog; it does not admit an indexed backend.

## Production catalog remains the owner

The experimental constructors are not connected to production routing. The
production catalog continues using its existing command, authorization,
state-store, receipt/intent and delivery owners. The performance CI lane runs
the full catalog unit suite and the existing `catalog_authority_control_v1`
and `adr045_writers` integration suites. Ignored tests remain explicitly
unqualified, rather than being counted as passing.

Opt-in parallel immutable publication has a separate feature gate: run the four
`parallel_publication` unit tests with `experimental-parallel-publication`.
They cover waiting for every artifact before selecting HEAD, draining failed
uploads, cancellation without detached HEAD publication, and optional-anchor
dependencies. The default unit suite covers serial-default failure ordering;
journal maintenance tests do not replace these feature-specific checks.

The control integration suite includes stable object IDs, name/column indexes
and atomic projection intents; catalog/schema/table pagination pinned across
head advancement; parent renames/recreation; cascades; projection recovery;
and accepted writes with lost responses. Preserve these scenarios when changing
the production implementation. Production passing does not establish that the
experimental schema-only command bridge can perform every catalog command.

## Codec and preparation parity

The [production interpreter tests](../../experiments/incremental-catalog-probe/tests/production_schema.rs)
run with both JSON and framed HEADs. Each mode is checked against the existing
control-transaction interpreter for canonical responses and errors. Coverage
includes the full 255-byte Unicode name bound, committed row bytes and
generation, packing/fresh reads, selective work at 100/1,000/100,000 schemas,
missing/dangling parent, unsupported format, occupied name, invalid input and
oversize eligibility rejection. Competing writers, poisoned transactions,
ambiguous publication and operation limits are checked under both codecs.
Different physical body sizes are expected; semantic assertions are not replaced
with byte/work equality between the modes.

The [independent model trace](../../experiments/incremental-catalog-probe/tests/semantic_parity.rs)
runs JSON/framed crossed with fresh/successor write preparation. It covers:

- Absent/present reads, overwrites, empty and binary values, and Unicode keys.
- Staged generation versus committed generation, including overwriting keys
  that remain visible at prior historical revisions.
- Expiry hints retained with values without filtering read visibility.
- Complete/truncated ordered half-open ranges, exact boundary exhaustion,
  absent ranges and reversed bounds.
- Fresh reads immediately after publication and after packing/checkpointing.
- Cold current-revision reads of positive expiry and committed generation after
  every pack/checkpoint, including a key whose expiry is never overwritten.
- Reopening every retained historical revision against the independent map.
- Poison after invalid expiry, with no later get/put/publication and unchanged
  selected HEAD bytes/version.

The trace deliberately uses only existing public point-transaction operations.
Historical assertions cover values and ordering: the public historical point
API does not expose expiry/generation metadata, so that is not claimed here.
It adds no delete/tombstone API or catalog operation to the experimental bridge.
Production delete/cascade behavior is covered by the production integration
suite; indexed delete admission remains outside this fixture's claim.

## Existing adverse and lifecycle gates

The complete-record tests retain atomic row/name/receipt/intent publication,
caller-bound original-result retries, lost acknowledgment recovery, speculative
successor refresh and history through pack/checkpoint. The physical-frame tests
retain canonical metadata/span bounds, codec mismatch rejection, corrupt page
authentication and failed/stale/lost selections. Both localhost S3-adapter
codec lanes reopen in separate actor processes. These are memory/localhost
correctness checks, not provider durability or production qualification.

Live authorization freshness, durable indexed references/retention, projection
ACK/trim, GC, migration and restore remain separate admission gates in the
[production admission plan](indexed-state-production-admission.md). A retained
test token, cached successor or frame inspection never supplies that admission.

## Acceptance and retained proof

CI selects the exact submitted head, runs the full catalog unit suite, existing
catalog/writer integration contracts and the complete experimental suite, then
retains source identity, catalog unit output, semantic trace and transport
receipts. The shell uses `pipefail`; a log upload cannot turn failed tests into
success. Formatting, strict Clippy and independent format vectors remain gates.
Do not waive semantic failures to preserve a performance win. Investigate the
failed source/input and retain it before changing the implementation or oracle.

These finite tests are regression evidence, not a proof over every possible
interleaving. Provider-specific failures, sustained concurrency, memory pressure,
retention/reclamation and full production cutover require their own campaigns.
