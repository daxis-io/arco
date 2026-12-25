# Retention contract for indexed catalog integration

The accepted direction is to inherit existing configured retention and protected
reference rules. Do not introduce a separate indexed minimum history window.
This preserves existing floors; it does not shorten them to match the generic
artifact GC configuration.

The current control implementation has a 30-day token floor. Checkpoint
protection uses the greater of that floor and its requested
`min_retention_seconds`. Durable references have their own deadlines and require
the existing coordinated source-protection publication; a deadline in a record
alone does not protect the source. Keep receipt/retry lifetime and current
authorization checks independent of historical-read retention.

## Shared deadline semantics

Reader preflight, persisted checkpoint capture and checkpoint resolution must
use the same checked deadline calculation as GC and retention-horizon planning.
An exact deadline is expired for ordinary reader protection. GC conservatively
retains at equality; it can collect only after the deadline and only when all
other protection conditions permit it.

Unknown object timestamps and unrepresentable intervals/deadlines cannot prove
that collection is safe: GC retains them. Source-protection validation requires
valid timestamps and representable deadlines or fails with a typed validation
error. An exact read of available bytes does not establish that protection. Interval
construction itself must be checked before adding it to a timestamp.

## Remaining indexed integration

Use the same coordinated retention owner for indexed roots and their complete
required data/history metadata closure. Request-local selection, decoded-page
caches and successful point reads do not create or renew protection. Packing
and checkpointing must preserve logical revision identity while protection
follows the physical objects needed by retained references.

Before issuing production indexed tokens, integrate implementation-specific
evidence, protected-root capture/resolution, reader dispatch and reclamation
with the existing authority owners. Prove source protection through concurrent
capture/GC, expiry, pack/checkpoint, restart and restore fences. Missing/corrupt
required evidence must fail closed. Keep current authorization and the existing
catalog receipt/intent owners. There is no indexed production issuer or
cutover in this change.
