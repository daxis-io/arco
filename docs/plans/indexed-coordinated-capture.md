# Experimental coordinated indexed capture

The opt-in `arco-catalog/experimental-indexed-capture` feature provides a
catalog-owned `IndexedCaptureStore`. It uses the shared indexed engine and the
existing workspace retention lock, durable mutation epoch and exact immutable
publication reconciliation. It adds no production StateToken issuer, authority
selection, persisted-reference adapter or registered GC root.
It is an explicit saved-source operation, not a step on every catalog mutation.

Capture claims a `CatalogCheckpointPublish` epoch before selecting one coherent
indexed HEAD. It writes a bounded immutable record at a capture-ID-derived key
under the experimental namespace. The record binds version, capture ID,
workspace scope, epoch, deadline and encoded frozen HEAD. Repeating the same ID
and deadline returns the original source, even after HEAD advances. Changed or
expired deadlines fail; reads never renew them. The maximum capture window
reuses the existing control source window, without adding a minimum duration.
Longer requests fail explicitly; support for longer configured lifetimes needs
the later protected checkpoint/closure integration.

Resolution reads the bounded record, validates its identity/scope/deadline and
uses the explicitly configured codec. The engine authenticates selected token
membership and required pages against the frozen selection. It never falls
back to live HEAD, and its read-only view cannot publish a mutation or create a
writer continuation. One view shares the existing bounded read session; its
work counters cover engine work, while the catalog owner accounts separately
for record/coordinator I/O.

`capture_at` selects an exact committed indexed token from the same coherent
HEAD, including a revision already moved into a pack or checkpoint. Version-2
capture records add that token to the frozen selection. Current-revision
records retain version-1 encoding. A retry must name the same token, capture ID
and deadline, and an older reader refuses an unsupported record. The existing
`protect` and point reader use the explicit revision's membership and page
paths. A new metastore can compose this with its checked allocation backend.
The checked backend continues to verify live allocation evidence, so losing its
live indexed HEAD still requires recovery. This saved source issues no
production StateToken and does no work on the schema acknowledgment path.

The durable epoch, not lease expiry alone, excludes other retention mutations.
A successful exact readback reconciles a lost immutable PUT response.
Cancellation or an unresolved publication leaves the epoch in flight; the
existing explicit retention recovery protocol is required. This adapter adds
no second recovery owner or automatic timeout-based settlement.

The capture record is not a production retention guarantee. Referenced pages,
packs and checkpoint metadata are retained by the experimental layout, which
has no production reclamation policy. A captured HEAD may refer to immutable
objects outside the record; copying the HEAD is not copying its complete
closure. Before admission, register protection for that complete closure with
the existing GC/restore owner and verify concurrent capture/reclamation,
expiry, restart and restore fences. Production evidence must also bind the
configured authority domain/layout and durable reference membership. The
experimental workspace token must not be relabeled as a production token.

Fresh authorization and original-result receipt/intent ownership remain with
CatalogAuthority. This feature has no HTTP route and supplies no authorization
decision. Reading an available frozen source after live HEAD is removed proves
snapshot resolution, not a restore, safe cutover or GC qualification.

## Bounded dependency inventory

The capture adapter can inventory the immutable object paths required by the
captured revision. It rereads the bounded capture record and traverses
the state with a fresh engine cache. All external node and selected-directory
reads contribute paths, including metadata searched during resolution. Inline
pages are protected by retaining the capture record. No live HEAD is required.

The inventory is conservative at object granularity: it may retain a pack or
metadata directory containing unrelated records. It covers the captured revision
and its membership evidence. Other revisions in the frozen HEAD are outside
that inventory.
The existing 32-range/512-KiB session budget and a 256-page traversal limit apply.
Missing/corrupt dependencies, exhausted budgets or expiry return an error and
no partial inventory. Engine work excludes capture-record I/O.

This is a preparatory, read-only observation, not root registration or deletion
authority. The future publisher must bind exact capture bytes, logical revision,
backend/scope/domain/layout and dependency evidence while holding retention
coordination; a path list alone cannot prove liveness through concurrent GC.
Large sources require a resumable inventory before admission. This traversal
belongs to explicit retained-source preparation, never foreground schema commits.

## Resumable preparation for larger sources

`inventory` starts an in-process cursor for one frozen revision. Each
`advance` visits at most eight new pages with cold caches, within the existing
32-range/512-KiB session limits. Completed page references and conservative
object paths accumulate; complete paths are unavailable until the frontier is
empty. A step commits cursor progress only after its reads succeed, so failure
or cancellation can be retried. A 100,000-page total bound remains fail-closed.
The existing single-session `dependency_paths` method keeps its original bound.

The catalog cursor rereads the same capture record and checks its deadline on
every advance and rechecks bytes, object version and expiry after traversal,
before committing progress. Reading never renews it. This is explicit retained-source
preparation, not a schema-commit step. Progress is process-local: a restart must
start preparation again. The cursor must remain under the existing retention
coordination when used for publication. Its accumulated observations are not
simultaneous liveness evidence, a registered GC root, or permission to delete.
A publisher still needs binding, protection and final revalidation before any
production retained token can be issued.

## Experimental protected closures

`protect(capture_id, pin_id)` publishes an internal GC root through the existing
retention lock, mutation epoch, immutable-write reconciliation and selected pin
protocol. This adds an experimental target kind; it is not production slice B
admission. The source capture deadline is preserved, without a new minimum or
renewal. The publication path prepares the complete inventory while excluding
cooperative reclamation and records exact object versions. It bounds a root to
256 objects and a 64-KiB content-addressed descriptor. Large raw page closures
fail before pin selection; packing can reduce object count. This work belongs
to explicit source preparation, never a schema commit.

Generic GC and unbounded streamed root enumeration validate the immutable pin,
descriptor, source capture and dependency metadata, then retain their exact
paths. Bounded control GC uses the existing workspace I/O budget and records
object versions for final revalidation. Exhausted budgets fail closed. A lost selector ACK
is reconciled through exact bytes. A completed immutable revision without a
selector is retried against its original descriptor and deadline. Unresolved
publication/cancellation leaves the existing epoch in flight and requires its
existing recovery protocol. Unknown target kinds fail closed in feature-off
binaries. This does not implement production retained reads, authority-domain
layout admission, cross-layout restore, default indexed GC or token issuance.
