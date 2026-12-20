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
captured current revision. It rereads the bounded capture record and traverses
the state with a fresh engine cache. All external node and selected-directory
reads contribute paths, including metadata searched during resolution. Inline
pages are protected by retaining the capture record. No live HEAD is required.

The inventory is conservative at object granularity: it may retain a pack or
metadata directory containing unrelated records. It covers reads of the current
captured revision only, not every historical token encoded in its HEAD.
The existing 32-range/512-KiB session budget and a 256-page traversal limit apply.
Missing/corrupt dependencies, exhausted budgets or expiry return an error and
no partial inventory. Engine work excludes capture-record I/O.

This is a preparatory, read-only observation, not root registration or deletion
authority. The future publisher must bind exact capture bytes, logical revision,
backend/scope/domain/layout and dependency evidence while holding retention
coordination; a path list alone cannot prove liveness through concurrent GC.
Large sources require a resumable inventory before admission. This traversal
belongs to explicit retained-source preparation, never foreground schema commits.
