# Indexed state production admission

Status: proposed integration contract; no indexed production admission or token
conversion is implemented. Slice A now has a legacy-only implementation; it does
not enable indexed issuance or traffic. Production-contract source pin:
`15ba8b6feb2c8aa5001debfcbead50860de95f04` (`origin/main` when inspected).
Experiment source pin: `ee00ae2abe1ad8811e78b9d3f6c8b097c9bcfc4f`.
The two pins must remain distinct in reviews and qualification.

## Objective and boundary

Move the demonstrated bounded point-validation, indexed state, journal
publication and maintenance behavior behind Arco's existing state-store and
catalog owners. A small schema mutation should touch only its required records
and authenticated paths. Production admission must preserve retained exact
reads, current authorization, original-result retries and atomic projection
intents. Faster scratch publication alone is not admission evidence.

The experimental `Token` identifies an indexed logical revision and state root.
The consumed `Successor` binds one authority context, selected HEAD and successful
physical version for speculative write preparation. Neither is a production
`StateToken`, authorization decision, retention pin or public read capability.
No conversion by copying scope/sequence/ID strings is permitted.

## Existing contracts and remaining integration

References in this table describe the pinned production source unless marked
experimental. Links identify the owning file; source pins above determine which
version a reviewer must inspect.

| Concern | Existing owner/contract | Required indexed integration |
|---|---|---|
| Exact read identity | [StateToken and state-store traits](../../crates/arco-catalog/src/state_store.rs): opaque, non-serializable token; private authenticated manifest witness; retained `read_at` | Define implementation-specific authenticated token evidence and reader dispatch. Issue a token only after selected indexed state can be resolved under the production retention contract. Equality of token fields alone is not evidence admission. |
| Logical versus physical identity | [ControlMvpStateStore](../../crates/arco-catalog/src/state_store/control_mvp.rs): selected manifest, sequence, fences and retained lineage | Preserve each committed logical ID through pack/checkpoint layout changes. A HEAD version is a physical CAS precondition, not the identity of a historical revision. Existing manifest-path readers cannot interpret an indexed root ID. |
| Durable references and retention | [PersistedAuthorityAdapter](../../crates/arco-catalog/src/state_store.rs): separates durable authority references from opaque tokens; publication revalidates protection | Define indexed retained-reference resolution, root protection and expiry behavior. Request preparation and warm caching do not extend retention. No default retention duration is chosen here. |
| Capability admission | [Format gate](../../crates/arco-catalog/src/authz/formats.rs) and [WriteIdentity](../../crates/arco-catalog/src/authz/ownership.rs): scope-bound permits and caller binding | Introduce explicit state-layout admission and compatible reader/writer selection. The existing format-9 receipt/caller marker must not be reinterpreted as permission to select the experimental journal. |
| Authorization and revocation | [CatalogAuthorizer](../../crates/arco-catalog/src/authz/enforce.rs): current permission view, tenant identity cut and principal admission | Preserve the authorizer and its freshness checks for each request. A successor may reuse storage observations but may not carry forward a permission decision. |
| Catalog mutation and retry | [CatalogAuthority](../../crates/arco-catalog/src/catalog_authority.rs): frozen request binding, receipt expiry/replay and original result | Retain the command owner. The experiment's `commit_records` bridge is branch-only qualification code: it exercises production codecs, four-record publication, caller-bound replay and lost-response recovery, but is not the complete live writer or authorization integration. Unsupported options must fail before publication. |
| Projection delivery | [Projection outbox ACK owner](../../crates/arco-catalog/src/state_store/projection_outbox_acks.rs): at-least-once delivery, durable ACK retirement before source trim | Adapt exact source resolution to the new authority. Keep the existing delivery/ACK/trim owner; a callback or a second queue is not a replacement. |
| GC and restore | [Control authority GC](../../crates/arco-catalog/src/state_store/control_mvp.rs), [generic collector](../../crates/arco-catalog/src/gc/collector.rs) and [persisted references](../../crates/arco-catalog/src/state_store.rs) | Integrate indexed HEAD, archives, packs and page closures with protected roots, retention and restore fencing. The prototype retains objects and has no production reclamation policy. |

The [older token scaffold](../spec/state-token-and-checkpoint-contract.md) remains
a record of draft exposure/retention questions. Its statements about an earlier
Tier-1 baseline are not a substitute for the implemented opaque-token and
state-store contracts above. This document does not resolve public wire exposure.

## Admission and token rules

1. Select the authority implementation by an explicit, scope-bound layout
   contract. Reject unsupported layouts and mixed-format state. Do not try the
   old authority after an indexed write or validation failure; the roots may
   represent different histories.
2. Authenticate one coherent selected HEAD and its state/history evidence using
   established codecs and integrity checks. Bind storage backend, physical root,
   authority scope, layout version, logical sequence and logical identity. The
   current manifest-only witness cannot simply hold an indexed root digest under
   its existing meaning.
3. A future crate-private token-evidence representation must distinguish control
   manifests from indexed selections and route retained reads to the matching
   implementation. Keep issuance inside the state-store owner; do not expose a
   public constructor or serialize experimental tokens into compatibility APIs.
4. Reconstruct the complete command result, retry receipt and projection intent
   under one candidate logical source. Select them atomically. A lost response
   may acknowledge only the original fully bound result recovered from fresh
   selected state; otherwise retain the existing ambiguous/conflict behavior.
5. Treat every reused successor as speculative. Fresh execution remains required
   before returning a duplicate or validation result. No-op, missing returned
   version or recovered maintenance result supplies no continuation. Competing
   publication must still fail the exact-version CAS.
6. Exact history must remain resolvable when maintenance or projection workers
   are paused. Packing and checkpointing change physical location, not token
   identity or receipt results. Missing/corrupt required evidence fails closed.

A preflight or compatibility report may record unmet requirements, but it must
not mint a token, select a HEAD, renew a retention pin or cache an authorization
decision. Adding a permissive gate with a new name would not satisfy admission.

## Migration, restore and rollback

Before cutover, pin and authenticate the source control authority and record the
full migrated scope, source sequence, logical identity and protected source
reference. Build the indexed candidate in a separate namespace and verify
catalog/name/receipt/intent equivalence before authority selection. Existing
writer and restore fences must prevent stale writers from publishing through
cutover; HEAD CAS alone is not a complete migration protocol.

The admission owner, routing/selection object, supported reader set, fence
transition and retention protection for both source and destination are open
implementation decisions. The existing identity-format marker is not that
routing object. These decisions must be explicit before a cutover implementation
is enabled; this document does not invent an accepted cutover CAS.

Rollback before any new indexed logical write may be specified against the
common verified source with fresh fencing. After an indexed write, simply
restoring the old pointer would lose committed state. Recovery then requires a
proven roll-forward/rebuild into an admitted authority, or another explicitly
specified equivalence-preserving protocol. Do not introduce two write owners or
assume a shadow copy remained current. Restore and GC must respect protected
sources, writer/root generations and the selected lineage throughout.

## Implementation sequence and review gates

| Slice | Concrete deliverable | Required proof before advancing |
|---|---|---|
| A: evidence and reader dispatch | Crate-private implementation-tagged authority evidence; legacy reader behavior preserved; unsupported indexed input rejected | No externally mintable/serializable token; backend/scope/layout binding; wrong-format and missing-witness rejection; no storage mutation or retention renewal during validation |
| B: retained indexed reader | Exact production token issuance/resolution under an explicit retention policy and persisted-reference adapter | Historical reads before/after packing, checkpointing, restart and retained-reference publication; missing/reclaimed/corrupt evidence fails closed |
| C: full catalog commit owner | Existing CatalogAuthority command and authorizer using selective indexed transactions; original receipt/intent owner retained | Fresh revocation/caller checks, unsupported-option rejection, conflict and lost-ACK recovery, byte-identical original result, complete atomic records and production error semantics |
| D: delivery and lifecycle | Existing worker/ACK/trim integration, protected-root GC and restore/migration fences | Crash redrain, ACK-before-trim ordering, retained token/receipt safety during reclamation, process death and competing writers through restore/cutover |
| E: maintained qualification | Matched serial, sustained concurrent, cold/multi-scope and cardinality workloads | All attempted foreground work and drained maintenance charged; exact fresh reads and retries; p50/p95/p99, backlog and request/byte ledgers; no qualification from a warm scratch test alone |

The experimental allocation owner can open a catalog-owned schema writer on a
ready indexed metastore. The writer uses the existing schema interpreter and
receipt and projection codecs. A trusted embedder must supply the latest
enforcing authorizer for the exact caller metastore on every attempt. The
schema, name index, bound receipt, and audit projection intent publish through
one conditional HEAD PUT. A lost response requires a fresh allow and the exact
original receipt and selected revision before it can return success. The indexed
intent stores the audit payload as inline JSON within the point-value bound.
It retains the source identity and existing logical projection contract.

This library command requires an existing parent catalog and active format
marker. Tests arrange those through fixture setup. HTTP routing, a production
exact-metastore permission source, denied-decision delivery, retained
StateToken issuance, and indexed projection drain and reclamation remain
separate from the library command.

Slice A uses private optional `ControlManifest` evidence, preserving model tokens
without a witness and identity-only token equality. A borrowed reader input
binds the exact backend, physical root, scope and configured format. Manifest
bytes must match their witness before typed format 8/9 dispatch; indexed and
unknown layouts fail closed. The existing continuation wire and persisted
reference schemas are unchanged. There is no indexed evidence variant or issuer.
See [reader evidence](../../crates/arco-catalog/src/state_store/control_mvp/read_evidence.rs).

Slices B-D depend on explicit
retention, layout-selection and lifecycle decisions above. They are not passed
by the current format vectors, schema fixture or S3 successor benchmark.

The experimental `get_many_at` reader resolves up to 128 keys under one fresh
HEAD selection and one exact-token membership check, sharing request-local pack
indexes and checkpoint pages. Complete schema/name/receipt/intent readback uses
that path. Tests cover packing, checkpointing, reopening, input bounds, forged
membership and missing history on a cold reader. This is an experimental reader
optimization, not slice B admission: it creates no production StateToken,
persisted reference or retention protection. Immutable cache hits do not prove
that the underlying objects remain present. Coordinated root protection and
production reclamation integration remain necessary before production issuance.

## Performance interpretation

### Publication time for ordinary token reads

The opt-in indexed point writer can record its clock sample in the selected
revision token in the same conditional HEAD PUT. The sample comes from the
trusted writer immediately before publication. Full token membership binds the
time to that revision. Packing and checkpointing carry the original token
forward unchanged. Untimed records keep their wire encoding and cannot supply
historical time evidence. Older readers reject the new field when they encounter
a timed token.

The indexed point reader can apply the existing control source window to a
historical token using one coherent journal selection and bounded point reads.
It checks the window before reading values and rechecks it before returning
them. A token that was current in the selected HEAD remains readable under the
current-state rule. The read creates no pin and does no dependency inventory.
Maintenance still retains all indexed history. Production issuance needs
reclamation to honor the same window, including clock skew and explicit pins.

The experimental write and maintenance changes have bounded provider evidence,
but have not replaced the production format-9 materialization/clone/checksum
path. Keep those two performance inventories separate. At the current warm
experimental boundary, request-to-response-header waits dominate ACK time;
shared-client, paired-key, payload-length-matched controls investigate that
remaining cost. They do not establish an immutable S3 floor or a Moraine win.
Preserve the [matched qualification requirements](../spec/moraine-performance-qualification.md).

## Shared engine ownership

The indexed protocol now lives in `crates/arco-indexed-state`, an unpublished,
experimental library. The harness re-exports its public interface. Engine
sources, fixed JSON vectors and the shared synthetic backend move unchanged;
canonical vector checkers and unit/CPU gates follow their new owner. Existing
wire tags, paths, tokens, authority behavior and bounds are preserved.

This removes the need for a catalog adapter to depend on the benchmark harness
(which itself uses CatalogAuthority fixtures). It does not implement protected
root capture, production token issuance, reclamation or layout selection.
The next adapter must call the existing catalog retention coordinator and use
this engine's selected-state validation; do not fork the engine or turn its
experimental Token into a production capability by relabeling fields.

## Experimental coordinated capture boundary

The optional catalog feature `experimental-indexed-capture` now publishes and
resolves immutable frozen selections through the existing retention lock,
mutation epoch and exact immutable reconciliation helper. The shared engine
supplies read-only captured views. See [capture contract](indexed-coordinated-capture.md).
These experimental records are not production retained references or registered
GC roots, and do not satisfy slice B. Complete closure protection, domain/layout
admission and production token issuance remain unimplemented.

## Protected point-reader integration

The opt-in capture owner now supplies `get_many_protected(pin_id, keys)` for
1..=128 keys at the current revision of a selected experimental protection pin.
It reuses the existing immutable pin-chain and descriptor validation, binds the
capture's exact bytes/version, then reads indexed points through a cold session.
Every consulted immutable object (including searched metadata) must belong to
the protected closure and retain its recorded version/size. The selected pin and
deadline are rechecked before values return. A read performs no writes, selects
no live HEAD, and never renews protection or replays unrelated state.

Background GC still validates the entire bounded closure. Point reads only
check consulted objects, so the remote work follows the requested paths rather
than the total descriptor object count. Descriptor decoding/path validation
remains bounded by the existing 256-object/64-KiB pilot limit. Each engine read
retains its 32-range/512-KiB budget; the existing workspace budget covers pin and
protection metadata. These are two explicit ledgers, not a single 32-read cap.

This implements protected experimental reads, not slice B production admission.
Production StateToken issuance, authority-domain/layout selection, persisted
reference dispatch, migration/restore fencing and the full CatalogAuthority
writer are still required. The immutable pin cannot be relabeled as an existing
control-manifest witness. Authorization remains a fresh catalog-owner decision.

The opt-in allocator now bootstraps the framed indexed journal for fresh
metastores. Its checked backend can be composed with `IndexedCaptureStore` to
save and protect an exact earlier revision after packing or checkpointing.
Historical capture uses the existing source window and explicitly registers
the selected revision's dependencies. This advances slice B for saved sources.
The production token issuer still needs a retention path with bounded foreground
work. The full dependency inventory belongs to explicit protection.
