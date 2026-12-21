# Indexed production admission: implementation proposal

Status: rollout scope accepted: new metastores first; integration design proposed. This document enables no traffic.
Inspected production and experimental source: main `c303b2c5c5f742a78cd086eb70f831017c330cde`.

This supplements [the canonical admission contract](indexed-state-production-admission.md)
with implementation sequencing for the accepted new-metastore cohort. It does
not supersede that contract or establish a second admission checklist. That
contract records earlier source pins as history; this proposal uses the inspected
merged pin above. Neither document enables indexed traffic.

## Problem and first deliverable

The indexed engine, saved-source protection, and protected point reader are now
on main. Normal ControlCatalogAuthority writes still materialize the selected
state and serialize/hash the complete candidate. Owned state and streaming
checksums remove copies, but do not remove that cardinality-dependent work.

The first production deliverable is an explicitly selected indexed catalog
owned by the existing CatalogAuthority command and authorizer. CREATE SCHEMA
must validate the parent, name, retry receipt and current policy inputs against
one revision, then publish the row, name index, receipt and projection intent
atomically. Unsupported commands/options must reject before publication.

## Rollout decision

The agreed initial scope is newly allocated metastores. Existing roots stay on
their current authority; migration is a separate later project. This does not
permit inferring authority from whichever HEAD happens to exist.

For new metastores, enrollment must select one layout before its first catalog
write. This must be composed with the existing enrollment/allocation owner and
exact tenant/root binding registry; there must not be a second allocation or
retry owner. The current CatalogStorageProvisioner is workspace-shaped and always initializes
a Tier1Writer. Before indexed bootstrap, generalize that same allocation owner
to the exact metastore root and include the chosen layout/domain/codec in its
reserved operation and local identity claim. Preserve pending/ready reconciliation
and the independent registry boundary. A new schema must fail closed in readers
that do not support the selected layout. No second registry or bootstrap retry
owner is permitted; raw runtime clients must not gain allocation mutation rights.
The concrete schema evolution and bootstrap recovery protocol require source
review before activation; no accepted layout-selection CAS is assumed here.

An existing-root rollout additionally needs an authenticated migration source,
old-writer fencing, protected source/destination histories, exact equivalence
checks and a recoverable selection transition. Restoring an old pointer after
an indexed write is not rollback. HEAD CAS alone does not fence legacy writers.

## Source owners and changes required together

| Concern | Existing owner | Required change |
| --- | --- | --- |
| Enrollment and routing | CatalogAuthorityBindings and the enrollment/allocation composition | Select exactly one scoped layout; define durable identity, supported readers and bootstrap/recovery before adding an indexed registry variant. |
| Logical identity | StateToken private AuthenticatedAuthorityEvidence in state_store.rs | Add distinct indexed evidence binding backend/root/domain/layout, logical ID/sequence and selected retained membership; keep tokens opaque and non-serializable. Never store an indexed digest in ControlManifest evidence. |
| Retained reads | ArcoStateAdmin::read_at and PersistedAuthorityAdapter | Dispatch by authenticated evidence; retain historical identity across packing/checkpointing/restart; no fallback to control authority on indexed failures. |
| Retention | PersistedAuthorityAdapter::prepare_retained_source and verify_retained_source, RetainedSourceCaptureContext, existing retention coordinator and GC revalidation | Preparation does not publish or renew protection. The retained-root publisher revalidates protection inside its coordinated operation before publication. Preserve configured retention/protected-reference rules, the existing control floor and longer requested checkpoints. A source must be protected before production token issuance. |
| Mutation | ControlCatalogAuthority and schema_point_txn | Reuse the command, policy, request freezing, caller-bound retry result and projection-intent codecs. Admit indexed preparation/publication through the existing command owner. |
| Delivery | Existing projection materializer, ACK and trim owner | Resolve the exact indexed source; preserve ACK-before-trim and paused-worker readability. No second outbox. |
| Migration/restore | Existing restore and writer/root-generation fences | Reject unsupported layout transitions; implement and prove the selected rollout's transition before enabling it. |

The experimental IndexedCaptureStore is a low-level, scoped storage API, not an
authorizer or production token issuer. Its current source is workspace-shaped;
production metastore roots and domain separation require explicit binding.
Its 256-object/64-KiB protection descriptor and 30-day maximum capture window
are pilot bounds, not a replacement for configured production retention or
longer protected references. Exhaustion must remain an error, not a partial root.

## Implementation order

1. Specify and review the enrollment/layout selection and recovery contract for
   the accepted new-metastore scope. Trace all legacy writers, enrollment retries and restore
   entry points; document how each obeys or is fenced by that selection.
2. Implement the complete retained indexed reader with implementation-tagged
   token evidence and the persisted-reference adapter. Shared codecs and the
   protected point reader remain the engine; do not fork them. Meet configured
   retention and exact domain/root binding before production token issuance.
3. Integrate CREATE SCHEMA through the catalog command owner. Preserve current
   authorization, revocation and caller admission on fresh/replayed requests.
   Publication uses the selected authority HEAD's observed physical-version CAS
   precondition and atomic receipt/intent data. This is separate from initial
   layout selection.
4. Integrate projection delivery, trimming and lifecycle/recovery for this
   supported slice before enabling production writes. Unsupported operations
   reject explicitly and may not fall back to a divergent control history.
5. Enable only the reviewed rollout cohort after functional and performance
   qualification. Keep direct quiet-metastore operation; writer routing and
   group commit are later measured decisions.

## Acceptance and accounting

For each step record exact source and executable identity. A green experimental
fixture is not production command, provider or migration qualification.

- Wrong backend/root/domain/layout and missing or forged evidence fail closed.
  Authorization is refreshed by the catalog owner; saved storage evidence does
  not carry a prior permission decision.
- Retained exact reads survive packing, checkpointing, cache eviction, restart,
  paused maintenance and paused projection workers. Expiry never returns values.
  Missing/replaced objects and GC evidence changes reject before deletion.
- Duplicate requests return the original complete result; changed payload/caller
  rejects. Lost ACK, cancellation, competing writes and process death do not
  acknowledge unselected state or create a second retry/outbox owner.
- A real CatalogAuthority CREATE SCHEMA at 100/1,000/100,000 unrelated schemas
  performs zero unrelated-row replay and zero whole-state checksum calls. Track
  bytes, page depth, catalog metadata requests and engine requests separately.
- Eligible small commits use one foreground conditional publication, with all
  index misses and CAS retries charged. Count packing/checkpoint/GC/outbox work
  after drain, and prove maintenance backlog stays bounded.
- Match Arco and Moraine semantics/host/storage class and report cold/warm
  p50/p95/p99, useful successful throughput, visibility, failures and total work.
  The existing 20%-lower-median / 25%-higher-throughput bar still applies.

Main qualification is running independently on the exact inspected SHA. The
previous successful profile uses the production format-9 command on a synthetic
MemoryBackend. It seeds/consolidates before measurement; three mutations per
lane and no-op post-lane maintenance do not establish sustained maintained S3
performance. Raw per-run evidence stays outside the public source tree.
