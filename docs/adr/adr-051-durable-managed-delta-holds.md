# ADR-051: Durable managed Delta holds and reclamation on R2

## Status

Proposed

2027-01-01 · Arco Catalog

[Implementation plan](../plans/2027-01-01-910-r2-retention.md) ·
[Issue #910](https://github.com/daxis-io/arco/issues/910) ·
[Issue #652](https://github.com/daxis-io/arco/issues/652) ·
[Draft PR #675](https://github.com/daxis-io/arco/pull/675)

Acceptance decides the architecture. Enabling a hosted workspace requires
separate evidence. No runtime change or provider qualification is claimed here.

## Context

A client such as Turntable may need to reproduce last month's result while the
managed Delta table continues to advance. A Flow task may need the same version
for only five minutes. Each reader needs its own authorization and lifetime.
Both must protect the exact same bytes from every Arco collector.

The [existing profile](../guide/src/reference/flow-managed-delta-snapshot.md)
binds a verified descriptor to a fixed-duration Flow plan. Its inventory counts
128 descriptor records and 384 pin records including release reservations.
Expiry stops protection but leaves the records charged. The memory reclaimer
checks several objects at the instant it deletes a pin. Its storage assumptions
do not hold across processes. An interrupted request on R2 can outlive its
worker and a later lock holder.

With 24 lifetime holds, the 25th daily report could be refused even after
all 24 predecessors had released their holds. Renewing through an ever-longer
predecessor chain would also make verification depend on past use. The
current bounded pin reader walks the chain and refuses revisions above
1,024. We need space proportional to live work and bounded recovery
obligations.

## Decision

**Build one Arco retention service on R2 for managed Delta readers and named
owners. Make acquisition, renewal, release, recovery and metadata reclamation
part of the same deliverable.** Run the same state machine against memory for
deterministic tests. Keep the first provider profile opt-in, synthetic,
co-located and limited to the currently verifiable small-table format.

### 1. Ownership and identity

Arco owns retention, publication and collector coordination. The application
stores the opaque hold ID with its own release, parameters and result evidence.
Flow owns plan and attempt validity. A hold confers no permission to read.
Recheck present authority on every operation, including retries, lookup, list
and disclosure. A revoked caller loses access even while the bytes remain
protected. A duly authorized retention administrator can release abandoned holds.

Bind a hold to the approved storage authority and allocation, tenant, workspace,
catalog, stable table ID and placement, explicit Delta version, snapshot identity
and verified descriptor digest. The descriptor names the exact log and data
objects with lengths and digests. Arco derives and verifies it from the registered
table. Reject unverified paths, implicit latest, unsupported layouts and scope
mismatches. Names may change. A drop, recreation or restore must never redirect a
hold to other bytes. A hold preserves file dependencies. Historical catalog
resolution and historical permissions have separate contracts.

| Consumer | Binding | Lifetime |
| --- | --- | --- |
| Named owner, including a Turntable release | Authorized principal and stable, scoped owner reference | Up to seven days from each accepted grant or renewal. Renew repeatedly while active. |
| Flow reader | Accepted plan and individual reader ID, with existing attempt checks | Fixed five minutes. No extension through the general API, retry or heartbeat. |

Use one logical hold per dependency lifetime. Share a verified descriptor for
identical scoped snapshots. A second owner releasing its hold cannot shorten
the first owner's protection. Preserve the current source size, file layout and
descriptor checks, including the 8 MiB source and 16 KiB descriptor bounds.

### 2. One selected set per enrolled workspace

Introduce one known key relative to the existing workspace root,
`retention/managed-delta-holds/v1/current.json`. Register it through the Arco
path registry. It is the bounded current state for these holds. The catalog
HEAD continues to select catalog revisions. No catalog write or table commit
needs a second commit to this object. No per-process cache, Turntable database,
object listing or scheduler decides which files survive.

The first R2 format stores the following fields together in canonical bytes.

| Record | Required contents |
| --- | --- |
| Envelope | Type, format version, allocation and scope, monotonic generation, fresh publication ID, previous generation and digest, operation or batch ID, time floor and policy version |
| Holds | Never-reused hold ID, owner kind and binding, exact target reference, logical revision, created time, last change, exclusive deadline and state |
| Descriptors | One verified descriptor per distinct target in the set, keyed by scoped identity and digest |
| Replay evidence | Bounded operation identity, request digest, result and expiry. Retain only the evidence needed to resolve a retry. |
| Accounting | Counts at publication, distinct descriptor bytes, replay bytes and reserved maintenance headroom, checked against decoded content at the recorded time |

Reuse the existing domain validation, pin lifecycle rules and retained-root
enumeration interfaces. Store the latest verified logical revision inline.
A new revision validates its predecessor under the write fence. It does not
require retaining or rereading every earlier revision. The selected bytes form
a complete checkpoint. Audit history, if required, uses the existing audit
delivery contract and cannot be silently trimmed with retry evidence.

This encoding deliberately replaces the three physical pin slots for **new**
managed holds in enrolled workspaces. It lets Arco retire a hold and its last
unreferenced descriptor in the same conditional replacement. No R2 DELETE,
second descriptor index or unbounded chain is needed. Keep the root outside
the smaller mutation epoch. Set an explicit byte ceiling within the bounded
reader and finalization budgets before any enrollment. Oversize requests fail
before publication. The plan requires a worst-case size and cost test.

Initialize the empty root exactly once by conditional create under exclusive
provisioning control. Bind its expected presence and allocation to durable
enrollment outside the disposable payload. Once enrolled, a missing, malformed,
foreign, unsupported or unexpectedly restored root blocks retention changes,
affected reads and collection. Never auto-create an empty replacement. Never
roll back a root or reuse an old publication identity, including during restore.

The workspace epoch carries a witness to the last settled set — allocation,
generation, publication ID and digest. Every claim, unrelated writer and
recovery path must preserve that witness. Verify it against the root before
use. Only settlement of a verified candidate or barrier changes it, in the
same epoch CAS that ends exclusion. An epoch without the witness is invalid
after enrollment. A joint rewind of the epoch and root is undetectable by
either alone. Exclude it operationally. A whole-store recovery requires a
fresh allocation and verified reconciliation before serving or collecting.

### 3. Multi-writer publication

Every authorized replica may prepare work, contend, recover and sweep. Use the
existing workspace retention lease and durable mutation epoch to coordinate
with GC, repair and restore. Serialization is local to the affected workspace's
retention changes. No permanent writer, global sequencer or in-memory mutex
is required. A preferred writer may batch requests for efficiency. It obeys
the same fences as every other replica.

1. Resolve the explicit version and prepare work outside the critical section
   where safe. Acquire the workspace lease, claim the epoch conditionally and
   read the exact current set. Recheck current authorization, object identity,
   source proof, mutation preconditions, deadlines and budget. Recompute from
   the winner on contention. A stale draft must never overwrite the winner.
2. Build one deterministic successor and its replay results. Persist an armed
   hold-publication intent by conditional update of the claimed epoch **before**
   sending a root write. Bind the host authority, workspace allocation, exact
   predecessor ETag and digest, successor generation, publication ID and digest,
   operation IDs and the exact digest of a precomputed recovery barrier.
   Include the barrier's fresh ID and all inputs needed to reconstruct it
   from the predecessor without consulting the clock. Use fixed-size hashes.
3. Verify the selected intent and live lease. Issue a conditional PUT against
   the exact predecessor ETag. The successful root compare-and-swap (CAS)
   selects the entire change. An armed attempt may submit only those bytes
   against that predecessor. Never rebase an armed request or retry it as an
   unconditional write.
4. Verify exact selected bytes, settle that same armed epoch by CAS and release
   the lease. Return success only after durable resolution and a fresh scope
   and deadline check. A lost response is recoverable through the operation ID.
   Lease loss stops the writer. Already dispatched requests remain possible.

[R2 conditional writes](https://developers.cloudflare.com/r2/reference/consistency/)
serialize competing conditional updates to a key. This protocol needs no
multi-key transaction. For a read, sample the settled epoch before and after
reading the set and require the same epoch version and matching witness. It also coordinates operations outside this hold set.
Use the single-part ETag from an authenticated read as the precondition,
and a separate canonical digest as content evidence. Verify a fresh CAS
token on every generation. The lease and epoch must also reject stale writes
after takeover. Neither lock expiry nor a head read can substitute for CAS.

### 4. Recover interrupted writes before proceeding

A takeover holder reads the durable epoch and exact root using the same approved
storage authority. It may settle only with one of the following proofs.

| Observed state | Required action |
| --- | --- |
| Claimed, no armed intent | Prove the operation kind forbids dispatch before arming. CAS the exact claim to settled. A delayed arm using its old version must fail. |
| Exact candidate selected | Verify the candidate digest, scope, generation and operation results. Settle as committed. Recover the original outcome. |
| Exact predecessor remains | CAS a barrier against that predecessor. The barrier carries the unchanged logical set and a new generation and publication ID fixed by the intent. It invalidates any delayed candidate PUT. |
| Barrier selected | Verify its exact bytes. Settle as superseded. A still-valid request may be evaluated anew after settlement. |
| Ambiguous response to either CAS | Reread and classify again within a bounded budget. On exhaustion leave the intent intact for another recovery pass. |
| Any other root, scope, epoch or corrupt evidence | Refuse settlement, stop affected work and alert. Preserve the evidence. |

Candidate and barrier must be distinguishable even with identical business
content. Both compete for the same predecessor. Only one can succeed. A
predecessor read, timeout, lease expiry, worker restart or failed conditional
request alone proves neither outcome. If settlement itself is uncertain,
reread the epoch and replay receipt. Never clear a newer holder's epoch.
Automatic recovery and the existing operator override must reject attempts to
clear an armed hold operation outside this protocol.

For example, replica A sends a renewal against generation 17 and loses its
connection. Replica B still sees 17. If B merely clears the epoch, A's late
PUT can install a renewal after a collector has already considered the hold
expired. Instead B conditionally writes barrier 18b while A's candidate 18a
may still be in flight. If 18b wins, A's condition is permanently stale. If
18a wins, B recovers that exact renewal. Either way, the next collector sees
a verified outcome. The suffixes here distinguish publication IDs within
the same proposed generation.

This incorporates #675's durable intent, takeover and evidence checks. Its
fixed array of selector, release and initial pin versions is specific to the
earlier layout. [PR #672](https://github.com/daxis-io/arco/pull/672) addresses
exact-version deletion on AWS S3 and excludes R2. Keep it scoped to that use.

### 5. Lifetime, replay and reclamation

Use a trusted UTC clock with a documented uncertainty bound. Validate renewal
eligibility under uninterrupted retention exclusion before arming. Admit it
only while definitely active and only for a strictly later, fixed absolute
deadline. Use a conservative time interval including the persisted time floor.
If a write crosses the old deadline during recovery, retain protection through
the unresolved epoch and honor the winning fixed deadline. No read or positive
liveness claim is allowed during uncertainty. Never recompute time on replay.
Deny a read unless definitely live. Reclaim by time only once definitely
expired. On clock regression or unavailable bounds, stop time-dependent work.

- Acquisition assigns a fresh ID. Renew and release require the expected hold
  revision. A stale request receives a conflict. Released and expired holds
  are terminal. A new acquisition requires a fresh request and fresh proof.
- Bind each mutation key to its actor, scope, operation, request fingerprint
  and immutable retry window. Give the key a server-verifiable expiry.
  Reject future-dated, expired or extended keys even after compaction. After
  authorization, check the receipt before testing the old expected revision.
  Retain it through the window and any unresolved attempt. A changed payload
  conflicts. Replay returns the original result and current status, including
  ended if the row was compacted. It cannot renew a grant.
- Release removes that dependency at selection. Expiry removes it at the
  exclusive deadline. Check the hold, applicable attempt, settled epoch, scope
  and authorization before buffering. Verify the bytes and repeat those checks
  immediately before disclosure. Reject a changed epoch or expired grant.
  Keep the existing conservative epoch check until a narrower proof is reviewed.
- A bounded sweep compacts terminal rows, obsolete descriptors and elapsed
  receipts using the same CAS protocol. Preserve anything reachable by a
  live hold, protected reader, legacy dependency, unresolved attempt or
  unexpired replay obligation. A digest-only receipt cannot authorize a read.
  Derive reachability from the selected set, never from a cached reference count.
- Separate limits for active holds, retained bytes, replay evidence and pending
  recovery replace the lifetime quota. Reserve capacity for release, eligible
  renewal, fencing, settlement and compaction before accepting new work.
  Reserve one terminal receipt per live hold. Bound renewal receipts per
  retry window and signal throttling early enough to retry. Protect Flow's share.
  Credit freed space only after verified selection and settlement. Restarting
  a service never resets the inventory.

### 6. Collector contract and rollout

All collectors, saved dry runs, workspace repair, restore and retirement
inspection must recognize the enrolled root before the first hold can be
created. Read the known key even when empty. Include the exact version,
generation, digest and allocation in each plan. Take the union of live
descriptor dependencies, existing roots and legacy pins. Recheck the plan
under the shared fence before any destructive step. A change requires a new
plan. Missing evidence never means an empty protection set. Upgrade Iceberg
cleanup to verify its own table and metadata namespace first.

Install protection before permitting mutations. Start on a fresh R2 workspace
or a separately verified, drained workspace. Never dual-write the same hold.
Existing Flow plans finish through their original reader. Keep their records
protected until independently retired. A feature switch may stop admissions.
It cannot disable interpretation, renewal of existing obligations, recovery
or GC protection. Keep older binaries away from enrolled roots.

This decision covers **hold metadata reclamation**. Deleting finalized Delta
logs or Parquet, general table vacuum and removal of old storage layouts
remain separate [#926](https://github.com/daxis-io/arco/issues/926) work.
Bucket lifecycle expiration, external vacuum, outside deletes and overwrites
bypass Arco. Exclude them for the full lifetime of protected data. Listing
holds before an external cleanup cannot fence a concurrent acquisition.

## Consequences

A single successful conditional write can publish or remove all metadata for
one change. Recovery never has to decide whether a queued key-only delete will
hit a new incarnation. Multiple writers can race safely only if every collector
and writer participates in the same protocol.

Each change rewrites the bounded set. The workspace epoch and lease are shared
write keys too. [R2 limits](https://developers.cloudflare.com/r2/platform/limits/)
list one concurrent write per second to the same key. The pilot must measure
throttling, expiry margins, write amplification and interference with Flow.
Coalesce compatible operations where needed. If measured limits fail, keep
hosted use disabled. A paged design would need attempt-unique page names,
orphan recovery and an independently reviewed publication protocol.

## Alternatives considered

- A memory-only release tests lifecycle rules but cannot validate remote
  takeover, durability or ongoing capacity reuse.
- Extending the current pin history indefinitely leaves historical reads and
  cleanup proportional to past renewals. Raising inventory ceilings delays
  the same failure.
- Deleting and recreating mutable selector keys allows delayed requests to
  affect another generation. Inline compaction avoids that dependency.
- A mandatory writer service would move recovery into another system and
  undermine independent replica takeover. R2 remains authoritative.
