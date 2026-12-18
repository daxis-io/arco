# Experimental sealed-slot WAL lane

Status: protocol candidate with an executable bounded model; no runtime WAL lane,
production format, migration, routing or performance qualification is implemented.
The existing direct indexed continuation remains authoritative only through its
HEAD CAS. This document does not change it.

## Motivation and scope

The indexed continuation already removes per-write HEAD reads for eligible warm
writes. The next experiment asks whether a hot metastore can publish through
create-only WAL slots while fencing a stopped/paused previous writer. A mutable
HEAD remains the mode/epoch selector, updated on ownership transfer or checkpoint
selection, rather than on every warm mutation. Quiet metastores keep the direct
path; no permanently resident compute is required by this candidate.

A plain epoch in HEAD does not fence a PUT to a different immutable object key.
Reading HEAD before appending leaves a race with takeover. A timestamp lease alone
also cannot prove that a paused writer or in-flight request will refuse publication.
The proposed fence competes for the exact next log key used by the old writer.

## Required contracts

- Storage provides strongly consistent GETs and atomic create-only PUT for a
  deterministic key, plus native exact-version HEAD CAS. A 404 for a missing slot
  does not rule out an in-flight PUT; only winning its create-only seal does.
- One admitted process owns a unique epoch/claim identity. It serializes mutations
  into contiguous slots with at most one unresolved append. It cannot submit slot
  N+1 before verifying slot N's own complete data. A group may occupy one slot,
  but group commit is a separate, unimplemented feature.
- Data and seal share the same key namespace: `wal/<epoch-id>/<slot>`. Epoch IDs
  include a fresh claim nonce; slot numbers cannot wrap. Objects are immutable.
- Active log keys and seals cannot be overwritten, deleted, hidden by a delete
  marker or expired by lifecycle while any old owner/request can still write.
  A stale writer must not recreate a reclaimed seal. GC therefore remains disabled
  until a separate epoch-write revocation/in-flight request contract is qualified.
- A data record binds scope, epoch, slot, predecessor digest, logical revision(s),
  authenticated candidate state root/pages, caller-bound receipt and audit intent.
  Logical commit identity must be fixed before rendering records, as in journal v2.
  Do not encode the new root into an ID that the receipt itself then hashes.
- One complete bounded slot is the atomic durability unit. No ACK may depend on an
  asynchronous projection, packing, delivery or later HEAD update.
- A seal record commits to the previous data digest and final cut. It is a closure
  fence, not ownership admission. Another claimer can use the same valid closure.
- GET/PUT failures, foreign scope, malformed records, digest/chain mismatch,
  unresolved status and exceeded byte/slot limits fail closed. No policy or
  revocation freshness can be inferred from a warm catalog index.

S3's [conditional-write contract](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)
checks the current object version; a current delete marker can allow create-only
publication again. A 409 or 412 must never be treated as a successful seal without
readback/admission. The model assumes atomic immutable slots and deliberately
omits deletion. See also the [S3 consistency contract](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel).

## Write and takeover sequence

1. Admission pins HEAD's exact bytes/version and validates the selected layout,
   scope, claim identity and authenticated checkpoint/tail. An active WAL owner
   prepares eligible mutations from its verified incremental state.
2. The owner issues create-only PUT at its exact next slot. Success acknowledges
   the complete mutation and advances the local cut. A conflict must read that
   same slot: own exact data permits original-result recovery; a seal stops the
   writer; other data is a conflict. It must never skip to a later key.
3. A claimant pins the same HEAD and scans the contiguous old epoch. At the first
   unknown slot it attempts a create-only seal. If old data wins the race, the
   claimant reads and validates that data, includes it in the closing cut and
   retries at the next slot. If seal wins, a pending old data PUT at that key
   cannot succeed. Already accepted old data remains part of the closed prefix,
   even if its response or original-result recovery arrives after handoff.
4. The claimant validates the complete sealed prefix and prepares the new epoch's
   bounded base/root reference. It selects the next epoch and its fresh claim
   nonce through exact-version HEAD CAS. The new writer cannot append or ACK
   until its own claim is confirmed. Two claimers can share a seal but only one
   can replace that HEAD version. Response-loss readback matches the exact claim
   bytes/nonce, never merely the numeric epoch.
5. An error before or during claim CAS leaves either a closed old epoch or an
   ambiguous claim. Another claimant may complete admission using the closure.
   A prior owner must not reopen an epoch after observing a seal.

No lease clock is part of the safety argument. Sealing an actively advancing old
writer may chase it repeatedly; a bounded closer must backpressure/retry rather
than claim a cut it did not seal. Eventual takeover requires a liveness/routing
policy and fair scheduling; this model does not establish either.

## Fresh and historical reads

A fresh process pins HEAD, validates the selected checkpoint and replays the
bounded contiguous slots of that epoch. It reads each deterministic next key;
there is no LIST completeness assumption. A missing next key bounds that current
read at its strongly consistent absence observation, not a proof of abort for a
writer. A seal yields the closed epoch's final cut. An ACK completed before a
fresh read starts must be reachable through the selected epoch or its authenticated
predecessor closure. A reader pinned before takeover may finish at the old sealed
cut; a read begun after a new-epoch ACK must select that epoch or a later one.

Exact tokens must bind scope, epoch, slot, logical identity and authenticated root.
New HEADs/checkpoints must retain authenticated predecessor-epoch closure and
required historical roots. A token alone does not authorize a detached WAL object.
Missing/corrupt predecessors must fail; over-budget replay must backpressure.
The epoch-chain format, token admission, retention, checkpoint relocation and GC
are design gates, not implemented by this candidate or model.

## Mode changes, maintenance and limits

Direct-to-WAL selection uses the same authority HEAD CAS as direct mutations;
old direct writers then lose their CAS. WAL-to-direct must first seal the old
epoch and select its complete cut through HEAD CAS. Never run independent direct
and WAL authority objects that both accept mutations for the same metastore.

Specify byte/slot caps and reserved closure capacity before provider code.
Checkpoint consolidation may close an epoch and select a new compact base, with
its full work counted. It may not discard receipts, undelivered intents or exact
roots still owed to readers. If consolidation cannot run, admission must stop at
the cap. Crash recovery must work with maintenance paused. No GC is modeled.

The model assumes compliant epoch ownership. Two processes sharing an epoch and
issuing different data at the same slot are not supported. Unique claim admission
and serialization must be enforced by the runtime owner, not by documentation.

## Executable safety exploration

Run from repository root:

```sh
python3 -B experiments/incremental-catalog-probe/models/sealed_wal.py
```

The standard-library model explores all reachable interleavings for one old writer,
two concurrent claimers, up to four old data records and one new-epoch append. Store
operations are atomic; success delivery, lost responses and exact readback recovery
are separate steps. Every state checks that acknowledged old writes remain in the
selected prefix, the cut is sealed, only one claimant adopts ownership and a new
append follows confirmed admission. It models no arbitrary object corruption,
provider implementation, auth, policy, page codec, unbounded epochs or real GC.

Two negative mutations must fail the safety checks: allowing HEAD transfer without
sealing loses a pending old ACK, and recovering claims by epoch alone lets the wrong
claimant adopt. Those counterexamples distinguish the required fence from a simple
warm writer with a numeric epoch. The model is a bounded design check, not a proof
of production correctness or measured performance. The existing production epoch
claim already has a nonce; do not reintroduce the historical epoch-only bug.

## Gates before a runtime/provider experiment

1. Define canonical slot/seal/checkpoint bytes and authentication, fixed resource
   caps, historical closure and exact retry identity. Review failure/cancellation
   behavior and the current live policy/revocation contract at the command owner.
2. Implement the smallest opt-in schema-only owner with the existing point
   interpreter and complete receipt/intent encoder. Keep production format 9 and
   public StateToken migration gated. Add real deterministic storage races, process
   pause/kill, overlapping claimers and lost-response recovery tests.
3. Verify fresh exact reads before/after takeover, checkpointing and mode changes,
   plus original-result retries and full maintenance accounting on the actual S3
   adapter. The bounded model alone is not sufficient to begin live serving.
4. Only then compare durable serial latency and sustained contention with Moraine.
   Create-only scratch latency is a screening observation; it does not establish
   the full lane's median or satisfy the 20%-lower-latency qualification bar.
