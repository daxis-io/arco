# Indexed tenant identity, version 1

This supplement to the [indexed catalog format](indexed-catalog-format-v1.md)
covers the engine, allocation, record codecs, operator commands and reader
under `experimental-indexed-capture`. See the
[offline administration guide](../guide/src/reference/tenant-identity.md).
Indexed tenant binding is opt-in at bootstrap and serving. See the
[server configuration](../guide/src/reference/configuration.md#experimental-indexed-catalog-server).

## Allocation and HEAD

Both backends use the scope `tenant=<tenant>/identity`. The independent
registry holds `admin/catalog-storage-allocation.json`. The identity backend
holds `manifests/storage-identity.json` (the claim) and `indexed/head`.
The registry record and claim each fit in 4,096 bytes and have this shape.

```text
{"version":5,"allocation":{"tenant":string,"storage_bucket":string,
 "operation_id":uuid,"setup_digest":digest},"ready":bool,"layout":"indexed_framed_v3"}
```

The caller supplies the exact bucket, an RFC UUIDv7 setup key and 64 lowercase
hex digits for the setup request digest. It must hold the deployment writer
fence and obtain an acknowledged audit attempt before provisioning.
Provisioning reserves the registry record with `ready=false`, creates the
matching claim, initializes revision zero and conditionally sets only the
registry record to `ready=true`. Only the same reservation can resume.
Missing evidence for a ready allocation is never recreated.

Only the provisioner can create HEAD. The checked backend requires the
observed HEAD version for replacement and create-only writes for immutable
packs and checkpoints. Even an inline HEAD replacement rechecks the registry
and claim. Neither check is atomic with the conditional HEAD write.

HEAD binds the setup key and incarnation 1. Each identity commit advances the
revision once and contains one command. Packing and pack checkpoints preserve
the revision. Only the records tree is writable. The catalog tree remains empty
at revision zero. Restore generation and oldest retained revision stay zero.
Every pack keeps the full sequence of roots in its range. HEAD has
`permissions:null` and omits `permission_checkpoint`. Both permission publication
methods refuse identity transactions before submitting a write.

The shared engine witness checks write sequence, revision, identical content
at equal sequence, identical root at equal revision and ancestry across packs.
It retains obligations from interrupted proofs. Exceeding eight unproven roots
fences that witness. A new process has no durable observation of an earlier
HEAD against which to detect a complete storage rollback.

## Records

The following inline values are compact UTF-8 JSON. Each starts with
`{"version":1,` followed by the fields in the order shown. Decoding must
reproduce the original bytes on re-encoding. Limits include the entire value.

| Key | Fields after version | Maximum bytes |
|---|---|---:|
| `principal/<id>` | `id`, `kind`, `status`, `subject` (digest) | 216 |
| `subject/<digest>` | `issuer`, `claim`, `subject`, `principal` | 1,216 |
| `administrators` | `principals` (1–8 distinct IDs) | 564 |
| `metastore/<id>` | `id`, `operation_id` (non-nil allocation UUID) | 203 |
| `change/<revision>/<command>` | `change` (`disable`), `principal`, `state` (`pending` or `complete`), `cursor` (metastore ID or `null`) | 270 |

Principal IDs match `[A-Za-z0-9._-]{1,64}`. Allowed kinds are `user`,
`service_principal` and `workload`. Status is `active` or `disabled`.
Metastore IDs match `[a-z0-9_-]{1,128}`. Change keys use zero-padded decimal
revision and command numbers of widths 20 and 3, respectively.

Issuer, claim and subject are nonempty. Their escaped JSON payloads, excluding
quotes, fit in 512, 64 and 512 bytes respectively. Use the scoped digest of
section 2 of the catalog format with the additional domain `subject`. Its input
is the concatenation of the three **unescaped** UTF-8 strings in that order,
each prefixed by its own four-byte big-endian byte length.

| Tenant | Input as JSON strings | Subject digest |
|---|---|---|
| `tenant` | `["issuer","sub","alice"]` | `306e5041b9f81e025ce55a32f2256ea216db2b9c71c0d4c805e1eb85fec4bfa5` |
| `acme` | `["issuer","sub","José\"\n"]` | `fbb4da5334a06bf6733ccb3e411202477c11797a1a522958bd19ba6a0599d1a9` |

The executable vectors are
[subject_digest_has_its_own_domain_and_scope](../../crates/arco-indexed-state/src/engine_tests/identity.rs)
and [subject_vector_uses_scoped_domain_and_raw_utf8_lengths](../../crates/arco-catalog/src/identity/records/tests.rs).

## Setup evidence

`IdentityReader::open` requires a nonzero revision and reads two canonical
rows of at most 2,048 bytes each on the same capture. Their field order follows
section 11 of the catalog format with these identity-specific rules.

1. `audit/00000000000000000001/00` names the setup UUID in `receipt`.
   The actor is `operator:<id>`. Its audit operation ID is the scoped UUIDv8
   derived from the setup key and actor under the `operation` domain.
   `identity` is `"0"`, `permissions` is `null` and the sole decision
   names `TENANT:<tenant>`.
2. `receipt/<setup UUID without hyphens>/<principal digest>` uses the scoped
   `principal` digest of the full actor string. The receipt targets that tenant,
   has `replayable_until_ms:null` and stores a `setup.v1` result whose body
   contains `tenant` and `administrator` (a valid principal ID).

Both rows must agree on setup key, actor, family `setup`, allocation request
digest, commit ID, revision 1, command 0 and restore generation 0. The verifier
compares the commit ID to the exact revision-one root under the captured HEAD.
Both cells must have generation one, no expiry and identical contents at the
selected revision. This open-time proof charges two keys at revision one or
four keys later. Reading packed history may require additional range reads.

## Command publication and recovery

An offline command requires an acknowledged audit attempt before it can
reserve a root or publish a change. A single conditional tenant HEAD write
selects the tenant records, receipt and outcome audit together. The receipt
key uses the request UUID and the scoped digest of `operator:<id>`. The
request digest covers the command, issuer and claim. Setup also includes
the operator and key in the digest to bind the reservation before any
receipt exists.

A definite conflict restarts validation on a fresh base. A lost acknowledgement
requires proof of the attempted commit on the same authority before any
retry. An inconclusive proof stops the command. Even on replay, the caller
receives the selected revision only after a separate pin confirms the receipt.
Ordinary receipts become eligible for cleanup after 24 hours. A retained
receipt remains replayable. Without a receipt, a UUIDv7 may start new work
only from five minutes before its timestamp
through 23 hours after it. A matching setup reservation may resume at any age.

## Disable progress

`disable` at tenant revision D disables the principal, removes tenant
administration and selects `change/<D>/000` with `pending` and a null cursor.
New identity reads observe the disable immediately. A catalog publisher
admitted earlier can still win until its metastore HEAD predicate is consumed.
While disabled, the principal's record generation identifies the change
that must be complete before `enable` or another `disable` can commit.

Each `advance_disable` names the original principal and D. It verifies the
permanent disable audit and request digest, then scans registrations **at D**
after the saved metastore ID in byte order. At most two rows are requested.
The second is lookahead. Later registrations must pass their own activation
checks. An empty, exhausted range permits completion without a metastore CAS.

For the first row, verify the exact current registration, allocation,
version 2 bootstrap receipt, protocol activation and issuer/claim binding.
Receipts in `prepared` or `events_committed` can be fenced while serving is closed.
With no selected permissions, the catalog and guards must be empty. Otherwise
check the bounded permission projection. Four or five single-row ranges on
one catalog revision must prove absence of table evidence, including hidden
creates and restores. See [owner restrictions](indexed-table-commit-fence.md#disable-without-table-owners).

One metastore HEAD CAS adds a permanent records-tree cell at
`intent/revoke/<setup UUID as 32 lowercase hex digits>.<D as 20 decimal digits>`.
It leaves the permission position unchanged. The canonical JSON fits in
2,048 bytes. Its fields in order are `version` (1), `source`, `allocation`, `membership_revision`,
`membership_commit`, `permissions` (position or null), `revision` and `commit_id`.
`source` contains `setup`, `setup_digest`, `tenant`, `metastore`, `principal`,
`disable_revision`, `disable_commit`, `operator`, `request_id` and
`request_digest` from the original disable and its scope. The membership
commit immediately precedes the barrier. Retain both roots and the cell.

After publication or replay, a fresh pin must prove the exact cell, generation,
absence of expiry, both commit IDs and a still-current metastore base. A
changed revision or permission position requires a new owner check. Only
then may the tenant CAS advance the cursor and, on proven exhaustion, mark
the change complete. A crash between the two CASes leaves a reusable barrier.
A conflict rechecks the winning base. Replaying a retained step returns the
pending flag at that step's tenant revision, even after later completion.
No background worker advances this cursor.

## Reader bounds and costs

A ticket belongs to one shared reader and accepts only a HEAD request started
after the ticket. One refresh runs at a time. Eligible calls can share its
capture. A failed or cancelled refresh fences older lookups still resolving
pages. Each read has a two-second deadline including queueing and reserves one
of 256 shared permits per caller, at least one even for an empty read. Excess
demand fails immediately.

Each session resolves up to 16 callers on the same capture, spending at most
32 keys across both lookup rounds. Failures and cancellation do not refund
keys. The reader compares the exact credential triple, the principal ID and
the reverse subject digest. Unknown or disabled subjects yield no principal.
Inconsistent reservations make the read unavailable. Registration and active
administrator checks use the same capture. Each check acquires one permit from
the shared budget. An administrator check takes at most 4,096 candidate IDs
(the permission projection row limit) and yields between 16-ID sessions.
It stops at the first active match or fails if its deadline expires.

The reader API expects callers to sample the known identity revision before
pinning catalog HEAD and to take a ticket after the pin. If the identity
revision changed, the caller must recheck the exact catalog HEAD version and
restart on a mismatch. Disclosure requires another fresh ticket. The identity
reader alone cannot enforce this ordering across the two roots.

On a snapshot-capable backend a warm checked pin issues **three parallel
reads** for registry, claim and HEAD. Cold packed pages and ancestry proofs
can add range reads. The [allocation tests](../../crates/arco-catalog/src/storage_allocation/identity_tests.rs)
count both stores. The [reader tests](../../crates/arco-catalog/src/identity/reader/tests.rs)
cover sharing, cancellation and rollback. These costs apply to the standalone reader.

## Tenant-bound serving

A request validates the immutable tenant registry record and local claim
alongside the metastore binding. Admission and disclosure each require a
fresh tenant HEAD observation after their own metastore pin. Both reads
use the physical version witness opened for the allocation. Missing evidence,
a stale permission view or a mismatched registration cannot authorize a
request. A changed identity revision requires confirmation of the exact
metastore selection. If that selection also changed, retry from a fresh
pair within the existing retry budget.

These observations establish overlapping cuts. They do not make the
tenant and metastore HEADs one atomic transaction. A disablement ordered
after admission may race a successful metastore CAS. Settle that attempt
before checking identity again. If the caller is no longer eligible,
withhold the response and report an uncertain outcome for a newly selected
write. Do not resubmit that mutation to recover a response. An established
replay remains subject to current authorization. The audit field records the
decimal identity revision used at admission. A retry cannot change the
principal ID that owns the operation.

### Request bounds

An isolated warm request on an inline root checks two additional binding
objects and makes two fresh tenant HEAD observations. The counts below
include the registry, workspace marker, legacy layout probes and data store.
Rounds count sequential storage dependencies in the mounted HTTP fixture.

| Operation | Pilot requests | Pilot rounds | Tenant-bound requests | Tenant-bound rounds |
|---|---:|---:|---:|---:|
| Create | 11 | 5 | 15 | 6 |
| Get | 8 | 3 | 12 | 4 |
| Replay | 8 | 4 | 12 | 5 |

Admission starts permission loading and tenant resolution together after the
catalog pin. A failed check prevents admission even when the other succeeds.
Inline CAS preflight reads both metastore binding objects and all three
layout markers in parallel, then still requires an exact version match.

On the same server binding, concurrent reads may share their initial four
binding checks and three layout probes. Commands may share the four binding
checks in a separate batch. The first caller yields once to runnable peers,
then closes enrollment before starting any shared probe. A caller arriving
during I/O must start or join a newer batch. No result carries forward to
the next batch. Each batch holds at most 256 participants. Followers wait at
most two seconds for the shared checks and fail closed on cancellation of
the leader before it reports success. No lock spans a storage request.

Each participant still pins the catalog independently and obtains tenant
HEAD observations under the ticket rule. Publication preflight, packed
revalidation, settlement and disclosure never reuse the admission checks.
Packed pages, an identity change, a lost reply or a conflict can require
additional reads. No background polling is required.
