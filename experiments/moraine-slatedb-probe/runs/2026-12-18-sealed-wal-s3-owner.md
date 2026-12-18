# Sealed WAL attached writer on staging S3

Date: 2026-12-18

This is the first provider-backed qualification of the experimental sealed-slot
WAL owner. It uses the existing Arco `S3StorageBackend`, a fresh role-approved
prefix, and fresh actor processes for each append/replay command.

## Identity

- Source commit: `21dba330b5390cf993ad0f9ea4f4af7deda60dcb`
- Actor SHA-256: `6ad6ffa7cb280c7734053d150f2904f4e837edfaed4cce3ac02ec215d700f6f6`
- Bucket: `arco-030-q-452456948477-20261024`
- Prefix: `conformance/s3/moraine-one-put-sealed-wal-21dba330`
- Workspace: `sealed-wal-staging`
- Private raw evidence: `/Users/ethanurbanski/arco-performance-evidence/20261218-sealed-wal-s3-21dba330-r3`

The first setup attempt was blocked by the sandbox before role assumption. The
second attempt used a prefix outside the role's `conformance/s3/*` boundary and
was rejected by AWS during scoped listing. Neither attempt reached the actor or
wrote S3 data. The passing run used the prefix above and the existing admitted
role without broadening its policy.

## Passed provider checks

The campaign passed all five checks:

1. A fresh owner claimed epoch `1-claim-a` and durably appended revision 1.
2. A successor sealed the previous epoch, claimed `2-claim-b`, and appended
   revision 2.
3. A later fresh process replayed request 1 as a duplicate with the original
   epoch, slot, revision, and record digest.
4. A process exited with code 97 after its durable append and before returning
   its result. A successor replayed that request without creating another
   logical record.
5. A stale owner was fenced after takeover, and two prepared same-HEAD claims
   produced one successful HEAD CAS and one S3 `PUT 412`.

The campaign summary is `status: passed` and records all five checks as true.

## Observed request traces

The actor receipts include the following scoped S3 request counts:

| Trial | HEAD | GET | PUT | Result |
| --- | ---: | ---: | ---: | --- |
| Initial append | 2 | 1 | 2 | Applied, revision 1 |
| Successor append | 5 | 3 | 3 | Applied, revision 2 |
| Historical replay | 6 | 4 | 2 | Duplicate, revision 1 |
| Lost acknowledgment | 5 | 3 | 3 | Durable append, process exit 97 |
| Lost-ack replay | 7 | 5 | 2 | Duplicate recovery |
| Stale-owner fence | 16 | 11 | 6 | Stale append rejected |
| Same-HEAD race | 11 | 7 | 3 | One `PUT 200`, one `PUT 412` |

These are actor HTTP-observer counts, not a performance qualification. The
per-process attach-and-recover shape intentionally performs more reads than a
warm owner; the experiment has not yet measured a long-lived attached writer.

## What this establishes

The sealed-slot protocol works against real staging S3 under the existing Arco
storage adapter for the tested scope:

- immutable create-only slots are durable across fresh processes;
- sealing the exact next slot fences a stale owner;
- HEAD CAS selects one claimant after shared closure;
- receipts and projection intents remain bound to the original mutation; and
- an ambiguous actor response can be recovered as an idempotent replay.

## Boundaries

This is not production enablement. The experiment still lacks:

- a fresh-reader API that replays the selected epoch chain into exact catalog
  state;
- public `StateToken` mapping and authorization freshness enforcement;
- checkpoint compaction, retention, and GC qualification;
- process pause/kill during the provider PUT itself rather than after the
  append returns to the actor; and
- a sustained warm-owner benchmark or comparison against SlateDB.

The S3 staging role also does not expose historical bucket-version listing in
the current qualification scope. No reclamation claim is made here. The next
provider gate is exact fresh and historical reads across takeover, followed by
retention/GC fencing and only then the hot-root performance comparison.
