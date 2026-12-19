# Sealed WAL exact reads on staging S3

Date: 2026-12-18

This is the committed-source provider qualification of the experimental
sealed-slot WAL owner and exact historical reader. It uses the existing Arco
`S3StorageBackend`, a fresh role-approved prefix, and a fresh actor process for
each command.

## Identity

- Source commit: `aa67dfd6f98e885f85beaab1c8ad47d69438f830`
- Actor SHA-256: `4a832a33f153915616788e1aa9f40f6d30ddb2ec59f909ecc5811818d72b4560`
- Bucket: `arco-030-q-452456948477-20261024`
- Prefix: `conformance/s3/moraine-one-put-sealed-wal-reader-aa67dfd6-r5`
- Workspace: `sealed-wal-staging`
- Private raw evidence: `/Users/ethanurbanski/arco-performance-evidence/20261218-sealed-wal-s3-reader-aa67dfd6-r5`

## Passed provider checks

The campaign passed all six checks:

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
6. Fresh readers reconstructed exact historical states after successive
   takeovers, including a lost-ack revision.

The campaign summary is `status: passed` and records all six checks as true.

## Exact historical-read results

The provider-backed reader returned the expected state for each retained token:

| Token | Returned state |
| --- | --- |
| Revision 1, `1-claim-a/0` | `catalog/orders = table-1` |
| Revision 2, `2-claim-b/0` | `catalog/orders = table-1`; `catalog/customers = table-2` |
| Revision 3, `4-claim-d/0` | Orders, customers, and `catalog/lost = table-lost` |

These reads are exact rather than latest-state reads. In particular, the
revision-1 result did not include the revision-2 customer entry, and the
revision-2 result did not include the later lost-ack mutation.

## Observed request traces

The actor receipts include the following scoped S3 request counts:

| Trial | HEAD | GET | PUT | Result |
| --- | ---: | ---: | ---: | --- |
| Initial append | 2 | 1 | 2 | Applied, revision 1 |
| Successor append | 5 | 3 | 3 | Applied, revision 2 |
| Historical replay | 6 | 4 | 2 | Duplicate, revision 1 |
| Lost acknowledgment | 5 | 3 | 3 | Durable append, process exit 97 |
| Lost-ack replay | 7 | 5 | 2 | Duplicate recovery |
| Stale-owner fence | 16 | 11 | 6 | Stale append rejected, one `PUT 412` |
| Same-HEAD race | 11 | 7 | 3 | One `PUT 200`, one `PUT 412` |
| Exact read at revision 1 | 3 | 2 | 0 | Orders only |
| Exact read at revision 2 | 4 | 3 | 0 | Orders plus customers |
| Exact read at revision 3 | 5 | 4 | 0 | Orders, customers, and lost |

These are actor HTTP-observer counts, not a performance qualification. The
per-process attach-and-recover shape intentionally performs more reads than a
warm owner; the experiment has not yet measured a long-lived attached writer.

## Implementation correction covered by this qualification

The first attempt exposed two reader defects before any result was accepted:

- empty retained epochs were rejected instead of being validated as no-op
  predecessors; and
- the retained-token resolver replayed descendants after the requested epoch.

The committed reader now validates and skips empty epochs and replays only the
ancestor chain through the requested token's epoch. The focused local suite
and Clippy both pass on the source commit above.

## What this establishes

The sealed-slot protocol and exact reader work against real staging S3 under
the existing Arco storage adapter for the tested scope:

- immutable create-only slots are durable across fresh processes;
- sealing the exact next slot fences a stale owner;
- HEAD CAS selects one claimant after shared closure;
- receipts and projection intents remain bound to the original mutation;
- an ambiguous actor response can be recovered as an idempotent replay; and
- a fresh process can resolve retained exact revisions after takeover and an
  empty epoch.

## Boundaries

This is not production enablement. The experiment still lacks:

- public `StateToken` mapping and authorization freshness enforcement;
- checkpoint compaction, retention, and GC qualification;
- process pause or kill during the provider PUT itself rather than after the
  append returns to the actor;
- a sustained warm-owner benchmark or comparison against SlateDB; and
- qualification of outbox delivery and catalog scans through this reader.

The staging role does not expose historical bucket-version listing in this
qualification scope. No reclamation claim is made here. The next provider gate
is retention/GC fencing, followed by the hot-root performance comparison.
