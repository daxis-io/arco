# SlateDB on-demand writer S3 smoke

Date: 2026-12-18

This is the first real-provider lifecycle smoke for the SlateDB alternative. It
is intentionally narrower than the final fair catalog comparison: it tests a
durable synthetic revision head, request-id replay, reopen, and fresh reads over
S3. It does not claim catalog-semantic or performance parity with Arco.

## Identity

- Source commit: `40161ae723365752e5a3a0fabaa84cb3cea8e812`
- Actor SHA-256: `04a5b82fbd9b6577e68773ec84c4fdd4c8bbde956eca21cc31197ce25b4b2f7b`
- SlateDB: `0.16.0` with the AWS object-store feature enabled
- Bucket: `arco-030-q-452456948477-20261024`
- Prefix: `conformance/s3/moraine-one-put-20261218-slatedb-writer-smoke-40161ae7-r2`
- Private evidence: `/Users/ethanurbanski/arco-performance-evidence/20261218-slatedb-writer-smoke-40161ae7-r2`

## Passed smoke

The campaign used four fresh actor processes for four cold mutations. Each
process opened and fenced the same SlateDB root, durably wrote one mutation,
and closed. A later process replayed request 1, followed by fresh reads of all
four table values.

- Revisions 1 through 4 were applied once.
- Replay returned revision 1 with `duplicate: true`.
- Fresh reads observed head revision 4 and all four expected values.
- The scoped prefix contained 46 objects totaling 30,774 bytes after the run.
- The final campaign summary was `status: passed`.

## What this establishes

An on-demand SlateDB writer can open, fence, durably acknowledge, close, and
reopen against the existing staging S3 role without a resident writer process.
The request-id replay contract also survives process boundaries in this narrow
synthetic schema.

## Boundaries

The synthetic records are not Arco catalog records or `StateToken`s. This smoke
does not test rename identity, exact historical reads, authorization freshness,
outbox delivery, concurrent hot-root writes, or a lost response. The actor uses
SlateDB's `object_store 0.14` dependency, so the existing Arco `object_store
0.11` HTTP observer does not count its requests; request accounting remains
open. The staging role also denies `s3:ListBucketVersions`, so historical
version and delete-marker state is unavailable.

The next fair arm must map the same catalog mutation and exact-revision
guarantees used by the Arco campaign, add a 0.14 request observer or equivalent
provider-side accounting, and compare cold roots plus hot-root contention before
any ADR-043 decision changes.
