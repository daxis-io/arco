# Authority-8 request-scoped object memo (2026-11-29)

Status: implemented on branch `feat/authority8-request-object-memo`, stacked on
[deferred version checks](2026-11-29-authority8-deferred-version-checks.md). Authority 8
remains test-only. No format, protocol or accepted-object change.

## Problem

After the version-check work, GETs were 67 percent of narrow-commit requests: 5,713 of
8,507 on the 65,536 and 1,048,576 row preflight axes. Most were repeats of
content-addressed objects within one request:

| Object | GETs | Distinct per request | Repeats |
| --- | ---: | ---: | ---: |
| Directory pages | 2,688 | 468 | 2,220 |
| Physical descriptors | 1,001 | 389 | 612 |

The read cache never holds pages or descriptors, so all three cache modes repeat
equally. One request read the same page 13 times. A point read walks the tree twice:
`floor_leaf`, then the successor scan. The commit then walks it again several times:
- once per transaction read, to re-check preconditions;
- for the rewrite;
- for the old and new trees during verification.

## Change

`object_memo` is a task-local map from object path to authenticated bytes, capped at
4 MiB per request: one directory walk's page probe limit.

- **Where it applies.** `Directory::read_object` (directory pages and external fence
  keys) and `resolve_physical_block`'s descriptor read take a memo hit in place of the
  storage GET. They still run every length, digest and budget check on the returned
  bytes. They retain the bytes only after those checks pass.
- **Recovery reads.** Descriptor reads with a recovery evidence budget skip the memo,
  so their accounting is unchanged. Proof capture and replay keep their own paths.
- **Commit scope.** `commit_bounded` opens a fresh memo around the locked commit. It
  closes the memo right after the deferred version check, so publication, prepared
  candidate validation and any reconciliation read storage again.
- **No scope.** Without an open memo nothing is memoized.

### Guarantee

These objects are named by the digest of their bytes, so a second read of a path
returns the same bytes or fails. A memo hit returns exactly the bytes a re-read would
have authenticated. The one thing lost is that a repeated read inside the commit no
longer proves the object still exists. But:
- the commit holds the retention GC lock across all of its reads;
- the first read under that lock did prove it;
- the commit's deferred check still HEADs every segment and index it read.

## Acceptance thresholds

1. In every preflight sample, PUT and HEAD attempts equal the deferred-version-check
   baseline exactly, and GET attempts do not rise.
2. A commit reads each directory page and descriptor at most once, with and without
   the read cache. It still reads, under its own memo, the objects its transaction read
   (`bounded_commit_reads_each_page_and_descriptor_once`). With memo hits disabled, the
   test fails.
3. The memo is scoped, bounded and closable (`memo_is_request_scoped_bounded_and_closable`).
4. The whole `arco-catalog` suite passes, with the documented skip list for the
   multi-hour models.

## Results

| Axis | GETs before | GETs after | Requests before | Requests after |
| --- | ---: | ---: | ---: | ---: |
| 65,536 and 1,048,576 | 5,713 | 4,033 | 8,507 | 6,827 |
| 4,096 | 2,264 | 1,730 | 3,614 | 3,080 |

Against the thresholds:

1. All 90 samples have identical PUT and HEAD attempts, and none has more GETs.
2. and 3. Both tests pass.
4. The suite passed: 41 targets, 1,868 passed, 0 failed, 35 ignored. Strict clippy for
   all targets and features also passed.

`rename-table` at 1,048,576 rows with the default cache goes from 228 to 169 requests.
The frozen GC gate does not use these paths and is unchanged: 75,428 calls and 201,892
fixture PUTs.
