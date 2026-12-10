# Authority-8 resolver version checks (2026-11-29)

Status: implemented on branch `feat/authority8-resolve-version-heads`, stacked on
[wide fences](2026-11-29-authority8-wide-fences.md). Authority 8 remains test-only.
This removes redundant HEAD requests only; no format, protocol or accepted-object change.

## Problem

After wide fences, exact-version HEADs were the largest request class of a narrow commit:
6,330 of 13,301 requests on the 65,536 and 1,048,576 row preflight axes (48 percent).
They were mostly repeats. Those 6,330 HEADs covered only 792 distinct objects across 60
samples. One `rename-table` request HEAD'd the same segment and index 48 times each
without reading either object.

Two mechanisms produced them:

1. `resolve_physical_block` and `resolve_physical_block_bounded` checked both endpoint
   versions before reading and again after: four HEADs per resolve.
2. With the read cache enabled, which is the default, every cached index and block
   lookup added a HEAD to learn the version it used as a cache key, and every fill
   added another before retaining the entry.

## Change

- **Pre-read checks removed.** Each resolve now checks segment and index versions once,
  after its authenticated reads. Index and block bytes are digest-checked as they are
  read, and a provider never reassigns a replaced or deleted object's version. So a
  pre-read check cannot reject anything the post-read check accepts. The post-read check
  is the one that rejects a warm cache entry whose object changed.
- **Cache keyed by the bound version.** `resolve_physical_block` keys its cache lookups
  by the versions its physical descriptor binds, through new
  `cached_directory_with` / `cached_block_with` variants. It skips the lookup and fill
  probes. A hit or fill for an object that has since changed fails the same post-read
  check.

The ordinary probing cache entry points, which format-9 readers use, are unchanged. So
are the GC endpoint checks (once per segment per invocation), the HEAD-pointer pinning
checks, and `persist_role_rows`' post-write version reads.

## Acceptance thresholds

1. In every preflight sample (three axes, ten scenarios, three cache modes), PUT and GET
   attempts equal the wide-fence baseline exactly, and HEAD attempts do not rise.
2. One warm or cold point read issues exactly one segment-index HEAD
   (`bounded_physical_read_checks_each_version_once_after_reading`).
3. A warm read still fails once an object's version changes. The existing cancellation
   and warm-reader tests still pass; the mode-4 fixture now starts its alternating
   injection at the single post-read check.
4. The whole `arco-catalog` suite passes, with the documented skip list for the
   multi-hour models.

## Results

| Axis | HEADs, wide fences | HEADs, this change | Requests, wide fences | Requests, this change | Distinct-object floor |
| --- | ---: | ---: | ---: | ---: | ---: |
| 65,536 and 1,048,576 | 6,330 | 2,566 | 13,301 | 9,537 | 792 |
| 4,096 | 3,188 | 1,290 | 6,034 | 4,136 | 396 |

Against the thresholds:

1. All 90 samples have identical PUT and GET attempts, and none has more HEADs.
2. The point-read regression test passes.
3. The warm-version tests pass.
4. The suite passed: 39 targets, 1,846 passed, 0 failed, 30 ignored. Strict clippy also
   passed for `arco-catalog`, `arco-storage-s3` and every crate depending on
   `arco-catalog`, along with `cargo doc -D warnings`, `cargo fmt --check` and the repo
   hygiene check.

All three cache modes now issue the same HEADs (854 to 858 per axis pair), because the
cache no longer probes.

Against `782fee8f`, the two changes together cut narrow-commit requests from 158,225 to
9,537 (16.6 times) on the larger axes, and from 14,776 to 4,136 (3.6 times) on 4,096
rows. `rename-table` at 1,048,576 rows with the default cache went 6,764 → 418 → 268.

The frozen GC gate is unaffected: marking checks endpoints through its own
once-per-segment path.

## Not done: request-scoped version memo

The remaining HEADs are still about 3.2 times the distinct-object floor, because each
resolve re-checks objects that earlier resolves in the same request already checked.
Memoizing verified versions for the length of a request would remove about 1,774 more
HEADs on the larger axes (9,537 → about 7,760 requests).

That is not acceptance-preserving. Today every resolve proves that its objects exist at
their bound versions after that resolve's reads; a memo would prove it only once per
request. That needs an explicit decision, and probably a final per-object check before
publication, so it is left out here.

Follow-up: [deferred commit version checks and transaction read memo](2026-11-29-authority8-deferred-version-checks.md).
Commits defer their checks to one HEAD per object before publication, which rejects
everything per-resolve checks rejected. Only a transaction's repeated reads use the
relaxed memo.
