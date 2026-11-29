# Authority-8 deferred commit version checks (2026-11-29)

Status: implemented on branch `feat/authority8-request-version-memo`, stacked on
[resolver version checks](2026-11-29-authority8-resolver-version-checks.md). Authority 8
remains test-only. No format, protocol or accepted-object change.

## Problem

After the resolver change, each `resolve_physical_block` still HEADs its segment and
index once, after its reads. A commit resolves the same objects many times:

- `validate_bounded_preconditions` re-reads every point, range and scan the transaction
  read;
- `rewrite_kv` and `rewrite_outbox_role` resolve the leaves they rewrite;
- `verify_candidate_transition` resolves every old and new leaf again.

On the 4,096 row preflight axis, 714 of the 1,008 resolver HEADs came from commits.
Those 714 covered only 324 distinct objects.

## Change

`commit_bounded` runs `commit_bounded_locked` inside `physical::defer_version_checks`,
a task-local scope:

- **Deferred binding.** Inside the scope, `resolve_physical_block` binds its two
  endpoint versions to a per-commit set instead of HEADing them. A commit that binds
  two versions of one path fails.
- **One check per object.** Right after `verify_candidate_transition`, before the
  transition, transaction, manifest or prepared candidate is written,
  `check_deferred_versions` HEADs each distinct bound object once, 16 at a time, and
  closes the set. After that, any resolve checks its own versions again.
- **Publication guard.** `publish_manifest_candidate` refuses to run while the commit
  still holds unchecked versions (`ensure_versions_checked`).
- **Safe fallback.** Without an open scope, a resolve checks its versions immediately,
  as before. This covers reads outside commits, reconciliation, restore and spawned
  tasks. A missing scope can only add HEADs, never skip a check.

### Why this rejects everything the per-resolve checks rejected

A provider never reassigns a replaced or deleted object's version. So an object that
is present at its bound version during the final check was present at that version
after every earlier read of it. The single check therefore rejects every commit that
any per-resolve check would have rejected. It can also reject more: an object replaced
after its last read, which a per-resolve check would have missed.

The bytes a deferred read uses are digest-checked as before, so a commit that passes
computes exactly what it computed with per-resolve checks.

The only differences are timing ones:
- a version failure surfaces after the commit's reads rather than at the first stale
  resolve;
- new segments written by `persist_role_rows` may already exist when the commit fails.
  These are orphaned immutable objects, as after any failed commit.

The resolve-level `resolve_physical_block_bounded` path (retained-budget proofs) and the
GC endpoint checks are unchanged.

## Acceptance thresholds

1. In every preflight sample, PUT and GET attempts equal the resolver-version-check
   baseline exactly, and HEAD attempts do not rise.
2. A commit that reads, rewrites and verifies one leaf HEADs the base segment index
   exactly once. The new index is HEAD'd twice: once after writing and once in the
   deferred check (`bounded_commit_checks_each_bound_version_once_before_publication`,
   with and without the read cache).
3. A commit whose base index version changes after the transaction's reads fails with
   the version error. It HEADs that index once, and writes no transition, manifest or
   prepared candidate (`bounded_commit_rejects_a_replaced_version_before_any_candidate_artifact`).
4. Conflicting binds fail, and publication is refused until the deferred check runs
   (`deferred_versions_reject_two_versions_of_one_object`,
   `deferred_resolves_are_checked_once_before_publication_is_allowed`).
5. The whole `arco-catalog` suite passes, with the documented skip list for the
   multi-hour models.

## Results

| Axis | HEADs before | HEADs after | Requests before | Requests after |
| --- | ---: | ---: | ---: | ---: |
| 65,536 and 1,048,576 | 2,566 | 1,802 | 9,537 | 8,773 |
| 4,096 | 1,290 | 906 | 4,136 | 3,752 |

Against the thresholds:

1. All 90 samples have identical PUT and GET attempts, and none has more HEADs.
2. The HEAD-count test passes. With the scope removed, it fails with three base-index
   HEADs instead of one.
3. The rejection test passes.
4. Both unit tests pass.
5. The suite passed: 41 targets, 1,864 passed, 0 failed, 35 ignored. Strict clippy for
   all targets and features, `cargo doc -D warnings` and `cargo fmt --check` also passed.

`rename-table` at 1,048,576 rows with the default cache goes from 268 to 240 requests.
Against `782fee8f`, narrow-commit requests on the larger axes are now 18.0 times lower
(158,225 to 8,773).
