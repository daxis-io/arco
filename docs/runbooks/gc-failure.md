# GC Failure

The legacy catalog collector and its manual dry run have been removed. Old
execution ledger events and versioned snapshots accumulate without a retention
bound. This includes superseded snapshots below the visible head and abandoned
attempts at or above it. Manual deletion and age-based bucket expiration can
remove a current snapshot or one that still backs a valid signed URL (#925).
The catalog reconciler still loads current manifest heads and retention pins
before deleting eligible unversioned orphans. See
[Control-plane repair](control-plane-repair-and-dark-launch.md) for reconciliation
and [Control-store worker](control-store-worker.md) for control-store GC.

## Iceberg idempotency marker collector

The Iceberg marker collector is not wired into a scheduler. When invoked
directly, it counts `Committed` and `Failed` markers as skipped, even after
the advertised key lifetime plus grace. Retained markers remain authoritative
for replay. Expiry does not make the key reusable.

Reclamation is deferred because `StorageBackend` lacks a portable
version-conditional delete. If two collectors see the same expired marker,
one could delete it and a client could claim the key again. An unconditional
delete by the second collector would then erase the new claim. Expect terminal
markers to accumulate indefinitely. Do not delete them based on age alone.

The collector retains unresolved `InProgress` claims. An old
claim whose pointer is missing or names different metadata may still be needed
for replay, including when newer commits cover the attempted commit. Normal
commit retries can reconcile or take over the claim. On an idle table, an
unresolved marker can remain indefinitely.

When the effective pointer names the claim's exact metadata location, the
collector can finalize that same claim as committed using a version-checked
write. This requires `get_bounded_with_meta` to return the marker bytes and
their version together within the collector's 64 KiB recheck limit. The Google
Cloud Storage (GCS) and Azure Blob Storage adapters currently lack this
capability. Their exact-match claims are left for normal commit retry and
can remain indefinitely on an idle table.

The `retained_in_progress` report field and
`iceberg_gc_markers_retained_in_progress_total` metric count expired claim
observations without confirmed GC finalization, including failed checks. The
same claim can contribute on multiple runs, so the metric cannot be used as an
inventory. If the recheck sees a terminal marker, GC counts only a skip.
