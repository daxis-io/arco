# Restore an indexed root with tables

This is plan item 3.7 under [ADR-049 section 7](../adr/adr-049-indexed-catalog-authority.md#7-restore).
Use the format barriers in the [shared spec](indexed-table-commit-fence.md)
and [Iceberg spec](indexed-iceberg-commit-fence.md).

| Step | Storage and recovery |
| --- | --- |
| Freeze | CAS HEAD to select a durable keyed restore intent and close new admissions. Protect the source and current membership revisions from trimming. Pin owner bindings, including hidden creates and old placements in transition. Block changes to guard release state and prevent cleanup from racing the preflight. Before selection the current root serves normally. Afterward the runner resumes the same restore and pinned scope after a crash or lost reply. |
| Preflight | See Release check below. Recover the check against the same frozen scope after failure. |
| Settle | Cancel or finish hidden bootstraps using their frozen bytes. Fence all affected current and target owners in bounded batches, keeping them closed. Delta advances its coordinator epoch and settles the captured version. Iceberg settles any pending transaction, then consumes the old pointer predicate. Save a bounded cursor in the intent and verify exact owner evidence. A failed request leaves the root closed and recovery resumes the same phase. Bounded commits record each guard's closed state and fresh epoch, and each table's settled cut and columns. Update partitioning in the same `table/<ID>` value. Verify current placement approval and retained dependencies before selection. |
| Select | CAS HEAD to take the catalog tree from the source and keep the current records tree, adding only the intent, receipt and audit row. Raise the revision and restore generation. Revoked grants stay revoked. A table absent from the source revision loses its name and stays closed. Retain its data and governed path. Reintroduce a dropped ID only if its closed owner, retained dependencies and current placement approval can be verified. |
| Reopen | Reopen eligible owners by CAS of the exact closed state under the selected generation. Record each reopened guard as active in bounded HEAD commits. A lost selection reply resolves the restore receipt before reopening. A crash during reopen leaves unfinished owners closed until the runner verifies and completes each open. Acknowledge only then. A stale attempt can recover its retained outcome under current authorization. Abandoning a restore requires a durable decision and fresh epochs after settling touched owners. |

### Release check

After the freeze and before any owner is fenced, check the guard of every
table in the source revision. If one is released, reject the restore, name
the tables and reopen admission. A create that was still hidden in the
source and later cancelled is treated as absent. The guard check on each
access remains. Show table names only to a caller currently authorized to
see them.

On rejection, durably record the failure and lift the freeze under the
current root. A crash before that CAS leaves admission frozen and retries
the same check. A lost reply recovers the recorded rejection. Missing
guard evidence holds the check unless retained evidence proves the
cancelled-create case. A cancelled historical reservation can remain in
the selected catalog tree. Its current guard keeps it invisible, and a
new reservation may replace its name entry once cancellation is settled.

Format history must never move backwards. The restored catalog uses each
table's latest settled data and derives columns and partition metadata from
that cut. Keep earlier cuts available through their pins. Rolling data back
requires a separate format commit. Reject a restore whose required owner,
placement or retained dependencies cannot be verified. Version 1 keeps the
same backing allocation.

Test crashes before and after each HEAD CAS, during owner settlement and
during partial reopen. Resume a delayed old publication and an old keyed
request after restore. Verify settled versions and column metadata remain
current, a table created after the source loses its name but keeps its
data, revoked grants stay revoked, and a pinned earlier cut still reads
with current authorization. Test release before preflight, concurrent
release during freeze, an unauthorized rejection response and a cancelled
hidden create in the source. Verify release rejection effects occur before
any owner fence.
