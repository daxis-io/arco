# Restore an indexed root with tables

This is plan item 3.7 under [ADR-049 section 7](../adr/adr-049-indexed-catalog-authority.md#7-restore).
Use the format barriers in the [shared spec](indexed-table-commit-fence.md)
and [Iceberg spec](indexed-iceberg-commit-fence.md).

| Step | Storage and recovery |
| --- | --- |
| Freeze | CAS HEAD to select a durable keyed restore intent and close new admissions. Pin the source revision and the current membership and owner bindings, including hidden creates and old placements in transition. Before selection the current root serves normally. Afterward the runner resumes the same restore and pinned scope after a crash or lost reply. |
| Settle | Cancel or finish hidden bootstraps using their frozen bytes. Fence all affected current and target owners in bounded batches, keeping them closed. Delta advances its coordinator epoch and settles the captured version. Iceberg settles any pending transaction, then consumes the old pointer predicate. Keep progress and exact owner evidence. A failed request leaves the root closed and recovery resumes the same phase. |
| Select | CAS HEAD to publish the source catalog content as a higher revision with a higher restore generation and fresh table epochs. Build the candidate tree off HEAD in bounded work and select it atomically. Preserve current permissions, ownership protections, audit, retained outcomes and placement protections. Revoked grants stay revoked. A table absent from the source revision loses its name and stays closed. Retain its data. Reintroduce a dropped ID only if its original closed owner, retained dependencies and current placement approval can be verified. |
| Reopen | Reopen eligible owners by CAS of the exact closed state under the selected generation. A lost selection reply resolves the restore receipt before reopening. A crash during reopen leaves unfinished owners closed until the runner verifies and completes each open. Acknowledge only then. A stale attempt can recover its retained outcome under current authorization. Abandoning a restore requires a durable decision and fresh epochs after settling touched owners. |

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
with current authorization.
