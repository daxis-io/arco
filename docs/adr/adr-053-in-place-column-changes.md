# ADR-053 In-place column changes

## Status

Proposed. Nothing here is implemented. Accepting this ADR approves the rules and the first slice only. Rename, drop, column mapping and Iceberg changes each need a later decision.

## Context

[ADR-052](adr-052-catalog-column-identity.md) gives each registered column a stable ID. Arco has no native operation that changes a table's columns. The only way to change them is to register the table again, which gives every column a new ID. Any binding, lineage or analysis that uses the old IDs stops there.

Three facts limit what can be built now:

1. ControlV1 refuses native Delta and Iceberg data commits. Only the legacy catalog authority can support a column change today. [ADR-049](adr-049-indexed-catalog-authority.md) proposes to replace both.
2. The bounded Delta reader accepts a `metaData` action only at version 0, requires protocol (1,2), and stops at version 15. It cannot read a table after any schema change.
3. The native Delta commit route stores a client's actions without parsing them. A client can change the physical schema, and the catalog will not show it.

## Decision

### Identity

Every request names the table ID and the expected Delta version. A change to an existing column also names its column ID and current name. An add allocates one ID, and a retry of the same request returns it. All ADR-052 rules apply.

### Order of writes

The table-format log decides whether a change happened. The catalog follows it.

1. Save an intent with the column IDs, the expected table ID and version, and the exact log bytes.
2. Commit those bytes to the format log with a conditional write.
3. Save a schema record for the new version.
4. Update the catalog.

After a crash, recovery finishes from the intent and writes the same bytes and the same IDs. A new schema change must first finish or close any earlier one. If the table was dropped in the meantime, recovery closes the intent and leaves the catalog alone. Writing the catalog first is rejected because it could advertise a column that no reader can find.

### Schema records

Each schema change writes one create-only record, keyed by table ID and the Delta version of its `metaData` action. The record holds the full column list with IDs, the digest of that log entry, the operation ID and any link to a format field.

To find the columns at version V, a reader takes the latest `metaData` at or before V and fetches that record. If the record is missing or its digest differs, the answer is `unresolved`. A reader never falls back to the current catalog columns.

### Links to format fields

A format field ID alone is not proof. It shows continuity only inside one table history that Arco has checked. A verified link records the Arco scope and table ID, the storage root, the format's own table identity, the governing log or metadata digest, the field ID, and the Arco operation that created the link. A mapped Delta link also records the mapping mode and physical name.

A link becomes `unresolved` if the format table identity, root or digest changes, or if the schema changed without an Arco operation.

A reviewer may link the columns of an existing table by naming each pair. That link is labelled `asserted`. Arco never reports it as proven.

### Delta tables without column mapping

| Operation | Rule |
|---|---|
| Append a nullable column | Allowed in the first slice |
| Add a column that is not nullable | Refused |
| Add a name the table used before, or that an active data file already contains | Refused, because old values could reappear under a new ID |
| Rename or drop a column | Refused until column mapping is supported |
| Widen a type | Refused |
| Reorder columns | Deferred |

### Enabling column mapping

Column mapping raises the Delta protocol version. Treat it as permanent. Each table lists the readers it must support. Arco may enable mapping only when every listed reader has passed a test for that exact build and mapping mode, and the caller confirms the change. An empty or unknown list means refuse. The bounded Delta reader and the standard browser engine both refuse mapped tables today, so this rule currently blocks mapping for any table that needs either one.

### Conflicts

| Race | Result |
|---|---|
| Two renames of the same column | First wins. The second gets a conflict, even for the same new name |
| Drop and rename of the same column | First wins. The column is never recreated |
| Two adds with the same name | First wins. The second gets a conflict and its ID is never used |
| Two adds with different names | The second gets a conflict and may retry on the new version |
| A schema change and a data append | The request with the old version gets a conflict |
| The same request sent twice | Returns the original result and IDs |

No conflict is merged automatically.

## First slice

Append one nullable, top-level column of type `boolean`, `integer`, `long`, `string` or `date`. The table must be owned by Arco, unpartitioned, in its canonical location, at protocol (1,2), and no later than version 15 after the change. It uses the legacy authority. Usage, event-stream and placement-backed tables are excluded. Existing column IDs stay the same. The descriptor still reports `physical_binding: "unresolved"`, because a resolved binding needs its own contract.

| Step | Change | Done when |
|---|---|---|
| 1 | Reader fixture only: version 0, a column added at version 1, new data at version 2 | Every required reader returns correct rows at each version, with nulls for old rows |
| 2 | Refuse `metaData` and `protocol` actions after version 0 on the native commit route | Ordinary appends and retries pass, and schema payloads write nothing |
| 3 | The bounded reader and append check accept one appended nullable column | Rename, drop, type change, reorder and reused names are still refused |
| 4 | A new catalog event version, with compactor support deployed before any writer | Replay changes nothing, and a wrong table or reused ID fails |
| 5 | Intent, schema record and recovery, with no public route | A crash at every write ends with one Delta version and one column ID |
| 6 | A public route, off by default, that requires both `Alter` and `Modify` | Every race above is tested, and ControlV1 refuses |
| 7 | Lookup of columns by Delta version | A missing or altered record returns `unresolved` |

Step 1 tests the riskiest assumption, that every required reader handles a second `metaData` action and fills in nulls correctly. It needs no product code. If it fails, revisit this ADR before step 3.

## Consequences

- A column change alters the table fingerprint. Existing snapshot pins stop matching, and Turntable bindings must be selected and reviewed again.
- Column descriptions are still matched by name. An old version can show a missing or wrong description after a later rename or name reuse. Descriptions never establish identity.
- Step 2 can break a client that changes schemas through the native commit route.
- Work on the legacy authority is temporary. Intents and schema records must not depend on it, so that they can move to the ADR-049 format.

## Decisions needed

| Question | Recommendation |
|---|---|
| Build on the legacy authority although ADR-049 would retire it? | Yes, as a thin adapter. If no customer needs column changes soon, do steps 1 and 2 and then wait for ADR-049 |
| Refuse schema changes through the native commit route? | Yes. Otherwise a client can bypass column identity |
| May a column change invalidate pins and running reads? | Accept this for pins. Refuse the change while a Flow read hold is live |
| Which readers are required by default? | The bounded Delta reader and the standard browser engine |
| May a reviewer link existing columns? | Yes, labelled `asserted` |
| May Arco write this one Delta action by hand before [ADR-047](adr-047-table-format-protocol-libraries.md) is in place? | Yes, for this add only. Column mapping must use the upstream library |

## Related work

Pull request 838 limits native commits to tables Arco owns and should land before step 2. Pull request 580 changes the same Delta reader and coordinator, so agree the merge order before step 3. ADR-051, proposed in pull request 986, covers durable read holds and must agree with the rule on live holds.
