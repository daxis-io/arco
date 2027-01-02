# ADR-053 In-place column changes

## Status

Accepted for the rules and the design of the first slice. Nothing here is implemented. Only step 1, the reader fixtures, is approved to build. Steps 2 to 7 wait until a customer needs column changes or ADR-049 is ready, and need the owner's approval first. Rename, drop, column mapping and Iceberg changes each need a later decision.

## Context

[ADR-052](adr-052-catalog-column-identity.md) gives each registered column a stable ID. Arco has no native catalog operation that changes a table's columns. The only way to change them is to register the table again, which gives every column a new ID. Any binding, lineage or analysis that uses the old IDs stops there.

Three facts limit what can be built now:

1. ControlV1 refuses native Delta and Iceberg data commits. Only the legacy catalog authority can support a column change today. [ADR-049](adr-049-indexed-catalog-authority.md) proposes to replace both.
2. The bounded Delta reader requires protocol (1,2), stops after version 15, and refuses any requested version whose history includes a second `metaData` action. Earlier versions of that table stay readable.
3. The native Delta commit route publishes a client's actions without parsing them. A client can change the physical schema, and the catalog will not show it.

## Decision

The rule behind everything below: each committed schema change has exactly one durable identity outcome, and no reader that relies on column IDs sees an unverified mix of catalog and format state.

### Identity

Every request names the table ID and the expected Delta version. A change to an existing column also names its column ID and current name. An add allocates one ID and keeps it across retries. All ADR-052 rules apply.

### Order of writes

The table-format log decides whether a change happened. The catalog follows it.

1. Save an intent.
2. Publish the log entry through the existing Delta coordinator, which reserves, writes, records a receipt and finalizes.
3. Save a schema record for the new version.
4. Update the catalog and mark the intent settled.

Writing the catalog first is rejected because it could advertise a column that no reader can find.

An intent binds the authorized scope, caller, operation key, request digest, table ID, expected version, allocated column IDs and exact staged bytes. It ends in one durable outcome: settled or rejected. Reject it only when another commit won the expected version, or when it holds no reservation and a fence stops it from getting one. Once the coordinator reserves the version for this change, recovery completes it. An uncertain or conflicting outcome stays pending for investigation.

### What others may do while a change is pending

A change is pending from the saved intent until it is settled or rejected.

| State | Reads | Writes |
|---|---|---|
| Intent saved, version not reserved | Existing read rules. The new version does not exist | Another commit may win the version. The intent is then rejected |
| Version reserved, not finalized | Existing read rules. The new version is not visible | The coordinator completes this change first |
| Finalized, not settled | Existing read rules for earlier versions. A read or new pin of the new version, or of the latest version, gets a retryable conflict | Refused with a retryable conflict until recovery settles the change |
| Settled | The new version is readable with its schema record | Normal |

No Flow read hold can start while any intent for the table is pending.

If recovery cannot verify the committed change, the table stays pending until an authorized repair. Reads of the new or latest version, writes and new Flow holds stay blocked, and Arco reports that repair is needed. Earlier versions can still be read by number. Arco never clears a pending change by timeout, and never serves an earlier version as the latest.

### Recovery

| Interruption | Required result |
|---|---|
| After the intent, before reservation | Resume with the same bytes and IDs, or prove the change lost and reject it |
| After reservation, before finalization | The coordinator completes the commit with the original bytes. The version stays unreadable until the change settles |
| After finalization | Check the version and digest, then write the schema record with the saved IDs |
| After the schema record | Check the record, then apply the catalog event once |
| After the catalog update, before the response | A retry finds the recorded result. It allocates no ID and writes no event |
| A concurrent append wins | Reject the intent. Never attach its IDs to the append's version |
| Drop requested before reservation | Fence the change, reject the intent, then allow the drop |
| Drop requested after reservation | Finish the change and keep its record and receipt, then allow the drop. Never touch a replacement table |

Creating a schema record and applying a catalog event are both safe to repeat. An existing record with different contents stops recovery for investigation. Relocation and restore follow the same rule as drop. Recovery writes need their own authorization, as [ADR-045](adr-045-catalog-authorization-enforcement.md) requires.

### Schema records

Each record is create-only and keyed by table ID and the Delta version of its governing `metaData` action. It holds the full column list with IDs, the digest of that log entry, the operation ID, and for each column the evidence that ties it to the format field.

History needs a trusted start:

- A new table gets a version 0 record when Arco itself ties the allocated IDs to the initial format fields. A schema supplied by a client without that evidence follows the rule for existing tables.
- An existing table needs verified evidence from its original registration, or a reviewer who names each column and field pair.
- A change is refused if the schema before it cannot be accounted for. A later change cannot repair a gap by copying the current catalog IDs forward.

To find the columns at version V, a reader checks the log from version 0 to V, takes the latest `metaData` and fetches its record. The answer is `unresolved` if a log entry or record is missing, a digest differs, or any `metaData` action on the way has no record. A reader never falls back to the current catalog columns. The first slice needs the complete log from version 0. Tables whose early log has been replaced by a checkpoint need a later decision.

### Evidence for a link to a format field

A format field ID alone is not proof. It shows continuity only inside one table history that Arco has checked. Each link is one of:

- **Recorded:** an Arco operation tied the ID to the field, and the record names that operation.
- **Asserted:** a reviewer named the pair. It stays asserted in every later record. Arco never reports it as proven.
- **Unresolved:** anything else.

A link records the Arco scope and table ID, the storage root, the format's own table identity and the digest of the governing metadata. A mapped Delta link also records the mapping mode, field ID and physical name. A link becomes unresolved if the table identity or root changes, or if the schema changed without an Arco operation. An ordinary data append does not affect it.

### Delta tables without column mapping

| Operation | Rule |
|---|---|
| Append a nullable column | Allowed in the first slice |
| Add a column that is not nullable | Refused |
| Add a name the table used before, or that an active data file already contains | Refused, because old values could appear under a new ID |
| Rename or drop a column | Refused until column mapping is supported |
| Widen a type | Refused |
| Reorder columns | Deferred |

The name check reads the full metadata history and the Parquet schema of every active file in the same pinned version, then commits against that version. It compares names the way every required reader does, including case. File statistics are not enough. The bounded reader allows at most 32 active files, so the cost is small. If any history or file cannot be checked, the change is refused.

### Enabling column mapping

Column mapping needs its own decision. On a protocol (1,2) table it requires a protocol upgrade, which Arco treats as permanent. The bounded Delta reader and the standard browser engine both refuse mapped tables today. Arco must not enable mapping on a table until every reader that table requires has passed a test for it.

### Permissions, retries and read holds

A change needs the existing permissions to alter the table and to commit to it: `MANAGE` and `MODIFY` on the table, plus usage on its catalog and schema. A retry follows the ADR-045 replay rules. It keeps the original IDs, and shows them only if the caller may still see the table.

Starting a change and taking a Flow read hold go through the same fence, so one of them always wins. A change is refused while a Flow hold is live, and a hold is refused while a change is pending. Named-owner holds from ADR-051 keep their files. They do not promise that an old catalog fingerprint stays valid.

### Conflicts

| Race | Result |
|---|---|
| Two adds with the same name | First wins. The second gets a conflict and its ID is never used |
| Two adds with different names | The second gets a conflict and may retry on the new version |
| A schema change and a data append | The request with the old version gets a conflict |

No conflict is merged automatically. Rename and drop conflicts belong to the later decision on those operations.

## First slice

Append one nullable, top-level column of type `boolean`, `integer`, `long`, `string` or `date`. The table must be owned by Arco, unpartitioned, in its canonical location and at protocol (1,2). The table before and after the change must both pass every limit of the bounded reader, and this is checked before a version is reserved. Usage, event-stream and placement-backed tables are excluded. Existing column IDs stay the same. The descriptor still reports `physical_binding: "unresolved"`, because a resolved binding needs its own contract.

| Step | Change | Done when |
|---|---|---|
| 1 | Shared fixtures: version 0, a column added at version 1, and new data at version 2. A negative case where an active file already holds a column with the new name | Each reader's behavior is recorded. The standard browser engine returns correct rows, with nulls for old rows. If it does not, revisit this ADR before step 3. The bounded reader's refusal is the expected result for now |
| 2 | Refuse `metaData` and `protocol` actions after version 0 on the native commit route | See below |
| 3 | The bounded reader and append check accept one appended nullable column | Both pass every fixture. Rename, drop, type change, reorder and reused names are still refused |
| 4 | A new catalog event version, with compactor support deployed before any writer | The first apply adds exactly one new ID and keeps the rest. A repeat changes nothing. A wrong table, wrong predecessor or reused ID fails |
| 5 | Version 0 records, lookup by version, and the pending rules for readers and writers | Lookup is right before and after a change, and gaps return `unresolved` |
| 6 | Intents, coordinator integration, fences and recovery, with no public route | Every interruption settles one change with its original ID, proves a rejection that changed nothing, or stays pending with repair required |
| 7 | A public route, off by default | Every race, permission and hold rule above is tested. It may be enabled only after steps 1 to 6 are deployed |

Step 1 tests the riskiest assumption, that the execution engines handle a second `metaData` action and fill in nulls correctly. It needs no product code.

Step 2 changes a public write contract, so it needs its own approval and a notice to clients. It checks the exact staged bytes of every new commit before a version is reserved, including bytes staged before the rollout. Completed commits keep their original outcome under the ADR-045 replay rules, and commits already reserved finish under the old rule.

## Consequences

- A column change alters the table fingerprint. Existing snapshot pins stop matching, and Turntable bindings must be selected and reviewed again.
- Between finalization and settlement, reads of the latest version return a conflict. This is normally brief, but a failed recovery can make that version unavailable until an authorized repair.
- Work on the legacy authority is temporary. Intents and schema records must not depend on it, so that they can move to the ADR-049 format.

## Owner decisions

| Question | Decision |
|---|---|
| Build on the legacy authority although ADR-049 would retire it? | Only if a customer needs column changes soon, and then as a thin adapter. Otherwise do step 1 and wait |
| Refuse schema changes through the native commit route (step 2)? | Yes, after checking whether any client relies on it. Until then a client can bypass column identity |
| May a column change invalidate snapshot pins? | Yes. Refuse the change only while a Flow hold is live |
| Should a named-owner hold also block a column change? | No. It keeps its files but not its catalog view |
| Which readers are required by default? | The bounded Delta reader and the standard browser engine |
| May a reviewer link the columns of an existing table? | Yes, labelled `asserted` |
| May Arco encode this one Delta action itself before [ADR-047](adr-047-table-format-protocol-libraries.md) is in place? | Prefer the upstream library. If delivery cannot wait, allow it for this add only, test it against the upstream library, and list it for removal in ADR-047 step D3 |

## Related work

Pull request 838 limits native commits to tables Arco owns and should land before step 2. Pull request 580 changes the same Delta reader and coordinator, so agree the merge order before step 3. ADR-051, proposed in pull request 986, covers durable read holds.
