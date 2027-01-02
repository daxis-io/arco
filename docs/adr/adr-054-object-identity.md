# ADR-054 Object identity

## Status

Accepted on 2027-01-01. This ADR sets one identity rule for every named object. Most of the rule already holds for catalogs, schemas and tables. The gaps are listed below. Accepting this ADR adopts the restore rules in section 7 of ADR-049. It does not accept the rest of ADR-049, which is still proposed.

## Decision

### The rule

Every named object has an ID that does not depend on its name.

1. **Create:** a new object gets a new ID, even if an earlier object had the same name. A name must be unique among objects that exist now, under the same parent.
2. **Rename or move:** the ID stays the same.
3. **Delete:** the ID is retired. It is never given to another object.
4. **Retry:** the same create request, sent again with the same idempotency key, never creates a second object and never returns or adopts a later object with the same name. See the retry table below.
5. **Reference:** anything durable that points to an object stores its type and ID. This covers grants, ownership, lineage, tags, policies, audit, caches, bindings, schedules and storage placement.
6. **Names:** a name is used to look an object up and to show it. It is resolved to an ID once, in an authorized view, before any durable work. Audit records keep the name that was used, next to the ID.

An idempotency key identifies a request. An object ID identifies an object. Neither replaces the other.

### Retries

| The same create request is sent again and | Result |
|---|---|
| The original object still exists | The recorded outcome and ID |
| The original object was deleted | Evidence that the request completed. The object is not created again |
| Another object now has the name | The same. The other object is never looked up to build the answer |
| A restore removed the original object | The same. The receipt survives the restore |
| The first attempt never finished | Its outcome if it can be recovered. An attempt from before a restore cannot publish after it |
| The receipt has expired | The outcome is unknown. A new create needs a new key |

The caller sees only what they may see now, under the [ADR-045](adr-045-catalog-authorization-enforcement.md) replay rules.

### Restore

Restoring earlier catalog content is not a create. Eligible objects come back with their original IDs, and a retired ID is never given to a different object. [ADR-049](adr-049-indexed-catalog-authority.md) section 7 governs this, and replaces the restore and receipt rules of ADR-045 where they differ. A restore keeps current ownership and grant protections, receipts that have not expired, and each table's latest settled data and columns. A released table cannot be restored.

### Who owns each ID

| Object | Identity | Owner |
|---|---|---|
| Metastore, catalog, schema, table | UUIDv7 | Arco |
| View, volume, function, model and every later catalog object | UUIDv7 from its first release | Arco |
| Storage credential, external location, managed root | Stable ID, never reused | Arco |
| Principal and group | The [ADR-044](adr-044-tenant-level-identity-authority.md) identity | Arco tenant authority |
| Asset, schedule, sensor | Stable ID with explicit rename and retirement | Arco Flow |
| Column | Arco table ID plus the table format's field ID | The table format |
| Logical dataset, field, metric, entity and other semantic objects | Defined outside Arco | The consuming platform |

### Columns belong to the table format

Iceberg field IDs and Delta column mapping IDs already survive a rename, and give a dropped and re-added column a new ID. Arco does not run a second identity system for columns. [ADR-052](adr-052-catalog-column-identity.md) sets the details. This replaces the Column entry in [ADR-002](adr-002-id-strategy.md) as a source of external identity.

A field ID is unique only inside one table history, so a column reference always includes the Arco table ID. One Arco table ID therefore covers one continuous format history:

| Event | Arco table ID |
|---|---|
| Rename, normal schema change, data change, time travel | Same |
| Data restored to an earlier version in the same history | Same. The highest field ID ever assigned is kept, including IDs the restored schema no longer has |
| Table dropped and created again, even at the same location | New |
| Clone or fork | New. Record where it came from |
| Data overwritten, schema unchanged | Same |
| Schema overwritten, or Delta table replaced | Same only if the field history is proven to continue. Otherwise new. A matching format table ID is not proof |
| Iceberg table replaced | New, as ADR-045 requires |
| Iceberg table UUID changed | Not continuous. Refuse, or register as a new table |

## Gaps to close

| Order | Gap | Done when |
|---|---|---|
| 1 | Catalog and schema permission checks build their keys from names | A rename keeps every grant. A new object with an old name gets none. Existing grants stored by name are migrated with the historical-name evidence of ADR-045, and ambiguous ones are refused |
| 2 | A retried create can look its object up by name, and a restore can drop receipts | Every row of the retry table is tested for catalogs, schemas and tables |
| 3 | Flow reuses an asset ID when a different asset takes an old key. Dependencies and schedules refer to keys | Assets have explicit rename and retirement, and references are resolved to IDs |
| 4 | The table-read descriptor does not return the metastore, catalog and schema IDs | An opt-in field returns them from the same authorized view. Default responses do not change. A workspace alias is marked as one |
| 5 | Lineage and audit accept plain strings | New records carry a type and an ID |
| 6 | A metastore ID can be an alias of the workspace ID, and a metastore has no separate name | Each metastore has its own permanent ID and a name that can change. Old aliases map to it through a recorded migration. Its storage allocation keeps its own identity under [ADR-048](adr-048-independent-catalog-storage-identity.md) |
| 7 | A table cannot move between schemas, or a schema between catalogs | A move inside one metastore keeps the ID, checks permission at both ends and recalculates inherited permissions in one step. Moves between metastores are out of scope |

Gaps 1 and 2 are correctness problems in current code, so they come first and do not wait for the rest. No production code in this repository writes the catalog object records that catalog and schema grants need to take effect. Gap 1 must be closed before any code does.

## Consequences

- Storage paths do not follow names. A rename moves no data.
- After a rename, a client that saved a name must look the object up again. A client that saved an ID does not.
- Retired IDs must be remembered for as long as any record can refer to them, including audit and backups.
- A new object type is not complete until it follows this rule.

## Owner decisions

| Question | Decision |
|---|---|
| Are IDs ever reused? | Never |
| Which restore rules apply? | ADR-049, which keeps current protections and retry receipts |
| What happens to an existing grant stored by name whose original object is unclear? | It stops applying until an administrator grants it again |
| Can the `default` catalog be renamed? | No. Keep the current restriction, but give it a real ID everywhere |
| May a table without format field IDs be used where stable columns are required? | No. ADR-052 explains what is promised instead |
| May a schema change make existing snapshot pins stop matching? | Yes, when it commits. Files protected by a hold stay protected, and a change that would break a live Flow read waits |
| Can column mapping be turned off once Arco enables it? | No |
