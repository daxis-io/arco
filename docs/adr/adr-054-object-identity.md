# ADR-054 Object identity

## Status

Proposed. This ADR sets one identity rule for every named object. Most of the rule already holds for catalogs, schemas and tables. The gaps are listed below.

## Decision

### The rule

Every named object has an ID that does not depend on its name.

1. **Create:** a new object gets a new ID, even if an earlier object had the same name. A name must be unique among objects that exist now, under the same parent.
2. **Rename or move:** the ID stays the same.
3. **Delete:** the ID is retired. It is never given to another object.
4. **Retry:** the same create request, sent again with the same idempotency key, returns the original outcome and ID. It never creates a second object, and never returns or adopts a later object with the same name.
5. **Reference:** anything durable that points to an object stores its type and ID. This covers grants, ownership, lineage, tags, policies, audit, caches, bindings, schedules and storage placement.
6. **Names:** a name is used to look an object up and to show it. It is resolved to an ID once, in an authorized view, before any durable work. Audit records keep the name that was used, next to the ID.

An idempotency key identifies a request. An object ID identifies an object. Neither replaces the other.

Restoring earlier catalog content under [ADR-049](adr-049-indexed-catalog-authority.md) brings back the objects it contains with their original IDs. It is not a create. It never assigns a retired ID to a different object.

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
| Restore to an earlier version in the same history | Same. The format must not reuse field IDs assigned since |
| Table dropped and created again, even at the same location | New |
| Clone or fork | New. Record where it came from |
| Table replaced | Same only if the format history and its field IDs demonstrably continue. Otherwise new |
| Iceberg table UUID changed | Not continuous. Refuse, or register as a new table |

## Gaps to close

| Order | Gap | Done when |
|---|---|---|
| 1 | Catalog and schema permission checks build their keys from names | A rename keeps every grant. A new object with an old name gets none. Existing grants stored by name are migrated with the historical-name evidence of [ADR-045](adr-045-catalog-authorization-enforcement.md), and ambiguous ones are refused |
| 2 | Flow reuses an asset ID when a different asset takes an old key. Dependencies and schedules refer to keys | Assets have explicit rename and retirement, and references are resolved to IDs |
| 3 | The table-read descriptor does not return the metastore, catalog and schema IDs | An opt-in field returns them from the same authorized view. Default responses do not change |
| 4 | Lineage and audit accept plain strings | New records carry a type and an ID |
| 5 | A metastore ID can be an alias of the workspace ID, and a metastore has no separate name | Each metastore has its own permanent ID and a name that can change. Old aliases map to it through a recorded migration. Its storage allocation keeps its own identity under [ADR-048](adr-048-independent-catalog-storage-identity.md) |
| 6 | A table cannot move between schemas, or a schema between catalogs | A move inside one metastore keeps the ID, checks permission at both ends and recalculates inherited permissions in one step. Moves between metastores are out of scope |

Gap 1 affects access control, so it comes first and does not wait for the rest.

## Consequences

- Storage paths do not follow names. A rename moves no data.
- After a rename, a client that saved a name must look the object up again. A client that saved an ID does not.
- Retired IDs must be remembered for as long as any record can refer to them, including audit and backups.
- A new object type is not complete until it follows this rule.

## Owner decisions

| Question | Recommendation |
|---|---|
| Are IDs ever reused? | Never |
| What happens to an existing grant stored by name whose original object is unclear? | It stops applying until an administrator grants it again |
| Can the `default` catalog be renamed? | No. Keep the current restriction, but give it a real ID everywhere |
| May a table without format field IDs be used where stable columns are required? | No. ADR-052 explains what is promised instead |
