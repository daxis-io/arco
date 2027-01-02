# ADR-052 Column identity

## Status

Accepted on 2027-01-01. An earlier version of this ADR made Arco's own column UUIDs the identity of a column. This version gives that role to the table format.

## Decision

A column is identified by the Arco table ID plus the field ID that the table format assigned:

- **Iceberg:** the field ID.
- **Delta with column mapping:** the column mapping ID. The physical name is recorded with it.

These IDs survive a rename. A column that is dropped and added again gets a new one. Arco reads them from the same table version as the data. It never guesses or repairs them. [ADR-054](adr-054-object-identity.md) says when a table keeps its ID.

Nested fields use the same rule where the format gives them an ID. Iceberg does so for struct fields, list elements, and map keys and values. Ordinary Delta column mapping covers struct fields only. Arco never makes up a missing ID.

### One version, or many

A field ID read from one table version says what that field is at that version. It identifies the same column across versions only if Arco has checked that the history between them is continuous:

- the highest field ID ever assigned never goes down, including after a restore
- a new field never takes an ID that an earlier field used. In a mapped Delta table it also never takes an earlier field's physical path, meaning its physical name together with those of its parents
- the table's own format ID does not change

A valid current schema does not prove this. If the history cannot be checked, the ID is good for that version only.

### Tables without field IDs

| Table | What Arco promises |
|---|---|
| Delta without column mapping | The schema of one exact version. No column identity across versions. If mapping is enabled later, identity starts at that version |
| Plain Parquet | The schema of one exact object. No column identity |
| Iceberg with older files that have no IDs | Normal identity, using the table's own name mapping as the Iceberg specification defines it. If that is missing or ambiguous, the column is unresolved |

Arco never matches by name, type or position on its own to fill a gap. A consumer that needs stable columns must refuse any column that is unresolved.

New Arco-managed Delta tables should be created with column mapping from version 0. This stays opt-in until every supported reader and writer has passed tests on mapped tables.

### Disclosure

An opt-in descriptor field returns, for the selected table version: the format, the format's own table ID, the version, the mapping mode, and each field's ID, name, physical name and type. Arco may report the binding as `resolved` when the mapping is valid and the reader supports it. This states which physical field an ID means at that version. It says separately whether continuity with earlier versions has been checked, and until Arco checks schema changes on every commit it reports that it has not. It does not state that two columns have the same meaning, and it does not prove that every data file is well formed.

### Arco's column UUIDs

Arco already stores a UUIDv7 for each registered column, and an opt-in descriptor field returns it with `physical_binding: "unresolved"`. Those values stay as internal row keys for the catalog, search and existing fingerprints. They are not column identity. New consumers must not store them. The opt-in field stays for compatibility until the format field IDs are available, and is then removed if nothing uses it.

The [Iceberg projector](../../crates/arco-iceberg/src/schema_projection.rs) derives a UUID from a table UUID and field ID. It has no production caller, and the pair it is derived from is the identity.

Today Delta fills `schema[].meaning` by matching the catalog column name. This text is descriptive only. Under this decision, Arco leaves it out unless it can show that the description belongs to that field.

## Consequences

- Column identity needs readers that support column mapping. The bounded Delta reader and the standard browser engine refuse mapped tables today, so supporting them is the main work.
- Until then a consumer keeps its column bindings unresolved.
- Before Arco relies on Iceberg field IDs, its Iceberg commit path must reject reused field IDs, count nested fields when it tracks the highest ID, and refuse a changed table UUID.
