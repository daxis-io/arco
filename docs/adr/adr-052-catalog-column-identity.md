# ADR-052 Column identity

## Status

Proposed. An earlier version of this ADR made Arco's own column UUIDs the identity of a column. This version gives that role to the table format.

## Decision

A column is identified by the Arco table ID plus the field ID that the table format assigned:

- **Iceberg:** the field ID.
- **Delta with column mapping:** the column mapping ID. The physical name is recorded with it.

These IDs survive a rename. A column that is dropped and added again gets a new one. Arco reads them from the same table version as the data and never assigns, guesses or repairs them. [ADR-054](adr-054-object-identity.md) says when a table keeps its ID.

Nested fields use the same rule, because both formats give nested fields IDs.

### Tables without field IDs

| Table | What Arco promises |
|---|---|
| Delta without column mapping | The schema of one exact version. No column identity across versions. If mapping is enabled later, identity starts at that version |
| Plain Parquet | The schema of one exact object. No column identity |
| Iceberg with older files that have no IDs | The table's own name mapping, as the Iceberg specification defines it. If that is missing or ambiguous, the column is unresolved |

Arco never matches by name, type or position to fill the gap. A consumer that needs stable columns must refuse these tables.

New Arco-managed Delta tables should be created with column mapping from version 0. This stays opt-in until every supported reader and writer has passed tests on mapped tables.

### Disclosure

An opt-in descriptor field returns, for the selected table version: the format, the format's own table ID, the version, the mapping mode, and each field's ID, name, physical name and type. Arco may report the binding as `resolved` when the mapping is valid and the reader supports it. This states which physical field an ID means at that version. It does not state that two columns have the same meaning, and it does not prove that every data file is well formed.

### Arco's column UUIDs

Arco already stores a UUIDv7 for each registered column, and an opt-in descriptor field returns it with `physical_binding: "unresolved"`. Those values stay as internal row keys for the catalog, search and existing fingerprints. They are not column identity. New consumers must not store them. The opt-in field stays for compatibility until the format field IDs are available, and is then removed if nothing uses it.

The [Iceberg projector](../../crates/arco-iceberg/src/schema_projection.rs) derives a UUID from a table UUID and field ID. It has no production caller, and the pair it is derived from is the identity.

Delta fills `schema[].meaning` by matching the catalog column name. This text is descriptive only.

## Consequences

- Column identity needs readers that support column mapping. The bounded Delta reader and the standard browser engine refuse mapped tables today, so supporting them is the main work.
- Until then a consumer keeps its column bindings unresolved.
- Before Arco relies on Iceberg field IDs, its Iceberg commit path must reject reused field IDs, count nested fields when it tracks the highest ID, and refuse a changed table UUID.
