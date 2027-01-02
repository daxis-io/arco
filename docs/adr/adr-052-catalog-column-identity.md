# ADR-052 Catalog column identity

## Status

Accepted. The opt-in descriptor extension is implemented. No column change, physical mapping, branch or merge operation exists yet.

## Decision

Arco owns the pair `(table_id, column_id)` within an authorized catalog scope. A reader must check the scope and table fingerprint for the read it is using. Names, positions, storage paths and fingerprints can change independently of identity. Knowing an ID grants no access.

Follow [ADR-002](adr-002-id-strategy.md) and keep the UUIDv7 IDs assigned by the [ControlV1 writer](../../crates/arco-catalog/src/catalog_authority.rs) and the [legacy writer](../../crates/arco-catalog/src/writer.rs). Give each new column a fresh ID, including columns created independently on different branches. A retry of the same accepted registration must return the original IDs. A future rename or reorder preserves the ID when the operation explicitly identifies the original column. A drop retires that ID. A subsequent add always receives a new one, even at the same name and position. Re-registering a table creates a new identity too.

Under [ADR-049](adr-049-indexed-catalog-authority.md#7-restore), restoring earlier catalog content revives the original IDs of the column records restored. This applies only when ADR-049 permits the restore. It refuses one that names a released table, so a dropped table cannot always be revived. Restore reuses those records without allocating new IDs. Each table keeps its latest settled data and the columns that belong to it.

The [Iceberg projector](../../crates/arco-iceberg/src/schema_projection.rs) derives a UUID from a table UUID and field number. It has no production caller. Treat it as a format-specific reference. Keep existing catalog IDs unchanged. Record verified links to Iceberg or Delta field identities separately for each applicable table history and schema version. A match by name, type or ordinal cannot establish continuity. An ambiguous import or apparent rename requires explicit review before binding.

## Disclosure and limits

The [descriptor extension](../guide/src/reference/table-read-extension.md#catalog-column-identity) exposes the authorized catalog columns for the descriptor's fingerprint. Its first version always reports `physical_binding: "unresolved"`. Even a pinned historical Delta snapshot can be described alongside current catalog metadata. Consumers must keep the two sets separate and refuse execution that requires a proven binding. A future resolved binding needs its own evidence and contract.

Version 1 covers top-level columns only. Nested identity is deferred. Delta already fills `schema[].meaning` from the description of the first catalog column with the same name. This text is descriptive only and never establishes identity.

Schema mutation remains deferred until the format writer and every admitted reader agree on the change. [ADR-053](adr-053-in-place-column-changes.md) sets the rules. A consumer may use IDs for comparison and impact analysis. A stable ID alone establishes neither semantic compatibility nor approval to promote an edit.
