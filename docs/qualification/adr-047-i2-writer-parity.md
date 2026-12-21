# ADR-047 I2 writer parity

The proof compares Arco's single-table `CommitService` and pinned iceberg-rust
0.11.0 `TableRequirement::check` → `TableUpdate::apply` →
`TableMetadataBuilder::build` on identical starting metadata and wire updates.
Arco publishes to scoped memory and the test checks the bytes it stored.
[Integration test](../../crates/arco-iceberg/tests/writer_builder_parity.rs)

## Frozen metadata decode

The 21 unchanged files in
`crates/arco-iceberg/tests/fixtures/metadata-corpus/` preserve metadata emitted
by Arco's routes at `b6a71f36`, before the interim field-preservation fix
(#566). The schemaless register file was captured later from equivalent
production source. [Corpus provenance](../../crates/arco-iceberg/tests/fixtures/metadata-corpus/README.md)

The columns record acceptance of the original file bytes. On Arco's side
the test confirms decode by completing a single-property commit through
`CommitService`. On the iceberg-rust side it calls metadata deserialization
only. An accept entry makes no claim about output parity. The refusal
descriptions name properties of the input shapes. The test prints the
actual upstream error, which can be generic for versioned metadata.

| Frozen input (suffix `.metadata.json` omitted) | Arco | iceberg-rust |
| --- | --- | --- |
| `commit-after-register-v2` | Accept | Accept |
| `commit-append` | Accept | Accept |
| `commit-branch-and-tag` | Accept | Accept |
| `commit-empty-summary` | Accept | Refuse · snapshot summary lacks `operation` |
| `commit-partition-and-sort-evolution` | Accept | Accept |
| `commit-properties` | Accept | Accept |
| `commit-remove-snapshots` | Accept | Accept |
| `commit-schema-evolution` | Accept | Accept |
| `commit-upgrade-to-v3` | Accept | Refuse · missing `next-row-id` |
| `commit-v1-append-and-branch` | Accept | Accept |
| `commit-v1-upgrade-to-v2` | Accept | Accept |
| `create-for-upgrade` | Accept | Accept |
| `create-partitioned-sorted` | Accept | Accept |
| `create-unpartitioned` | Accept | Accept |
| `register-schemaless` | Accept | Refuse · current schema 0 absent |
| `register-v1` | Accept | Accept |
| `register-v2` | Accept | Accept |
| `register-v3` | Accept | Refuse · missing `next-row-id` |
| `transaction-one-table` | Accept | Accept |
| `transaction-two-tables-a` | Accept | Accept |
| `transaction-two-tables-b` | Accept | Accept |

## Update and requirement evidence

The v3 property and append cases use an in-memory copy of frozen
`register-v3` with `next-row-id: 10`, `first-row-id: 0` and
`added-rows: 10` on the existing snapshot. The append request supplies
`first-row-id: 10` and `added-rows: 5` for its new snapshot. The separate
v2 → v3 upgrade case starts from frozen `create-for-upgrade`.

| Arco update or requirement | Result |
| --- | --- |
| `assign-uuid` | Both emit the requested metadata UUID. Pointer ownership is outside this comparison. |
| `upgrade-format-version` | Both outputs have format v2 after the v1 upgrade. Arco emits the `audit` ref and sequence 2. Upstream emits sequence 0 with no `audit` ref. The upstream v2 → v3 output has `next-row-id: 0`. Arco refuses that upgrade. |
| `add-schema`, `set-current-schema` | Nested field IDs and docs, the added field, and identifier field IDs agree. With requested schema ID 17 and `last-column-id: 40`, Arco emits schema ID 17 and counter 40. Upstream emits schema ID 1 and counter 12. |
| `add-spec`, `set-default-spec` | The partition field, field ID 1002 and counter agree. Arco preserves spec ID 17 and reads the `add-partition-spec` alias. Upstream assigns spec ID 1 and refuses the alias at decode. |
| `add-sort-order`, `set-default-sort-order` | Sort fields and order agree. Arco preserves order ID 17. Upstream assigns order ID 2. |
| All three selectors | Both resolve `-1` to the last added entity. Upstream refuses each explicit selector for ID 17 after reassigning it. |
| `add-snapshot` | The v2 append preserves the submitted snapshot and emits sequence 3 in both writers. Arco accepts the empty summary and upstream update decode refuses it. On the v3 derivative, both outputs have counter 10 after the property commit. The upstream append output has counter 15. Arco refuses v3 append. |
| `set-snapshot-ref` | Both emit the supplied branch retention fields. A second `audit` update in the same request changes its snapshot to 3, omits retention fields, and supplies an extension. Arco's output includes the earlier retention fields and the extension. The upstream ref contains only its type and snapshot ID. |
| `remove-snapshot-ref`, `remove-snapshots` | Both remove the tag and old snapshot and prune history. For a request that only removes current snapshot 2, Arco emits no current snapshot ID. Upstream build returns an error that the latest log entry is not the current snapshot. |
| `set-location` | The current writer rejects the action. Upstream applies it. This verifies the writer check. Effective storage-location properties under configured governance are outside this proof. |
| `set-properties`, `remove-properties` | Both emit the same ordinary properties. Upstream refuses setting or removing the reserved `format-version` property, which Arco allows. The Arco single-table commit route returns HTTP 400 naming reserved key `ArCo.proof`. Scoped object paths and versions, including the seeded pointer and metadata, are unchanged. Upstream emits that key. On a separate request that only changes `owner` on frozen `commit-branch-and-tag`, the base sequence is 2. Arco emits 3 and upstream emits 2. Both retain the same current snapshot ID. |
| `assert-create` (requirement) | Upstream accepts absence and refuses an existing table. Arco's update-requirement enum refuses this wire requirement. |
| Statistics and partition statistics | Both preserve populated arrays through a property commit. Upstream applies the two set and two remove actions. Arco's update decoder refuses those four actions. The same property commit preserves an unknown metadata extension in Arco and drops it upstream. |

## Metadata log and GC

The keep sets come from Arco's GC planner run on each writer's output, with a
stable pointer and the same predecessor root. Every row sets the Arco-only
deletion policy `metadata.delete-after-commit: "true"`. The builder comparison
covers its retained and expired log entries. Version numbers identify the same
logical files on both sides, including the new head. The zero-limit row also
exercises a candidate pointer without a predecessor. The shapes follow
[#617](https://github.com/daxis-io/arco/pull/617).

| Retention input | Arco log | Builder retained / expired | GC keep on Arco / builder output |
| --- | --- | --- | --- |
| Default 100, chronological | v0–v101 | v2–v101 / v0–v1 | Both v2–v102 |
| Arco key only, 1 | v1–v3 | v1–v3 / none | Both v3–v4 |
| Builder key only, 1 | v1–v3 | v3 / v1–v2 | v1–v4 / v3–v4 |
| Both keys 2, v1 timestamp one second newer than v2 | v1–v3 | v2–v3 / v1 | v1, v3, v4 / v2–v4 |
| Both keys 0 | v1–v2 | v2 / v1 | Both v2–v3 with previous pointer. Candidate keeps only v3 without it. |

Arco reads `metadata.previous-versions-max` and the builder reads
`write.metadata.previous-versions-max`. The planner rows reproduce keep-set
selection from #617. That PR separately exercised effective pending pointers,
GC deletion, history walking, receipt backfill and the covered-commit retry
that returned `RetryAfter` after direct coverage was trimmed. These are
#617 findings. This proof seeds only head metadata for GC planning and does
not exercise deletion, history walking, receipt recovery, multi-table
publication, staged creation, data or manifest I/O, or provider behavior.

**Writer switch: no-go.** The common v2 paths establish a baseline. The four
frozen refusals, request and output differences above, and weaker keep sets
block a drop-in switch. In particular, builder expiration is insufficient
evidence for deleting a metadata file, and receipt recovery remains an I2 gate.
