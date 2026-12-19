# ADR-047 I2 writer parity

The proof compares Arco's single-table `CommitService` and pinned iceberg-rust
0.11.0 `TableRequirement::check` → `TableUpdate::apply` →
`TableMetadataBuilder::build` on identical starting metadata and wire updates.
Arco publishes to scoped memory and the test checks the bytes it stored.
[Integration test](../../crates/arco-iceberg/tests/writer_builder_parity.rs)

## Frozen metadata decode

The original bytes reach both readers. Arco's column requires a successful
property-only commit through its current decoder. The four reasons describe
the input shapes. The test prints the upstream decoder's actual error, which
can be generic for failures inside its versioned metadata enum.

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

| Arco update or requirement | Result |
| --- | --- |
| `assign-uuid` | Both emit the requested metadata UUID. Pointer ownership is outside this comparison. |
| `upgrade-format-version` | Both upgrade v1 → v2, but upstream has already discarded the v1 `audit` ref and normalized the v1 sequence to 0. Arco keeps the ref and emits commit sequence 2. Upstream upgrades v2 → v3 and initializes `next-row-id` to 0. Arco refuses that upgrade. |
| `add-schema`, `set-current-schema` | Nested field IDs and docs, added field, and identifier field IDs agree. Arco preserves requested schema ID 17 and explicit `last-column-id: 40`. Upstream assigns schema ID 1 and derives counter 12. The upstream action has no slot for the explicit counter and silently ignores it. |
| `add-spec`, `set-default-spec` | The partition field, field ID 1002 and counter agree. Arco preserves spec ID 17 and reads the `add-partition-spec` alias. Upstream assigns spec ID 1 and refuses the alias at decode. |
| `add-sort-order`, `set-default-sort-order` | Sort fields and order agree. Arco preserves order ID 17. Upstream assigns order ID 2. |
| All three selectors | Both resolve `-1` to the last added entity. Upstream refuses each explicit selector for ID 17 after reassigning it. |
| `add-snapshot` | The v2 append preserves the submitted snapshot and advances the data sequence to 3 in both writers. An empty summary is accepted by Arco and refused by upstream update decode. For a valid v3 derivative, both retain counter 10 on a property commit, and upstream advances it to 15 on append. Arco refuses v3 append. |
| `set-snapshot-ref` | Explicit branch retention agrees. On a same-type ref replacement with omitted retention, Arco preserves those settings and a supplied extension. Upstream drops them. For main updates to a newly added snapshot, Arco uses the commit clock for the log and upstream uses the snapshot time. |
| `remove-snapshot-ref`, `remove-snapshots` | Both remove the tag and old snapshot and prune history. Removing current snapshot 2 alone succeeds in Arco, which clears current, while upstream build refuses the dangling current ID. |
| `set-location` | The current writer rejects the action. Upstream applies it. This verifies the writer check. Effective storage-location properties under configured governance are outside this proof. |
| `set-properties`, `remove-properties` | Both emit the same ordinary properties. Upstream refuses setting or removing the reserved `format-version` property, which Arco allows. Arco’s request guardrail rejects a mixed-case reserved `ArCo.` property that upstream writes. Arco increments its sequence on metadata-only commits. Upstream leaves that sequence unchanged. |
| `assert-create` (requirement) | Upstream accepts absence and refuses an existing table. Arco's update-requirement enum refuses this wire requirement. |
| Statistics and partition statistics | Both preserve populated arrays through a property commit. Upstream applies the two set and two remove actions. Arco's update decoder refuses those four actions. The same property commit preserves an unknown metadata extension in Arco and drops it upstream. |

## Metadata log and GC

The test drives the actual Arco GC planner on each writer's output, with a
stable pointer and the same predecessor root. Version numbers below identify
the same logical files on both sides, including the new head. The zero-limit row
also exercises a candidate pointer without a predecessor. The shapes follow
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
