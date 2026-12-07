# ADR-045 release-0 qualification on the P2 writer

**Both historical candidates failed qualification.** The tagged binary lost ownership on a successful Tier-1 rewrite. The pre-P2b binary read the owned state and refused the writes needed to operate as a rollback floor. The standing post-marker boundary is forward-only. D12 remains with the owner. No production release-0 selection preceded this trial.

The table reports the old process's response and what the current reader subsequently found in storage. The complete source, toolchain, lockfile, feature and executable SHA-256 records accompany the observations. [Machine-readable receipt](2026-12-07-adr045-release-zero.json) · [Hosted process run](https://github.com/daxis-io/arco/actions/runs/47769059214) · [ADR §14.3](../adr/adr-045-catalog-authorization-enforcement.md#143-cutover-cycle-and-release-0)

| Build | Pinned source | Rust / Cargo | Role |
| --- | --- | --- | --- |
| Current writer | `1e6835867114f8ca0932f1c199ceaaef090e50e2` | 1.95.0 | Produces the state, supplies the independent read-back, and runs the positive controls |
| Tagged v0.3.0 | `7eb60dcf1e8a3f3906b238d45ea66cf436ffd93b` | 1.88.0 | Commit to which the annotated tag peels |
| Pre-P2b reader | `5ab02089341ee5cb569ec288dc55e370c003c4e6` | 1.95.0 | Separate candidate with reader level 1 and writer level 0 |

## Observed compatibility

| Gate | Tagged v0.3.0 | Pre-P2b reader | Current writer control |
| --- | --- | --- | --- |
| Read the owned table | Tier-1 returned 200 with the original table ID. `control/v1` returned 503 `CATALOG_AUTHORITY_CORRUPT`. | Both reads returned 200 with the original ID and description. | Both reads passed. |
| Rewrite the table description | Tier-1 returned 200, kept the ID and applied the change. Both table and namespace owners became null. The control-store update returned 503, leaving the owners present. | Both updates returned 503 `CATALOG_AUTHORITY_UNSUPPORTED_FORMAT`. The original description and both owners survived. | Both updates returned 200. The writer recovered the changed description, original ID and both owners. |
| Replay the native Tier-1 receipt, UC catalog create, Iceberg namespace create and native Delta commit | The owner recovered the original result on all four. Peer disclosure on these readable paths is **untested**. | Owner, peer and changed-request controls reached format admission and received 503. The peer received no completion status or result fields. This leaves the receipt's subject check unexercised. | The owner recovered the original result. Each peer received the same 409 error as the changed-request control. |
| Replay the bound `control/v1` V3 receipt | Owner, peer and changed-request control all received 503 `CATALOG_AUTHORITY_CORRUPT` with the same error. The peer learned no completion status or ID, and the copied bucket was unchanged. The integrity refusal prevented a test of the V3 binding itself. | Both subjects and the changed-request control got the same 503 format refusal. | The owner recovered the original ID with 201. Peer and changed-request responses matched at 412 `PRECONDITION_FAILED`, without the ID. |
| Republish a Tier-1 snapshot | The compactor returned 200, processed one event and advanced the visible snapshot from 6 to 7. Both existing owners and the new projected owner were absent afterward. **Failed.** | The compactor returned 500 and reported that the binary does not write ADR-045 level 1. The snapshot stayed at 6. | The compactor published snapshot 7 with the original owners and the new owned row. |
| Publish the pending control-store projection | Worker exited 0. Durable status recorded `terminal:INCOMPATIBLE_PROJECTION_INTENT`. The pending owned row was absent. **Failed.** | Same terminal status and absent row after exit 0. **Failed.** | The durable projection included the pending catalog and the original table with their owners. |

The tagged native Tier-1 receipt type predates the principal binding. The observed owner retry supplies no positive evidence of peer isolation. The receipt records which responses were actually observed. [Tagged receipt definition](https://github.com/daxis-io/arco/blob/7eb60dcf1e8a3f3906b238d45ea66cf436ffd93b/crates/arco-catalog/src/idempotency.rs#L130)

## What the suite exercised

The suite ran at `71329a5b47eea2f37a4cde09a001178cb78bf95a`. The three hosted build jobs checked out the pinned commits, verified `Cargo.lock` and `rust-toolchain.toml`, and built the API, compactor and control-store worker with `cargo build --locked`. Each product used the package defaults, including `jwt-aws-lc`, on `x86_64-unknown-linux-gnu`. The workflow retained the compiler's resolved feature list and checked each downloaded executable against its build digest. Only the separate fixture executable used the writer's development dependencies. [Workflow](../../.github/workflows/adr045-release-zero.yml)

The writer created independent Tier-1 and `control/v1` fixtures in loopback MinIO. The seeded snapshots contained 71 and 38 objects, respectively. Each used a normal, workspace-bound marker with minimum reader **1** and writer **1**. The fixture used the pinned marker publisher with a create-only precondition. Native HTTP requests used signed subjects with debug authentication disabled. The Delta fixture established table privileges before committing and verified the placement-independent replay index. The control-store fixture verified the stored V2 owner and V3 binding. Each old process received a fresh bucket with the exact same object keys and content hashes as its source fixture. The marker digest was rechecked after every case. [Fixture](../../crates/arco-api/examples/release_zero_fixture.rs) · [Process driver](../../scripts/release-zero/observe.py)

For Tier-1 projection the pinned writer appended one owned ledger event before copying the bucket. Each target's compactor received that event under a fresh fencing token and authenticated service request. For control-store projection the writer left a committed outbox intent pending. The target's worker ran once, then the writer inspected durable projection status and the selected Parquet rows. The workflow's green execution status means the observations were collected. The table records compatibility.

## Outstanding gates

- **Production migrated typed tuples and tombstones** require P3c to produce the migration state. The synthetic Delta permission fixture does not exercise migration.
- **Production revoke** requires the P4 grant/revoke service. The signed peer and changed-request controls exercise replay admission only.
- **Pre-marker filler** remains a separate P3a dependency. The P2 writer has no P3a filler producer. The inspected #583 head is `2e9b8c8fed50ce378c0397fbf923762cc51a7935`. Its repair command requires an already-active scope, while a fresh deployment stays on legacy settlement. The separate proof needs a reviewed P3a writer, an actual compatible pre-marker repair, and old-process replay showing identical logical state. The suite used no hand-authored filler. [P3a handoff at the inspected revision](https://github.com/daxis-io/arco/blob/2e9b8c8fed50ce378c0397fbf923762cc51a7935/docs/runbooks/metastore-ledger-head.md#what-ships-in-adr-045-p3a)
- This evidence covers the operations in the table. Iceberg multi-table transaction recovery, managed Delta allocation or relocation, and worker-pull finalization have no real-old-process result in this report. All storage and credentials in the trial belonged to the ephemeral emulator.

P2 acceptance #6 has qualification evidence and an outstanding owner decision. This trial created no release tag, deployment, provider attestation or promoted rollback floor.
