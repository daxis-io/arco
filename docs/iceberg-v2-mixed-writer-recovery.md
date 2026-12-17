# Iceberg v2 mixed-writer recovery qualification

**Writer switch blocked.** An interrupted Arco REST commit with an open
publication permit can recover across a direct successor written by Arco.
A valid direct successor serialized by iceberg-rust 0.11.0 can leave the
same stale key returning HTTP 503 with `Retry-After: 600` across fresh
routers. The equal-sequence case reproduces a takeover availability defect.
Both retries record zero puts and deletes, leave the original marker in
progress, and preserve the visible successor. Exact retained evidence still
lets the retry recover an original commit that did publish.

Omitting an empty `properties` field reproduces a second, distinct
compatibility defect. The REST commit returns HTTP 500 while parsing the
natural upstream bytes. Restoring only that field lets the retry reach the
separate equal-sequence takeover check.

## Fixture and boundary

The [fixture](../crates/arco-iceberg/tests/commit_flow/mixed_writer.rs)
runs against Arco base `2df23d99e99a054b0f739436f207499a5f198b8a`. It uses
the recovery code from [PR #626](https://github.com/daxis-io/arco/pull/626).
The earlier [writer handoff PR #651](https://github.com/daxis-io/arco/pull/651)
documents the sequence and serializer behavior that this fixture exercises
independently. [ADR-047](adr/adr-047-table-format-protocol-libraries.md) keeps
publication and recovery with Arco when the metadata library changes.

- The fixture sends actual Axum requests through
  `POST /v1/arco/namespaces/sales/tables/orders` to seed a synthetic table,
  interrupt a property commit, and retry the same request and key. The
  existing race backend backdates the real marker and holds the REST
  task either just before the permit grant CAS or just after the pointer
  CAS and before receipt and marker finalization. The fixture cancels that
  task and builds fresh routers against the same scoped memory store.
- The alternative writer uses registry-pinned iceberg-rust 0.11.0
  to check the requirement, apply a property update, build v2 metadata,
  and serialize it directly. The fixture stores those exact bytes
  create-only and uses a version-matched pointer CAS in a fixture helper
  to install the upstream head. The REST handler executes the Arco seed,
  interrupted commit, control commits, and retries.
- The candidate round-trips through the pinned library and retains its
  history and exact predecessor location and timestamp. It keeps the UUID,
  table sequence, snapshot list, snapshot log and main ref. The fixture
  uses a placeholder manifest-list path for the seed snapshot. The
  interrupted and intervening commits change table properties only.
  The fixture covers metadata publication and recovery. Manifest and
  data-file reads and writes are outside the qualification.

## Results

| Interrupted attempt and intervening head | REST outcome and durable state |
| --- | --- |
| Unpublished, then Arco property commit (sequence 1 → 2) | HTTP 200. Retry retires the original permit, fences and publishes to an attempt-specific location at sequence 3, and commits a new marker identity. Replay returns the same response with zero recorded puts or deletes. |
| Unpublished, then natural upstream property commit (1 → 1) | Two HTTP 503 responses with `Retry-After: 600` and zero recorded puts or deletes. Pointer and storage version, marker identity and version, open permit, and exact metadata bytes are preserved. The retry reads the predecessor. An unrelated REST property commit with its own key succeeds on that same head. |
| Published before interruption, then natural upstream property commit (2 → 2) | HTTP 200 returns the original commit from its exact log entry. Recovery finalizes the original marker and writes its committed receipt, with zero recorded puts to the pointer or metadata objects. The pointer and its version stay on the upstream head. The next replay records zero puts or deletes. |
| Unpublished, then natural upstream removal of the sole property (1 → 1) | HTTP 500 reports missing `properties`, with no `Retry-After` and zero recorded puts or deletes. A fixture control installs the same serialized payload with only `"properties":{}` added, at a fresh location with the same predecessor. It reaches the separate equal-sequence check and returns HTTP 503 with `Retry-After: 600` and zero recorded puts or deletes. |

The [direct-successor check](https://github.com/daxis-io/arco/blob/2df23d99e99a054b0f739436f207499a5f198b8a/crates/arco-iceberg/src/commit.rs#L1162)
requires `predecessor.last_sequence_number < metadata.last_sequence_number`
even when both the pointer and retained log identify the same predecessor.
Sequence progress and metadata publication progress differ for this v2
property update. The exact-publication replay path resolves the original
attempt before the direct-successor check.

The equal-sequence HTTP 503 assertions characterize current behavior.
A change to successor validation that permits safe takeover in this schedule
must update those expectations and verify the new recovery outcome.

The fixture covers one retained-history schedule per outcome on synthetic
memory storage. Data-file writer handoff, pruned history, provider recovery,
multi-table transactions and activation remain outside this qualification.

## Reproduce

Run from the worktree root with the repository's pinned Rust toolchain.
The local qualification used `cargo shared`, a helper that reuses the
repository's build target across worktrees. The equivalent plain Cargo
commands run without that helper.

```sh
cargo test --locked -p arco-iceberg --test commit_flow mixed_writer
cargo test --locked -p arco-iceberg --lib --test commit_flow --test reconciliation_tests --test openapi_compliance --test governed_locations --no-fail-fast --quiet
cargo check --locked -p arco-iceberg --all-features --test commit_flow
cargo clippy --locked -p arco-iceberg --all-features --test commit_flow -- -D warnings
cargo fmt --check -p arco-iceberg
git diff --check
```

The focused command passed four collected cases from four test functions.
The five-target command passed 460 collected cases (349 library, 82 commit
flow, 8 reconciliation, 1 OpenAPI, and 20 governed locations).
