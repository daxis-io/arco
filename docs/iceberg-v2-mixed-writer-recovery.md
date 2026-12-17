# Iceberg v2 mixed-writer recovery qualification

**Writer switch blocked.** An interrupted Arco REST commit with an open
publication permit can recover across a direct successor written by Arco.
A valid direct successor serialized by iceberg-rust 0.11.0 can leave the
same stale key returning HTTP 503 with `Retry-After: 600` across fresh
routers. The equal-sequence case reproduces a takeover availability defect.
The retry makes no writes, leaves the original marker in progress, and
preserves the visible successor. Exact retained evidence still lets the
retry recover an original commit that did publish.

## Fixture and boundary

The [fixture](../crates/arco-iceberg/tests/commit_flow/mixed_writer.rs)
runs against Arco base `2df23d99e99a054b0f739436f207499a5f198b8a`. It uses
the recovery code from [PR #626](https://github.com/daxis-io/arco/pull/626)
and independently exercises the sequence and serializer behavior observed by
[PR #651](https://github.com/daxis-io/arco/pull/651).
[ADR-047](adr/adr-047-table-format-protocol-libraries.md) keeps publication
and recovery with Arco when the metadata library changes.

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
  create-only and uses the pointer store's version CAS to publish them.
  This is a publication setup helper. The REST handler executes all Arco
  commits and retries.
- The candidate round-trips through the pinned library and retains its
  history and exact predecessor location and timestamp. It keeps the UUID,
  table sequence, snapshot list, snapshot log and main ref. The seed
  snapshot uses a placeholder manifest-list path. All competing commits
  change properties only and perform zero manifest or data-file I/O.

## Results

| Interrupted attempt and intervening head | REST outcome and durable state |
| --- | --- |
| Unpublished, then Arco property commit (sequence 1 → 2) | HTTP 200. Retry retires the original permit, fences and publishes to an attempt-specific location at sequence 3, and commits a new marker identity. A repeat returns the same response with zero writes. |
| Unpublished, then natural upstream property commit (1 → 1) | Two HTTP 503 responses with `Retry-After: 600`. Pointer and storage version, marker identity and version, open permit, and exact metadata bytes are preserved. The retry reads the predecessor. An unrelated REST property commit with its own key succeeds on that same head. |
| Published before interruption, then natural upstream property commit (2 → 2) | HTTP 200 returns the original commit from its exact log entry. Recovery finalizes the original marker and writes its committed receipt. The pointer and its version stay on the upstream head, and replay makes zero writes. |
| Unpublished, then natural upstream removal of the sole property (1 → 1) | HTTP 500 reports missing `properties`, without `Retry-After` or writes. A fixture control installs the same serialized payload with only `"properties":{}` added, at a fresh location with the same predecessor. It reaches the separate equal-sequence check and returns HTTP 503 with `Retry-After: 600`, with zero writes. |

The [direct-successor check](../crates/arco-iceberg/src/commit.rs#L1142)
requires `predecessor.last_sequence_number < metadata.last_sequence_number`
even when both the pointer and retained log identify the same predecessor.
Sequence progress and metadata publication progress differ for this v2
property update. The exact-publication replay path resolves the original
attempt before the direct-successor check.

The fixture covers one retained-history schedule per outcome on synthetic
memory storage. Data-file writer handoff, pruned history, provider recovery,
multi-table transactions and activation remain outside this qualification.

## Reproduce

Run from the worktree root with the repository's pinned Rust toolchain.

```sh
cargo shared test --locked -p arco-iceberg --test commit_flow mixed_writer
cargo shared test --locked -p arco-iceberg --lib --test commit_flow --test reconciliation_tests --test openapi_compliance --test governed_locations --no-fail-fast --quiet
cargo shared check --locked -p arco-iceberg --all-features --test commit_flow
cargo shared clippy --locked -p arco-iceberg --all-features --test commit_flow -- -D warnings
cargo shared fmt --check -p arco-iceberg
git diff --check
```

The focused command passed four collected cases from four test functions.
The five-target command passed 460 collected cases (349 library, 82 commit
flow, 8 reconciliation, 1 OpenAPI, and 20 governed locations).
