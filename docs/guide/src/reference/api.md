# API Reference

## Canonical Contract

The canonical REST contract snapshot is:

- `crates/arco-api/openapi.json`

Any API-facing change should update this file as part of the same pull request.

## Query Endpoint Migration

`POST /api/v1/query` and `POST /api/v1/query-data` have been removed. Calls to
either path now return `404`; Arco no longer executes SQL or returns Arrow/JSON
query results. The `query_handle` field was removed from catalog inventory
object-family descriptors because its `system.*` aliases no longer resolve.
The catalog inventory response version is now `2`.

Use catalog REST reads for resource metadata. For allowed published catalog
files, request scoped signed URLs from `POST /api/v1/browser/urls` and read the
Parquet bytes with a client-supplied engine. For orchestration projections,
resolve the published orchestration manifest or use the run/task REST API. The
client runtime owns SQL planning, execution, and engine-specific tests.

The API is required to operate the catalog; the operator chooses its deployment
topology and infrastructure. [Deploying Arco](../operations/deploying.md) lists
the deployable binaries and their requirements.

The current signed-URL route serves allowlisted published files on legacy
catalog roots. It rejects catalog roots bound to `control/v1` until the
projection read and authorization path is qualified. A control-root pilot must
not treat table metadata or a state token as a grant to read data.

## Service Implementation

Primary API composition and routing live in:

- `crates/arco-api/src/server.rs`
- `crates/arco-api/src/routes/`

## Auth and Request Context

Authentication and request-context extraction are implemented in:

- `crates/arco-api/src/config.rs`
- `crates/arco-api/src/context.rs`

## API Change Policy

When changing public API behavior:

1. Update code and tests.
2. Update `crates/arco-api/openapi.json`.
3. Update relevant mdBook docs under `docs/guide/src/`.
4. Include migration notes in PR/release notes for breaking or behavior-sensitive changes.

## Preview a manual run selection

`POST /api/v1/workspaces/{workspace_id}/runs/preview-selection` uses the
authenticated workspace's currently deployed manifest. Send the same asset
keys and expansion flags you would use for a fresh manual run. Both
`includeUpstream` and `includeDownstream` default to `false`.

```json
{"selection": ["mart.joined"]}
```

The response identifies the manifest by `manifestId`, `manifestSha256` (the
SHA-256 of its stored bytes), and `codeVersionId`. Each entry in
`omittedUpstreams` names a selected task and one of its direct upstream
assets outside the expanded selection. For example, if `mart.joined` depends
on `raw.orders`, the list contains
`{"taskKey":"mart.joined","upstreamAssetKey":"raw.orders"}`. Pairs are unique,
sorted by task then upstream, and use canonical dotted keys. The list is empty
when every selected task's direct upstreams are included.

Only `selection`, `includeUpstream`, and `includeDownstream` are accepted
in the JSON body. Unsupported fields, including partition selectors, rerun
modes, and run keys, return HTTP 422. HTTP 400 covers an empty selection, a selection
that exceeds the item count or key length limit, a malformed or unknown asset
key, or a workspace with no deployed manifest. Query parameters or an
`Idempotency-Key` header also return HTTP 400. Missing or invalid authentication
returns HTTP 401. A workspace ID in the URL that differs from the authenticated
workspace returns HTTP 404.

HTTP 200 describes how the selection expands against the manifest identified
in the response. A fresh trigger resolves the manifest deployed at submission
time, so a deployment after preview can change the result. At trigger time,
worker-pull admission checks validate execution limits and output declarations
and verify authorization for any native Delta output.

Preview reads manifest metadata without inspecting published inputs, reserving
a run key, saving a plan, appending events, or dispatching work. A trigger may
admit a partial selection. Workers resolve input data when user code reads it.

## Run Log Pagination

`GET /api/v1/workspaces/{workspace_id}/runs/{run_id}/logs` keeps its
`text/plain` response body and accepts `limit` (default 50, maximum 200) plus an
opaque `cursor`. When another page may exist, the response carries
`x-arco-next-cursor`; pass that value unchanged as the next request's `cursor`.
The header is exposed through CORS. A full final page can carry a cursor, so an
exact-multiple scan finishes with one later `200 OK` response containing an
empty body and no next-cursor header.

Each response is capped at 8 MiB including path framing. If the byte budget is
reached before the object limit, the next cursor resumes after the last object
actually included; unread objects are not skipped or fetched speculatively.

## Preview a Backfill

`POST /api/v1/workspaces/{workspace_id}/backfills/preview` plans a fresh
backfill against the authenticated workspace's currently deployed manifest
without creating it. Send the planning fields of a create request:
`assetSelection`, `partitionSelector`, and optionally `chunkSize` and
`maxConcurrentRuns`. Both settings accept 0 to 4294967295, as for create, and
omitted or zero values use the create defaults (10 and 2).

```json
{"assetSelection": ["analytics.daily_sales"],
 "partitionSelector": {"type": "range", "start": "2025-01-01", "end": "2025-12-31"}}
```

Preview runs create's planning: the same selection and selector validation,
eligibility checks, deployed-manifest lookup, and partition resolution. A
planning error, such as an invalid selection, selector or partition key, or a
missing deployed manifest, gets the same status and message from create and
preview. Create's idempotency checks do not run, so its missing-key and
key-reuse errors never apply to preview. The response contains:

- `manifestId`, `manifestSha256` (the SHA-256 of the stored manifest bytes),
  and `codeVersionId`, which identify the deployed manifest the plan was
  resolved against. A created range or filter backfill pins this manifest to
  resolve its partitions, and every created backfill records its code version.
- `chunkSize` and `maxConcurrentRuns`, after defaults. These and the counts
  below are unsigned 32-bit integers.
- `totalPartitions`, the number of selected partitions. `totalChunks` is
  `totalPartitions` divided by `chunkSize`, rounded up. `totalRuns` counts one
  partition run per partition.
- `partitionKeys`, at most the first 100 canonical partition keys in planning
  order, which is the order chunks take them. Range and filter selectors follow
  the manifest's partition order: static values compare in string order, so
  `p10` sorts between `p1` and `p2`, and bounds outside the declared values
  select only the declared values between them. Explicit selectors keep
  request order, and each key is returned as create stores it, normalized
  against the asset's partitioning. For example, while string-spelled time
  values are still accepted, a day sent as a string value is returned in its
  `d:` form. `truncated` is `true` when later keys are omitted, and
  `lastPartitionKey` is always the final key.

Preview takes no idempotency key. A `clientRequestId` body field returns
HTTP 422, and an `Idempotency-Key` header returns HTTP 400. Preview never
reads or reserves a backfill idempotency record, so it always describes a
fresh create. A create that reuses an accepted key with the same payload
returns the original backfill, planned when it was first accepted, whatever a
later preview shows.

Any other unknown top-level body field, and a setting outside 0 to 4294967295,
returns HTTP 422. Fields inside `partitionSelector` are parsed exactly as for
create. HTTP 400 also covers an empty or multi-asset selection, an unknown
asset, a malformed, reversed, or empty range, an unsupported filter, an invalid
explicit key or two that normalize to the same key, and a missing or invalid
deployed manifest. Missing or invalid authentication returns HTTP 401, and a
workspace ID in the URL that differs from the authenticated workspace returns
HTTP 404. As for create, a worker-pull pilot deployment
returns HTTP 409, and HTTP 503 means the deployed manifest could not be read
and the request can be retried.

Preview reads the deployed manifest and writes nothing: no idempotency record,
manifest pin, event, chunk, or run. Create resolves the manifest deployed when
it is submitted, so a deployment after the preview can change the plan.

## Public Rust Enum Compatibility Policy

Public error enums exposed by stable crates are non-exhaustive so downstream Rust callers keep a wildcard arm and Arco can add precise variants before 1.0 without making every exhaustive match a source break. Public contract validation enums follow the same rule. The current public Rust enum inventory covered by this policy is `arco_core::Error`, `arco_catalog::CatalogError`, `arco_delta::DeltaError`, `arco_iceberg::IcebergError`, `arco_uc::UnityCatalogError`, `arco_proto::TaskOutputContractError`, `arco_proto::ControlPlaneTransactionContractError`, `arco_proto::CatalogDdlContractError`, `arco_proto::MetastoreMutationContractError`, `arco_proto::CatalogControlPlaneScopeContractError`, `arco_proto::OrchestrationEventContractError`, and `arco_proto::WorkerCallbackContractError`.

Protocol and wire-format enums may remain exhaustive when their variant set is the compatibility contract itself. Those enums require explicit versioning, OpenAPI/protobuf/serialization coverage, and migration notes before variants are removed or renamed. Adding a wire variant is allowed only when old readers can reject, ignore, or quarantine it intentionally.

Internal controller, state-machine, and test-only enums are not automatically `#[non_exhaustive]`; they follow normal Rust exhaustiveness unless they are re-exported as stable downstream APIs.

## JSON Casing Policy

Existing `/api/v1` catalog, namespace, table, and Delta route families keep their snake_case JSON fields for compatibility with released clients. New fields added to those response families use the same snake_case convention unless a versioned migration is approved.

New native `/api/v1` route families use camelCase JSON fields. Compatibility adapters may expose protocol-native casing when that adapter contract requires it, but the route documentation and OpenAPI schema must pin the casing explicitly.

Changing an existing route family from snake_case to camelCase is a breaking API change. It requires a documented migration path, a versioned route or media-type boundary, updated client fixtures, and release notes before implementation.

## Idempotency Policy

`Idempotency-Key` is the transport-level retry key for public write routes that document it. Reusing a key with the same semantic payload returns the original accepted resource or idempotent success; reusing it with a different semantic payload returns `409 CONFLICT`.

Trigger-run accepts `runKey` first and falls back to `Idempotency-Key` when the request body omits `runKey`. The effective run key is validated before any reservation is written.

An exact keyed replay of an accepted worker-pull trigger through
`POST /api/v1/workspaces/{workspace_id}/runs` returns `200 OK`,
`created: false`, and the original `runId`, `planId`, and `createdAt`.

When that replay falls back to the legacy `state: "PENDING"`, the response
includes `stateUnavailable: true`. The replay lookup requires a
selected run row with task rows to report a visible status. A run row alone
is insufficient, as is expired projection history. A status lookup failure
can also take this fallback after acceptance succeeds. Clients should treat
the state as unknown when the flag is present. Observed states, including
`PENDING`, fresh submissions, and push responses omit the flag. Replaying an
expired accepted run does not recreate or dispatch work.

The worker-pull pilot returns `409 CONFLICT` on
`POST /api/v1/workspaces/{workspace_id}/runs/{run_id}/rerun`.

Backfill creation accepts `clientRequestId` first and falls back to `Idempotency-Key`. One of those values is required, and the chosen value owns the backfill replay/conflict record.

Backfill preview accepts neither `clientRequestId` nor `Idempotency-Key` and never reads or writes backfill replay/conflict records. See [Preview a Backfill](#preview-a-backfill).

Manifest deployment uses `Idempotency-Key` when present. Matching manifest payloads replay the existing manifest response; mismatched payloads return `409 CONFLICT`. Omitting the header keeps the existing non-idempotent deploy behavior.

Schedule mutations use `Idempotency-Key` as the event idempotency discriminator when present. The discriminator is operation-specific. Without the header, the generated event id is used so ordinary distinct updates remain distinct. Equivalent schedule state is still returned idempotently from the current folded state; reusing the same operation key for a different schedule mutation returns `409 CONFLICT`.
