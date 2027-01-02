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

## Browser snapshot URLs

`POST /api/v1/browser/urls` requires metastore `SELECT` for `catalog`, `lineage`
and `search`. Table grants alone do not cover a workspace-wide snapshot.
The current compiler treats metastore `MANAGE` as satisfying `SELECT`. Under
ADR-045 section 10.4, administrators will need an explicit grant too.
The `executions` domain retains workspace-level access.

For the three protected domains, a caller without the grant gets `404` before
path validation. In debug mode, a request without a principal (`X-User-Id`)
returns `403`. An unavailable or stale permission view returns `503`.
After authorization, a path outside the current workspace manifest allowlist
returns `403`.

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

Manifest deployment uses `Idempotency-Key` when present. Matching manifest payloads replay the existing manifest response; mismatched payloads return `409 CONFLICT`. A replay first finishes a deploy that stored its manifest but did not make it the latest one, so `200` means that the manifest is the one new runs use. If another manifest was deployed since the keyed deploy began, the request returns `409 CONFLICT` and leaves the live manifest and its schedules unchanged; deploy again with a new key to replace it. The same applies if the latest-manifest index existed when the keyed deploy began, or its record does not say, and the index is now missing: the lost index may have named a newer manifest. Omitting the header keeps the existing non-idempotent deploy behavior: the last deploy to publish wins.

A manifest deploy publishes its manifest and schedules under the orchestration compaction lock, so deploys wait for each other and for other orchestration writes. When `ARCO_ORCH_COMPACTOR_URL` is set, a deploy that publishes calls that remote compactor, even without schedules; otherwise the API compacts in its own process and needs no other service. A same-key replay of a deploy that already finished returns `200` without taking the lock or compacting. The worker-pull pilot, which refuses schedules, uses neither the lock nor the compactor for a deploy. `409 CONFLICT` is returned if the lock stays held, and can be returned if a deploy outlives its lease. A storage failure returns `500`.

The manifest and its schedules are two separate writes, manifest first. If a deploy stops between them, new runs use the new manifest while the previous schedules stay in effect, until a retry with the same key finishes the deploy or a different deploy replaces it. A `409` or `500` therefore does not mean that nothing changed: the manifest can already be live. Retry with the same key; the retry applies whatever is missing. Use a new key only if the message says that another manifest is the latest one, that the latest-manifest index is missing, or that the key was already used for a different manifest. Without a key, send the deploy again.

If the orchestration manifest pointer is missing, a deploy without schedules still succeeds. A deploy with schedules returns `409 CONFLICT` with a "bootstrap refused" message, normally before it changes the live manifest. If the pointer disappears after that check, the new manifest can already be live without its schedule changes. An operator must restore the pointer before a retry with the same key can apply them.

Schedule mutations use `Idempotency-Key` as the event idempotency discriminator when present. The discriminator is operation-specific. Without the header, the generated event id is used so ordinary distinct updates remain distinct. Equivalent schedule state is still returned idempotently from the current folded state; reusing the same operation key for a different schedule mutation returns `409 CONFLICT`.
