# Control-Plane Scope

This scorecard separates architecture, repository implementation, local
evidence, private provider qualification, production route wiring, and actual
authority. A check in one column never implies a check in a later column.

Reconciled against `origin/main@febdff55590cec7429e94b02ddb08f49b1bfae96`
on 2026-09-01. The only change after the original report baseline
`1979f0bc401c074637ea7496df7ea936c1dff900` is the UC Delta API configuration
groundwork in PR #410; it does not change the authority assessment.

Candidate implementation columns below include the uncommitted 2026-09-02
working tree. They are local evidence only; the private qualification,
authoritative, cutover, and soak columns deliberately remain negative.

Legend:

- **Yes**: evidence exists at exactly this layer.
- **Partial**: a real but narrower implementation exists.
- **No**: the layer has not been crossed.
- **N/A**: the layer does not apply to that row.

Implementation claims must follow the [evidence policy](./evidence-policy.md).
Private qualification means machine-recorded provider evidence bound to a
public Git SHA; repository tests and ignored credentialed tests do not qualify.

## Authority-transition scorecard

| Area | Accepted design | Implemented | Locally verified | Privately provider-qualified | Route-wired | Authoritative |
|---|---|---|---|---|---|---|
| Tenant identity physical root | Accepted ADR-044 | Partial: typed storage seam and `test-utils` synthetic commit/read, checkpoint, protected references, retained-history closure, generation-fenced GC, and controlled recovery; production guard and layout-maintenance cap remain | Partial: [integrated lifecycle receipt](../../../reports/2026-09-26-tenant-identity-lifecycle-integration.md) records the current format-9 source and verification gates | No | No | No |
| Tenant principal authority | Accepted ADR-044 | No principal `IdentityStore`/`IdentityMutation`/event lifecycle | No | N/A | No | No |
| Legacy catalog DDL (`CatalogWriter` -> ledger -> synchronous compaction -> Parquet manifest) | Yes, as the ADR-018 legacy path | Yes | Yes | Not recorded here | Yes through the shared adapter for every unbound root | Yes for every uncut root |
| `ArcoStateStore` traits and `StateToken` contract | Yes (ADR-043) | Yes | Yes | N/A | Yes for an exact configured control root | No deployed authority |
| Deterministic model store | Yes as a reference oracle | Yes | Yes | N/A | No | No |
| `control/v1` object-store kernel | Yes (ADR-043) | Yes: format-9 ordered L1 shards, bounded replay, checksum-bound Arrow/indexes, fencing, ambiguity reconciliation, restore | Yes | No | Yes, default-disabled for one exact root | No |
| Bounded JSON envelopes and index-pruned paginated reads | Yes | Yes: 64 KiB head, 1/4 MiB envelopes, 4 MiB pages, authenticated-encrypted authority-pinned continuations, pinned and query-bound parent lookup, shared L0/L1 physical-read accounting, 64-segment budget, and unchanged native legacy keyset cursors | Yes for deterministic and control-kernel contracts | No | Yes through control authority reads | No |
| Asynchronous L1 maintenance and conservative active GC | Yes | Yes: durable intent at 16 L0s, typed backpressure at 32, separate exact-CAS consolidation/GC capabilities, retention epochs and conservative marking | Yes for deterministic maintenance, recovery, retention, and deletion contracts | No | Worker APIs and a cron-driven `arco-control-store-worker` job definition exist; not deployed on any root | No |
| Durable projection intents and acknowledgement root | Yes | Partial: intents, fixed consumer, real-Parquet materializer, separate ack root, exact terminal quarantine, monotonic durable redacted status, fail-open process-local notification, and fail-closed projection reads; provider queue delivery and always-on deployed scheduling absent | Yes for artifact-before-ack, retry/terminal recovery, poison-then-valid anti-entropy progress, concurrent status updates, sequence isolation, and status routing | No | Immediate local wake, operator drain, and the cron-driven worker job exist; no queue-driven wake, not deployed on any root | No |
| Shared native/UC/Iceberg `CatalogAuthority` | Yes | Yes | Yes, including cross-protocol reads and DDL | No | Yes, selected by exact binding | No deployed control root |
| Exact per-root legacy/control binding | Yes | Yes: one validated tenant/workspace pair, no wildcard form, legacy default | Yes | No | Yes through server/native/UC/Iceberg state | No deployed control root |
| S3 adapter | Yes, first qualification target | Yes | Yes for deterministic adapter contracts | No successful private gate recorded | Selectable by storage composition, not catalog authority | No catalog root |
| GCS adapter | Yes as a future independent target | Yes | Yes for deterministic adapter contracts | No | Selectable by storage composition, not catalog authority | No catalog root |
| Azure adapter | Yes as a future independent target | Yes | Yes for deterministic adapter contracts | No | Selectable by storage composition, not catalog authority | No catalog root |
| Synthetic S3 catalog-DDL pilot | Yes | No | No | No | No | No |

As of 2026-09-23 the `arco_state_store_*` alert series have real emitters and
the `arco_control_store_worker` binary runs as a scheduled job (projection
drain, layout maintenance, GC) in the operator's deployment, but no deployed
environment binds a `control/v1` root, so nothing above is monitored or maintained in
production and the cron cadence does not meet the 10 s p99 lag objective.

## Product-surface scorecard

| Area | Accepted design | Implemented | Locally verified | Privately provider-qualified | Route-wired | Authoritative |
|---|---|---|---|---|---|---|
| Catalog/schema/table DDL and columns-at-registration | Yes | Yes on legacy and control authorities | Yes, including name/index/cascade/idempotency invariants and cross-protocol reads | Not recorded here | Native, UC, and Iceberg through one adapter | Legacy only in deployed state |
| Table-format catalog records (Delta, Iceberg, Parquet) | Yes | Yes | Yes | N/A | Yes, with protocol-specific gaps | Yes on legacy catalog authority |
| Managed Delta commits | Deferred from pilot | Yes as a separate coordinator; control pilot rejects before side effects | Yes | Not part of this gate | Existing behavior on non-pilot roots; disabled on pilot | Separate table-scoped authority |
| Iceberg metadata commits | Deferred from pilot | Yes on existing route; control pilot rejects before legacy access | Yes | Not part of this gate | Existing behavior on non-pilot roots; disabled on pilot | Not moved to pilot authority |
| Catalog Parquet projections | Yes, derived only | Legacy synchronous path plus control restart-safe Parquet materializer and status contract | Yes for materialization, restart recovery, redacted failures, and durable status | N/A | Legacy artifacts exist; control operator drain is wired, while projection-only reads still fail closed | Derived; never authorization authority |
| Embedded SQL query runtime | No | Removed from the API | Yes for route absence and catalog publication | N/A | No | Client engines query authorized artifacts |
| Grants/RBAC and route-wide authorization | Yes, later milestone | Partial | Partial | No | Partial | Common catalog authority exists; authorization cutover remains deferred |
| Storage credentials and external locations | Yes, later milestone | Partial create/list/get | Partial | No | Partial | Narrow scoped metastore paths only |
| Rich lineage observations and projections | Proposed (ADR-042), deferred | Partial legacy edge surface | Yes for existing scope | N/A | Partial | Legacy lineage domain only |
| Planner/runtime migration | Design direction, deferred | Partial seam | Partial | N/A | Partial | Existing orchestration path remains |
| Workspace snapshot/export/roll-forward restore | Yes | Partial deterministic machinery | Yes | No | No operator route | No production caller |

## Transaction route authorization

`ApplyCatalogDdl` and the catalog participants of `CommitRootTransaction`
authorize the request principal with the same rule as the native table routes,
over HTTP and gRPC:

| Operation | Required grants |
|---|---|
| Register table | `USE_CATALOG`, `USE_SCHEMA` and `CREATE_TABLE` on the schema |
| Update or drop table | `USE_CATALOG`, `USE_SCHEMA` and `MANAGE` on the table; if the name does not resolve, `USE_CATALOG` and `MANAGE` on the schema |
| Rename table | The grants to update it, and `CREATE_TABLE` on the schema |
| Create schema | `USE_CATALOG` and `CREATE_SCHEMA` on the catalog |
| Create catalog | `CREATE_CATALOG` on the metastore |

The grants are on the stable IDs of the catalog, schema and table that the names
lead to when the request is authorized, and the commit applies only to those.

Metastore `MANAGE` satisfies every row, and `MANAGE` on a catalog satisfies the
schema row. Compiled permissions do not read `CREATE_CATALOG` and
`CREATE_SCHEMA` grants yet, so today these are the only ways to meet the last two
rows.

A table keeps the location it was registered with. An update that names a
`location` gets `400` from a caller who may update the table, and stores
nothing. Grants follow the table ID and not its files, so an owner who could move
a table could read another table through it. The catalog writers refuse the move
as well. A registered location must be governed, as on the native routes, and in
[one plain form](./catalog-authorization-operations.md#the-form-of-a-location).

For the same reason no table can be registered over the files of another one.
The writer compares the location, and the paths in the table's properties, with
every table of the state that it commits on, so of two concurrent requests only
one passes. The refusal is `409` on every route and does not name the other
table. [Tables that share files](./catalog-authorization-operations.md#tables-that-share-files)
covers the ones from before.

A refusal is `403`
(`PERMISSION_DENIED` on gRPC) and stores nothing, including no idempotency
claim. A root checks all of its catalog operations before any participant runs.
An update, rename or drop applies only to the table ID it was authorized on; if the name
refers to another table at commit, the request gets `412`
(`FAILED_PRECONDITION`).

Update and drop use the same denial message for an existing name and a
missing name. A principal with the required catalog usage and schema
`MANAGE` can learn that a name is missing (`404`). That principal still gets
`403` for an existing table without the required table rights.

There is one exception to a refusal storing nothing. If another request claims
the key of a root's catalog participant after the root was authorized, the root is
refused when it reaches that participant. It leaves its own claim, an aborted
record and its use of the root lock. An orchestration participant listed before
the catalog one has already run.

A retry is authorized again, on the table the earlier attempt was for. A caller
who may manage that table gets the recorded outcome, even after the name was
dropped or reused.

A used idempotency key records what its catalog operation was authorized on: the
table and its catalog and schema, or the schema alone. A caller without that
authority is not told about the earlier transaction, whatever state it is in:

- If they may not make the requested change either, they get the same `403` as for
  an unused key. They do not learn that the key was used. A request without a
  principal is refused before its name or key is looked up.
- If they may make the change, they get `409` (`ABORTED` on gRPC), as for a key
  that they used themselves for another request. The answer does not say whose
  key it was or what for. They need another key.
- A root without a catalog operation gets the same `409`. A key used without a
  catalog operation needs no catalog grant.

If storage fails while the earlier transaction is read, the answer is a server
error and not a conflict.

A location that may not be recorded is refused before the key is looked up, so
that `400` does not depend on the key. One request is exempt: the retry of a
registration that already committed returns its recorded outcome, also when its
location is no longer governed. An unfinished registration is checked again.

A claim from an earlier version does not record this. The same update or drop is
then authorized on the table that the claim's event names. If no table can be
identified, for any reason, only metastore `MANAGE` covers the claim. This
includes an attempt that stopped before it recorded an event: only a metastore
administrator can retry it on that key, and other callers use a new key. The same
registration needs its usual grants. A different request needs metastore `MANAGE`
to be told of the conflict, unless the claim is for a completed root without a
catalog operation.

All three transaction lookups accept canonical ULIDs. Invalid IDs and missing
transactions return `404` (`NOT_FOUND`). An empty ID now returns `404` instead
of `400`, and a record that cannot be decoded returns `404` instead of `500`.

`GetCatalogTransaction` and `GetRootTransaction` require a principal and check
current grants against the matching claim's recorded scope. A missing principal
or insufficient grants give the same `404`. For a valid ID and a principal,
an unavailable permission view returns `503` (`UNAVAILABLE`) whether or not
the transaction exists. A root whose receipt or matching claim establishes
that it has no catalog operation requires no catalog grant.

For catalog attempts, roots with a catalog operation, and root attempts
without a receipt, only a caller with metastore `MANAGE` can read the attempt
if its claim is missing, lacks a recorded scope or has been replaced by a
retry. Other callers receive `404` even if they initiated the attempt. This
includes orchestration-only
roots that aborted and were replaced, and unfinished roots claimed by an
older version without a recorded scope. A claim that cannot be decoded
returns `404` for everyone.

A storage failure while reading a claim can return `500` even though a
missing transaction ID returns `404`.

Drain all older replicas before relying on these rules. After a rollback, older
binaries can read the new records but do not enforce these grants or preserve
`catalogScope`.

Durable transaction handles, which no route exposes, refuse catalog operations
until they have a permission model and a caller. A stored handle that already
holds one can be read, but not staged to, prepared, committed, recovered, aborted
or expired.

Grants are read when a request is authorized, as on the native table routes, so
revoking one does not stop a request that already passed the check. For a root,
this window includes lock waits and the time spent applying earlier participants.
The catalog participant uses the original decision. Transactions on a
`control/v1` scope are still refused with `503`.

## Current thesis

The candidate proves a legacy file-native catalog and locally verified,
default-disabled `control/v1` catalog route machinery. It does **not** prove a
provider-qualified, deployed, or authoritative `control/v1` catalog root. The
milestone becomes proven only after provider notification/deployed scheduling
and remaining operations work, a synthetic S3 root's private gate,
simultaneous protocol cutover, old-writer revocation, and the seven-day soak.

## Canonical references

- [Catalog authority hard cut](./catalog-authority-hard-cut.md)
- [ADR-043](../../../adr/adr-043-s3-state-token-authority.md)
- [ADR-018 legacy path](../../../adr/adr-018-tier1-write-path.md)
- [Evidence policy](./evidence-policy.md)
- `docs/reports/2026-09-01-consolidated-product-architecture-roadmap-state.md`
