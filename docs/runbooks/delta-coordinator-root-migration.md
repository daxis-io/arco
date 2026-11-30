# Runbook: Delta Coordinator Root Migration

## Scope

Delta commit coordinator state written before root binding has no
`table_root`. That covers every table committed by Arco 0.3.0, and tables
committed by builds that predate root binding. The request path adopts such
state on first use only when it has no inflight reservation and at most 64
contiguous commits from version 0 under the table's registered root, and, for a
registered root other than `tables/{table_id}`, no logs under that default root.
Every other such table needs the operator root migration in this runbook.

The migration resolves the table's root exactly as native stage and commit do,
verifies the committed history under it, and then binds the coordinator to that
root with one compare-and-swap. A dry run writes nothing, and an apply writes
nothing until the whole history has verified.

## Symptoms

| Surface | Response |
|---|---|
| Native Delta stage, commit and keyed replay (`POST /api/v1/delta/tables/{table_id}/commits/stage`, `POST /api/v1/delta/tables/{table_id}/commits`) | 409 `delta_coordinator_root_migration_required` |
| Unity Catalog Delta preview (`GET` and `POST /api/2.1/unity-catalog/delta/preview/commits`) | 409 `delta_coordinator_root_migration_required` |
| Workspace event streams (`/api/v1/event-streams/{streamId}/events`, `/api/2.1/unity-catalog/extensions/activity-events`) | 503 `event_stream_unavailable` |
| Usage publication and reads (`/api/v1/usage/hourly`) | 409 `usage_delta_conflict` |

The same 409 appears when a coordinator without a root binding would bind over a
log it never reserved: a log at the version it would reserve next or, for a
table with no committed history, any object under the `_delta_log/` of a
registered location other than `tables/{table_id}`, or a `_last_checkpoint` file
under `tables/{table_id}/_delta_log/`. The migration reports these tables as
`delta_root_migration_log_conflict` or `delta_root_migration_log_only_history`
(see [Refusal codes](#refusal-codes)). A request that loses the first bind to a
concurrent writer, which binds the root and then commits, is not refused: it
reads the new state and goes ahead.

## 1) Upgrade from 0.3.0 with a drained cutover

0.3.0 replicas read and rewrite coordinator state as `latest_version` and
`inflight` only. Every commit they serve erases `table_root` and the log digests
that pinned reads depend on, and their Unity Catalog preview commits write under
`tables/{table_id}` again. Upgrade with a drained cutover:

1. Stop routing requests to every 0.3.0 API replica, then wait out the
   platform's request timeout so that requests already in progress finish.
2. Route traffic to the new revision only once no 0.3.0 replica is serving.
3. Let reservations that 0.3.0 left behind expire: the coordinator's reservation
   time to live is 300 seconds. The migration refuses a live reservation with
   `delta_root_migration_inflight_live`.
4. Migrate each affected table (sections 3 to 7).

If a 0.3.0 replica serves a table after you migrate it, for example after a
rollback to 0.3.0 or from a replica that was not drained, it erases the binding
again: re-run the migration after rolling forward. Log digests that 0.3.0 erased
are lost for good, so that table no longer qualifies for pinned reads.

## 2) Authority and the operator window

- Reading coordinator and log objects with your storage provider's tools is
  passive inspection.
- Calling the deployed migration route, including a dry run, is a deployed
  invocation. Do it only inside an authorized operator window.
- Enabling the operator endpoints, and every `apply`, change the deployment or
  its data. Each needs explicit approval, a named owner, and the deployment's
  single-owner lock or change window. A dry-run report is review material, not
  approval to apply.
- If anyone else changes the deployment, or writes to the table, during the
  window, the dry-run evidence is stale. Run the dry run again before you apply,
  and record the interruption.
- Migrate a table from one owner at a time. A concurrent second migration of the
  same table is safe, because the binding is a compare-and-swap, but one of the
  two fails with `delta_root_migration_state_changed`.

## 3) Find affected tables

Coordinator state lives at `delta/coordinator/{table_id}.json` under the
workspace root `tenant={tenant}/workspace={workspace}/` in the catalog bucket
(`ARCO_STORAGE_BUCKET`). List those keys and read each object with your storage
provider's object tools; `list_keys` and `read_object` below stand for them:

```bash
export ARCO_TENANT_ID="<tenant>"
export ARCO_WORKSPACE_ID="<workspace>"
WORKSPACE_ROOT="tenant=${ARCO_TENANT_ID}/workspace=${ARCO_WORKSPACE_ID}"

list_keys "${WORKSPACE_ROOT}/delta/coordinator/" | while read -r key; do
  read_object "${key}" | jq -c --arg key "${key}" '
    select(has("table_root") | not)
    | {key: $key, latest_version, inflight: (.inflight != null),
       digests: ((.canonical_log_sha256 // []) | length)}'
done
```

A state without `table_root` needs the migration when `latest_version` is 64 or
more, when `inflight` is true, or when its commits went to `tables/{table_id}`
while the table is registered at another location (0.3.0 Unity Catalog preview
commits always went there). The request path adopts the other unbound states on
first use, and migrating them anyway is harmless: when a request adopts the table
while the migration verifies it, the migration reports
`delta_root_migration_state_changed`, and a re-run reports `already_bound`.

## 4) Enable the operator route

The route is `POST /internal/delta/tables/{table_id}/root-migration`, mounted
together with the control-store operator routes:

- `ARCO_CONTROL_STORE_OPERATOR_ENDPOINTS=true` mounts it. A public posture
  (`ARCO_API_PUBLIC=true`) never mounts `/internal`, so run the migration on a
  non-public API revision of the new release.
- `ARCO_CONTROL_STORE_OPERATOR_GROUP` names the group whose members may call
  it. Without it, every call is refused with 403.
- Your deployment's configuration management may not set these variables, so an
  out-of-band change can be reverted by the next configuration rollout. Make the
  change through your configuration management, or confirm it before each call,
  and remove it when you are done (section 8).
- The API's storage identity needs the access that native commits already use:
  create and compare-and-swap writes under `delta/coordinator/`, create under
  `delta/idempotency/`, reads under `delta/staging/`, and read, create and list
  under each migrated table's `_delta_log/`. For every table registered outside
  `tables/{table_id}`, it also needs list access under the default
  `tables/{table_id}/_delta_log/`, which every migration of such a table
  inventories whether or not it relocates logs, and read access there to
  relocate them. For a table placed under the managed Delta root, the same
  applies under that root.
  `docs/guide/src/reference/storage-access-contract.md` lists these families.

## 5) Mint an operator token

The route sits behind the same authentication as every API route, and it acts on
the token's verified tenant and workspace, never on a request parameter. Mint a
short-lived token from the identity provider the API trusts (the issuer and
audience in `ARCO_JWT_ISSUER` and `ARCO_JWT_AUDIENCE`) that carries:

- the tenant and workspace that own the table, in the claims named by
  `ARCO_JWT_TENANT_CLAIM` and `ARCO_JWT_WORKSPACE_CLAIM` (default `tenant` and
  `workspace`);
- the operator's identity, in the claim named by `ARCO_JWT_USER_CLAIM` (default
  `sub`); audit records store it pseudonymized;
- the value of `ARCO_CONTROL_STORE_OPERATOR_GROUP`, in the claim named by
  `ARCO_JWT_GROUPS_CLAIM` (default `groups`).

```bash
export ARCO_API_URL="https://<arco-api>"
export ARCO_OPERATOR_TOKEN="<operator-jwt>"
TABLE_ID="<uuid-v7-table-id>"
MIGRATION_URL="${ARCO_API_URL}/internal/delta/tables/${TABLE_ID}/root-migration"
```

## 6) Dry run, then apply

A dry run verifies the history and reports what an apply would do. It writes
nothing:

```bash
curl -sS -X POST "${MIGRATION_URL}" \
  -H "Authorization: Bearer ${ARCO_OPERATOR_TOKEN}" \
  -H "Content-Type: application/json" \
  --data '{}' | jq
```

For a 0.3.0 table with 65 commits and an expired reservation it reports:

```json
{
  "table_root": "warehouse/sales/orders",
  "outcome": "ready",
  "latest_version": 64,
  "finalized_version": 65,
  "verified_versions": 65,
  "relocated_versions": 0,
  "inflight": {"commit_id": "<uuid-v7>", "version": 65, "resolution": "finalize"},
  "digests": "absent"
}
```

- `outcome`: `not_required` (no committed history and no log; the first write
  binds the root), `already_bound`, `ready` (dry run; an apply would bind the
  root), `bound` (this call bound the root), or `recovered` (the table was
  already bound, and this call finalized its expired reservation).
- `finalized_version`: the committed version after the call or, for a dry run,
  after an apply.
- `inflight.resolution`: `finalize`, `abandon`, or `live` (a running commit on a
  bound table, which the migration leaves alone).
- `digests`: `absent`, `verified` (kept), `cleared` (dropped, because pinned
  reads serve only `tables/{table_id}`), or `not_checked` (already bound).

Review the report, then apply with the same options:

```bash
curl -sS -X POST "${MIGRATION_URL}" \
  -H "Authorization: Bearer ${ARCO_OPERATOR_TOKEN}" \
  -H "Content-Type: application/json" \
  --data '{"apply": true}' | jq
```

Two options, both off by default, widen what an apply may do:

- `relocate_legacy_logs`: copy the versions that exist only under
  `tables/{table_id}/_delta_log/` to the registered root with create-if-absent.
  A copy that already exists must match byte for byte, and the default-root
  copies stay in place.
- `abandon_unrecoverable_inflight`: clear an expired reservation whose staged
  payload is gone or was replaced, but only when no log exists at its version
  under either root and no commit receipt exists for its commit id. Its version
  stays free for the next commit.

An apply emits a control-store mutation audit record whose resource is
`delta/root-migration:{table_id}:apply` immediately before its first write, and
a second record when it returns: the same table's resource followed by what
changed (`relocate`, `bind`, `finalize` or `abandon`, in order), or by `failed`
when it stopped after it may have written. An `apply` record without a second
record marks a call that was cut off, for example by the request timeout or a
client disconnect, while it may have been writing; run a dry run to see where
the table stands. A dry run, and an apply that writes nothing, emit no mutation
record. A refused caller produces a deny record for `delta/root-migration`.

An apply that stops part-way is safe to re-run. The versions it already copied
are present under both roots on the next call, which compares both copies of
each before it copies the rest: they are not copied again, but checking them
takes time (see below). A table that was bound but whose reservation did not
finalize reports `already_bound` with the pending reservation, and an apply then
finalizes it and reports `recovered`.

### Request timeout and history size

One call verifies at most 1,000,000 committed versions and lists at most
4,000,000 objects under one `_delta_log/`. In practice the platform's request
timeout sets the ceiling first, so size it for an apply to finish in one call.

- **Verification**, in a dry run and again in every apply: the migration lists
  `_delta_log/` 1,000 objects per list request, so a log of N objects (versions
  plus checkpoints and checksum files) takes about N / 1,000 list requests. A
  table registered outside `tables/{table_id}` lists both roots at once. Each
  version present under both roots adds a read of each copy, 8 versions at a
  time. At 100 ms per list request, 1,000,000 objects take about 100 seconds.
- **Relocation**, in an apply only: each of the `relocated_versions` that the
  dry run reports is read from `tables/{table_id}`, 8 at a time, and created at
  the registered root one at a time, in version order. A dry run does none of
  this work, so its time does not include the copies.

Size the timeout for an apply as the dry-run time, plus one create per relocated
version, plus one read per 8 relocated versions. For example, 5,000 relocated
versions at 60 ms per create and 60 ms per read need about 340 seconds on top of
the dry run. Time the dry run first, then raise the platform's request timeout
for the migration, or run the migration on an API instance whose request path
allows the time, until an apply fits in one call. Prefer that to re-running a
call that the timeout cut off: such a call keeps the versions it copied, in
order, but the next call reads both copies of each of them, 8 versions at a
time, before it copies more. Re-runs therefore still make progress, but each
one starts slower than the one before.

## 7) Verify

- The apply reports `bound` or `recovered` with the expected `finalized_version`.
- The coordinator state has `table_root` set to the reported root, and
  `inflight` is `null`.
- A new stage and commit at `read_version` equal to `finalized_version` succeed.
- A finalized reservation's original commit request replays its version; see
  section 1.2 of `docs/runbooks/disaster-recovery-coordinator-orchestration.md`.
- For an event-stream or Usage table, an append or a publication succeeds.

## 8) Disable the operator route

Remove `ARCO_CONTROL_STORE_OPERATOR_ENDPOINTS`, or set it to `false`, through
your configuration management, roll the change out, and confirm that the route
returns 404.

## Refusal codes

| Response | Meaning | Remedy |
|---|---|---|
| 409 `delta_root_migration_inflight_live` | A reservation is still within its time to live, and a 0.3.0 replica may still finalize it | Finish the drained cutover, wait until the reservation expires, and re-run |
| 409 `delta_root_migration_history_incomplete` | A committed version has no log under the registered root, or under the default root for a relocation | Restore the missing log from backup; never write a log the coordinator did not commit. When log cleanup removed it, see [Known limits](#known-limits) |
| 409 `delta_root_migration_legacy_logs_present` | Logs exist under `tables/{table_id}` for a table registered elsewhere | Review a dry run with `relocate_legacy_logs`, then apply with it |
| 409 `delta_root_migration_log_conflict` | A log exists beyond the committed head or the reservation's version, a version differs between the two roots, or a log at the reservation's version differs from its staged payload | Run a fresh dry run before you remove anything. When it reports `already_bound`, a request has adopted the table since the refusal, but a log is the table's own only when the report's `latest_version`, or its `inflight.version`, is at or above the log's version: a dry run of a bound table does not list the log, and the request path adopts a table whose foreign log is two or more versions beyond its head. A log at `inflight.version` must also match the reservation's staged payload, which a dry run checks once the reservation expires. Any other log beyond the head was written outside the coordinator and blocks the commit that reaches its version, also on a bound table: confirm that it is not part of the table's history, archive it outside `_delta_log/`, remove it, and re-run. For versions that differ between roots, see [Known limits](#known-limits) |
| 409 `delta_root_migration_inflight_unrecoverable` | An expired reservation's staged payload is gone or was replaced, and abandonment was not requested, or a log exists at its version, or a receipt exists for its commit id | With no log and no receipt, re-run with `abandon_unrecoverable_inflight`. With either, the commit may have been acknowledged, so restore the staged payload from backup instead |
| 409 `delta_root_migration_digest_mismatch` | A log no longer matches the digest recorded when it was committed | Restore the original log bytes from backup; never edit the recorded digests |
| 409 `delta_root_migration_log_only_history` | Logs exist, but the coordinator has no committed history: a reused location, lost coordinator state, or an orphaned event-stream bootstrap log | Run a fresh dry run first. When it reports `already_bound`, a first write has adopted the table since the refusal, as the request path does at `tables/{table_id}` over a log that holds neither version 0 nor `_last_checkpoint` (see [Known limits](#known-limits)). Every object written before the table's version 0 log is still foreign, for example a checkpoint, or a later version, that a cleaned-up log left without version 0, unless it is a JSON version at or below the report's `latest_version`, which the table has since committed. Archive those objects outside `_delta_log/` and remove them, now while the table is bound. Otherwise register the table at a new location, or confirm that the log is not needed, archive it outside `_delta_log/` and remove it |
| 409 `delta_root_migration_history_too_long` | More than 1,000,000 committed versions, or more than 4,000,000 objects under one `_delta_log/` | One call cannot verify the history; the table stays unbound |
| 409 `delta_root_migration_state_invalid` | The coordinator state breaks the coordinator's invariants: a reservation that does not follow the committed head, a staged path outside the table's staging prefix, or digests for versions that never committed | Inspect the state object, and do not hand-edit it without a reviewed plan |
| 409 `delta_root_migration_state_changed` | The coordinator state changed while the migration verified the history or bound the root: another migration, a 0.3.0 replica, or a request that adopted the table on first use wrote it | Confirm that no 0.3.0 replica is serving, and re-run. A re-run that reports `already_bound` does not list the log, and a request that adopts the table on first use binds over some foreign logs that the migration refuses, so the state change can hide a `delta_root_migration_log_conflict` or `delta_root_migration_log_only_history` refusal. Check `_delta_log/` as those rows describe: a JSON version above the report's `latest_version` and any `inflight.version` is foreign, and for a table that had no committed history, so is every object written before its version 0 log, other than a JSON version the table has since committed. Archive and remove foreign objects, now while the table is bound. Without them, nothing more is needed |
| 409 `delta_root_migration_owner_root_mismatch` | An event-stream or Usage table whose registered location does not resolve to `tables/{table_id}` in catalog storage; its owner never commits anywhere else, so binding that location would lock the owner out | Correct the table's registration so that it resolves to `tables/{table_id}`, then re-run |
| 409 `delta_coordinator_root_mismatch` | The coordinator is already bound to a different root | The table's location changed after binding; the migration never rebinds a root |
| 403 | The caller lacks the operator group, or no operator group is configured | See sections 4 and 5 |
| 403 `event_stream_table_requires_owner_api` or `usage_table_requires_owner_api` | The table's registered location is `tables/{other_table_id}`, the default root of an event-stream or Usage table | Correct the table's registered location, then re-run |
| 503 `CATALOG_AUTHORITY_TABLE_COMMIT_DISABLED` | The workspace uses the `control/v1` catalog authority, which serves no table-format commits | The migration does not apply to that workspace |
| 404 | The route is not mounted, or the table is not in the catalog | Enable the route (section 4). A dropped table has no registered root to bind |

## Known limits

- **Split roots with engine backfills.** 0.3.0 Unity Catalog preview commits
  wrote Arco's own commit payloads under `tables/{table_id}/_delta_log/`. When
  the engine also backfilled the same versions at the registered location, the
  two copies differ byte for byte, and the migration refuses with
  `delta_root_migration_log_conflict` rather than prefer either one. Manual
  remedy, when the registered location holds every version from 0 through
  `latest_version`: copy the objects under `tables/{table_id}/_delta_log/` to an
  archive location outside `tables/`, remove them from
  `tables/{table_id}/_delta_log/`, and run the migration without
  `relocate_legacy_logs`. It then verifies the registered history alone. When
  the registered location lacks versions, this remedy does not apply; backfill
  them with the engine first.
- **Pinned reads.** The migration never creates log digests. Tables committed
  without them, including every table committed by 0.3.0, stay ineligible for
  pinned reads and return 409 `delta_read_commit_identity_unavailable`.
- **Receipts after relocation.** 0.3.0 Unity Catalog preview receipts name
  `tables/{table_id}`. After a relocation, replaying those idempotency keys
  returns 409 `delta_coordinator_root_mismatch`. The commits themselves stay
  durable.
- **Dropped tables.** A table that is no longer in the catalog has no registered
  root to bind, so keyed replays of its commits keep returning 409 when its
  unbound history cannot be adopted.
- **Histories shortened by log cleanup.** Engines that write checkpoints can
  delete log versions older than their log retention period, 30 days by default
  in Delta, once a checkpoint covers them. The migration verifies every
  committed version from 0 through `latest_version`, and the request path
  adopts only a contiguous history from version 0, so such a history can be
  neither migrated nor adopted: the migration refuses it with
  `delta_root_migration_history_incomplete`, and the table stays unbound.
  Restoring the removed versions from backup is the only way to migrate it in
  place. Otherwise recreate the table at a fresh location, for example by
  copying its current snapshot with the engine, and register that location.
- **Presence, not provenance.** Verification proves that every version is
  present and, where digests exist, unchanged. It cannot tell a correctly named
  foreign log from the table's own, which is the same standard that first-use
  adoption applies.
- **Bound reservations are not abandoned.** A bound table whose reservation
  cannot be finalized, because its staged payload is gone or a different log
  occupies its version, is refused with
  `delta_root_migration_inflight_unrecoverable` or
  `delta_root_migration_log_conflict`.
- **Log-only history.** A log under `tables/{table_id}` without coordinator
  state is refused by the migration whatever it holds, and on the request path
  when it holds version 0 or a `_last_checkpoint` pointer, even when a new write
  would match it byte for byte, as an event-stream bootstrap log at version 0
  does. The request path reads only those two keys there, so it does not detect
  a log that holds neither, such as a cleaned-up log with a checkpoint and later
  versions but no pointer, which the Delta protocol makes optional. Delta
  readers still open such a log by listing `_delta_log/` for its newest
  checkpoint. The request path binds over it: readers then ignore the table's
  new versions below that checkpoint, and the first commit that reaches a
  version the log already holds fails and leaves the table stuck. The migration
  lists the log and refuses it as `delta_root_migration_log_only_history`.
- **No self-healing on the request path.** The request path still adopts at most
  64 unbound commits and never finalizes an unbound reservation. Tables outside
  that limit need this migration.
