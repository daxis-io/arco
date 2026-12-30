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
| Unity Catalog Delta preview (`GET /api/2.1/unity-catalog/delta/preview/commits`, and `POST` with `latest_backfilled_version`) | 409 `delta_coordinator_root_migration_required` |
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
   platform's request timeout so that requests already in progress finish. Pause
   native and preview writes, migration applies and engine backfills. Keep them
   all paused until step 3 is complete.
2. Let reservations that 0.3.0 left behind expire: the coordinator's reservation
   time to live is 300 seconds. The migration refuses a live reservation with
   `delta_root_migration_inflight_live`.
3. Run the inventory of [unfinished reservations](#unfinished-reservations) if
   Unity Catalog was ever enabled (`ARCO_UNITY_CATALOG_ENABLED=true`) or you
   cannot establish whether it was. Go on only when it exits 0 for every
   workspace and the state counts match, or when a reviewed plan says how to go
   on. Only deployments known never to have enabled it may skip the inventory and
   use the normal migration, which can finalize expired native reservations.
4. Route traffic to the new revision only once no 0.3.0 replica is serving and
   step 3 is complete or may be skipped.
5. Migrate each affected table (sections 3 to 7).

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
first use. Migrating them anyway is harmless, and it verifies more than first
use does (see [Identify foreign objects](#identify-foreign-objects)). When a
request adopts the table while an apply verifies it, the apply reports
`delta_root_migration_state_changed`; see its remedy under
[Refusal codes](#refusal-codes). A dry run that races the adoption can still
report `ready`, and an apply after the adoption reports `already_bound` or
`recovered` without verifying the history. Either way, check the table as
[Identify foreign objects](#identify-foreign-objects) describes.

### Unfinished reservations

Earlier releases accepted `POST /delta/preview/commits` with a `commit_info`
object. They reserved a version and then published a JSON object that Arco built,
without the client's `add` and `remove` actions. If a process stopped before it
finished, the reservation can still exist, with or without a log at its version.
Once it expires, a later native commit or a migration apply can publish Arco's
object as that version. In the tested case, the native commit that triggered
this got a 409 for its stale `read_version`.

Run this inventory before you upgrade if Unity Catalog was ever enabled or you
cannot establish whether it was, also when the tables are already bound. In both
cases this runbook calls the inventory needed. Only deployments known never to
have enabled it may skip it and use the normal migration, which can finalize
expired native reservations. Searching published logs for `tableUri` does not
find a reservation that has no log yet.

When the inventory is needed, every reservation that is still unfinished after
the drain is a reason to stop, whoever made it. A reservation that a native
writer left also stops the upgrade. This is intended: the inventory does not
judge who made a reservation. The reviewed plan decides what happens to it, and
nothing in this runbook resolves it.

1. Pause native and preview writes, migration applies and engine backfills in
   every workspace you check, and wait 300 seconds.
2. Write down how many coordinator states you expect in each workspace: one for
   each Delta table that was ever written, including event-stream and Usage
   tables. Also count tables that never committed but whose state was created by
   staging or root binding (`latest_version` -1). A table that nothing ever
   touched has no state, and a dropped table can still have one.
3. Run the read-only inventory from the repository root, once per workspace
   root. Give it two small executables for your storage provider, one that lists
   keys and one that reads an object. Each must exit nonzero on any failure, so
   set `pipefail` in shell wrappers. The list command must return all pages:

   ```bash
   python3 scripts/find_unfinished_delta_reservations.py \
     --workspace-root "${WORKSPACE_ROOT}" \
     --list-command ./list_keys \
     --read-command ./read_object
   ```

   | Exit status | Meaning |
   |---|---|
   | 0 | Every listed state is valid and has no reservation |
   | 3 | Every listed state is valid, and the output lists each reservation, live or expired |
   | Any other | The inventory is incomplete |

   An incomplete inventory lists each state that it could not read or accept.
   When the listing itself fails, is cut off or repeats a key, the whole
   inventory is invalid and no table is named.
4. **Stop, and do not upgrade, on any exit status other than 0. Also stop when
   the reported number of distinct states differs from the number you expect:**
   the script cannot see a page that the list command left out.
5. When you stop, get a reviewed plan. Preserve everything: do not remove,
   replace, move or edit the coordinator state, the staged object, the receipts
   or any log, and do not request abandonment. Keep the writes, migration applies
   and backfills paused until the plan says otherwise.

A workspace without any coordinator state exits 2, because a wrong workspace root
looks the same. To confirm that it is really empty, use the same list command to
check that `${WORKSPACE_ROOT}/` returns the workspace's catalog objects and that
`${WORKSPACE_ROOT}/delta/` returns nothing, and check in the catalog that no Delta
table there was ever written. Have a reviewer accept that record in place of
exit status 0.

`old_preview_path` in the output is true when the staged path has the form that
the preview route used. It is a hint and not proof, and it does not change what
you do. For the review, collect copies of:

- the coordinator state, the staged object and their object versions;
- any receipt for `inflight.commit_id` under `delta/idempotency/{table_id}/`;
- the log at `inflight.version` under both the root that the table resolves to
  and the default root `tables/{table_id}`. For a table with a managed placement,
  read the workspace's scope under `ARCO_MANAGED_DELTA_ROOT`: its logs are there
  and not in the catalog bucket.

**A log at either root that differs from the staged object is a stop condition
that overrides everything else in this runbook.** It can be the client's own
commit with its real file actions. Missing evidence, a changed object version, an
unexpected receipt, roots that disagree and unknown provenance are also reasons
to stop.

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

Stop first if the [reservation inventory](#unfinished-reservations) reported the
table, as a reservation or as unresolved, or if it was never completed and Unity
Catalog was ever enabled or you cannot establish whether it was. Nothing below
applies to such a table: preserve every object and get a reviewed plan.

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
  If the dry run reported `ready` and the apply reports `already_bound` or
  `recovered`, the root was bound in between: by a request that adopted the
  table, which checks less than the migration, or by another migration or an
  earlier apply that was cut off. Unless an audit record shows that a
  migration bound it (`bind`), check the table as
  [Identify foreign objects](#identify-foreign-objects) describes.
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

Stop first if the [reservation inventory](#unfinished-reservations) reported the
table, as a reservation or as unresolved, or if that inventory was needed and was
never completed. Nothing below applies to such a table: preserve every object and
get a reviewed plan.

| Response | Meaning | Remedy |
|---|---|---|
| 409 `delta_root_migration_inflight_live` | A reservation is still within its time to live, and a 0.3.0 replica may still finalize it | Finish the drained cutover, wait until the reservation expires, and re-run |
| 409 `delta_root_migration_history_incomplete` | A committed version has no log under the registered root, or under the default root for a relocation | Restore the missing log from backup; never write a log the coordinator did not commit. When log cleanup removed it, see [Known limits](#known-limits) |
| 409 `delta_root_migration_legacy_logs_present` | Logs exist under `tables/{table_id}` for a table registered elsewhere | Review a dry run with `relocate_legacy_logs`, then apply with it |
| 409 `delta_root_migration_log_conflict` | A log exists beyond the committed head or the reservation's version, a version differs between the two roots, or a log at the reservation's version differs from its staged payload | If the reservation inventory reported the table, or was needed and never completed, stop and preserve everything: see [unfinished reservations](#unfinished-reservations). Otherwise, before you remove anything, identify the foreign objects as [Identify foreign objects](#identify-foreign-objects) describes: the foreign logs, and the checkpoints, checksums and `_last_checkpoint` written with them, which the migration does not check. The request path adopts a table whose foreign log is two or more versions beyond its head, so a request may have adopted the table and committed to it since the refusal, and the dry run in that procedure then reports `already_bound`. Then archive and remove the foreign objects as that procedure describes, also on a bound table, and re-run. For versions that differ between roots, see [Known limits](#known-limits) |
| 409 `delta_root_migration_inflight_unrecoverable` | An expired reservation's staged payload is gone or was replaced, and abandonment was not requested, or a log exists at its version, or a receipt exists for its commit id | If the reservation inventory reported the table, or was needed and never completed, stop and preserve everything: see [unfinished reservations](#unfinished-reservations). Otherwise, with no log and no receipt, re-run with `abandon_unrecoverable_inflight`. With either, the commit may have been acknowledged, so restore the staged payload from backup instead |
| 409 `delta_root_migration_digest_mismatch` | A log no longer matches the digest recorded when it was committed | Restore the original log bytes from backup; never edit the recorded digests |
| 409 `delta_root_migration_log_only_history` | Logs exist, but the coordinator has no committed history: a reused location, lost coordinator state, or an orphaned event-stream bootstrap log | When coordinator state was lost, the logs are the table's own history: do not remove them, but restore the coordinator state object (section 3) from a backup whose `latest_version` is the newest log version, or whose expired reservation (`inflight`) is at that version with its staged payload intact, and re-run. Write it only while the state object is still absent, as a create-if-absent write; if the table has been bound since the refusal, get a reviewed plan instead. An older backup makes the table's newer logs look foreign. Without a backup that qualifies, the migration keeps refusing and the table needs a reviewed plan, although at `tables/{table_id}` first use can still adopt a log that holds neither version 0 nor `_last_checkpoint` (see [Known limits](#known-limits)). Otherwise, before you remove anything, identify the foreign objects as [Identify foreign objects](#identify-foreign-objects) describes: a first write may have adopted the table since the refusal, as the request path does at `tables/{table_id}` over a log that holds neither version 0 nor `_last_checkpoint` (see [Known limits](#known-limits)). Then archive and remove them as that procedure describes, also on a bound table. Only for objects at a registered location other than `tables/{table_id}`, while the table is still unbound, can you instead register the table at a new location: wherever the table is registered, its coordinator also checks `tables/{table_id}/_delta_log/` |
| 409 `delta_root_migration_history_too_long` | More than 1,000,000 committed versions, or more than 4,000,000 objects under one `_delta_log/` | One call cannot verify the history; the table stays unbound |
| 409 `delta_root_migration_state_invalid` | The coordinator state breaks the coordinator's invariants: a reservation that does not follow the committed head, a staged path outside the table's staging prefix, or digests for versions that never committed | Inspect the state object, and do not hand-edit it without a reviewed plan |
| 409 `delta_root_migration_state_changed` | The coordinator state changed while the migration verified the history or bound the root: another migration, a 0.3.0 replica, or a request that adopted the table on first use wrote it | Confirm that no 0.3.0 replica is serving, and re-run. A re-run that reports `already_bound` does not verify the history, and a dry run that reported `ready` before the state change covers only the objects that existed when it ran. A request may have adopted the table on first use, which checks less than the migration, so the state change can hide any refusal that first use does not check, such as `delta_root_migration_log_conflict`, `delta_root_migration_log_only_history` or `delta_root_migration_digest_mismatch`. Whenever the re-run reports `already_bound`, check the table as [Identify foreign objects](#identify-foreign-objects) describes |
| 409 `delta_root_migration_owner_root_mismatch` | An event-stream or Usage table whose registered location does not resolve to `tables/{table_id}` in catalog storage; its owner never commits anywhere else, so binding that location would lock the owner out | Correct the table's registration so that it resolves to `tables/{table_id}`, then re-run |
| 409 `delta_coordinator_root_mismatch` | The coordinator is already bound to a different root | The table's location changed after binding; the migration never rebinds a root |
| 403 | The caller lacks the operator group, or no operator group is configured | See sections 4 and 5 |
| 403 `event_stream_table_requires_owner_api` or `usage_table_requires_owner_api` | The table's registered location is `tables/{other_table_id}`, the default root of an event-stream or Usage table | Correct the table's registered location, then re-run |
| 503 `CATALOG_AUTHORITY_TABLE_COMMIT_DISABLED` | The workspace uses the `control/v1` catalog authority, which serves no table-format commits | The migration does not apply to that workspace |
| 404 | The route is not mounted, or the table is not in the catalog | Enable the route (section 4). A dropped table has no registered root to bind |

### Identify foreign objects

Stop first if the [reservation inventory](#unfinished-reservations) reported the
table, as a reservation or as unresolved, or if that inventory was needed and was
never completed. Nothing below applies to such a table: preserve every object and
get a reviewed plan.

A dry run of a bound table reports `already_bound` without verifying its
history, and a request that adopts an unbound table on first use checks less
than the migration. It does not look for a version file, `{version}.json`, two
or more versions beyond the head; at `tables/{table_id}`, for a table without
committed history, it reads only version 0 and `_last_checkpoint`; and it never
compares the recorded digests of committed versions. Once a table has committed
history or a reservation, neither first use nor the migration looks at any
object in the table's `_delta_log/` other than its version files. A foreign
checkpoint, checksum or `_last_checkpoint` beside them passes both, and Delta
readers that open the log from that checkpoint build the table's state from it.
A table that a request adopted after the migration refused it, or while the
migration verified it, can therefore keep foreign objects that the migration
would have refused, and removing a foreign log's version files leaves its
checkpoints behind. Requests can adopt an unbound table and commit to it at any
time, so before you remove anything under `_delta_log/`, classify its objects in
this order, whether the table is bound or not:

1. List the table's `_delta_log/` and, for a table registered outside
   `tables/{table_id}`, also `tables/{table_id}/_delta_log/`, with each object's
   creation time (or last-modified time, where the store reports none) and
   object version. Read `_last_checkpoint` too, if the
   listing holds it. Classify only the objects in this listing.
2. Only then run a dry run, and read the coordinator state object,
   `delta/coordinator/{table_id}.json` under the workspace root. Section 3's
   script skips bound tables, so read the object directly:

   ```bash
   read_object "${WORKSPACE_ROOT}/delta/coordinator/${TABLE_ID}.json" \
     | jq '{table_root, latest_version, inflight, canonical_log_sha256}'
   ```

   The coordinator reserves a version in this state, as `inflight`, before it
   writes that version's file, and a reservation whose file exists ends only
   when `latest_version` reaches its version. So every version file that the
   coordinator wrote before this step is at or below `latest_version` or at
   `inflight.version`. Commits that land after this step add versions above
   both, which is why the listing comes first.
3. A version file in the listing, such as `00000000000000000004.json`, whose
   version is above `latest_version` is foreign, unless it is at
   `inflight.version`. This assumes that the state was not restored from a
   backup older than the log, which would make the table's own newer versions
   look foreign. A commit receipt, under `delta/idempotency/{table_id}/` in the
   workspace root, whose `version` and `delta_log_path` name a version file
   above `latest_version` other than the one at `inflight.version` shows such
   a rollback, because the coordinator writes a receipt only once that
   version's file is in place. Then remove nothing, and restore a newer state
   backup, conditional on the object version of the state you read in step 2,
   or get a reviewed plan. The file at `inflight.version` is the reservation's
   own unless it differs from the reservation's staged payload, the object at
   `inflight.staged_path` under the same workspace root: compare their SHA-256.
   While the reservation is live, until `inflight.expires_at_ms`, its commit may
   still be writing that file, so wait until the reservation expires and repeat
   from step 1. A dry run reports a live reservation as `live`, or refuses it
   with `delta_root_migration_inflight_live`, and once it expires, refuses a
   different file at its version with `delta_root_migration_log_conflict`.
4. For a table that had no committed history, as after a
   `delta_root_migration_log_only_history` refusal, every object in the listing
   is foreign while the dry run in step 2 still refuses with that code, unless
   coordinator state was lost: then the objects are the table's own history, and
   that refusal's remedy restores the state instead. Once a first write has
   adopted the table, which the request path does at `tables/{table_id}` over a
   log that holds neither version 0 nor `_last_checkpoint`, every object in the
   listing that was written before the table's version 0 file is suspect,
   whatever its version (see the write-time rule after step 5): for example a checkpoint, or a later version, that a
   cleaned-up log left without version 0. A version file at or below
   `latest_version` is the exception. The table has since committed that
   version, and a commit accepts an existing version file only when it matches
   the commit byte for byte.
5. Every other object directly under `_delta_log/` whose name starts with a
   version belongs to that version: a checkpoint
   (`{version}.checkpoint.parquet`, or one file of a multi-part or UUID-named
   checkpoint) or a checksum (`{version}.crc`). A compacted log,
   `{start}.{end}.compacted.json`, belongs to its end version. Such an object is
   foreign when the version file of its version is foreign, or when its version
   is above `latest_version` and the listing holds no version file for it. It
   is suspect when it was written before that version file (before both
   copies, when both roots hold one). `_last_checkpoint` names a checkpoint in
   its `version` field: it is foreign when that checkpoint is foreign or not in
   the listing, and suspect when that checkpoint is suspect.

   Steps 4 and 5 mark objects suspect by write time, which shows provenance
   only for objects that nobody has rewritten or copied since they were first
   written. A version
   file restored from backup (step 6, or the
   `delta_root_migration_history_incomplete` and
   `delta_root_migration_digest_mismatch` remedies), or a log copied, restored
   or re-encrypted in bulk, perhaps in an earlier window or by another team,
   makes the table's own checkpoints and checksums predate their version files,
   and some stores update an object's time on metadata-only changes. So write
   time alone never proves an object foreign: keep every suspect object unless
   the table's owner confirms from its contents that it is not the table's, for example by comparing the state a
   checkpoint holds with a replay of the version files up to its version. Use
   creation times where the store reports them. Never remove the checkpoint
   that `_last_checkpoint` names on write order alone.
6. When the state from step 2 records `canonical_log_sha256`, its entry at
   position `v`, counting from 0, is the SHA-256 in lowercase hex of version
   `v`'s file as it was committed. Compare every entry at a position up to the
   state's `latest_version` with the SHA-256 of that file now. A file that
   differs needs the `delta_root_migration_digest_mismatch` remedy: restore its
   original bytes from backup.
7. Confirm with the table's owner that the foreign objects are not needed. Then
   archive them outside `_delta_log/`, remove them, and re-run the migration.
   Remove only objects from the listing in step 1 and, where your storage
   provider supports it, make each removal conditional on the object version in
   that listing. If time has passed since step 2, repeat steps 1 and 2 first.
   Remove the foreign version file at `latest_version + 1`, if there is one,
   last: while it exists, first use refuses to adopt an unbound table. For a
   table without committed history at `tables/{table_id}`, that is version 0,
   and a foreign `_last_checkpoint` goes last with it: while either exists,
   first use refuses. Remove the other foreign version files from the lowest
   version up, nearest the head first, on a bound table too, because commits
   advance upward from the head. Right after the removals, read the state
   again. If
   `latest_version` or `inflight.version` has reached the version of a removed
   version file since step 2, a commit reached it meanwhile and its writer may
   have received an error for a commit that will land: treat the table as
   blocked, as described below.

A foreign version file blocks a bound table when its commits reach that version:
the commit of that version, and every commit after it, fails. Native Delta
commits return the 409 conflict `delta log version already
exists with different contents`, event-stream appends 503
`event_stream_unavailable`, and Usage publications 409 `usage_delta_conflict`. A
dry run reports the stuck reservation as `live` and, once it expires, refuses
the file with `delta_root_migration_log_conflict`. After you remove the file, an
apply finalizes the reservation and reports `recovered`. The commit it lands is
the first one that failed. Its `Idempotency-Key` is the state object's
`inflight.commit_id` (step 2), which a dry run also reports while the
reservation is `live`. Its writer has already received an error for it, so
before you remove the file, tell that writer that the commit will land and that
a replay with the same key after the apply returns its version: submitting the
change again under a new key would apply it twice. Event-stream appends and
Usage publications derive their keys from the event and from the publication,
so a retry of the same event or publication replays it.

## Known limits

- **Split roots with engine backfills.** 0.3.0 Unity Catalog preview commits
  wrote Arco's own commit payloads under `tables/{table_id}/_delta_log/`. When
  the engine also backfilled the same versions at the registered location, the
  two copies differ byte for byte, and the migration refuses with
  `delta_root_migration_log_conflict` rather than prefer either one.

  Stop first if the [reservation inventory](#unfinished-reservations) reported
  the table, as a reservation or as unresolved, or if that inventory was needed
  and was never completed. The remedy below does not apply to such a table:
  preserve every object and get a reviewed plan.

  Manual remedy, when the registered location holds every version from 0 through
  `latest_version`: copy the objects under `tables/{table_id}/_delta_log/` to an
  archive location outside `tables/`, remove them from
  `tables/{table_id}/_delta_log/`, and run the migration without
  `relocate_legacy_logs`. It then verifies the registered history alone. When
  the registered location lacks versions, this remedy does not apply; backfill
  them with the engine first.
- **Pinned reads.** The migration never creates log digests. Tables committed
  without them, including every table committed by 0.3.0, stay ineligible for
  pinned reads and return 409 `delta_read_commit_identity_unavailable`.
- **Unity Catalog preview receipts.** The preview route no longer accepts
  commits, so retrying a 0.3.0 preview commit returns 501
  `delta_preview_commit_unsupported`. The versions that 0.3.0 wrote stay in the
  log, but they hold Arco's own payload and not the client's file actions.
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
  foreign log at a committed version from the table's own, and neither can
  first-use adoption, which checks only that the version is present. Once a
  table has committed history or a reservation, neither of them looks at its
  checkpoints, checksums or `_last_checkpoint`; see
  [Identify foreign objects](#identify-foreign-objects).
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
  lists the log and refuses it as `delta_root_migration_log_only_history`. Once
  a request has bound over such a log, a dry run reports `already_bound`; see
  [Identify foreign objects](#identify-foreign-objects).
- **No self-healing on the request path.** The request path still adopts at most
  64 unbound commits and never finalizes an unbound reservation. Tables outside
  that limit need this migration.
