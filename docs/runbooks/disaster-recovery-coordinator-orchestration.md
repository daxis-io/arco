# Runbook: Delta Coordinator + Orchestration Exact-Recovery Disaster Recovery

## Scope
This runbook covers:
- Delta commit coordinator recovery for crash windows between reserve/log/idempotency/finalize.
- Orchestration exact recovery from a retained pointer-selected publication cut.
- Explicit legacy ledger-path salvage, which makes no equivalence claim.
- Post-recovery validation checks.

## Required Environment
```bash
export ARCO_TENANT_ID="<tenant>"
export ARCO_WORKSPACE_ID="<workspace>"
export ARCO_STORAGE_BUCKET="<bucket>"
export ARCO_API_URL="https://<arco-api>"
export ARCO_API_TOKEN="<bearer-token-of-a-principal-with-table-MODIFY>"
export ARCO_ORCH_COMPACTOR_URL="https://<arco-flow-compactor>"
export ARCO_INTERNAL_TOKEN="<internal-oidc-or-service-token>"
export WORKSPACE_ROOT="tenant=${ARCO_TENANT_ID}/workspace=${ARCO_WORKSPACE_ID}"
```

Object keys below are relative to the catalog bucket `${ARCO_STORAGE_BUCKET}`. Read, list and
upload them with your storage provider's object tools.

## 1) Delta Commit Coordinator Recovery

### 1.1 Inspect current coordinator state
```bash
TABLE_ID="<uuid-v7-table-id>"
COORDINATOR_KEY="${WORKSPACE_ROOT}/delta/coordinator/${TABLE_ID}.json"
```
Read `${COORDINATOR_KEY}`, save it as `/tmp/coordinator.json`, and pretty-print it with `jq`.

Expected:
- `inflight` is present when recovering a stuck commit.
- `latest_version` may lag committed delta log version if crash occurred before finalize.

### 1.2 Replay the original commit request (same idempotency key + request body)
Prerequisites:
- `ARCO_API_TOKEN` authenticates a principal in the table's tenant and workspace that holds `MODIFY`
  on the table.
- The API's storage identity can write the `delta/` key families (coordinator state, staged payloads
  and idempotency markers) and create logs under the table's `_delta_log/`, which is under `tables/`
  for a table at its default root. `docs/guide/src/reference/storage-access-contract.md` lists them.

Send the original request unchanged. Its `Idempotency-Key` header is the reservation's `commit_id`,
and the request hash covers `read_version`, `staged_path` and the staged bytes, so any other
`read_version` is refused as a different request body. Without the original request, rebuild it from
the reservation read in 1.1:
```bash
IDEMPOTENCY_KEY=$(jq -r '.inflight.commit_id' /tmp/coordinator.json)
jq '.inflight | {
  read_version: (.read_version // (.version - 1)),
  staged_path,
  staged_version
}' /tmp/coordinator.json > /tmp/delta-commit-request.json

curl -sS -X POST \
  "${ARCO_API_URL}/api/v1/delta/tables/${TABLE_ID}/commits" \
  -H "Authorization: Bearer ${ARCO_API_TOKEN}" \
  -H "Idempotency-Key: ${IDEMPOTENCY_KEY}" \
  -H "Content-Type: application/json" \
  --data @/tmp/delta-commit-request.json | jq
```
Expected:
- HTTP `200`
- Response includes stable `version` and `delta_log_path` (retries return identical values).

If the replay returns 409 `delta_coordinator_root_migration_required`, the coordinator state predates
root binding and the request path cannot recover it. Follow
`docs/runbooks/delta-coordinator-root-migration.md`, which finalizes the reservation when it binds
the root, then replay the request again.

### 1.3 Verify idempotency marker + finalized coordinator state
```bash
KEY_HASH=$(printf '%s' "${IDEMPOTENCY_KEY}" | shasum -a 256 | awk '{print $1}')
PREFIX=${KEY_HASH:0:2}

IDEMP_PATH="delta/idempotency/${TABLE_ID}/${PREFIX}/${KEY_HASH}.json"
```
Confirm that `${WORKSPACE_ROOT}/${IDEMP_PATH}` exists, then read `${COORDINATOR_KEY}` and check it
with `jq '{latest_version, inflight}'`.

Expected:
- Idempotency marker object exists.
- `inflight` is `null`.
- `latest_version` is at least the replayed `version`.

## 2) Orchestration Exact Recovery

Run recovery on an offline compactor sized for the retained history in memory.
Quiesce writers, in-process compactors, controllers and destructive repair on the
destination. Keep the bucket-wide lock renewed through replay and installation.
The held destination sequence must be at least the selected pointer epoch.
Equality permits installation. Restore a regressed lock from its authoritative
backup before retrying.

Version 1 requires recorded push inputs back to genesis and the matching tenant
key for each replayed batch. It cannot export a chain containing a pre-format
revision or a legacy salvage publication. There is no legacy checkpoint importer
in version 1. Cuts from preview writers that omitted batch origin also lack
provenance. Retain a compatible compactor binary with the backup.
Restore refuses a history as unsupported if a timer row took its fire time from
the clock of the original fold. This needs a timer ID whose epoch is out of range
and whose `TimerEnqueued` or `TimerFired` was published before its
`TimerRequested`. Export does not detect it, so test each backup with a restore.
Supply the current key through `ARCO_TENANT_SECRET_B64`.
For rotations, supply earlier keys to the recovery compactor as a JSON array
of base64 strings in `ARCO_FLOW_REPLAY_KEYS_B64`. The cut carries fingerprints.

### 2.1 Export and retain a cut

The export response is an opaque retained-cut file. Store it outside the
projection failure domain, record its digest header in the recovery inventory,
and retain the root transaction records and immutable super-manifests alongside it.

```bash
curl --fail-with-body -sS -D /tmp/orch-cut.headers -o /tmp/orch-cut.json \
  -X POST "${ARCO_ORCH_COMPACTOR_URL}/export" \
  -H "Authorization: Bearer ${ARCO_INTERNAL_TOKEN}"
RETAINED_CUT_SHA256=$(awk -F': ' 'tolower($1) == "x-arco-retained-cut-sha256" { gsub("\\r", "", $2); print $2 }' /tmp/orch-cut.headers)
test -n "${RETAINED_CUT_SHA256}"
```

Upload the exact bytes to the independent recovery location, then retain the
reported SHA-256 with the cut inventory. Import requires that inventory value.

### 2.2 Restore a verified cut

Obtain a sealed selected-history cut and its SHA-256 digest from the recovery
inventory. The cut contains the selected pointer ancestry, witnessed batches,
effective fold inputs, and the baseline required to replay that history. Upload
the verified cut beneath `state/orchestration/recovery-cuts/` and acquire
`locks/orchestration.compaction.lock.json` through the normal distributed-lock
operation. Record its current fencing sequence and read the destination pointer
version from the storage backend's object metadata before recovery. Omit the
version for an empty destination. The reconciler protects selected ancestors
and their base and L0 artifacts across merges. Keep the witnessed ledger
objects for that same history when configuring storage lifecycle policies.

Back up root transaction records and immutable super-manifests through the
control-plane DR procedure with the retained cut. Push projection manifests
have no reverse index for historical read tokens, and their original manifest
and artifact bytes remain part of the retained inventory.

Trigger the fenced restore with the digest from that inventory. The request
must include `retained_cut_path`, `retained_cut_sha256`, `fencing_token`, and
`lock_path`. Include `expected_destination_pointer_version` for a non-empty
destination.

```bash
RETAINED_CUT_KEY="state/orchestration/recovery-cuts/<sealed-cut>.json"
RETAINED_CUT_SHA256="sha256:<digest-from-recovery-inventory>"
FENCING_TOKEN="<held-lock-sequence>"
LOCK_PATH="locks/orchestration.compaction.lock.json"
EXPECTED_POINTER_VERSION="<destination-pointer-version>"
```

```bash
curl --fail-with-body -sS -X POST "${ARCO_ORCH_COMPACTOR_URL}/restore" \
  -H "Authorization: Bearer ${ARCO_INTERNAL_TOKEN}" \
  -H "Content-Type: application/json" \
  --data "$(jq -n --arg path "${RETAINED_CUT_KEY}" --arg digest "${RETAINED_CUT_SHA256}" --arg expected "${EXPECTED_POINTER_VERSION}" --arg lock "${LOCK_PATH}" --argjson fence "${FENCING_TOKEN}" '{retained_cut_path: $path, retained_cut_sha256: $digest, fencing_token: $fence, lock_path: $lock} + if $expected == "" then {} else {expected_destination_pointer_version: $expected} end')" | jq
```

The service verifies the trusted digest, authority, scope, profile, ancestry,
witnesses, events, policies and staged projection before fenced conditional
installation. A changed destination pointer, missing authority, or corrupt cut
fails before installation. Repeating an installed cut succeeds without replay.
Before resuming writers, compare the installed pointer bytes, revision and
watermarks with the retained cut. A successful `visible` response confirms
pointer installation. A persisted-mode source may have a committed event beyond
its visible watermark, and restore preserves that lag. A CAS-losing source
snapshot is outside the selected cut.

For a divergent prefix or conflicting immutable bytes, preserve the existing
destination and use a clean destination with the same tenant and workspace IDs.

### 2.3 Protected workspaces

No released build serves protected workspaces. Each one answers 409 `PROTECTED_WORKSPACE`
to a restore of a protected cut, over a protected pointer, or into a scope without a
pointer that has a protected reservation. The rules below apply to a later build that
serves protected workspaces.

Whether a workspace is protected is decided once, before anything else exists in it, by
`state/orchestration/bootstrap-reservation.v1`. **Never create, edit or delete this object
by hand.** It is the only proof that the workspace was protected from its start.

A restore is not always possible. It checks the cut and the destination before its first
write, and it refuses in these cases:

| Destination | Protected cut |
|---|---|
| Reserved for the origin of the cut | allowed |
| No reservation, and the whole workspace root is empty, except `state/orchestration/recovery-cuts/` and `claims/orchestration/checks/` | allowed, and the reservation is created again |
| No reservation, but any other object in the workspace root | refused, 409 `PROTECTED_WORKSPACE_DAMAGED`. The message names the first object |
| Ordinary reservation or pointer, or a legacy manifest | refused, 409 `WORKSPACE_REQUIRES_RECREATION` |
| Ordinary pointer, but a reservation that is not ordinary | refused, 409 `PROTECTED_WORKSPACE_DAMAGED` |
| Reserved for another origin than the cut has | refused as an invalid request. The destination can be healthy, and the cut belongs to another workspace |
| Already selects an earlier publication of the cut, but with another history ID | refused as an invalid request |
| Already selects the last publication of the cut, with a pointer that differs in more than the history ID | refused as an invalid request |
| Reservation that is damaged or of another workspace, or a pointer with another origin than the reservation | refused, 409 `PROTECTED_WORKSPACE_DAMAGED` |

An ordinary history never becomes protected. A component that serves protected workspaces
refuses an ordinary cut, also if the cut recorded every capability later. Every manifest of
a protected cut must have its origin and both capabilities, back to the first publication.

`PROTECTED_WORKSPACE_DAMAGED` asks for a check, and neither promises nor authorizes a
restore. If no intact cut matches the destination, no procedure here recovers the
workspace. Keep its objects, stop, and report it. Do not remove objects to make the scope
look empty: that destroys the evidence which the check protects.

Before a restore after a lost pointer:

- Stop all writers and controllers, and wait until their outstanding writes have ended,
  **before the restore starts**. Keep them stopped until it has ended. The restore looks
  for other objects once, before it writes. It cannot see a write that is still on its way,
  and a second look could not rule one out either.
- If the workspace has no reservation, put nothing back before the restore except the cut.
  That includes root transaction records, super-manifests and catalog data: each of them
  makes the scope not empty. Retained records can also answer a later request from a history
  that is no longer there.
- Expect lost work. The restored pointer has a new history ID. Completions that were saved
  but not published in the cut cannot be found under it. Those attempts expire and run
  again if they have retries left, so their effects outside Arco can be repeated.
- Everything published after the cut is not in the restored history.

If a restore stops, repeat it with the same cut. Keep all writers stopped through every
retry, until a restore has succeeded. Only a workspace without a selected pointer refuses all
work in the meantime. If a restore that extends a workspace stops, the earlier part of the
history is still selected. It is valid, and the workspace accepts work. New work would then
move the workspace off the history of the cut, and the retry would be refused. After the
pointer is written, a repeated restore confirms it and keeps its history ID.

A longer cut can extend a workspace only if both have the same history ID. After a restore
the workspace has an ID of its own, so a longer cut of the lost history no longer fits it.
It can be restored only into a fresh, empty destination. Otherwise a completion that was
saved after the first restore could be lost without a trace. So choose the newest intact cut
before the first restore.

When the installed pointer is compared with the cut, `history_id` is expected to differ.
Every other field must be equal.

### 2.4 Fenced legacy salvage

`POST /legacy/salvage-rebuild` accepts an explicit ledger-path manifest with
the same fencing fields. It is an operator-directed legacy salvage mode and
makes no equivalence claim. It must not be used where a selected cut exists.

#### Build an explicit ledger salvage manifest
```bash
cat > /tmp/orch-rebuild-manifest.json <<JSON
{
  "event_paths": [
    "ledger/orchestration/2026-02-21/01J1EXAMPLE00000000000001.json",
    "ledger/orchestration/2026-02-21/01J1EXAMPLE00000000000002.json"
  ]
}
JSON

SALVAGE_KEY="state/orchestration/rebuilds/$(date +%Y%m%d-%H%M%S).json"
```
Upload `/tmp/orch-rebuild-manifest.json` to `${WORKSPACE_ROOT}/${SALVAGE_KEY}`.

Expected:
- Rebuild manifest uploaded under `state/orchestration/rebuilds/`.

#### Submit the fenced salvage request
```bash
curl -sS -X POST "${ARCO_ORCH_COMPACTOR_URL}/legacy/salvage-rebuild" \
  -H "Authorization: Bearer ${ARCO_INTERNAL_TOKEN}" \
  -H "Content-Type: application/json" \
  --data "$(jq -n --arg path "${SALVAGE_KEY}" --arg lock "${LOCK_PATH}" --argjson fence "${FENCING_TOKEN}" '{salvage_manifest_path: $path, fencing_token: $fence, lock_path: $lock}')" | jq
```
Expected:
- HTTP `200`
- Response contains:
  - `events_processed` (`>= 0`)
  - `manifest_revision` (new revision when state changed)
  - `visibility_status` (`"visible"` or `"persisted_not_visible"`)

#### Verify legacy salvage output
Read `${WORKSPACE_ROOT}/state/orchestration/manifest.pointer.json` into `POINTER`, then:
```bash
MANIFEST_PATH=$(printf '%s' "$POINTER" | jq -r '.manifest_path')
```
Read `${WORKSPACE_ROOT}/${MANIFEST_PATH}` and check it with `jq '.watermarks'`.

Expected:
- When salvage advances the committed event watermark, `last_processed_at`
  records that processing time. Visible durability also advances
  `last_visible_event_id`. Persisted durability preserves its prior value.

## 3) Post-Recovery Validation Checklist

Run all DR safety gates:
```bash
cargo test -p arco-delta --all-features --test idempotency_replay -- --nocapture
cargo test -p arco-flow --features test-utils --test orchestration_rebuild_dr -- --nocapture
cargo test -p arco-flow --features test-utils --tests
```
Expected:
- All commands exit `0`.
- `idempotency_replay` proves crash-window replay/finalize safety.
- `orchestration_rebuild_dr` checks full-projection parity for selected-history restore and exercises the legacy salvage path.

If any step fails:
- Do not advance rollout.
- Keep compactor/controller automation in guarded mode.
- Capture failing command output and storage object paths for incident follow-up.
