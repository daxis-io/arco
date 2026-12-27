# Managed Delta retirement evidence

`arco-api managed-delta-retirement-evidence` reports what the catalog can prove
about one dropped managed Delta table. It only reads metadata. It writes and
deletes nothing, opens no Delta log or data file, and vends no access.

A successful exit means the report was collected. It never means the table is
eligible for retirement or that its files can be deleted.

## Run it

Run it offline from a shell that already has the target deployment's API
environment. That includes `ARCO_ENVIRONMENT`, `ARCO_API_PUBLIC`,
`ARCO_STORAGE_BUCKET`, `ARCO_MANAGED_DELTA_ROOT`, the authority-binding settings
and, when the deployment sets it, `ARCO_FLOW_WORKER_PULL_PILOT_PATH`. Use
operator credentials that can read catalog metadata.

Replace the three example values, then run the block. The subshell creates a
new directory that only your account can open and saves the report there.

```sh
(
  set -eu
  umask 077
  tenant='example-tenant'
  workspace='example-workspace'
  drop_event_id='01ARZ3NDEKTSV4RRFFQ69G5FAV'
  report_dir="$(mktemp -d "${HOME}/arco-retirement.XXXXXX")"
  arco-api managed-delta-retirement-evidence \
    "$tenant" "$workspace" "$drop_event_id" > "$report_dir/report.json"
  printf 'Report saved to %s\n' "$report_dir/report.json"
)
```

A refusal leaves an empty `report.json`. Delete the directory when the report is
no longer needed, and keep it out of synced or shared folders.

`DROP_EVENT_ID` is the catalog event ULID of the table drop and the only table
selector. A later table with the same name has a different ID and does not
change which table is reported.

The command supports Legacy workspace catalog authority and tables placed under
the configured managed root. On success, stdout holds one JSON document. On
refusal, the exit status is nonzero, stdout is empty and stderr gives the
reason. Configuration, storage and catalog errors name only the stage that
failed, because their details can contain paths, locations or settings.

The report contains storage locations, the original owner and a provisioning
fingerprint. Keep it out of tickets, pull requests and shared logs.

## Read the report

| Field | Meaning |
| --- | --- |
| `retirement_eligibility` | Always `not_assessed`. |
| `drop`, `observed_catalog` | The commit that witnessed the drop, and the catalog cut in which the table ID was absent. |
| `recorded_placement` | The immutable allocation record. `allocation.owner` is the original owner at allocation time, not a current owner or approver. |
| `managed_root` | The root's lifecycle state at `governance_watermark`. |
| `holds` | Reader hold observations, described below. |
| `unresolved` | Obligations this report leaves open. All four are always listed. |

`holds.status` is one of:

- `separate_storage`: holds were not scanned, so hold evidence is unavailable.
  This is not an empty result. The command opens the catalog bucket and the
  managed root through separate adapters, as the API server does, and treats
  them as separate even when both name the same bucket. Expect this status from
  a deployment configured through the environment. The other two statuses need
  an embedder that binds both to one adapter and root.
- `incomplete`: the scan could not be fenced at a settled retention revision.
- `observed_at_retention_revision`: the scan ran at `retention_revision`. An
  empty `active` list means that no matching hold was returned at that revision.
  `observed_retained_until` is the deadline seen then, and a listing can omit
  holds.

None of these shows that readers are gone.

## Obligations that remain open

- `analytical_readers_and_writers_not_drained`
- `outstanding_vended_access_not_accounted_for`
- `rollback_and_restore_protection_not_established`
- `no_deletion_authority`

The report describes the catalog cut it observed and can be out of date as soon
as it returns. It does not verify the provider-side identity of the storage, or
the external allocation registry of a deployment started with `serve-enrolled`.
