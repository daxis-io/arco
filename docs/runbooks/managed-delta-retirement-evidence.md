# Managed Delta retirement evidence

`arco-api managed-delta-retirement-evidence` reports what the catalog can prove
about one dropped managed Delta table. It only reads metadata. It writes and
deletes nothing, opens no Delta log or data file, and vends no access.

A successful exit means the report was collected. It never means the table is
eligible for retirement or that its files can be deleted.

## Run it

Run it offline with the target deployment's API environment, including
`ARCO_ENVIRONMENT`, `ARCO_API_PUBLIC`, its authority-binding settings, `ARCO_FLOW_WORKER_PULL_PILOT_PATH` when the
deployment sets it, and operator credentials that can read catalog metadata.

```sh
ARCO_STORAGE_BUCKET=<bucket> ARCO_MANAGED_DELTA_ROOT=s3://<bucket>/<prefix> \
  arco-api managed-delta-retirement-evidence TENANT WORKSPACE DROP_EVENT_ID
```

`DROP_EVENT_ID` is the catalog event ULID of the table drop and the only table
selector. A later table with the same name has a different ID and does not
change which table is reported.

The command supports Legacy workspace catalog authority and tables placed under
the configured managed root. On success, stdout holds one JSON document. On
refusal, the exit status is nonzero, stdout is empty and stderr gives the
reason without storage keys from catalog errors.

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

- `separate_storage`: the catalog and the managed root have different storage
  bindings, so holds were not scanned. The command opens the two separately, as
  the API server does, so expect this status from current deployments.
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
