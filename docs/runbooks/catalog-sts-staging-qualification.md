# UC table READ STS staging qualification

Use this offline preflight for the opt-in [UC AWS S3 table READ
binding](../guide/src/reference/credential-vending-security.md#uc-aws-s3-table-read).
A passing preflight records that the supplied inputs agree with an existing
operator authorization. The preflight CLI has only the offline `preflight`
command. A separate direct S3 reader can exercise the approved fixture version
when the operator authorizes a live run. The catalog-selected version gate
remains unqualified.

## Preflight inputs

Obtain an existing operator approval for this exact staging run through the
operator's authorization process. The operator supplies the approval JSON and
its SHA-256 through a trusted review channel. The preflight checks the approval
digest and expiry. The trusted channel establishes who approved it and whether that
approval is still in force. A locally authored approval document or a digest
calculated from an unreviewed file cannot establish authorization.

Supply the following JSON files as local inputs. Keep the files and operational
identifiers in the operator environment. Exclude runtime secrets, credentials,
response bodies, and the full server configuration.

| Input | Fields |
| --- | --- |
| Approval | `schema_version: 1`, `authorized_action: "catalog_sts_staging_qualification"`, `authorization_id` (non-nil UUID referencing the existing approval), `expires_at` (UTC timestamp), `target` (shape below), `approved_reader_role_arn` (exact existing IAM role), and `fixture` (shape below) |
| Approval `fixture` | `table_id` (reserved external table UUID), `bucket`, `sibling_url`, `expected_delta_version` (non-negative integer), `expected_row_count` (positive integer), and `expected_total_amount` (signed integer) |
| Approval `target` and separate observed target | `environment: "staging"`, `origin` (canonical HTTPS origin with an optional root slash, matching exactly across both inputs), `deployment_id` (exact deployment or coherent replica set identity), `source_commit` (40 lowercase hex characters), `artifact_sha256`, `effective_config_sha256`, and `binding_sha256` (64 lowercase hex characters each) |
| Binding | Exact bytes of the effective `unity_catalog.s3_table_read` JSON reviewed by the operator, including tenant, workspace, table UUID, URL, governance IDs, approved reader role, region and TTL. For env-based configuration use the exact `ARCO_UC_S3_TABLE_READ_BINDING` bytes. For other configuration sources agree on one exact JSON export of the effective binding. |

Record the observed target independently from the approval using existing
deployment provenance and effective configuration evidence. Use the observed
target and binding export for the same staging API replicas that would
receive the request. For `effective_config_sha256`, use the digest from the
existing operator evidence for the full effective configuration. The preflight
compares that digest and the other deployment pins and hashes the supplied
binding bytes itself. It makes no observation of the deployment or AWS role.

This gate reserves the following sibling directories under the same fixture
UUID in the approved bucket. The table binding must point exactly at the
`table/` directory, and the sibling URL must point exactly at
`table-sibling/`. Use exclusive synthetic data under both paths. Reserve a
known existing object in the sibling and a disposable, initially absent write
probe key in the table directory.

```text
s3://<bucket>/arco-qualification/catalog-sts/<table_id>/table/
s3://<bucket>/arco-qualification/catalog-sts/<table_id>/table-sibling/
```

```sh
cargo shared run --locked --offline -p arco-uc --example catalog_sts_preflight -- \
    preflight "$APPROVAL_JSON" "$APPROVED_SHA256" "$OBSERVED_TARGET_JSON" "$BINDING_JSON"
```

On success the CLI writes one JSON preflight receipt with the exact input
digests, admitted READ inputs, expected fixture result, and `not_run` for every live step. Failed
checks exit nonzero with a fixed error code and produce no receipt. The
DataFusion proof and API Head Qualifications CI jobs run the fixture tests offline
on the exact PR head. Run them independently with
`cargo shared test --locked --offline -p arco-uc --example catalog_sts_preflight`.

## Run the operator-selected direct S3 read

Build both executables from the same reviewed checkout. Resolve their output
paths using Cargo metadata for each manifest and build environment.

```sh
cargo shared build --locked -p arco-uc --example catalog_sts_preflight
cargo shared build --locked --manifest-path experiments/governed-delta-datafusion/Cargo.toml \
    --features direct-s3 --bin catalog-direct-s3
```

Run from the authorized operator environment with a synchronized UTC clock
and core dumps disabled. The orchestrator opens a private stdin pipe, writes
only the authorized Arco bearer token followed by EOF, and captures stdout
and stderr. Supply only the following non-secret arguments.

```sh
"$DIRECT_READER_BIN" run "$PREFLIGHT_BIN" \
    "$APPROVAL_JSON" "$APPROVED_SHA256" "$OBSERVED_TARGET_JSON" "$BINDING_JSON"
```

Use the independently received `APPROVED_SHA256`. The reader invokes that
checkout's trusted preflight executable before reading stdin. It takes the UC
origin, scope, table ID, canonical S3 URL, region and fixture expectation from
the resulting admission. It checks the canonical origin before reading the
bearer token. Keep both executables and the admission inputs in the operator's
trusted environment.

The reader sends one authenticated UC READ within the remaining approval
window, including response body collection. It requires the echoed request ID,
`Cache-Control: no-store`, the exact admitted URL, and a complete, unexpired
900-second-or-shorter STS session. It uses that static session through an
explicit regional AWS S3 client with proxy, redirect, endpoint overrides,
refresh and ambient credential lookup excluded. The reader stops at the
earlier of approval and session expiry. It verifies the fixture aggregate,
a `DeltaScanExec`, successful S3 log LIST and GET, and a successful Parquet
GET initiated during physical execution. Use a synthetic Delta fixture with
relative Parquet paths and a signed 64-bit integer `amount` column.
Use a fixture with a valid `_delta_log/_last_checkpoint` hint if S3 returns
403 for the missing hint under the scoped session. The reader preserves
provider authorization failures.

Success writes one JSON receipt with `outcome:
operator_selected_direct_s3_read_passed` and
`arco_authoritative_pin_gate: unqualified`. The version comes from the
operator-approved fixture expectation. UC READ issues URL-scoped credentials
and supplies no committed version. The STS policy scopes S3 keys and prefixes.
Arco's current managed preview and configured-workspace coordinator provide
no authoritative committed version for this external S3 URL. Failures return
a nonzero exit and a fixed reason on stderr.

The pull-request proof job uses repository read permission. It checks the
actual preflight subprocess handoff, the serialized Arco READ contract over
loopback TLS, and the pinned SQL path with an in-process S3 HTTP service.
The tests use synthetic credentials and the TLS fixture resolves its hostname
only to loopback.

## Live evidence required for a subsequent authorized run

Before starting, verify the existing authorization is current and covers all the
probes and fixture-only grant and binding transitions below. Confirm the role,
its trust and applicable resource policies, the fixture reservations, and the
actual staging target across the serving replicas. Capture the exact effective
state before and after each authorized transition. A passing preflight supplies
none of that live evidence.

The direct reader covers the provider and execution portion for the
operator-selected version. The table below retains the separate
catalog-selected version requirement. The reader leaves sibling GET and LIST,
write denial, provider rejection after expiry, renewal after revoke or rebind,
and audit correlation to the authorized staging qualification.

| Receipt step | Required observations |
| --- | --- |
| `catalog_selected_delta_datafusion_read` | Record the catalog table ID, selected version and opaque Arco request ID. Require the version to equal the approved fixture version. Use the session from the exact authenticated table READ request, confirm its bound URL, expiry and `Cache-Control: no-store`, then run `SELECT COUNT(*) AS row_count, SUM(amount) AS total_amount FROM fixture` via the delta-rs DataFusion provider. Confirm the expected aggregate and a Delta scan that actually lists log entries and reads the fixture data files. |
| `sibling_get_denied` | With the same still-valid session, GET a known-existing sibling object and require S3 access denial. Establish the object exists independently. |
| `sibling_list_denied` | With the same still-valid session, require S3 access denial for listing the slash-terminated sibling prefix. Also check its parent. An empty listing does not establish denial. |
| `write_denied` | With the same still-valid session, require S3 access denial for PUT at the reserved initially absent probe key inside the table prefix. Verify the key is still absent with independent authorized visibility. |
| `expired_session_denied` | Record the advertised STS expiry and probe time, then require S3 to reject the original session as expired on a previously successful table read. Use a synchronized clock and avoid SDK refresh or fallback credentials. |
| `renewal_after_revoke_denied` | After the fixture SELECT revocation is effective, submit a fresh authenticated READ request for the original table and require a denial attributable to that revocation and no session. Existing sessions retain their original expiry. |
| `renewal_after_rebind_denied` | With SELECT independently restored and the fixture binding moved through the approved staging procedure, submit a fresh READ for the old binding. Require no session for the old binding. Record whether the response is a scope denial or a decision-only response, and the exact effective rebind across the serving replicas. |
| `correlated_secret_free_audit` | Join the successful READ's request ID, table, hashed principal and tenant/workspace to the durable mint attempt, its linked outcome by attempt ID, and the response-prepared event. Join each renewal to its own request ID and decision and verify it minted no new session. A missing outcome is unknown. Response-prepared establishes server-side preparation. The caller's successful read is the delivery evidence. |

Retain only allowlisted fields such as opaque request and audit IDs, the
deployment and binding digests, version, expected aggregate, timestamps,
operation, status and bounded reason codes. Keep all vended credential fields
in memory, including the access key ID. Do not print or persist them, raw
provider errors, signed URLs, or HTTP request/response dumps. Record unsupported
or missing evidence as unqualified, and never convert a timeout or unrelated
error into a passing denial.
