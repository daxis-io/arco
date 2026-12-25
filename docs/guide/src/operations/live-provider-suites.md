# Running the live provider suites with your own credentials

Each storage adapter ships a live conformance suite that runs against a real
bucket or container you provide. The suites are ordinary Rust integration tests
marked `#[ignore]`, so a plain `cargo test` skips them. Each test reads its
configuration from environment variables and fails as soon as a required
variable is missing. No bucket names, accounts or credentials are checked in.

Ordinary CI runs only the deterministic checks that need no credentials. Run
these suites yourself to qualify a provider, a bucket configuration or an
adapter change on your own account.

## Before you start

- Use a dedicated, disposable bucket or container. The suites create,
  overwrite and delete objects under `conformance/<provider>/`.
- Use credentials scoped to that bucket alone, never application or production
  credentials. The suites need object read, write, list and delete there.
- Run one suite per bucket at a time.
- The bucket must support the conditional writes every Arco deployment needs;
  see [Deploying Arco](deploying.md#object-storage-requirements).

Run each test by exact name, so a renamed or missing test fails loudly instead
of passing with zero tests run:

```bash
cargo test --locked -p <package> --test live_conformance -- --ignored --list
cargo test --locked -p <package> --test live_conformance <test_name> -- --ignored --exact --nocapture
```

## What the shared suite checks

The S3, GCS and Azure suites share
`crates/arco-storage-object-store/tests/support/live_conformance.rs`, which
checks:

- create-if-absent, including rejection of a duplicate create with the current
  version;
- compare-and-swap with a matching version, rejection of stale versions, and
  the HEAD-reported version after each write;
- delete followed by recreation with a fresh version, plus full and range reads
  of the recreated object;
- a compare-and-swap against a missing object fails with no current version;
- exactly one winner among concurrent compare-and-swap attempts;
- bounded, ordered pagination with an exclusive cursor (S3 and GCS; on Azure
  the suite requires ordered listing to fail closed as unsupported).

## Amazon S3 and S3-compatible stores

| Variable | Meaning |
|---|---|
| `ARCO_TEST_S3_BUCKET` | Dedicated test bucket |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | Credentials scoped to that bucket |
| `AWS_REGION` | The bucket's region |
| `AWS_ENDPOINT` | Optional endpoint for an S3-compatible store; set `AWS_ALLOW_HTTP=true` only for a local plain-HTTP endpoint |

The adapter reads the standard `AWS_*` variables through the upstream
`object_store` builder.

```bash
cargo test --locked -p arco-storage-s3 --test live_conformance \
  s3_backend_satisfies_storage_conformance -- --ignored --exact --nocapture
```

## Google Cloud Storage

| Variable | Meaning |
|---|---|
| `ARCO_TEST_GCS_BUCKET` | Dedicated test bucket |

The adapter authenticates with Google application default credentials (the
well-known `application_default_credentials.json` file) or, on Google Cloud
compute, the instance metadata server. Grant that identity object access on the
test bucket only.

```bash
cargo test --locked -p arco-storage-gcs --test live_conformance \
  gcs_backend_satisfies_storage_conformance -- --ignored --exact --nocapture
```

## Azure Blob Storage

| Variable | Meaning |
|---|---|
| `ARCO_TEST_AZURE_CONTAINER` | Dedicated test container |
| `AZURE_STORAGE_ACCOUNT_NAME` | Storage account that hosts the container |
| `AZURE_STORAGE_ACCESS_KEY` | Access key for that account |

The adapter reads the standard `AZURE_*` variables through the upstream
`object_store` builder.

```bash
cargo test --locked -p arco-storage-azure --test live_conformance \
  azure_backend_satisfies_storage_conformance -- --ignored --exact --nocapture
```

## Cloudflare R2

### Offline R2 storage preflight

Run the [R2 storage preflight](https://github.com/daxis-io/arco/blob/main/crates/arco-storage-s3/examples/r2_storage_preflight.rs)
with a local JSON file before qualifying an Arco R2 bucket.

```bash
cargo run --locked -p arco-storage-s3 --example r2_storage_preflight -- r2-preflight.json
```

```json
{
  "account_id": "0123456789abcdef0123456789abcdef",
  "jurisdiction": "default",
  "endpoint": "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
  "bucket": "arco-example",
  "region": "auto",
  "path_style": true,
  "validate_certificates": true,
  "proxy_ca_certificate_configured": false,
  "skip_signature": false,
  "s3_express": false,
  "endpoint_override": null,
  "tested_backup": false,
  "no_expiring_lifecycle_rules": false,
  "no_locks_on_mutable_prefixes": false
}
```

Supply the intended deployment's values. Set `jurisdiction` to `default`, `eu`,
`us` or `fedramp` and use the matching HTTPS account origin. Set
`endpoint_override` to `null` if there is no override. Otherwise supply the
effective override, which must resolve to the same account origin. When
inventorying the deployment, check `AWS_ENDPOINT_URL_S3` as well as the general
endpoint setting. The S3-specific override takes precedence, even if blank.
Keep request signing enabled and S3 Express disabled. The adapter's R2
reader profile requires `skip_signature`, `s3_express` and
`proxy_ca_certificate_configured` to be `false`. Set
`proxy_ca_certificate_configured` to `false` only if `AWS_PROXY_CA_CERTIFICATE`
is unset. A blank value counts as set. Supply a JSON boolean and keep
certificate contents out of the file. A proxy without a configured CA is
compatible with this check. The reader check does not inspect
`SSL_CERT_FILE`, `SSL_CERT_DIR`, or CA certificates in the operating system
trust store.
The example reads only the JSON file. It takes no credentials and reads no
provider settings from the environment. See [R2 jurisdictions](https://developers.cloudflare.com/r2/reference/data-location/#jurisdictional-restrictions)
and [bucket name requirements](https://developers.cloudflare.com/r2/buckets/create-buckets/#bucket-level-operations).

The sample is refused until you set each attestation to `true` after checking
its condition.

- Set `tested_backup` after verifying that a backup exists for this bucket and
  testing a restore. R2 lacks object versioning. Ordinary deletes are
  irreversible, so recovery requires a backup. See [R2 S3 API compatibility](https://developers.cloudflare.com/r2/api/s3/api/#bucket-level-operations)
  and [Delete objects](https://developers.cloudflare.com/r2/objects/delete-objects/).
- Set `no_expiring_lifecycle_rules` after verifying that no lifecycle rule
  expires or deletes Arco objects, including immutable data and logs. Check
  bucket-wide rules as well as prefix rules. R2's default seven-day rule for
  incomplete multipart uploads is compatible with this attestation. It aborts
  unfinished uploads, and this adapter writes objects with a single PUT.
  Storage-class transitions alone do not expire objects. See
  [Object lifecycles](https://developers.cloudflare.com/r2/buckets/object-lifecycles/)
  and the [adapter's object write path](https://github.com/daxis-io/arco/blob/main/crates/arco-storage-object-store/src/lib.rs).
- Set `no_locks_on_mutable_prefixes` only if **no bucket lock overlaps any
  Arco root unless the lock's scope holds exclusively create-only keys**.
  Check bucket-wide rules, ancestor prefixes, and rules scoped within each
  root. Include keys Arco may later delete through maintenance or rollback
  even if their normal write path only creates them. If you cannot confirm a
  scope is exclusively create-only, leave the attestation `false`.

The following known mutable families support the root-overlap rule. Apply the
rule to every root in your deployment even when a family is absent from this list.

| Root | Known mutable families |
| --- | --- |
| `tenant={tenant}/workspace={workspace}/` | `control/`, `state/orchestration/`, `snapshots/`, `state/executions/`, `manifests/`, `locks/`, `retention/` |
| Workspace metastore ledger | `ledger/metastore-latest/` watermarks and `ledger/metastore-sequences/` reservations (legacy cleanup) |
| Workspace catalog and Iceberg | `_catalog/idempotency/`, `_catalog/iceberg_pointers/`, `_catalog/iceberg_idempotency/`, `_catalog/iceberg_transactions/`, `{table_location}/metadata/` (rollback) |
| Workspace transactions and Delta | `transactions/`, `delta/coordinator/`, `delta/staging/`, `delta/replay-index/v1/`, `uc/delta_preview/` |
| Workspace orchestration and bootstrap | `run_keys/`, `orchestration/backfills/idempotency/`, `state/anti_entropy/`, `admin/metastore-bootstrap/`, `decision-audit/v1/probes/` |
| `tenant={tenant}/metastore={metastore}/` | Metastore ledger watermarks, sequence reservations (legacy cleanup), bootstrap receipts and audit probes |
| `{managed_prefix}/tenant={tenant}/workspace={workspace}/` | `managed-delta/probes/` |
| Bucket root | Arco keys such as `locks/orchestration.compaction.lock.json` |

See the [storage access contract](../reference/storage-access-contract.md#access-by-component)
for operations by key family and the [Delta replay index implementation](https://github.com/daxis-io/arco/blob/main/crates/arco-catalog/src/delta_replay_index.rs)
for its version-matched writes.

For a blocked compare-and-swap, R2 returns HTTP 409
`ObjectLockedByBucketPolicy`. The client maps 409 to a conflict and the Arco
adapter reports a lost compare-and-swap after reading back the current version.
Callers may report repeated write contention without naming the bucket lock.
This behavior is traced from the adapter code and Cloudflare's documentation.
It has not been reproduced against live R2. See [Bucket locks](https://developers.cloudflare.com/r2/buckets/bucket-locks/)
and [Arco's conditional-write handling](https://github.com/daxis-io/arco/blob/main/crates/arco-storage-object-store/src/lib.rs).

An accepted input prints one JSON receipt with `preflight: "inputs_accepted"`.
The `config_sha256` field identifies the exact JSON file bytes, including
whitespace. Anyone who can guess the file contents can confirm that guess by
hashing them, so the digest provides no concealment. The attestation values
record operator claims, and `qualification` is always `not_run`. Live
qualification uses the suites below.

### Live R2 suites

The R2 tests use the S3 adapter with R2-specific configuration. They reject
inherited `AWS_PROFILE`, `AWS_SESSION_TOKEN`, `AWS_ENDPOINT_URL`,
`AWS_ENDPOINT_URL_S3` and `AWS_DEFAULT_REGION` before any traffic.

| Variable | Meaning |
|---|---|
| `ARCO_TEST_R2_ACCOUNT_ID` | Account ID, 32 lowercase hexadecimal characters |
| `ARCO_TEST_R2_BUCKET` | Dedicated lowercase DNS-style bucket name |
| `AWS_ENDPOINT` | Exactly `https://<ARCO_TEST_R2_ACCOUNT_ID>.r2.cloudflarestorage.com` |
| `AWS_REGION` | `auto` |
| `AWS_EC2_METADATA_DISABLED` | `true` |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | Token scoped to the test bucket |
| `ARCO_TEST_R2_DENIED_BUCKET` | Credential-scope test only: a distinct private bucket the token must not read |
| `ARCO_TEST_R2_SCOPE_ATTESTATION` | Credential-scope test only: a fresh owner-side receipt for the denied bucket's marker; never an S3 credential |

Run the storage conformance suite first:

```bash
cargo test --locked -p arco-storage-s3 --test live_conformance \
  r2_backend_satisfies_storage_conformance -- --ignored --exact --nocapture
```

The native owner tests need the `qualification` feature:

```bash
cargo test --locked -p arco-storage-s3 --features qualification --test live_conformance \
  r2_credentials_are_scoped_to_dedicated_bucket -- --ignored --exact --nocapture
cargo test --locked -p arco-storage-s3 --features qualification --test live_conformance \
  r2_owner_recovers_accepted_writes_and_retained_reads -- --ignored --exact --nocapture
```

`r2_credentials_are_scoped_to_dedicated_bucket` expects a private
`scope-probe.txt` marker in the denied bucket. Its content must match the size
and SHA-256 pinned in the test's `validate_scope_attestation`. Before the run,
read the marker with credentials independent of the S3 token (the receipt's
`source` field names a Wrangler OAuth remote read) and store the receipt, at
most 24 hours old, as `ARCO_TEST_R2_SCOPE_ATTESTATION`. The test then requires
the S3 token's HEAD of the same marker to fail with a typed `PermissionDenied`
before any owner writes. A generic 403 without that receipt does not prove
scope. `r2_owner_recovers_accepted_writes_and_retained_reads` enforces its own
limit of 512 logical storage calls and 32 MiB of submitted bytes before I/O.

The independent API/Flow process proof also has an R2 mode. It builds on the
native packaged profile and runs catalog, task-authentication, frozen-intent,
publication and recovery cases against the R2 bucket:

```bash
python3 crates/arco-flow/tests/independent_process_proof.py --validate-r2
python3 crates/arco-flow/tests/independent_process_proof.py <target-dir>/debug <new-receipt-dir> --r2
```

Build the binaries it starts first; see
[0.3.0 Integration Profile](../reference/integration-profile-030.md).

## After a run

- Keep each run's log. A green run is evidence to review, not a qualification
  verdict.
- Inspect `conformance/<provider>/` afterwards. Keep unexpected leftovers and
  the objects of failed runs for diagnosis; delete only objects that belong to
  a completed run.
- Repeat the run for each candidate revision and after dependency changes.
