# Storage Emulator Fidelity

Arco tests its object-storage adapters in two tiers, the way delta-rs does:

- **Emulator lanes.** The `Storage Emulators` workflow
  (`.github/workflows/storage-emulators.yml`) runs on pull requests against
  emulators started from the root `docker-compose.yml`. It needs no cloud
  account, credential, or secret.
- **Live provider suites.** The ignored `live_conformance` tests of the storage
  crates run the same suites against real, disposable buckets with credentials
  the operator supplies; see `docs/guide/src/operations/live-provider-suites.md`.
  Arco's own credentialed qualification runs are maintained in private
  operations tooling.

An emulator lane is regression coverage, not provider qualification. A
provider counts as qualified only when its live gate passes. An emulator lane
runs only the semantics its emulator implements faithfully. Everything else is
excluded explicitly, with the reason recorded on this page and in the test
that pins it.

## Unity Catalog acceptance

The separate, non-required `Unity Catalog acceptance (MinIO)` job exercises
the production-mode Unity Catalog and Delta proofs in
`unity_catalog_table_read_production`. It discovers ignored cases in the built
binary and runs each eligible case once against a fresh loopback instance of
the same digest-pinned MinIO build as the S3 adapter lane. The two packaged
Logfood helpers exercise synthetic Activity and Usage seeding and scoped
Parquet staging with readback. The full packaged Logfood process scenario
uses the separately pinned `packaged_logfood_launcher.py` driver.
`hosted_delta_reader_retention_minio.py` exercises the R2-profile router and
retention path through a loopback TLS tunnel on Linux. It also checks that
the API refuses the reader retention profile at startup when
`AWS_PROXY_CA_CERTIFICATE` is set. The event-stream performance profile,
legacy Logfood replay, and local governed preview cases are listed as
`NOT RUN` with their fixture requirements.

The job summary lists each result, any `NOT RUN` reason, and the available
evidence. The `uc-minio-acceptance` artifact contains case logs and synthetic
fixture outputs. For the native Delta decoder, both version observations are
required for each proof that uses it. When adding a decoder proof, register its
expected outputs in `REQUIRED_EVIDENCE` in
`scripts/storage-emulators/minio_acceptance.py`; new ignored tests are selected
automatically. This lane does not qualify any cloud provider.

To reproduce from the repository root, use Docker Compose v2, Python 3.12.13,
AWS CLI, and OpenSSL.

```bash
receipt=$(mktemp -d)
python3.12 -m venv "$receipt/reader"
"$receipt/reader/bin/python" -m pip install --only-binary=:all: --no-deps \
  -r scripts/storage-emulators/delta-reader-requirements.txt
"$receipt/reader/bin/python" -m pip check
cargo test --locked -p arco-api --features aws,test-utils \
  --test unity_catalog_table_read_production --no-run --message-format=json-render-diagnostics \
  > "$receipt/build.jsonl"
"$receipt/reader/bin/python" scripts/storage-emulators/minio_acceptance.py \
  "$receipt/build.jsonl" "$receipt/cases"
```

## Governed Delta range reads on an R2 emulation

The `Governed Delta range (R2 emulation)` job runs the `r2_governed_range`
cases of `unity_catalog_table_read_production`. An external delta-rs and
DataFusion engine reads one exact Delta version through the
`delta-preview/{table}/prepare` and `/objects` routes. Arco's S3 adapter runs
in its R2 mode.

**This is an emulation, not R2.** `scripts/storage-emulators/r2_governed_range.py`
puts a TLS origin with a synthetic R2 account hostname in front of the pinned
MinIO image. A pass qualifies no provider. The origin changes only these
behaviours:

| Behaviour | Source | Emulated as |
|-----------|--------|-------------|
| PUT returns a version ID that HEAD omits | Live R2 campaign, `docs/runbooks/provider-qualification-030.md` | A new opaque ID for each upload |
| No object versioning | `GetBucketVersioning` is listed as unimplemented in the [S3 compatibility table](https://developers.cloudflare.com/r2/api/s3/api/) | Version-addressed requests return 501 |
| Whether a full GET and a ranged GET return a version ID | Not documented | Both omit it: `get-omits-version`. Both return it: `get-returns-version`. Only one does: `only-full-get-returns-version` and `only-range-get-returns-version` |
| Whether `If-Match` applies to a ranged GET | Both headers are listed for `GetObject`; the combination is not documented | Enforced, except in profile `range-ignores-if-match` |

The positive cases in both R2 harnesses require Linux. The harnesses append
their loopback certificate to the default CA bundle and set `SSL_CERT_FILE`
for the child test process. The locked TLS verifier reads that variable on
Linux. On macOS it uses system trust and ignores the variable. The reader
authority check does not inspect this process trust store. If Arco later
refuses proxies trusted through that store, the harnesses will need another
route.

`prepare` takes each object's identity from a full GET, and every range
compares the ETag, size and version ID in its own response with it. HEAD and
LIST are not used, so the ID they omit does not matter. A changed object is
denied even if the store ignores `If-Match`.

**Open live qualification question.** Ranges work only if full and ranged GETs
agree about the version ID header. If R2 sends it on just one of them,
preparation succeeds and every range is denied with
`delta_read_object_identity_mismatch`. That is safe but unusable, and it would
need an R2-specific change. The two `only-` profiles check the denial. Only a
live R2 run can show which behaviour applies.

**Content identity.** A preparation binds authorized content, not one upload of
it. Changed bytes are always denied, including changes that keep the size. A
re-upload of identical bytes is content-equivalent: it is served when GET
returns no version ID, and denied when GET returns one. `prepare` checks the
SHA-256 of each object. A range cannot, so on that path content identity rests
on the provider's ETag.

**Denials.** While a denied or revoked principal calls the routes, the test
compares every storage request with an exact list of control-plane reads that
the authorization decision needs. The origin logs a request when it arrives, so
a transport fault cannot hide one. Any other request fails the case and is
reported by method and key.

**Published evidence.** The job prints and uploads one JSON receipt per case,
built from named fields: result, storage requests, audit fields and the
governed read. Each receipt is scanned for the fixture credentials, tokens and
signatures first. Raw output from the test, Docker and MinIO stays in a private
temporary directory and is deleted.

### Catalog table lifecycle on the same emulation

The same job, origin and receipts also run the `r2_catalog_lifecycle` cases on
every profile. They use the Legacy catalog authority:

| Case | Checks |
|------|--------|
| `keyed_create_replays_one_table_and_refuses_a_changed_body` | A keyed create replays one table ID, also on a new server. A changed body gets 409. A create held after its durable key claim meets duplicates with the same key and with another key, and one table results |
| `update_drop_and_grant_bind_the_authorized_table_id` | An update, drop or grant for an old table ID never reaches the table that now has its name. A principal with MANAGE on the old ID only is refused on the new table, also while both tables are registered and that grant is effective |
| `interrupted_registration_and_retirement_recover_once_after_a_restart` | A registration, SELECT grant or retirement cut off at a durable step ends as one ledger event. An interrupted grant event is recovered under its own ID |
| `managed_commits_are_fenced_by_etag_and_lost_responses_are_recovered` | A stale commit loses with 412 on `If-Match`. A commit whose response is lost is recovered under its key, with one log write |
| `retirement_evidence_with_hold_records_copied_to_a_co_located_store_deletes_nothing` | Collecting retirement evidence only reads, and reports that it has no deletion authority. The active hold is a copy of a real hold's records in a co-located store |
| `full_request_log_has_no_version_request_and_only_allowed_deletes` | The full log of a managed table's lifecycle |
| `audit_evidence_covers_allow_deny_create_and_drop_without_secrets` | Audit events for allow and deny, and catalog events for create and drop |

A crash is a cut at the origin just before or after one exact PUT lands. The
case then drops the client and opens new backends and servers.

**Every lifecycle case checks its full request log**, and the driver checks it
again after the test process ends. A version-addressed request fails the case.
So does a delete outside the commented list in `r2_governed_range.py`, which
holds one entry: the temporary object of the managed storage probe.

**Not covered.**

- Physical deletion of table data, root reuse, drop and drain policy, and the
  ADR-045 cutover. An ordinary delete on R2 is permanent, because there is no
  older version to restore.
- Observing a reader hold in the layout the server deploys. The managed root has
  a prefix and the catalog store has none, so evidence reports `SeparateStorage`
  on every provider, not only on R2. That is a limit of the evidence, not a
  permission: every report also says that it has no deletion authority. The case
  sees an active hold only in records that it copied into a co-located store.
- An audit event for a refused table create or drop. On every provider, the
  routes return 403 and emit no deny event. The deny evidence here comes from a
  refused table read and a rejected token.

To reproduce, build `build.jsonl` as in the previous section, then:

```bash
cargo build --locked --manifest-path experiments/governed-delta-datafusion/Cargo.toml
python3.12 scripts/storage-emulators/r2_governed_range.py "$receipt/build.jsonl" \
  experiments/governed-delta-datafusion/target/debug/governed-delta-datafusion "$receipt/r2"
```

## Semantics Arco relies on

Arco's state kernel publishes authority heads with conditional writes and
pages through prefixes with exclusive cursors. The shared suite in
`crates/arco-storage-object-store/tests/support/live_conformance.rs` asserts
each of these semantics through the adapter:

| # | Semantic | Request the adapter sends |
|---|----------|---------------------------|
| 1 | Create-if-absent wins on a new key | S3 and Azure: `If-None-Match: *`. GCS: `x-goog-if-generation-match: 0` |
| 2 | Create-if-absent loses on an existing key, and the loser learns the current version | As in 1 |
| 3 | Replace with the current version wins and yields a new version | S3 and Azure: `If-Match: <etag>`. GCS: `x-goog-if-generation-match: <generation>` |
| 4 | Replace with a stale or foreign version loses, and the winner stays visible | As in 3 |
| 5 | Replace of a missing object loses and creates nothing | As in 3 |
| 6 | Delete, then create-if-absent, yields a fresh version | As in 1 |
| 7 | Two concurrent replaces with the same version: exactly one wins | As in 3 |
| 8 | Bounded ordered listing: lexicographic order, an exclusive `start-after` cursor, and pages within the limit | S3: `ListObjectsV2` with `start-after`. GCS: XML `list-type=2` with `start-after`. Azure: not used |

The vendored object_store clients send no `max-keys` on these listings. The
adapter bounds each page itself, by taking at most `limit` entries from the
listing stream and validating order and cursor exclusivity, so page size is an
adapter property rather than an emulator one.

The adapter reports a losing create (409 or 412) or a losing replace (412,
or 404 for a missing object) as a typed precondition loss, so the result rows
below record the observed status only as evidence. Two provider adapters add
a rule:

- **S3** also reports a replace answered with 409 as a loss, because S3 can
  answer concurrent `If-Match` writes with `409 ConditionalRequestConflict`.
  S3 may refuse every writer that way, and a writer refused while the winning
  write is still in flight can read back the old version. On a real bucket,
  semantic 7 can therefore end with no winner, or with a loser that reads
  back the version it sent. The shared suite still expects exactly one
  winner whose version the loser reads back, so a live S3 run can fail
  semantic 7 on such a race.
- **GCS** reports a replace whose token holds no valid generation as a loss
  without sending it, because no object can match that token.

Azure and GCS answer a lost replace with 412. A 409 on a replace through
their adapters stays a storage error that keeps the provider's error code,
because Azure sends it when the blob refuses writes, for example under a
lease or an immutability policy.

What each lane exercises through the adapter:

- **S3 and Azure** run the shared `assert_storage_conformance`, which covers
  semantics 1 to 7 with `If-None-Match: *` and `If-Match` requests.
- **S3** also runs `assert_bounded_list_conformance` for semantic 8.
- **Azure** never relies on semantic 8. The Azure adapter disables bounded
  ordered listing, and its conformance test asserts that `list_page` fails
  closed as unsupported.

## Fidelity table

Results come from a spike on 2026-11-29 that sent raw HTTP requests to each
emulator with the wire forms above. The pinned images were then run through
the conformance tests named in the evidence column, and the emulator lane
re-runs those tests on every relevant pull request.

| Emulator (image) | Semantics | Result | Evidence |
|------------------|-----------|--------|----------|
| Silo RELEASE.2026-08-04T00-00-00Z, a community MinIO fork (`pgsty/minio`, pinned by digest) | 1 to 8 | Pass | Lane `s3` runs `s3_backend_satisfies_storage_conformance`. Spike: new key 200, existing key 412, matching `If-Match` 200, stale `If-Match` 412, `If-Match` on a missing key 404 with nothing created, `start-after` exclusive and ordered. |
| Azurite 3.38.0 (`mcr.microsoft.com/azure-storage/azurite`, pinned by digest) | 1 to 7 | Pass | Lane `azure` runs `azure_backend_satisfies_storage_conformance`. Spike: new blob 201, existing blob 409, matching `If-Match` 201, stale `If-Match` 412, `If-Match` on a missing blob 412 with nothing created. |
| Azurite 3.38.0 | 8 | Not applicable | The adapter disables bounded listing; the same test asserts `list_page` fails closed. |
| fake-gcs-server 1.56.1 (`fsouza/fake-gcs-server`, pinned by digest) | 1 to 7 | **Fail, excluded** | fake-gcs-server routes an XML API object `PUT /<bucket>/<object>` to its JSON upload handler, which answers `400 invalid uploadType` (`fakestorage/upload.go`, `insertObject`). The object_store 0.11 GCS client writes only through that XML API, so no conditional write reaches a precondition check. Generation preconditions do work on the JSON API (`uploadType=media&ifGenerationMatch=`: 200, then 412), but the adapter does not use it. Pinned by `gcs_backend_reads_fake_gcs_objects_and_pins_known_gaps`. |
| fake-gcs-server 1.56.1 | 8 | **Fail, excluded** | `xmlListObjects` ignores `start-after` and `continuation-token` and returns every object under the prefix (`fakestorage/object.go`). It also ignores `max-keys`, which the adapter never sends. The adapter's ordered-page validation rejects the non-exclusive page, and the same test asserts that exact error. |
| fake-gcs-server 1.56.1 | Endpoint override, unauthenticated access, `head`, `get`, `get_range`, unbounded `list`, and a replace whose token holds no valid generation | Pass | Lane `gcs` runs `gcs_backend_reads_fake_gcs_objects_and_pins_known_gaps` against an object seeded from `scripts/storage-emulators/fake-gcs-data`. The adapter answers that replace from `head` and sends no write, so it does not meet the upload gap. |

### Candidates not used

| Candidate | Why not |
|-----------|---------|
| Upstream MinIO community images | Upstream no longer publishes them. A source build of upstream RELEASE.2025-10-15T17-29-55Z passed every S3 probe in the spike, so the semantics are upstream behavior, not fork behavior. |
| Bitnami's frozen MinIO 2025-07-23 build (`bitnamilegacy/minio`) | Fails semantic 5: `If-Match` on a missing key returns 200 and creates the object, and `s3_backend_satisfies_storage_conformance` fails at its missing-object assertion. |
| LocalStack | Its current images require an auth token, which a lane with no secrets cannot supply. |

### What no emulator lane covers

- **GCS conditional writes and bounded listing.** Only the live GCS suite
  against a real bucket covers them.
- **GCS signed URLs.** The emulator key disables OAuth, so there is no
  signing identity.
- **Provider identity and authorization.** This includes IAM, bucket
  policies, credential scoping, and R2 specifics, which belong to the live
  provider suites, including the R2 tests.
- **Lost responses after an accepted conditional write.** Loopback unit tests
  in the provider crates cover this, for example
  `safe_get_retries_but_ambiguous_conditional_put_is_attempted_once`.
- **409 responses to `If-Match` writes.** The emulator lanes do not
  reproduce S3's `409 ConditionalRequestConflict` or Azure's 409 for a blob
  that refuses writes. Loopback unit tests in the provider crates cover how
  the adapters treat them:
  `conflicting_if_match_put_is_a_typed_loser_with_the_head_version` and
  `blob_state_conflicts_on_if_match_puts_stay_storage_errors`.
- **Production latency, throughput, throttling, and multi-region behavior.**

## Emulator configuration

The adapters read their standard provider environment, so the lanes and a
real bucket use the same code path:

- **S3:** `AWS_ENDPOINT`, `AWS_ALLOW_HTTP=true`, static `AWS_ACCESS_KEY_ID`
  and `AWS_SECRET_ACCESS_KEY`, and `AWS_REGION`.
- **Azure:** `AZURE_STORAGE_USE_EMULATOR=true`, which selects Azurite's
  well-known development account and `http://127.0.0.1:10000`. Set
  `AZURITE_BLOB_STORAGE_URL` to use another endpoint.
- **GCS:** `GOOGLE_SERVICE_ACCOUNT_KEY` holding a key whose JSON sets
  `gcs_base_url` to the emulator and `disable_oauth` to `true`, plus
  `ARCO_GCS_USE_ENV_CONFIG=true`. Without that opt-in, the adapter reads no
  `GOOGLE_*` variable and keeps the upstream defaults, so production
  credential precedence is unchanged. With it, the adapter reads `GOOGLE_*`
  variables as the upstream builder does, with these restrictions:
  - The key must be a JSON object. A key file is read once, and its bytes go
    to every client.
  - Unauthenticated access (`disable_oauth`), `GOOGLE_ALLOW_INVALID_CERTIFICATES`,
    and plain HTTP are refused unless `gcs_base_url` names a host outside
    `googleapis.com`.
  - `gcs_base_url` is parsed with the HTTP client's URL parser, and it must
    keep its meaning when the client appends `/<bucket>/<object>` to it. That
    rules out control characters, surrounding whitespace, userinfo, a query
    or fragment, an invalid port, and any spelling that differs from the
    parser's canonical form other than host letter case. One trailing `/` is
    accepted and removed. For the production check, one trailing root dot on
    the host is ignored.

  The unit tests in `crates/arco-storage-gcs/src/lib.rs` cover the default,
  the opt-in mapping, and each rejection.

`CONTRIBUTING.md` lists the exact commands.

## Changing an emulator

1. Change the image tag and digest in `docker-compose.yml`.
2. Run the affected lane locally, using the commands in `CONTRIBUTING.md`.
3. Re-check this table. A semantic that starts failing is excluded only with
   a reason recorded here and in the test that pins it. Never relax the
   shared suite to make an emulator pass.
4. `gcs_backend_reads_fake_gcs_objects_and_pins_known_gaps` matches each known
   gap by its exact failure. The upload must fail with `400 invalid
   uploadType`, and the listing must fail with the adapter's non-exclusive-path
   error. If it fails because a gap closed, or because the failure changed,
   re-probe fake-gcs-server for semantics 1 to 8. Run
   `gcs_backend_satisfies_storage_conformance` in the GCS lane in place of the
   pin only after both gaps have closed, because that test asserts conditional
   writes and bounded listing together. While only one gap is closed, run the
   matching shared assertion for it and keep pinning the other. Update this
   page either way. Do not loosen the pin to match a new failure without that
   re-probe.
