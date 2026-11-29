# Storage Emulator Fidelity

Arco tests its object-storage adapters in two tiers, the way delta-rs does:

- **Emulator lanes.** The `Storage Emulators` workflow
  (`.github/workflows/storage-emulators.yml`) runs on pull requests against
  emulators started from the root `docker-compose.yml`. It needs no cloud
  account, credential, or secret.
- **Live-provider gates.** `s3-conformance.yml`, `azure-conformance.yml`,
  `adr-034-gcs-conformance.yml`, and `r2-provider-qualification.yml` run the
  same suites against real, disposable buckets.

An emulator lane is regression coverage, not provider qualification. A
provider counts as qualified only when its live gate passes. An emulator lane
runs only the semantics its emulator implements faithfully. Everything else is
excluded explicitly, with the reason recorded on this page and in the test
that pins it.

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
| 8 | Bounded ordered listing: lexicographic order, an exclusive `start-after` cursor, and pages within the limit | S3: `ListObjectsV2` with `start-after` and `max-keys`. GCS: XML `list-type=2` with `start-after` and `max-keys`. Azure: not used |

The adapter reports a losing create (409 or 412) or a losing replace (412,
or 404 for a missing object) as a typed precondition loss, so the result rows
below record the observed status only as evidence. `assert_storage_conformance` covers semantics 1 to 7.
`assert_bounded_list_conformance` covers semantic 8. Azure never relies on
semantic 8: the Azure adapter disables bounded ordered listing, and its
conformance test asserts that `list_page` fails closed.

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
| fake-gcs-server 1.56.1 | 8 | **Fail, excluded** | `xmlListObjects` ignores `start-after`, `max-keys`, and `continuation-token` and returns every object under the prefix (`fakestorage/object.go`). The adapter's ordered-page validation rejects the non-exclusive page, and the same test asserts that it fails closed. |
| fake-gcs-server 1.56.1 | Endpoint override, unauthenticated access, `head`, `get`, `get_range`, unbounded `list` | Pass | Lane `gcs` runs `gcs_backend_reads_fake_gcs_objects_and_pins_known_gaps` against an object seeded from `scripts/storage-emulators/fake-gcs-data`. |

### Candidates not used

| Candidate | Why not |
|-----------|---------|
| Upstream MinIO community images | Upstream no longer publishes them. A source build of upstream RELEASE.2025-10-15T17-29-55Z passed every S3 probe in the spike, so the semantics are upstream behavior, not fork behavior. |
| Bitnami's frozen MinIO 2025-07-23 build (`bitnamilegacy/minio`) | Fails semantic 5: `If-Match` on a missing key returns 200 and creates the object, and `s3_backend_satisfies_storage_conformance` fails at its missing-object assertion. |
| LocalStack | Its current images require an auth token, which a lane with no secrets cannot supply. |

### What no emulator lane covers

- **GCS conditional writes and bounded listing.** Only `adr-034-gcs-conformance.yml`
  against a real bucket covers them.
- **GCS signed URLs.** The emulator key disables OAuth, so there is no
  signing identity.
- **Provider identity and authorization.** This includes IAM, bucket
  policies, credential scoping, and R2 specifics, which belong to the live
  gates and to `r2-provider-qualification.yml`.
- **Lost responses after an accepted conditional write.** Loopback unit tests
  in the provider crates cover this, for example
  `safe_get_retries_but_ambiguous_conditional_put_is_attempted_once`.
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
  `gcs_base_url` to the emulator and `disable_oauth` to `true`. The adapter
  reads `GOOGLE_*` variables as the upstream builder does. With none set, it
  keeps the upstream defaults. The unit tests in
  `crates/arco-storage-gcs/src/lib.rs` cover that mapping.

`CONTRIBUTING.md` lists the exact commands.

## Changing an emulator

1. Change the image tag and digest in `docker-compose.yml`.
2. Run the affected lane locally, using the commands in `CONTRIBUTING.md`.
3. Re-check this table. A semantic that starts failing is excluded only with
   a reason recorded here and in the test that pins it. Never relax the
   shared suite to make an emulator pass.
4. If `gcs_backend_reads_fake_gcs_objects_and_pins_known_gaps` fails because
   a known gap closed, verify the new behavior. Then run
   `gcs_backend_satisfies_storage_conformance` in the GCS lane in place of
   the pin, and update this page.
