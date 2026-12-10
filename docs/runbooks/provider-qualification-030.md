# Arco 0.3.0 provider qualification

Arco qualifies each storage provider with Arco's adapter, source revision, lockfile, and
conformance scenarios. Another project's cloud CI is useful as an organization example,
but its result cannot qualify Arco. The deterministic profile proves adapter behavior without
cloud credentials; only a credentialed run of the live suites against the real provider can
produce provider evidence.

## Current status

| Profile | Status | Evidence |
|---|---|---|
| Deterministic S3-compatible adapter | Runnable in ordinary CI | Local HTTP fault probe plus object-store CAS, range, and paging tests |
| Cloudflare R2 | Passed for v0.3.0 on `7eb60dcf`; later commits are unqualified until an owner-reviewed campaign passes on the exact release commit | [v0.3.0 campaign](https://github.com/daxis-io/arco/actions/runs/40127320254), owner-reviewed for the release, covering storage, credential scope, owner recovery and all 13 native API/Flow cases; the earlier [native campaign](https://github.com/daxis-io/arco/actions/runs/39173326683) on `e9181eb1` covered the same scope |
| Amazon S3 | Separate live suite | `s3_backend_satisfies_storage_conformance` in `crates/arco-storage-s3/tests/live_conformance.rs`; its result does not qualify R2 |
| GCS and Azure | Separate live suites | The `live_conformance` suites of `arco-storage-gcs` and `arco-storage-azure`; their results do not qualify R2 |

Cloudflare documents R2's S3 endpoint as
`https://<ACCOUNT_ID>.r2.cloudflarestorage.com`, its S3 region as `auto`, and support for
`HeadObject`, ranged `GetObject`, conditional `PutObject`, and `ListObjectsV2`. Arco probes
those operations through its existing `S3StorageBackend`; it does not assume AWS STS, IAM,
bucket-owner headers, object versioning, or any other AWS-only behavior. See the current
[R2 S3 API compatibility matrix](https://developers.cloudflare.com/r2/api/s3/api/).

The [first executed live attempt](https://github.com/daxis-io/arco/actions/runs/38072060598/attempts/2)
on `e29d0ed4` failed duplicate-create version consistency. The
[diagnostic campaign](https://github.com/daxis-io/arco/actions/runs/38336557074) confirmed that
R2 rejected the duplicate, returning the same ETag from HEAD but omitting PUT's internal
version ID. The R2 endpoint profile now consistently encodes ETag-only version tokens for
PUT, HEAD and listing, retaining the existing JSON shape and legacy CAS token decoding.
AWS, GCS and Azure retain their existing version identities. These are current-object ETag
preconditions; identical-content replacement does not establish a new generation identity.
Failed receipts and their objects remain retained. The corrected limited storage conformance
passed at `869eadc8`, but that receipt is not the native integration campaign described below.

The [native campaign](https://github.com/daxis-io/arco/actions/runs/39173326683) on
`e9181eb16a3d725de457ce3b03f199c891c22da5` passed and was owner-reviewed on
2026-10-18. The independent denial-control object was unchanged before and after
the run, and the scoped S3 credential received typed `PermissionDenied` before
native writes. Owner recovery used 212 logical calls and 23,627 submitted bytes
within its 512-call/32 MiB limits. All 13 native process cases passed. Both attempts
of the [earlier scope-failing campaign](https://github.com/daxis-io/arco/actions/runs/38500363914)
remain retained; updated bucket-scoped credentials resolved that failure without
changing the guard. The certificate dependency changes in the security follow-up
required a new campaign, which [passed](https://github.com/daxis-io/arco/actions/runs/40127320254)
on the v0.3.0 tag commit `7eb60dcf1e8a3f3906b238d45ea66cf436ffd93b` and was owner-reviewed
for the release with the same storage, scope, owner-recovery and 13-case native coverage.
Neither receipt qualifies later binaries.

Changes merged after v0.3.0 are unqualified on R2. They update `Cargo.lock` (#463, #466),
replace the HEAD-then-GET range read in the shared object-store adapter that the R2 profile
uses with a single ranged GET (#463), and change native Delta authorization and coordinator
roots (#469, #470). A release that claims the R2 profile needs a new owner-reviewed campaign
on its exact commit; `RELEASE.md` lists the release gates.

## Test profiles

The deterministic profile runs in ordinary CI as part of the workspace test suite. It validates
R2 configuration admission (the `r2_configuration_*` tests in
`crates/arco-storage-s3/tests/live_conformance.rs`) and R2 PUT/HEAD identity, proves safe-read
retry and single-attempt ambiguous conditional writes against a local HTTP fixture
(`cargo test -p arco-storage-s3 --lib`), runs the shared adapter contract
(`cargo test -p arco-storage-object-store --test adapter_contract`), and exercises the native
owner-recovery harness without credentials
(`cargo test -p arco-storage-s3 --features qualification --test live_conformance`). No provider
claim follows from the deterministic profile.

The live R2 profile runs the ignored R2 tests and the R2 mode of the independent process proof
against an operator-supplied disposable bucket.
[Running the live provider suites](../guide/src/operations/live-provider-suites.md) lists the
commands and configuration. In order:

1. `r2_backend_satisfies_storage_conformance` runs the shared storage conformance suite.
2. `r2_credentials_are_scoped_to_dedicated_bucket` verifies the credential's typed 403
   (`PermissionDenied`) response for a private marker in the denied-control bucket, before any
   owner/process writes to the write bucket.
3. `r2_owner_recovers_accepted_writes_and_retained_reads` exercises accepted-CAS response loss
   at the client boundary, fresh caches and a retained reader.
4. `crates/arco-flow/tests/independent_process_proof.py --r2` runs the native API/Flow profile's
   catalog, task-authentication, frozen-intent, publication and recovery cases against R2.

A green live run remains evidence pending review until its logs and leftovers are reconciled,
and each later candidate needs its own run. The owner-recovery scenario independently enforces
512 logical storage calls and 32 MiB submitted bytes before I/O; stop a run if account-side
controls cannot bound it independently. Passing only the limited storage probe does not pass
the native gates. The credentialed CI lanes that run these tests for Arco's own qualification
campaigns, and their campaign procedure, are maintained in the private operations repository
(daxis-io/arco-ops).

The reviewed campaigns on `e9181eb1` and the v0.3.0 tag commit `7eb60dcf` have the following
results; repeat them on the exact commit of each release that claims the R2 profile:

| Gate | Owner-reviewed status on `e9181eb1` and `7eb60dcf` |
|---|---|
| Native accepted-CAS response loss, fresh caches and retained-reader recovery | Passed; client-boundary response loss only |
| Authorization and credential-scope enforcement | Passed; fresh owner attestation plus typed denied-bucket response |
| Native catalog, Flow, task-authentication, frozen-intent and publication recovery | Passed; all 13 process cases |

## Limits

The live storage probe covers the operations the Arco adapter exposes: object HEAD/current
get/range, conditional put, delete, and ordered bounded list. It does not certify immutable
historical version-addressed reads, multipart uploads, temporary credentials, AWS IAM/STS parity,
retention or GC behavior, lifecycle rules, public buckets, CORS, object locking, throughput,
latency, durability, or soak behavior. The native process qualifies only its issued HTTPS catalog
URLs for current full GET and range GET; it does not certify broader presigned-URL behavior,
expiry, or revocation semantics. The native owner case is a client-boundary lost-response
simulation after an accepted CAS (`wire_loss=false`); it does not claim a wire-level R2
response-loss experiment.
