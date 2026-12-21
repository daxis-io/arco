# Arco changes to object_store 0.14.3

This is the object_store 0.14.3 crate with the changes below. Its published
archive is `https://static.crates.io/crates/object_store/object_store-0.14.3.crate`,
SHA-256 `051c2a7c924939feca727590c50b06d1dbe6cd3842f017c5229980cfabbf9c89`
(fetched 2026-12-18). The first commit that adds this directory holds the
unmodified archive contents, so `git diff` from that commit to the branch head is
exactly the patch below. `Cargo.toml` and `Cargo.toml.orig` are as published except
for the feature line noted below.

It replaces the vendored 0.11.2 patch (archive SHA-256
`3cfccb68961a56facde1163f9319e0d15743352344e7808a11795fb99698dcaf`). Arco
patches that 0.14.3 makes unnecessary:

- quick-xml: 0.14.3 requires quick-xml 0.42.0, newer than the 0.41.0 the 0.11.2
  patch forced (RUSTSEC-2026-0194/0195). No manifest edit remains.
- Rust 1.95 lint cleanup in `azure/credential.rs`: upstream 0.14.3 builds on 1.95.
- Strict UTF-8 for conditional-conflict bodies: upstream `HttpResponseBody::text`
  is now strict, and a non-UTF-8 error body becomes `RequestError::Http` with no
  body, which the conflict classifier treats as unconfirmed. The 0.11.2
  `retry.rs` error-body branch is dropped.

## What remains patched

Supported 0.14 hooks (`HttpConnector`, `HttpService`) cannot replace these: the
redirect/proxy/retry policy lives in private `ClientOptions` state, and the
observer needs the retry loop's attempt index.

1. `Cargo.toml`: feature `qualification-http-observer = ["cloud-base"]` (the
   0.11.2 feature named `cloud` no longer exists).
2. `src/lib.rs`: `QualificationHttpObserver`, `QUALIFICATION_HTTP_OBSERVER` and
   `QUALIFICATION_SIMULATED_CONDITIONAL_CONFLICT`, same signatures as before.
3. `src/client/mod.rs`: `ClientOptions::with_no_redirects()` (default off). The
   client builder disables redirects and `reqwest::retry` when the observer or the
   simulated-conflict switch is installed, and `single_attempt_client()` builds a
   client with no proxy, no redirects and no reqwest retries.
4. `src/client/retry.rs`: before/after callbacks around each
   `HttpClient::execute`, passing method, host, encoded path, plain ListObjectsV2
   prefix, If-Match presence, If-None-Match `*`, retry index (`ctx.retries`),
   status and the delete-marker flag. No query strings, headers, version IDs,
   credentials or bodies.
5. `src/aws/client.rs`: `s3_error_code` (strict flat `<Error>` envelope reader,
   ported to quick-xml 0.42's `&str` events) and the `do_put` rule that, under the
   simulated switch, only HTTP 409 with exactly one `ConditionalRequestConflict`
   code is a confirmed conflict. `S3Client::delete_version_once` sends one signed
   DeleteObject with `versionId` through the single-attempt client and
   acknowledges only a 204 with the exact version header and no delete marker.
6. `src/aws/mod.rs`: `#[doc(hidden)] AmazonS3::delete_version_once`.

7. Qualification transport scope: with an observer or the simulated-conflict switch
   installed before a client is built, `ClientOptions::client()` applies the same
   single-attempt policy as the exact-version delete (no proxy, no redirects, no
   reqwest retries). Production clients are unchanged. Clients created by a custom
   `HttpConnector` do not pass through `ClientOptions::client()` and are not covered.
8. Single-key deletes: 0.14's `ObjectStoreExt::delete` sent a one-element `delete_stream`
   batch. `ObjectStore` gains a provided `delete_one` (default: that one-element
   stream, so other stores are unchanged) and `ObjectStoreExt::delete` calls it.
   `Arc`/`Box`, `LimitStore`, `ChunkedStore`, `PrefixStore` and `ThrottledStore` forward
   it. S3, GCS and Azure override it with an ordinary DELETE (S3 `DELETE /key`, so
   the delete-marker observer callback fires; Azure `delete_request` sends
   `x-ms-delete-snapshots: include` as 0.11 did). `delete_stream` is upstream's in every
   provider: S3 DeleteObjects, the GCS JSON batch and the Azure blob batch even for one
   key, and `disable_bulk_delete` is untouched. Arco's GCS backend sets
   `disable_bulk_delete(true)` in `arco-storage-gcs`, so streamed GCS keys are also
   one XML `DELETE` each, as in 0.11; the vendored default is unchanged.
9. Create conflicts: 0.14 retries a 409 on `If-None-Match: *` creates. Arco keeps the
   0.11 behavior: the create's 409 is surfaced once as `AlreadyExists`. Only the
   `If-Match` update keeps `retry_on_conflict`, so the simulated conditional conflict
   applies only to that path.
10. Undecodable terminal bodies: when a non-success response body is not UTF-8,
    `RequestError::Status { status, body: None }` is returned (0.14 returned
    `RequestError::Http` with no status), so 404/409/412 keep their typed errors. With
    no body the simulated conflict classifier fails closed as unconfirmed.

11. An opted-in qualification loopback callback selects signed reads at the
    same retry boundary. It replaces the connection authority and preserves the
    original signed Host, request target and conditions. Retry identity stays on
    the retry context, including retries after body failures. The callback
    receives the HTTP status and a single well-formed MinIO response request ID
    from `x-amz-request-id`. Neither the raw headers nor the body are exposed.

## Dependencies this version brings

reqwest 0.13 (the workspace's own reqwest stays 0.12.28 for Arco code), rand 0.10,
base64 0.23, md-5 0.11, itertools 0.15, parking_lot 0.13, crc-fast, and with the
`fs` feature (test-only, `arco-api` dev-dependency) nix 0.32.

## Evidence status

Closed in CI at the head of the branch that adds this note (see the PR for the exact
job lines): `crates/arco-storage-s3/tests/object_store_transport_contract.rs`
(single-key `DELETE`, one-key and two-key `DeleteObjects`, create 409 once, update
409 retried, non-UTF-8 404/412/409 typed), `qualification_single_attempt.rs`
(proxy/redirect silence, origin count equals callback counts, callback fields,
DELETE 204 delete-marker), `qualification_conditional_conflict.rs` (create 409 and
412 stay `AlreadyExists` once with `If-None-Match: *` on the wire, strict If-Match
conflict, fail-closed cases) and the `arco-storage-gcs` loopback tests (single and
streamed keys are XML `DELETE`s). All run in `ci.yml` Core Tests
(`cargo test --workspace --all-features --exclude arco-flow --exclude arco-api`), where
`--all-features` enables the `moraine-staging` targets.

Open: Azure and GCS single-key `delete_one` have no loopback test of their own (GCS is
covered through the Arco backend); the vendored crate's own unit tests are not run in
CI; no live-provider or `moraine_one_put_staging` run has been made.
