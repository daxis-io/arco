# Arco changes to object_store 0.11.2

This is the object_store 0.11.2 crate, whose published archive SHA-256 is
`3cfccb68961a56facde1163f9319e0d15743352344e7808a11795fb99698dcaf`,
with the changes below. `Cargo.toml.orig` is kept as published.

## Qualification-only HTTP redirect control

The redirect-control change is confined to `src/client/mod.rs`: an opt-in
`ClientOptions::with_no_redirects()` sets reqwest's redirect policy to `none`.
Its default is false, preserving existing callers' behavior.

Gate 7 uses this option because reqwest can resend a conditional PUT after a
307/308 even when object_store retries are disabled. The TLS loopback qualification
probes require exactly one physical conditional PUT for either response. The
qualification client alone opts in. Upstream file hashes and the exact source patch
are retained in the external qualification evidence.

## Qualification HTTP attempt observation

The optional `qualification-http-observer` feature lets an isolated qualification
actor install process-wide callbacks before dispatch and after reqwest returns.
In `src/lib.rs` and `src/client/retry.rs`, the before callback receives method,
host, encoded path, the decoded prefix of a plain ListObjectsV2 request and
whether If-Match was present. The after callback receives method, retry index,
status and a boolean for the S3 delete-marker flag on DELETE 204 or HEAD 404.
No raw query strings, headers, version IDs, credentials or bodies are passed.
Installing the observer disables redirects and reqwest retries so object_store
owns retries at the observed boundary. The workspace pins reqwest 0.12.28 for
this API.

## Qualification-only S3 transport error

The same feature lets an isolated S3 qualification actor install a one-shot
delegate for a signed, single-attempt PUT. The selector matches the complete
object URL, original If-Match, absence of If-None-Match, and exact body. The
delegate checks the presence of the SDK's Authorization header on the matched
reqwest request and records only that boolean. The unforwarded case injects a
transport error before dispatch. The applied case delegates to the original
reqwest client, retains the upstream HTTP status and bounded identity hashes
after response receipt, and injects a transport error before adapter success.
Unmatched requests use the ordinary client path. The separate #699 relay closes
the actual loopback socket before writing an HTTP response.

The hosted actor only admits the disposable, versioned loopback S3 emulator.
Its HTTP evidence leaves AWS TLS unqualified. A later non-loopback run requires
fresh independent review and a separate qualification-only invocation that
admits the approved bucket owner, region, exact HTTPS endpoint, and disposable
prefix before any actor operation. It must use the original signed reqwest
request, verified TLS, and direct transport without a proxy or insecure
transport settings.

## Qualification-only S3 conditional rejection

The same `qualification-http-observer` feature exposes the explicit
`QUALIFICATION_SIMULATED_CONDITIONAL_CONFLICT` switch in `src/lib.rs`. The
numeric-loopback native catalog example sets it before creating clients.
`src/client/mod.rs` disables redirects and reqwest retries for that process.

For S3 If-Match PUTs, `src/aws/client.rs` uses the existing quick-xml reader
to recognize HTTP 409 with one direct `ConditionalRequestConflict` code in
a well-formed, flat S3 `Error` envelope. The qualification parser admits an
XML 1.0 UTF-8 declaration and scalar provider metadata. `src/client/retry.rs`
uses strict UTF-8 for these qualification responses before classification.
Malformed, unrelated, ambiguous, and nested error bodies and HTTP 412 take
the unconfirmed error path. The ordinary S3 client keeps its existing
classification and response decoding.

## Rust 1.95 lint cleanup

`src/azure/credential.rs` drops redundant parentheses around the Azure header
filter's closure body. This changes the local file hash, not the predicate or
the published archive hash.

## Patched quick-xml requirement

`Cargo.toml` requires quick-xml 0.41.0 instead of the published 0.37.0, so the
S3, Azure, GCS and HTTP XML parsers resolve the release RustSec lists as
patched for RUSTSEC-2026-0194 (quadratic duplicate-attribute check) and
RUSTSEC-2026-0195 (unbounded namespace declarations). This change edits no
source file. object_store 0.14.2 makes the same quick-xml calls
(`de::from_reader`, `de::from_str`, `se::to_string`, `Writer::write_event`)
against 0.41.0, and each upstream bump from 0.37 to 0.41 changed only this
manifest line.

The 0.41 per-element namespace cap bounds RUSTSEC-2026-0195. For
RUSTSEC-2026-0194, 0.41 puts a hash pre-filter in front of the duplicate
check on start tags with many attributes. That is much cheaper than the 0.37
scan, but it is not resistant to attribute names crafted to collide, so a
hostile provider can still make one start tag cost quadratic CPU. The residual
risk stays open on #327.

Three parsing behaviors change with it:

- From quick-xml 0.38, element text keeps its leading and trailing whitespace;
  0.37 trimmed it. Keys and ETags are now reported exactly as the provider sent
  them.
- From quick-xml 0.38, literal CR and CRLF line breaks in element text and
  CDATA become LF, as XML 1.0 requires; an XML 1.1 document also has U+0085
  and U+2028 normalized. 0.37 kept them. Character references such as `&#13;`
  are kept. `Path::parse` rejects control characters, so a listed key or common
  prefix that contains a CR or LF fails to list on both versions; only free
  text such as ETags and error messages can change.
- quick-xml 0.41 rejects a start tag that declares more than 256 namespaces,
  so such a response fails as an invalid response.

`crates/arco-storage-s3` pins all three behaviors, and the rejection of keys
with line breaks, with loopback list tests. Arco CI
exercises only the S3 XML path. To re-check the Azure, GCS and HTTP parsers, run
this crate's unit tests from a copy outside the workspace, the way CI runs the
vendored thrift tests; the workspace lock does not cover the dev-dependencies
of excluded path crates. Rust 1.95 still rejects the oversized `{:05300000}`
format widths in the copy's test-only `src/integration.rs`. Shorten them to at
most 65535 before running the standalone suite. In the historical Rust 1.88
run, using the workspace lock as the starting resolution,
`aws::builder::tests::s3_test_proxy_url`,
`gcp::builder::tests::gcs_test_proxy_url` and `client::retry::tests::test_retry`
fail on quick-xml 0.37 and 0.41 alike, while every offline XML test passes on
0.41.
