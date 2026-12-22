# Credential Vending Security

Credential vending is an authorization decision with provider-specific minting,
not a route-local response constructor.

## Decision Input

Credential decisions include:

- principal ID and group snapshot version
- tenant and workspace
- request ID
- operation such as read, write, list, delete, model artifact read, or model
  artifact write
- object reference or governed path
- requested path and TTL
- client kind such as native, UC, Iceberg, SQL, or internal
- catalog snapshot version

## Decision Output

Credential decisions return:

- `allow` or `deny`
- stable reason code and safe reason message
- authorized object ID
- authorized path prefixes
- provider and credential kind
- expiry and applied max TTL
- revocation status and revocation-limit class
- audit event ID

## Requirements

- Deny by default.
- Clamp TTL to policy.
- Credential scope cannot exceed the governed table, volume, external location,
  managed root, model-version artifact location, or authorized path.
- Provider failure denies unless an explicit degraded mode is documented and
  tested.
- Provider revocation limitations must be explicit in the decision response and
  audit row. Non-revocable or best-effort-revocation credentials require short
  TTLs and cannot be silently upgraded to longer-lived scopes.
- Every allow and deny emits an audit event.
- Audit rows, system tables, logs, traces, errors, docs, and fixtures never
  contain raw tokens, secret material, encrypted payloads, or private keys.
- Stale permission or storage projections deny unless bounded staleness is
  explicitly accepted by the route.

## Testable Contract

Credential vending tests should assert the decision contract, not provider
implementation details.

| Area | Contract |
|---|---|
| TTL | Requests above policy maximum are clamped; requests below provider minimum fail or are raised only when documented; expired or zero TTL denies |
| Scope | Minted scope is a subset of the authorized table, volume, external location, managed root, model artifact location, or governed path |
| Path canonicalization | Dot segments, duplicate slashes, percent encoding, trailing slash variants, and provider-specific case rules cannot widen scope |
| Authorization | The route calls `AuthzDecision` before provider minting and records the group snapshot version |
| Provider failure | Provider errors deny closed with safe reason code `credential_provider_failed` and an audit row |
| Revocation | Credential responses report whether revocation is unsupported, best effort, or provider-confirmed; tests prove TTL policy tightens when revocation is limited |
| Audit | Every allow and deny records request ID, principal, operation, object ID or redacted path, decision, reason, TTL, provider, revocation status, and audit event ID |
| Redaction | Tokens, private keys, secret material, encrypted payloads, provider raw responses, and internal policy payloads never appear in errors, logs, traces, audit rows, system tables, fixtures, or OpenAPI examples |

## Scope Classes

The common contract reserves these scope classes:

- `table_read`
- `table_write`
- `volume_read`
- `volume_write`
- `external_location_read`
- `external_location_write`
- `path_read`
- `path_write`
- `model_artifact_read`
- `model_artifact_write`

Generic raw-path and model-artifact scopes stay `planned` until the
corresponding authoritative object/path ownership exists. The UC temporary path
credential route returns decisions over published storage governance. The UC
temporary table route also supports the opt-in AWS S3 session below.

## UC AWS S3 table READ

Build `arco-api` with the `aws` feature and enable the authenticated UC
facade. Set `unity_catalog.s3_table_read` in server configuration or supply the
same object as JSON in `ARCO_UC_S3_TABLE_READ_BINDING`. The configuration
accepts one exact binding per API process. Omitting it keeps the existing
decision response. Requests for other tables and operations continue through
the existing authorization path.

```json
{
  "tenant": "example-tenant",
  "workspace": "example-workspace",
  "table_id": "019b2345-789a-7000-8000-0123456789ab",
  "url": "s3://example-data-bucket/warehouse/orders/",
  "external_location_id": "orders-location",
  "storage_credential_id": "orders-credential",
  "role_arn": "arn:aws:iam::111122223333:role/arco/orders-reader",
  "region": "us-east-2",
  "max_ttl_seconds": 1200
}
```

The table must already exist as `EXTERNAL` at the exact directory. The
location must be active and authorized for the workspace and must reference
the exact active AWS storage credential. Arco checks that credential's
published identity and provider. The reader role and regional STS endpoint
come from operator configuration. The table prefix must end in a slash,
belong to a general-purpose AWS bucket in the standard partition, and
use ASCII letters, digits, periods, underscores, hyphens or equals signs in
each path segment. Bucket names for this route use lowercase letters, digits
and hyphens. A registered table URL may omit the final slash.

Setting the binding asserts that this directory is exclusive to this table
for the lifetime of any issued session. Arco rejects overlap with other
registered S3 table paths in the current workspace catalog and with other
active authorities in the current governance projection. Catalog overlap
checks include S3 URI aliases, AWS virtual-hosted and path-style HTTP(S)
URLs, known location-bearing properties, and relative paths in the configured
S3 storage root or workspace prefix. They also cover legacy Delta paths
mapped to the configured S3 workspace store. Arco denies unresolved relative
catalog locations when no usable S3 storage root is configured. It also
denies an AWS location when percent escapes, backslashes, dot segments,
extra separators, or an ambiguous endpoint prevent a reliable comparison
with the bound directory. The operator must ensure the directory is
exclusive across workspaces and external systems, including custom
proxies and unregistered data, and keep it exclusive through the last
issued session's expiry. Changing the table's storage or repurposing the
prefix requires accounting for that residual validity.

A successful `POST /temporary-table-credentials` with `operation: READ` and
the exact `table_id` returns `aws_temp_credentials`, `expiration_time` (the STS
expiry in epoch milliseconds) and `url` with `Cache-Control: no-store`. Delta
readers need to list transaction log entries, so the policy permits
`s3:ListBucket` only with a prefix starting at the table directory. It permits
`s3:GetObject` beneath that directory. Explicit denies constrain direct
grants to the role session through resource policies. The session policy
cannot grant operations such as KMS decrypt, S3 writes, or bucket-wide
listing. [STS AssumeRole](https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html),
[IAM policy evaluation](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic_policy-eval-denyallow.html),
[IAM S3 prefix condition example](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_variables.html)

The configured and requested values cap the duration sent to STS. Both
support a minimum of 900 seconds. The absolute governance deadline is 3600
seconds after Arco observes the current governance cut. Arco reserves ten
seconds for issuance and checks that at least 900 seconds still fit before
that deadline. A short requested duration returns
`credential_scope_denied:credential_ttl_too_short`. A governance cut with too
little time left returns 503 `credential_governance_window_too_short`.
The provider's actual expiry must fit the requested session duration at
receipt and the precomputed absolute deadline for that attempt. These
checks assume the host clock is synchronized to UTC.
[STS AssumeRole duration and expiry](https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html)

Arco durably acknowledges a class A mint attempt before calling STS. If
the acknowledgement fails, the request returns 503 `audit_unavailable`.
Arco rechecks current catalog registration, governance, and authorization
after the audit acknowledgement and again after the bounded write of the
linked mint outcome. Arco attempts that outcome write when it knows
whether minting occurred. An attempt without a linked outcome reads as
unknown. The best-effort `s3_table_read_response_prepared` audit event records
that the final checks passed and Arco built a successful response. It
cannot establish whether the response reached the client. Renew via a new
authenticated POST with a current table `SELECT` grant. A request receipt
cannot return a prior session.

A denial before issuance makes no STS call. Arco waits up to ten seconds
for STS. A timeout or lost provider response can leave an undisclosed
session with unknown expiry if AWS already processed the call. Arco also
withholds credentials when a post-issuance check fails. Removing the
binding or revoking access stops subsequent issuance. Already issued
sessions remain valid through their actual expiry.

The policy excludes KMS actions and `s3:GetBucketLocation`. Files encrypted
with SSE-KMS and clients that require `GetBucketLocation` are unsupported
with this policy. [Amazon S3 GetObject permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

Live qualification requires an existing approved reader role with trust for
the service's AWS identity, permission for that identity to assume the role,
an existing external AWS table and fresh grants and governance publication.
Verify the exact client can list the table log prefix and fetch its files
with the bucket's encryption mode and the client's region configuration.
Also verify that listing parent or sibling prefixes, sibling reads and
writes are denied. The operator must verify the approved role and applicable AWS resource
policies and coordinate binding rollout or removal across API replicas.
[AWS SDK for Rust configuration](https://docs.aws.amazon.com/sdk-for-rust/latest/dg/config-code.html)

See the [offline staging qualification preflight](https://github.com/daxis-io/arco/blob/main/docs/runbooks/catalog-sts-staging-qualification.md)
for the operator approval, provenance, and live evidence requirements.

## Provider Extensibility

Provider capabilities are negotiated as named features such as
`temporary_token`, `remote_signing`, `downscoped_token`, and
`revocation_status`. Missing capabilities deny unless the route declares a safe
fallback in this document and has tests for that fallback.

Revocation status is a provider capability, not a security assumption. A
credential response must classify revocation as one of:

- `provider_confirmed`: provider exposes a revocation or invalidation mechanism
  that Arco can call and audit.
- `best_effort`: Arco can revoke or rotate an upstream binding, but already
  minted credentials may remain valid until expiry.
- `unsupported`: Arco cannot revoke the minted credential before expiry.

Routes that allow `best_effort` or `unsupported` revocation must clamp TTL to the
shortest policy maximum for the object family and operation, include the
revocation class in the safe response metadata, and audit the limitation without
logging credential material. A route that requires revocation must deny with a
stable safe reason when the provider only offers weaker revocation.

## Revocation Freshness Budget

The revocation freshness budget is the tested worst-case duration a revoked
authorization can still be honored by storage access:

```text
worst_case_revocation_exposure
  = MAX_PROJECTION_STALENESS + MAX_CREDENTIAL_TTL
  = 0 s + 3600 s
  = 3600 s (1 hour)
```

The budget is defined as typed constants in
`arco_catalog::credential_vending` (`MAX_PROJECTION_STALENESS_SECS = 0`,
`MAX_CREDENTIAL_TTL_SECS = 3600`, `REVOCATION_FRESHNESS_BUDGET_SECS = 3600`)
and exposed at runtime by
`CredentialVendingEngine::revocation_exposure_budget()`.

Proof sketch, for a revocation committed to the metastore ledger at time `T`:

1. **No new credential is minted from pre-revocation state (staleness half =
   0 s).** Every credential decision loads the published storage-governance
   projection through
   `metastore::publish::load_published_storage_governance`, which validates
   the projection manifest against the *exact* latest ledger watermark
   (`validate_storage_governance_manifest_freshness`; a compile-time
   assertion pins the validator to `MAX_PROJECTION_STALENESS_SECS == 0`).
   After `T` the projection either already contains the revocation, in which
   case the revoked scope no longer resolves to a path authority and vending
   denies, or it is stale and the request denies closed with HTTP 503
   `credential_scope_unavailable`. Pending or unreadable watermark markers
   also deny closed. A pending watermark ahead of the latest watermark is
   settled by the next ledger read: an event that landed is rolled into the
   latest watermark at once, and an event still absent is fenced with a no-op
   `append_aborted` event that the original event can never replace, once the
   slot the pending watermark names has been idle for 60 s (a lower reserved
   slot, which only writers that choose sequences ahead of the head leave,
   after 300 s). Either way the latest watermark then
   moves past the published projection, so vending, managed Delta allocation
   and governed table-location checks keep denying closed as stale until the
   projection is republished, by the next governance write or by an
   administrator's projection republish
   (`docs/runbooks/metastore-ledger-head.md`). There is therefore no window in
   which a decision is made from state that predates the revocation.
2. **Credentials minted before `T` expire within `MAX_CREDENTIAL_TTL`.**
   `CredentialVendingEngine` clamps every allow decision to
   `min(requested_ttl, MAX_CREDENTIAL_TTL)` and stamps the corresponding
   `expires_at`, so a credential minted at `T - ε` is invalid by
   `T + 3600 s - ε`.
3. Therefore all storage access under authorizations revoked at `T` ends by
   `T + REVOCATION_FRESHNESS_BUDGET = T + 3600 s`.

Assumption: minted credentials actually expire at their advertised
`expires_at`. Providers classified `best_effort` or `unsupported` for
revocation satisfy the budget through this expiry bound alone; providers with
`provider_confirmed` revocation can end exposure earlier but the budget does
not rely on it.

Tests: `credential_vending_decisions.rs`
(`revocation_freshness_budget_is_projection_staleness_plus_max_ttl`,
`revoked_external_location_with_fresh_state_cannot_be_vended`),
`metastore_replay_publication.rs`
(`revocation_with_stale_projection_denies_closed_until_republished`), and the
UC route test `storage_governance_projection_publication.rs`
(`revocation_denies_closed_while_stale_and_cannot_vend_once_fresh`).

## Redaction

Secret exclusion should happen by type and schema. Route filtering is only a
secondary guard. Tests must prove list/get responses, system tables, audit
projections, OpenAPI examples, and error messages do not expose credential
payloads.
