# Governed Delta DataFusion provider proof

The Python client resolves the qualified name and prepares a version through Arco's governed preview endpoints. It services the Rust child's ObjectStore requests over private pipes. Each list, head, or range operation uses the live Arco preparation. The verified manifest constrains object membership and range bounds. Arco checks authorization and the storage validator before disclosure. The client allows one renewal with the same input identity.

The Rust reader opens the explicit version with `DeltaTableBuilder::with_storage_backend`, then registers `DeltaTable::table_provider` in a DataFusion session. The loopback test checks for `DeltaScanExec` in the physical plan, tracks log reads, and verifies which data objects were read through Arco after physical execution began. The adapter keeps one requested span in memory and splits it into bounded Arco requests. It writes no snapshot files. Arrow JSON serializes the query result batches after execution.

The original Python delta-rs 1.2.1 pin exposes a DataFusion capsule built against Rust DataFusion 50.2. Its `DeltaTable` constructor takes a URI and storage options, with no ObjectStore injection parameter. The proof now uses the Rust delta-rs 0.32.4 and DataFusion 53.1.0 release pair with object_store 0.13.2. The standalone lockfile keeps this engine graph outside the Arco workspace. It pins buoyant_kernel_derive 1.0.0 because buoyant_kernel 0.22.2 calls the `parse_column_name!` macro exported by that release. The original Python requirements file records the earlier wheel pins.

This fixture uses Arco's bounded JSON-log preview profile with in-memory storage. Arco's prepare call verifies the complete bounded snapshot. Provider reads and renewal continue through that same Arco HTTP contract.

## Direct reads with a UC session

The `catalog-direct-s3` binary (feature `direct-s3`) reads an external Delta table with the temporary session that Arco's UC `temporary-table-credentials` READ route returns. delta-rs opens the operator-selected version and DataFusion queries it through the delta-rs provider. The `run` command covers AWS S3 and is described in the [staging runbook](../../docs/runbooks/catalog-sts-staging-qualification.md).

### Cloudflare R2

`catalog-direct-s3 run-r2 TARGET` selects R2 explicitly. Send the Arco bearer token on private stdin, as for `run`. `TARGET` is a trusted operator file with no secrets:

```json
{
  "schema_version": 1,
  "provider": "r2",
  "account_id": "0123456789abcdef0123456789abcdef",
  "jurisdiction": "eu",
  "origin": "https://arco.example.invalid",
  "authorization_expires_at": "2030-01-01T00:00:00Z",
  "tenant": "example-tenant",
  "workspace": "example-workspace",
  "table_id": "019b2345-789a-7000-8000-0123456789ab",
  "url": "s3://example-bucket/tables/a/",
  "expected_read": {"delta_version": 0, "row_count": 2, "total_amount": 42}
}
```

The fixture table needs a signed 64-bit integer `amount` column. `jurisdiction` is optional and accepts the [documented values](https://developers.cloudflare.com/r2/reference/data-location/#available-jurisdictions) `eu`, `fedramp` and `us`. The reader derives `https://<account>[.<jurisdiction>].r2.cloudflarestorage.com`, signs for region `auto`, and uses path-style requests. There is no endpoint option, and environment credentials, endpoints and proxies are ignored.

The client allows only GET and HEAD under the table prefix and LIST of its `_delta_log/`. It refuses anything else before network I/O. It also refuses a session token that is not in R2's [documented format](https://developers.cloudflare.com/r2/api/s3/temporary-credentials/), a base64 `jwt/` prefix and a three-part JWT.

Three claims must match the target exactly: `aud` (the R2 host), `bucket` and `paths.prefixPaths` (the table prefix alone). The reader does not verify the token's signature, and it does not check `actions`, `paths.objectPaths` or any other claim, including `exp`. Session expiry comes from `expiration_time` in the authenticated UC response. The AWS mode refuses R2 tokens.

The reader requests a new session 60 seconds before expiry. The first failed renewal ends the read. Revoking a grant in Arco stops renewal, but a session already issued stays valid at R2 until it expires.

The offline tests use a loopback UC server and an in-process R2 fixture. They do not prove that R2 enforces the session's prefix, operations or expiry, and no live R2 read has been run. The receipt says so in `provider_enforcement` and `limitations`.
