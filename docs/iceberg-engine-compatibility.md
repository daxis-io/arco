# Iceberg Engine Compatibility Matrix

This document describes Arco's Iceberg REST Catalog endpoints and the current
state of engine verification.

## Overview

Arco implements a subset of the Apache Iceberg REST Catalog API. Enable it
with `ARCO_ICEBERG_ENABLED=true`. See the [Iceberg REST Catalog protocol](https://iceberg.apache.org/docs/latest/rest-protocol/).

- Read endpoints include namespace and table listing, lookup, and existence checks.
- Namespace creation, property updates, and deletion require `allow_namespace_crud`
  (`ARCO_ICEBERG_ALLOW_NAMESPACE_CRUD`).
- Table creation, registration, rename, and drop require `allow_table_crud`
  (`ARCO_ICEBERG_ALLOW_TABLE_CRUD`). Drop removes the catalog entry.
  Requests to purge data files are rejected.
- Single-table metadata commits use compare-and-swap and require `allow_write`
  (`ARCO_ICEBERG_ALLOW_WRITE`). Commit updates can set and remove branch and
  tag snapshot references.

All three write flags default to off.

`Idempotency-Key` is optional for single-table Iceberg REST commits. Arco
generates a fresh UUIDv7 for each request that omits the header. A supplied
key must be a lowercase, hyphenated UUIDv7 string. Invalid keys, including
uppercase or unhyphenated UUIDv7 strings, return HTTP 400. Use the same key
and payload on retries to deduplicate them. Catalog configuration advertises
an `idempotency-key-lifetime` of `PT1H` (one hour).

## Compatibility Matrix

| Engine | Version coverage | Status |
|--------|------------------|--------|
| Apache Spark | Unverified | Not tested in CI |
| Trino | Unverified | Not tested in CI |
| DuckDB | Unverified | Not tested in CI |
| PyIceberg | Unverified | Not tested in CI |
| Flink | Unverified | Not tested in CI |

- **Unverified** means Arco has no verified version range for that engine.
- **Not tested in CI** means no CI workflow runs the engine against Arco.

[`iceberg_rest_catalog.rs`](../crates/arco-integration-tests/tests/iceberg_rest_catalog.rs)
mounts the Iceberg router directly, bypassing the API server's JWT middleware.
The Rust Iceberg REST client lists namespaces and tables and loads a table
over loopback HTTP. If binding the loopback port returns `PermissionDenied`,
the test passes without running the round trip. The Spark-named cases in
[`delta_engine_smoke.rs`](../crates/arco-integration-tests/tests/delta_engine_smoke.rs)
send in-process Unity Catalog and native Delta requests. CI coverage with real
engines is planned.

## Connection Configuration

For production, use a JWT accepted by Arco as the catalog bearer token.
Arco reads the tenant, workspace, and principal from the configured JWT
claims, which default to `tenant`, `workspace`, and `sub`. In dev posture
with debug enabled, Arco ignores the bearer JWT on protected requests and
requires both `X-Tenant-Id` and `X-Workspace-Id`. A missing header returns
HTTP 401 with a message such as `missing X-Tenant-Id header (debug mode)`.

The examples illustrate client settings for unverified integrations.
Configure the engine's file I/O separately with access to the table's
storage.

Arco's Iceberg REST catalog has no `/v1/oauth/tokens` endpoint. Clients
configured to refresh a supplied JWT through the catalog may need to disable
automatic refresh and supply a new JWT before it expires. These settings are
unverified against live engines.

- Spark can set `spark.sql.catalog.arco.token-refresh-enabled=false`.
- Trino can set `iceberg.rest-catalog.oauth2.token-refresh-enabled=false`.

### Apache Spark

```properties
spark.sql.catalog.arco=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.arco.type=rest
spark.sql.catalog.arco.uri=https://arco.example.com/iceberg
spark.sql.catalog.arco.token=<arco-jwt>
```

See the [Iceberg Spark catalog settings](https://iceberg.apache.org/docs/latest/spark-configuration/#catalogs)
and [Iceberg REST authentication settings](https://iceberg.apache.org/docs/latest/rest-catalog/#oauth2-auth-properties).

### Trino

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://arco.example.com/iceberg
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.oauth2.token=<arco-jwt>
iceberg.rest-catalog.vended-credentials-enabled=false
```

See the [Trino REST catalog settings](https://trino.io/docs/current/object-storage/metastores.html#rest-catalog).

### DuckDB

DuckDB's Iceberg extension can attach a REST catalog or scan a table directly
from storage. Attaching Arco is unverified. See the
[DuckDB Iceberg extension documentation](https://duckdb.org/docs/current/core_extensions/iceberg/overview).

### PyIceberg

An empty delegation header overrides PyIceberg's default vending request.
See the [PyIceberg REST catalog settings](https://py.iceberg.apache.org/configuration/#rest-catalog).

```python
from pyiceberg.catalog import load_catalog

catalog = load_catalog(
    "arco",
    **{
        "type": "rest",
        "uri": "https://arco.example.com/iceberg",
        "token": "<arco-jwt>",
        "header.X-Iceberg-Access-Delegation": "",
    }
)

# List namespaces
catalog.list_namespaces()

# Load a table
table = catalog.load_table("my_namespace.my_table")
```

## Known Limitations

- The REST API has no view endpoints.
- Table renames are limited to the same namespace.
- Stored branch and tag references contain only `snapshot-id` and `type`.
  Commits discard `max-ref-age-ms`, `max-snapshot-age-ms`, and
  `min-snapshots-to-keep`.
- Multi-table commits require both `allow_write` (`ARCO_ICEBERG_ALLOW_WRITE`)
  and `allow_multi_table_transactions`
  (`ARCO_ICEBERG_ALLOW_MULTI_TABLE_TRANSACTIONS`), plus a client-supplied
  UUIDv7 `Idempotency-Key`.
- Catalog scopes in the control/v1 catalog DDL pilot reject Iceberg metadata
  commits with HTTP 503 and `Retry-After: 5`. Clients may retry, and the
  rejection persists while the scope remains bound to the pilot.

### Credential Vending

Credential vending is disabled by default. The API server can wire the GCS
provider, and it has no Iceberg credential provider for S3 or Azure.
Table requests can select vending with
`X-Iceberg-Access-Delegation: vended-credentials`. The table credentials
endpoint (`GET .../credentials`) selects vending by default when the header
is absent. The provider state determines the response.

- With no credential provider installed, Arco returns HTTP 400
  (`Credential vending is not enabled`).
- With the GCS provider installed, Arco returns HTTP 503 for valid GCS
  locations because downscoped credentials are unimplemented. A missing
  table location or an invalid GCS location returns HTTP 400. Other storage
  locations return an empty credential list.

Use the engine's own storage credentials and disable delegation requests in
the client.

### Namespace Separator

Arco defaults to ASCII Unit Separator (0x1F) between namespace components.
The separator is configurable and advertised in `overrides.namespace-separator`
in the catalog configuration response.

## Testing Your Integration

Check the public configuration endpoint, then use a bearer JWT for the
namespace request. Use the prefix from `overrides.prefix` if your deployment
uses a value other than the default `arco`.

```bash
# Check catalog configuration
curl https://arco.example.com/iceberg/v1/config

# List namespaces with production auth
curl -H "Authorization: Bearer <arco-jwt>" \
     https://arco.example.com/iceberg/v1/arco/namespaces
```

## Reporting Issues

If you encounter compatibility issues with a specific engine, please file an issue with:

1. Engine name and version
2. Arco version
3. Error message or unexpected behavior
4. Minimal reproduction steps
