# Iceberg Engine Compatibility Matrix

This document describes Arco's Iceberg REST Catalog endpoints and the current
state of engine verification.

## Overview

Arco implements a subset of the Apache Iceberg REST Catalog API. Enable it
with `ARCO_ICEBERG_ENABLED=true`. See the [Iceberg REST Catalog protocol](https://iceberg.apache.org/docs/latest/rest-protocol/).

- Read endpoints include namespace and table listing, lookup, and existence checks.
- Namespace creation, property updates, and deletion require `allow_namespace_crud`.
- Table creation, registration, rename, and drop require `allow_table_crud`.
  Drop removes the catalog entry. Requests to purge data files are rejected.
- Single-table metadata commits use compare-and-swap and require `allow_write`.
  Commit updates can set and remove branch and tag snapshot references.

All three write flags default to off.

`Idempotency-Key` is optional for single-table Iceberg REST commits. When a
client provides a UUIDv7 key, Arco uses it for durable retry replay. When a
client omits the header, Arco generates a fresh UUIDv7 for each request. Use
the same key and payload on retries to deduplicate them.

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

Arco tests Rust request handlers in process. The Spark-named cases in
[`delta_engine_smoke.rs`](../crates/arco-integration-tests/tests/delta_engine_smoke.rs)
send in-process Unity Catalog and native Delta requests. CI coverage with real
engines is planned.

## Connection Configuration

For production, use a JWT accepted by Arco as the catalog bearer token.
Arco reads the tenant, workspace, and principal from the configured JWT
claims, which default to `tenant`, `workspace`, and `sub`. For local
development only, a server in dev posture with debug enabled reads
`X-Tenant-Id` and `X-Workspace-Id` from request headers.

The examples illustrate client settings for unverified integrations.
Configure the engine's file I/O separately with access to the table's
storage.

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
- Multi-table commits require both `allow_write` and
  `allow_multi_table_transactions`, plus a client-supplied UUIDv7
  `Idempotency-Key`.
- Catalog scopes in the control/v1 catalog DDL pilot reject Iceberg metadata
  commits.

### Credential Vending

Credential vending is disabled by default. The API server can wire the GCS
provider, and it has no Iceberg credential provider for S3 or Azure.
The provider state determines what happens when a table request reaches the
vending handler with `X-Iceberg-Access-Delegation: vended-credentials`.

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

# List namespaces
curl -H "Authorization: Bearer <arco-jwt>" \
     https://arco.example.com/iceberg/v1/arco/namespaces
```

## Reporting Issues

If you encounter compatibility issues with a specific engine, please file an issue with:

1. Engine name and version
2. Arco version
3. Error message or unexpected behavior
4. Minimal reproduction steps
