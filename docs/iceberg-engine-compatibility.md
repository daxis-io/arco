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

## Published metadata reads

The REST load route binds metadata to the catalog table and published pointer.
It serves v1 and v2 metadata through Arco's existing wire model, with the
recorded schema list, snapshot summary, v1 refs, and empty-snapshot sentinel.
An absent schema or operation can be carried through as recorded. Recovering
either would require independent evidence, and this reader supplies neither.
Strict upstream parsing and writer-switch eligibility are separate from this
REST contract.

For F7 ([#568](https://github.com/daxis-io/arco/pull/568)), files newly readable
through the response projection must pass the upstream decoder. The projection
can fill omitted empty `snapshots`, `snapshot-log`, `metadata-log`, and
`properties`, plus an omitted v1 `last-sequence-number`. V2 and v3 require
a sequence number.

For v3, the published head's explicit `next-row-id` must be a nonnegative
signed 64-bit integer. Each snapshot either has both numeric range fields
or has neither (omitted or null). Present ranges must be nonnegative, fit
under the counter without overflow, and be disjoint from other nonempty
ranges. Duplicate snapshot IDs and duplicate lineage keys are refused.
The response preserves both omission and explicit null as recorded. With
an explicit counter, a load uses the current document and does not open
predecessors. This applies to registered tables and to tables whose metadata
history has been pruned. An absent range does not establish when a snapshot
was written.

Iceberg preserves snapshots as written during a v2-to-v3 upgrade, and
the metadata log is optional and may be pruned. The Iceberg 1.12.0 Java
parser decodes both range fields as nullable and reads the required v3
counter from the current document. It parses the metadata log as entries
without opening the listed files. Strict writer-switch eligibility and
claims of verified snapshot lineage require separate evidence.
[Iceberg 1.12.0 row lineage](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/format/spec.md#L431-L438) ·
[Table metadata fields](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/format/spec.md#L940-L949) ·
[SnapshotParser](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/SnapshotParser.java#L159-L179) ·
[TableMetadataParser counter and snapshots](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/TableMetadataParser.java#L441-L478) ·
[TableMetadataParser metadata log](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/TableMetadataParser.java#L503-L541)

The historical counter omission is a separate recovery case. To return
`next-row-id: 0`, the reader requires the exact old upgrade-only transition
from the immediate published v2 object. The head's last log entry must
match the pointer's prior location, or its still-current location for a
committed pending update. The reader checks the scoped metadata directory,
table identity, timestamps, and the prior metadata against the historical
writer output. It recognizes the create and register paths that retain a
trailing slash. Missing or pruned evidence prevents recovery, and storage
errors reading the predecessor are reported separately. The recovery and
F7 projection affect the response only.

| Input | Pre-F7 REST load | Current REST load |
| --- | --- | --- |
| Frozen `commit-upgrade-to-v3` | Served with the counter absent | Serves `next-row-id: 0` when the published v2 predecessor proves the historical upgrade |
| Frozen `register-v3` | Served with the counter and range absent | Refused because the import has no counter or evidence to recover it |
| Frozen `register-schemaless` (v2) | Served with no schemas | Serves the recorded empty schema list |
| Frozen `commit-empty-summary` (v2) | Served with an empty snapshot summary | Serves the recorded empty summary |
| Frozen `create-unpartitioned` and the other 16 frozen v1/v2 files | Served | Serve their original payloads |
| Counter-present v3 with no matching schema or operation, already decodable by Arco | Served as recorded | Serves the recorded schema list and summary if current-document lineage checks pass |
| Counter-present v3 with both range fields absent or null, including registrations and later commits with pruned history | Served as recorded | Serves the explicit counter and recorded snapshot fields without verifying their provenance |
| V3 with a partial or invalid range, duplicate snapshot IDs or lineage keys, or an omitted counter without proof | Could serve the JSON | Refused |

## V2 metadata writer handoff fixture

The [writer handoff fixture](../crates/arco-iceberg/tests/writer_switch_compat.rs)
uses the pinned iceberg-rust 0.11.0 builder to apply fixture-authored append
updates. It stores the exact serialized metadata bytes in scoped in-memory
storage and applies a second append through Arco's single-table `CommitService`.
Both the branched fixture and the fixture whose first append omits empty
`properties` publish one new metadata object and advance the pointer once.
Repeating the same request and idempotency key returns the original metadata
and location without advancing the pointer or creating another metadata
object. The omitted-properties case traces one attempted Put across the
table's metadata prefix at commit and zero additional attempts on replay.
It also verifies that the original bytes survive and that the new Arco
metadata records an empty properties map.

The property-only sequence control leaves the iceberg-rust sequence at 2
and advances Arco's sequence from 2 to 3, with the same current snapshot.
The fixture uses placeholder manifest-list paths. Engine and manifest or
data file I/O, mixed-writer recovery, retention, GC, and provider-backed
storage are outside this coverage.

## Compatibility Matrix

| Engine | Version coverage | Status |
|--------|------------------|--------|
| Apache Spark | 3.5.9 with Iceberg 1.12.0 only | Tested in CI for the operations listed below |
| Trino | 484 only | Tested in CI for the operations listed below |
| DuckDB | Unverified | Not tested in CI |
| PyIceberg | 0.12.0 only | Tested in CI for the operations listed below |
| Flink | Unverified | Not tested in CI |

- **Unverified** means Arco has no verified version range for that engine.
- **Not tested in CI** means no CI workflow runs the engine against Arco.
- **Tested in CI** covers only the exact version and the operations listed
  here. Other versions and operations are unverified.

The [`Engine Quickstart`](../.github/workflows/engine-quickstart.yml) workflow
runs each tested engine against the
[quickstart stack](../examples/quickstart/compose.yaml) on pull requests that
change Arco's code or the quickstart. That stack is `arco-api` built from the
change with the repository `Dockerfile`, bearer-JWT authentication with
`ARCO_DEBUG=false`, and the pinned S3-compatible emulator. The operations:

- **PyIceberg 0.12.0**
  ([`smoke.py`](../examples/quickstart/pyiceberg/smoke.py), PyArrow file IO):
  - create and list a namespace;
  - create a table at an explicit `s3://` location;
  - check that the table exists and is listed;
  - append rows, then scan them back;
  - add a column (`set-current-schema` with `-1`);
  - append again and read the evolved rows;
  - on a second run, drop the existing table (`purgeRequested=False`) and
    repeat the steps above.
- **Spark 3.5.9 with Iceberg 1.12.0**
  ([`smoke.py`](../examples/quickstart/spark/smoke.py), `S3FileIO`):
  - `CREATE NAMESPACE IF NOT EXISTS`, then `DROP TABLE IF EXISTS`, run twice
    so the second run drops the table the first one created;
  - `CREATE TABLE ... LOCATION` with an explicit `s3://` location;
  - `INSERT` and `SELECT`;
  - `ALTER TABLE ... ADD COLUMN`, then `INSERT` and `SELECT` again.
- **Trino 484**
  ([`smoke.sql`](../examples/quickstart/trino/smoke.sql), native S3 file
  system), on the table the PyIceberg run wrote:
  - `SELECT` and `INSERT`;
  - `ALTER TABLE ... ADD COLUMN`, then `INSERT` and `SELECT` again.

Beyond the engine workflow,
[`iceberg_rest_catalog.rs`](../crates/arco-integration-tests/tests/iceberg_rest_catalog.rs)
mounts the Iceberg router directly, bypassing the API server's JWT middleware.
The Rust Iceberg REST client lists namespaces and tables and loads a table
over loopback HTTP. If binding the loopback port returns `PermissionDenied`,
the test passes without running the round trip. The Spark-named cases in
[`delta_engine_smoke.rs`](../crates/arco-integration-tests/tests/delta_engine_smoke.rs)
send in-process Unity Catalog and native Delta requests.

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
automatic refresh and supply a new JWT before it expires. The engine workflow
runs with these settings at the tested versions:

- Spark sets `spark.sql.catalog.arco.token-refresh-enabled=false`.
- Trino sets `iceberg.rest-catalog.oauth2.token-refresh-enabled=false` and
  `iceberg.rest-catalog.oauth2.token-exchange-enabled=false`.
- PyIceberg configured with only a `token`, and no `credential`, never
  requests a new token.

Arco gives an Iceberg table created without a location a storage-relative
default location (`tenant=.../workspace=.../warehouse/<namespace>/<table>`).
Engines cannot write data files there, so pass an explicit location inside
the same bucket prefix, for example
`s3://<bucket>/tenant=<tenant>/workspace=<workspace>/warehouse/<namespace>/<table>`.
Arco writes table metadata under the workspace's prefix of its own bucket and
ignores the bucket named in the location.

The [quickstart](../examples/quickstart) holds complete, CI-tested client
configurations for the tested versions. The snippets below are the minimal
catalog settings.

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
- Staged table creation (`stage-create`) is not supported. Trino's
  `CREATE TABLE` uses it, as does `CREATE TABLE AS SELECT` in Spark and Trino.
  Create the table with another client, or with a plain Spark `CREATE TABLE`.
- Spark cannot read Iceberg metadata tables by name, such as
  `SELECT * FROM arco.db.events.snapshots`. Spark asks for table `snapshots`
  in namespace `db.events`, and Arco answers `NoSuchNamespaceException`, as
  the REST spec allows. Iceberg's Java client (1.12) falls back to the
  metadata table only after `NoSuchTableException`.
- Commits accept only the table updates Arco implements. A client that sends
  another update, such as Trino's extended-statistics `set-statistics`, gets
  HTTP 400; turn that feature off in the client.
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
