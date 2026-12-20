"""Spark against Arco's Iceberg REST catalog (quickstart, LOCAL ONLY).

Creates a namespace and a table, inserts rows, reads them back, adds a column,
inserts again and checks the result. Any mismatch exits non-zero, so the same
script is a quickstart example and the CI engine smoke.

Rerunning it replaces the table. Arco drops only the catalog entry; it never
purges data files.
"""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

NAMESPACE = "quickstart"
TABLE = "spark_events"


def env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        sys.exit(f"{name} is required")
    return value


def check(condition: bool, message: str) -> None:
    if not condition:
        sys.exit(f"FAIL: {message}")


def main() -> None:
    with open(env("ARCO_TOKEN_FILE"), encoding="ascii") as token_file:
        token = token_file.read().strip()

    catalog = "spark.sql.catalog.arco"
    spark = (
        SparkSession.builder.appName("arco-quickstart-spark")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(catalog, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{catalog}.type", "rest")
        .config(f"{catalog}.uri", env("ARCO_CATALOG_URI"))
        # A bearer JWT, the production authentication path. Arco serves no
        # token endpoint, so the client must not try to refresh it.
        .config(f"{catalog}.rest.auth.type", "oauth2")
        .config(f"{catalog}.token", token)
        .config(f"{catalog}.token-refresh-enabled", "false")
        .config(f"{catalog}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{catalog}.s3.endpoint", env("S3_ENDPOINT"))
        .config(f"{catalog}.s3.path-style-access", "true")
        .config(f"{catalog}.s3.access-key-id", env("AWS_ACCESS_KEY_ID"))
        .config(f"{catalog}.s3.secret-access-key", env("AWS_SECRET_ACCESS_KEY"))
        .config(f"{catalog}.client.region", env("AWS_REGION"))
        .config("spark.sql.defaultCatalog", "arco")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"Spark {spark.version} connected to {env('ARCO_CATALOG_URI')}")

    table = f"arco.{NAMESPACE}.{TABLE}"
    # Arco assigns a storage-relative default location, so give the engine a
    # full URI inside the workspace's prefix of the quickstart bucket.
    location = f"{env('ARCO_WAREHOUSE_ROOT')}/{NAMESPACE}/{TABLE}"

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS arco.{NAMESPACE}")
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.sql(f"CREATE TABLE {table} (id BIGINT, name STRING) USING iceberg LOCATION '{location}'")
    print(f"created {table} at {location}")

    spark.sql(f"INSERT INTO {table} VALUES (1, 'alpha'), (2, 'beta')")
    first = [(row.id, row.name) for row in spark.sql(f"SELECT id, name FROM {table} ORDER BY id").collect()]
    print(f"read back {first}")
    check(first == [(1, "alpha"), (2, "beta")], f"unexpected rows after the first insert: {first}")

    spark.sql(f"ALTER TABLE {table} ADD COLUMN note STRING")
    columns = [field.name for field in spark.table(table).schema.fields]
    print(f"evolved the schema to {columns}")
    check(columns == ["id", "name", "note"], f"unexpected columns after evolution: {columns}")

    spark.sql(f"INSERT INTO {table} VALUES (3, 'gamma', 'written after the schema change')")
    rows = [
        (row.id, row.name, row.note)
        for row in spark.sql(f"SELECT id, name, note FROM {table} ORDER BY id").collect()
    ]
    for row in rows:
        print(f"  {row}")
    check(
        rows
        == [(1, "alpha", None), (2, "beta", None), (3, "gamma", "written after the schema change")],
        f"unexpected rows after evolution: {rows}",
    )
    # Metadata tables such as `{table}.snapshots` are not used: Arco answers
    # a load of the namespace `quickstart.spark_events` with
    # NoSuchNamespaceException, and the Iceberg client tries a metadata table
    # only after NoSuchTableException.
    print(f"Spark smoke passed: {table} has {len(rows)} rows")
    spark.stop()


if __name__ == "__main__":
    main()
