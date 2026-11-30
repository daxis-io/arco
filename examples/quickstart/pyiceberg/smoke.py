"""PyIceberg against Arco's Iceberg REST catalog (quickstart, LOCAL ONLY).

Creates a namespace and a table, appends rows, scans them back, evolves the
schema, appends again and checks the result. Each step prints what it did, and
any mismatch exits non-zero, so the same script is the quickstart's first
query and the CI engine smoke.

Rerunning it replaces the table. Arco drops only the catalog entry; it never
purges data files.
"""

from __future__ import annotations

import os
import sys

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

NAMESPACE = "quickstart"
TABLE = "events"
IDENTIFIER = f"{NAMESPACE}.{TABLE}"


def env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        sys.exit(f"{name} is required")
    return value


def check(condition: bool, message: str) -> None:
    if not condition:
        sys.exit(f"FAIL: {message}")


def rows(table) -> list[dict]:
    return sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["id"])


def main() -> None:
    with open(env("ARCO_TOKEN_FILE"), encoding="ascii") as token_file:
        token = token_file.read().strip()

    catalog = load_catalog(
        "arco",
        **{
            "type": "rest",
            "uri": env("ARCO_CATALOG_URI"),
            # A bearer JWT, the production authentication path. With a token
            # and no credential, PyIceberg never calls a token endpoint, which
            # Arco does not serve.
            "token": token,
            # Arco vends no storage credentials; the empty value overrides
            # PyIceberg's default vended-credentials request.
            "header.X-Iceberg-Access-Delegation": "",
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "s3.endpoint": env("S3_ENDPOINT"),
            "s3.access-key-id": env("AWS_ACCESS_KEY_ID"),
            "s3.secret-access-key": env("AWS_SECRET_ACCESS_KEY"),
            "s3.region": env("AWS_REGION"),
        },
    )
    print(f"connected to {env('ARCO_CATALOG_URI')}")

    try:
        catalog.create_namespace(NAMESPACE)
        print(f"created namespace {NAMESPACE}")
    except NamespaceAlreadyExistsError:
        print(f"namespace {NAMESPACE} already exists")
    check((NAMESPACE,) in catalog.list_namespaces(), "namespace is not listed")

    try:
        catalog.drop_table(IDENTIFIER)
        print(f"dropped the previous {IDENTIFIER}")
    except NoSuchTableError:
        pass

    # Arco assigns a storage-relative default location, so give the engine a
    # full URI inside the workspace's prefix of the quickstart bucket.
    location = f"{env('ARCO_WAREHOUSE_ROOT')}/{NAMESPACE}/{TABLE}"
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=False),
        NestedField(field_id=2, name="name", field_type=StringType(), required=False),
    )
    table = catalog.create_table(IDENTIFIER, schema=schema, location=location)
    print(f"created table {IDENTIFIER} at {table.location()}")
    check(catalog.table_exists(IDENTIFIER), "table does not exist after create")
    check((NAMESPACE, TABLE) in catalog.list_tables(NAMESPACE), "table is not listed")

    first = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int64()),
            "name": pa.array(["alpha", "beta", "gamma"], type=pa.string()),
        }
    )
    table.append(first)
    table = catalog.load_table(IDENTIFIER)
    scanned = rows(table)
    print(f"scanned {len(scanned)} rows: {scanned}")
    check(
        scanned
        == [
            {"id": 1, "name": "alpha"},
            {"id": 2, "name": "beta"},
            {"id": 3, "name": "gamma"},
        ],
        f"unexpected rows after the first append: {scanned}",
    )

    with table.update_schema() as update:
        update.add_column("note", StringType())
    table = catalog.load_table(IDENTIFIER)
    columns = [field.name for field in table.schema().fields]
    print(f"evolved the schema to {columns} (schema id {table.schema().schema_id})")
    check(columns == ["id", "name", "note"], f"unexpected columns after evolution: {columns}")

    second = pa.table(
        {
            "id": pa.array([4, 5], type=pa.int64()),
            "name": pa.array(["delta", "epsilon"], type=pa.string()),
            "note": pa.array(["written after the schema change", None], type=pa.string()),
        }
    )
    table.append(second)
    table = catalog.load_table(IDENTIFIER)
    scanned = rows(table)
    for row in scanned:
        print(f"  {row}")
    check(len(scanned) == 5, f"expected 5 rows, got {len(scanned)}")
    check(scanned[0]["note"] is None, "rows written before the evolution must read note as null")
    check(scanned[3]["note"] == "written after the schema change", f"unexpected note: {scanned[3]}")
    snapshots = table.metadata.snapshots
    check(len(snapshots) == 2, f"expected 2 snapshots, got {len(snapshots)}")
    print(f"PyIceberg smoke passed: {IDENTIFIER} has {len(scanned)} rows in {len(snapshots)} snapshots")


if __name__ == "__main__":
    main()
