"""SDK implementation of the G0 Definition A graph and static region dimension."""

import os

import pyarrow as pa
import pyarrow.compute as pc
from arco_flow import AssetContext, AssetIn, asset
from arco_flow.types import StaticDimension

REGIONS = ("east", "north", "west")
SRC_A, SRC_B, JOINED = ("g0.src_a", "g0.src_b", "g0.joined")


@asset(name="src_a", namespace="g0")
def src_a_v1(ctx: AssetContext) -> pa.Table:
    rows = pa.table({"id": [1, 2, 3, 4, 5, 99], "amount": [4, 5, 12, 7, 13, 1000]})
    # Give the two east attempts distinct Parquet bytes with identical data rows.
    return rows.replace_schema_metadata(
        {"fixture_worker": os.environ["G0_FIXTURE_WORKER"]}
    )


@asset(name="src_b", namespace="g0")
def src_b_v1(ctx: AssetContext) -> pa.Table:
    return pa.table(
        {"id": [1, 2, 3, 4, 5, 98], "region": [*REGIONS, "east", "west", "west"]}
    )


@asset(name="joined", namespace="g0")
def joined_v1(
    ctx: AssetContext, src_a: AssetIn[SRC_A], src_b: AssetIn[SRC_B]
) -> pa.Table:
    return src_a.read().join(src_b.read(), keys="id", join_type="inner").sort_by("id")


@asset(
    name="region_totals",
    namespace="g0",
    partitions=StaticDimension("region", values=REGIONS),
)
def region_totals_v1(ctx: AssetContext, joined: AssetIn[JOINED]) -> pa.Table:
    region = ctx.partition_key.dimensions["region"].value
    rows = joined.read()
    rows = rows.filter(pc.equal(rows["region"], region))
    totals = rows.group_by("region").aggregate([("amount", "sum")])
    return pa.table({"region": totals["region"], "total": totals["amount_sum"]})
