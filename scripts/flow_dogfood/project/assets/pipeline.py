"""Example two-step DAG for the local dogfood stack: ``dogfood.events`` -> ``dogfood.summary``.

LOCAL ONLY example served by ``scripts/flow_dogfood_stack.py``; see
``docs/runbooks/local-dogfood.md``.

``dogfood.events`` is the source. Arco releases ``dogfood.summary`` after the
source succeeds. Both assets publish a Parquet table through the attempt-bound
upload route. This example does not exercise publication-gated release (#547).

Interim edge declaration: today the SDK records a dependency only from an
``AssetIn[...]`` parameter, and the worker does not yet run assets with
inputs. Until SDK asset inputs land, ``_declare_upstream`` below records the
edge on the downstream definition, so ``arco-flow deploy`` sends it and Arco
plans and orders the two tasks. The downstream therefore recomputes from the
same rows instead of reading the upstream output. When inputs land, replace
it with an ``events: AssetIn["dogfood.events"]`` parameter and
``events.read()``.

The full representative DAG (two sources, a join and a partitioned
aggregate) follows once SDK inputs and the output publication gate merge.
"""

from __future__ import annotations

import dataclasses
import os
import time
from pathlib import Path

import pyarrow as pa

from arco_flow import asset
from arco_flow._internal.registry import get_registry
from arco_flow.context import AssetContext  # noqa: TC001 - the SDK resolves hints at runtime
from arco_flow.types import AssetDependency, AssetKey

# The process proof holds the source in RUNNING until it has stopped the driver.
SOURCE_RELEASE_ENV = "ARCO_DOGFOOD_SOURCE_RELEASE_FILE"

RAW_EVENTS = {"user_id": [1, 2, 3, 1], "events": [10, 0, 7, 5]}


@asset(namespace="dogfood")
def events(ctx: AssetContext) -> pa.Table:
    """Source: raw per-user event counts."""
    del ctx
    if release := os.environ.get(SOURCE_RELEASE_ENV):
        deadline = time.monotonic() + 60
        while not Path(release).is_file():
            if time.monotonic() >= deadline:
                msg = "dogfood proof did not release the source"
                raise TimeoutError(msg)
            time.sleep(0.1)
    return pa.table(RAW_EVENTS)


@asset(namespace="dogfood")
def summary(ctx: AssetContext) -> pa.Table:
    """Downstream: total events per user."""
    del ctx
    totals: dict[int, int] = {}
    for user_id, count in zip(RAW_EVENTS["user_id"], RAW_EVENTS["events"], strict=True):
        totals[user_id] = totals.get(user_id, 0) + count
    users = sorted(totals)
    return pa.table({"user_id": users, "total_events": [totals[user] for user in users]})


# TODO(A-3): Drop the private registry mutation when SDK asset inputs land.
def _declare_upstream(downstream: str, upstream: str, parameter_name: str) -> None:
    """Record ``upstream`` as a dependency of ``downstream`` (interim, see above)."""
    registered = get_registry().get(downstream)
    if registered is None:
        msg = f"asset {downstream} is not registered"
        raise RuntimeError(msg)
    dependency = AssetDependency(
        upstream_key=AssetKey.parse(upstream), parameter_name=parameter_name
    )
    registered.definition = dataclasses.replace(registered.definition, dependencies=(dependency,))


_declare_upstream("dogfood.summary", "dogfood.events", "events")
