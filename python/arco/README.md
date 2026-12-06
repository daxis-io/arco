# Arco Flow Python SDK

Python SDK for defining data assets and orchestrating pipelines with Arco Flow.

## Installation

```bash
pip install arco-flow
```

## Quick Start

Two source assets and a join that reads both. Install the Parquet extra
(`pip install 'arco-flow[parquet]'`) for tables:

```python
import pyarrow as pa

from arco_flow import AssetContext, AssetIn, asset


@asset(namespace="raw")
def orders(ctx: AssetContext) -> pa.Table:
    return pa.table(
        {"order_id": [1, 2, 3], "customer_id": [10, 10, 20], "amount": [5.0, 7.5, 3.0]}
    )


@asset(namespace="raw")
def customers(ctx: AssetContext) -> pa.Table:
    return pa.table({"customer_id": [10, 20], "region": ["eu", "us"]})


@asset(namespace="mart")
def revenue_by_region(
    ctx: AssetContext,
    orders: AssetIn["raw.orders"],
    customers: AssetIn["raw.customers"],
) -> pa.Table:
    joined = orders.read().join(customers.read(), keys="customer_id")
    return joined.group_by("region").aggregate([("amount", "sum")])
```

Deploy it, then run the join together with its sources:

```bash
arco-flow deploy
arco-flow run mart.revenue_by_region --include-upstream --wait
```

## Task inputs

Declare each upstream input as a parameter after `ctx`, typed
`AssetIn["namespace.name"]` with the upstream asset's key. The manifest records
it as a dependency, so a run that includes the upstream schedules it first.

When `arco-flow worker` runs the asset, it passes one lazy input per such
parameter. `read()` returns the upstream's output as a `pyarrow.Table`:

- The worker reads it from the API with the task's token
  (`GET /api/v1/tasks/{taskId}/inputs/{inputName}`). It needs no storage
  credentials.
- Arco serves only the upstream task's verified output uploaded through the
  task output route in the same run. A verified publication at an external
  path is not readable here. Arco rechecks the stored file before sending it.
- The input is fetched on the first `read()` and reused after that. An input
  the asset never reads is never fetched.

These make `read()` fail the task. The error names the input and the fix:

- The upstream asset is not part of the run (the run did not include it, for
  example without `--include-upstream`). `arco-flow run --rerun <run-id> --from-failure` leaves
  previously successful upstreams outside the new run, so reading them
  returns `422 input_not_in_run`. Start a fresh run with
  `arco-flow run <asset> --include-upstream`. Reading the latest verified
  output outside the run is not supported yet. Not retried.
- The upstream asset declares no verified output (`publishes_output=False`).
  Not retried.
- The upstream output is larger than the API's input read limit
  (`ARCO_FLOW_TASK_INPUT_MAX_BYTES`, 4 MiB by default). Not retried.
- The upstream output is not verified yet. The worker tries the read up to
  five times, then fails the attempt as retryable. Runs that start downstream
  tasks only after upstream verification rarely see this. Runs that start
  downstream tasks as soon as upstream execution succeeds can hit this
  before verification is recorded.
- The Parquet extra is not installed. Not retried.
- The stored output no longer matches its verified descriptor. Not retried.
  A temporary storage read failure is retryable instead.

The worker-pull pilot blocks this route along with the legacy task callbacks.

A parameter after `ctx` that is not an `AssetIn[...]` must have a default,
because the worker cannot supply it. To test an asset without Arco, pass
inputs built from tables:

```python
orders_in = AssetIn["raw.orders"].from_table(orders_table)
```

## Task outputs

Most tasks require a verified output: Arco only reports a run `SUCCEEDED` once
it has checked the Parquet file each task produced. Install the Parquet extra
and return a `pyarrow.Table` or `pyarrow.RecordBatch`, either directly or
through `ctx.output(...)`:

```bash
pip install 'arco-flow[parquet]'
```

```python
import pyarrow as pa

from arco_flow import asset
from arco_flow.context import AssetContext


@asset(namespace="analytics")
def daily_users(ctx: AssetContext) -> pa.Table:
    return pa.table({"user_id": [1, 2, 3], "events": [10, 0, 7]})
```

What `arco-flow worker` does with the returned table:

- It writes the table as one Parquet file and uploads it to the API with the
  task's token (`PUT /api/v1/tasks/{taskId}/output`). The worker needs no
  storage credentials.
- Arco stores the file under the workspace at
  `outputs/{runId}/{taskKey}/attempt-{attempt}-{attemptId}/part-00000.parquet`
  and returns a descriptor, which the worker sends when it reports success.
- Arco verifies the stored file before the run is reported `SUCCEEDED`, and
  `arco-flow run --wait` exits 0.

When a task requires an output, these fail the task instead (`FAILED`, and
`arco-flow run --wait` exits 1):

- The asset returns `None` or anything other than a pyarrow Table or
  RecordBatch. pandas and polars DataFrames are not converted: return
  `pyarrow.Table.from_pandas(df)` or `df.to_arrow()`.
- The table has no columns.
- The Parquet extra is not installed.
- The Parquet file is larger than the API's upload limit
  (`ARCO_FLOW_TASK_OUTPUT_MAX_BYTES`, 4 MiB by default) or than a proxy in
  front of the API accepts. The error gives the limit and the file's size.

The error message names the asset and the fix. These failures are reported as
not retryable, so the run fails without retrying the same code. A failed
upload for another reason, such as an unreachable API, is reported as
retryable. When the API is busy (503 or 429 with `Retry-After`), the worker
retries the upload up to five times before failing the attempt.

When a task requires no verified output, the worker uploads nothing, even if
the asset returns a table. It logs that the table is not published because
the asset declares no verified output.

## Task logs

The worker uploads captured stdout and stderr to `POST /api/v1/tasks/{taskId}/logs`
with its task token before reporting completion. The active attempt is checked,
and the combined log content is limited to 2 MiB. The worker keeps the
tails of oversized streams and marks truncation. Upload failures are warnings
and do not fail the task. Users can read logs through the run logs API.
Deploy the API before upgrading SDK workers, since pairing a new worker with
an older API can drop logs without failing the task.

## Development

```bash
# Create an isolated environment (Python 3.11+)
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip

# Install with dev dependencies
pip install -e ".[dev]"

# Run tests
pytest

# Run CLI API wiring integration test (stub server, no external deps)
pytest tests/integration/test_cli_api.py -v

# Type checking
mypy src/

# Linting
ruff check src/ tests/
```
