# Arco Flow Python SDK

Python SDK for defining data assets and orchestrating pipelines with Arco Flow.

## Installation

```bash
pip install arco-flow
```

## Quick Start

```python
from arco_flow import asset, AssetIn, AssetContext
from arco_flow.types import DailyPartition

@asset(
    description="Daily user metrics",
    partitions=DailyPartition("date"),
)
def user_metrics(
    ctx: AssetContext,
    raw_events: AssetIn["raw_events"],
) -> None:
    events = raw_events.read()
    ctx.output(events.group_by("user_id").agg(...))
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
