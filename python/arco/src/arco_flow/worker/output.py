"""Task output publication for the Python worker.

When the control plane requires a verified output for a task
(``requiresVisibleOutput`` in the dispatch envelope), the asset must return
tabular data: a ``pyarrow.Table`` or ``pyarrow.RecordBatch``, directly or
wrapped by ``ctx.output(...)``. The worker serializes it to one Parquet file
and uploads it through the attempt-bound ``PUT /api/v1/tasks/{taskId}/output``
route, authenticated only by the task token. Arco chooses the storage key,
writes the object, and returns the publication descriptor that the worker
sends with its completion callback. The worker never holds storage
credentials.
"""

from __future__ import annotations

import io
import sys
from dataclasses import dataclass

from arco_flow.types import AssetOut

PARQUET_EXTRA_HINT = "Install the Parquet extra with: pip install 'arco-flow[parquet]'."

HTTP_PAYLOAD_TOO_LARGE = 413
HTTP_SERVER_ERROR = 500
RETRYABLE_UPLOAD_STATUSES = frozenset({408, 409, 429})
HTTP_CONFLICT = 409

# 409 codes that say this attempt can never publish: a new attempt cannot fix
# the attempt that asked, so the failure must not be retried. Any other 409
# (for example `output_conflict`, different bytes already stored for this
# attempt) is retryable, because a new attempt writes a new key.
PERMANENT_UPLOAD_CONFLICTS = frozenset(
    {
        "publication_already_bound",
        "task_already_terminal",
        "attempt_already_completed",
        "attempt_not_active",
        "attempt_mismatch",
        "attempt_id_mismatch",
    }
)

_DATAFRAME_HINT = (
    "pandas and polars DataFrames are not converted automatically: return "
    "pyarrow.Table.from_pandas(df) or df.to_arrow() instead."
)


class TaskOutputError(RuntimeError):
    """The asset's return value cannot satisfy the task's output contract.

    Retrying the same code with the same inputs cannot fix this, so the worker
    reports the attempt as a non-retryable failure.
    """


class TaskOutputUploadError(RuntimeError):
    """Arco did not accept the task output upload."""

    def __init__(self, message: str, *, category: str, retryable: bool) -> None:
        """Initialize the error.

        Args:
            message: Actionable description reported to the control plane.
            category: Worker error category (``USER_CODE`` or ``INFRASTRUCTURE``).
            retryable: Whether a new attempt could succeed.
        """
        super().__init__(message)
        self.category = category
        self.retryable = retryable

    @classmethod
    def from_status(
        cls,
        asset_key: str,
        status_code: int,
        detail: str,
        *,
        output_bytes: int,
        limit_bytes: int | None = None,
        error_code: str | None = None,
    ) -> TaskOutputUploadError:
        """Classify an HTTP rejection of the upload route.

        Args:
            asset_key: The task's asset key.
            status_code: HTTP status returned by the upload route.
            detail: Server-provided error text.
            output_bytes: Size of the rejected Parquet file.
            limit_bytes: Arco's upload limit from a ``payload_too_large`` body;
                None when the rejection did not say, for example because a
                proxy in front of the API refused the request.
            error_code: The ``error`` code of Arco's JSON error body, if any.

        Returns:
            The classified error. An oversized output (413) is the asset's to
            fix; server-side and transient rejections may succeed on retry.
        """
        if status_code == HTTP_PAYLOAD_TOO_LARGE:
            if limit_bytes is not None:
                exceeded = f"output exceeds the upload limit {limit_bytes} bytes"
            else:
                exceeded = (
                    "output exceeds the upload limit of the API or of a proxy in front of "
                    f"it ({detail})"
                )
            return cls(
                f"Asset {asset_key} {exceeded}; its Parquet file is {output_bytes} bytes. "
                "Return a smaller table (filter or aggregate it first), or ask the "
                "operator to raise ARCO_FLOW_TASK_OUTPUT_MAX_BYTES on the API, as far as "
                "every proxy in front of it accepts.",
                category="USER_CODE",
                retryable=False,
            )
        if status_code == HTTP_CONFLICT and error_code in PERMANENT_UPLOAD_CONFLICTS:
            return cls(
                f"Arco refused the output upload for asset {asset_key} because this attempt "
                f"can no longer publish ({error_code}: {detail}).",
                category="INFRASTRUCTURE",
                retryable=False,
            )
        retryable = status_code >= HTTP_SERVER_ERROR or status_code in RETRYABLE_UPLOAD_STATUSES
        return cls(
            f"Arco rejected the output upload for asset {asset_key} ({detail}).",
            category="INFRASTRUCTURE",
            retryable=retryable,
        )


@dataclass(frozen=True)
class SerializedOutput:
    """One Parquet file ready for upload."""

    data: bytes
    row_count: int


def unwrap_output(result: object) -> object:
    """Return the data an asset produced, unwrapping ``ctx.output(...)``.

    Args:
        result: The asset function's return value.

    Returns:
        The wrapped data for an ``AssetOut``, otherwise ``result`` itself.
    """
    if isinstance(result, AssetOut):
        return result.data
    return result


def is_tabular(value: object) -> bool:
    """Whether ``value`` is a pyarrow Table or RecordBatch.

    pyarrow is not imported here: a value can only be a pyarrow object if the
    asset already imported pyarrow.

    Args:
        value: The asset's (unwrapped) output.

    Returns:
        True for a ``pyarrow.Table`` or ``pyarrow.RecordBatch``.
    """
    pyarrow = sys.modules.get("pyarrow")
    if pyarrow is None:
        return False
    return isinstance(value, (pyarrow.Table, pyarrow.RecordBatch))


def _describe(value: object) -> str:
    if value is None:
        return "None"
    kind = type(value)
    return f"{kind.__module__}.{kind.__qualname__}"


def missing_output_error(asset_key: str, value: object) -> TaskOutputError:
    """Build the error for a required output the asset did not produce.

    Args:
        asset_key: The task's asset key.
        value: The asset's (unwrapped) output.

    Returns:
        An actionable, non-retryable error.
    """
    message = (
        f"Asset {asset_key} must return a pyarrow.Table or pyarrow.RecordBatch "
        "(directly or via ctx.output(...)) because Arco publishes this task's "
        f"output as a verified Parquet file, but it returned {_describe(value)}."
    )
    module = type(value).__module__.split(".", 1)[0]
    if module in {"pandas", "polars"}:
        message = f"{message} {_DATAFRAME_HINT}"
    if sys.modules.get("pyarrow") is None:
        message = f"{message} {PARQUET_EXTRA_HINT}"
    return TaskOutputError(message)


def serialize_parquet(value: object, *, asset_key: str) -> SerializedOutput:
    """Serialize a pyarrow Table or RecordBatch into one Parquet file.

    Args:
        value: A ``pyarrow.Table`` or ``pyarrow.RecordBatch``.
        asset_key: The task's asset key, for error messages.

    Returns:
        The Parquet bytes and the row count.

    Raises:
        TaskOutputError: If pyarrow is unavailable, the value is not tabular,
            or the table has no columns (Arco rejects an empty Parquet schema).
    """
    try:
        import pyarrow as pa  # noqa: PLC0415
        import pyarrow.parquet as pq  # noqa: PLC0415
    except ImportError as err:
        msg = (
            f"Asset {asset_key} output cannot be published because pyarrow is not "
            f"installed. {PARQUET_EXTRA_HINT}"
        )
        raise TaskOutputError(msg) from err

    if isinstance(value, pa.RecordBatch):
        table = pa.Table.from_batches([value])
    elif isinstance(value, pa.Table):
        table = value
    else:
        raise missing_output_error(asset_key, value)

    if table.num_columns == 0:
        msg = (
            f"Asset {asset_key} returned a table with no columns; Arco publishes "
            "only Parquet files with at least one column."
        )
        raise TaskOutputError(msg)

    sink = io.BytesIO()
    pq.write_table(table, sink)
    return SerializedOutput(data=sink.getvalue(), row_count=int(table.num_rows))
