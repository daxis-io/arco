"""Upstream inputs for the Python worker.

An asset declares each upstream input as a parameter typed
``AssetIn["namespace.name"]``. The worker passes one lazy ``AssetIn`` per such
parameter. Its ``read()`` fetches the upstream's owner-verified output
through the attempt-bound ``GET /api/v1/tasks/{taskId}/inputs/{name}`` route,
authenticated only by the task token, and returns it as a ``pyarrow.Table``.
The worker never holds storage credentials.

The dispatch envelope's optional ``inputs`` field (version 1) lists the
inputs the run's accepted plan binds to the task: the input name is the
upstream asset's canonical key. Envelopes from older control planes omit it;
the worker then uses the version-1 naming rule, and Arco decides.
"""

from __future__ import annotations

import hashlib
import io
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import httpx

from arco_flow.client import ApiError
from arco_flow.worker.output import PARQUET_EXTRA_HINT

if TYPE_CHECKING:
    from arco_flow.client import ArcoFlowApiClient, TaskInputData

SUPPORTED_INPUTS_VERSION = 1

HTTP_NOT_FOUND = 404
HTTP_CONFLICT = 409
HTTP_PAYLOAD_TOO_LARGE = 413
HTTP_UNPROCESSABLE = 422
HTTP_SERVER_ERROR = 500

# Reads that find the API at its transfer limit (503), behind a proxy rate
# limit (429), or an upstream output that is not verified yet (409
# `input_not_visible`) are tried this many times in total, waiting for the
# response's Retry-After (at most INPUT_RETRY_MAX_DELAY_SECONDS) in between.
INPUT_RETRY_ATTEMPTS = 5
INPUT_RETRY_MAX_DELAY_SECONDS = 10.0
INPUT_BUSY_STATUSES = frozenset({429, 503})
INPUT_NOT_VISIBLE = "input_not_visible"

# 409 codes that say this attempt can no longer read: a new attempt cannot
# fix the attempt that asked.
PERMANENT_ATTEMPT_CONFLICTS = frozenset(
    {
        "task_already_terminal",
        "attempt_already_completed",
        "attempt_not_active",
        "attempt_mismatch",
        "attempt_id_mismatch",
    }
)


class TaskInputError(RuntimeError):
    """An upstream input could not be read.

    The worker reports the attempt as failed with this error's category and
    retryability.
    """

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
        *,
        asset_key: str,
        input_name: str,
        status_code: int,
        detail: str,
        error_code: str | None = None,
        limit_bytes: int | None = None,
    ) -> TaskInputError:
        """Classify an HTTP rejection of the input read route.

        Args:
            asset_key: The reading task's asset key.
            input_name: The input that was read.
            status_code: HTTP status returned by the route.
            detail: Server-provided error text.
            error_code: The ``error`` code of Arco's JSON error body, if any.
            limit_bytes: Arco's input read limit from a 413 body, if any.

        Returns:
            The classified error. 409 for an unverified upstream output is
            retryable; 422 and 413 are the asset's or the run's to fix and are
            not retried.
        """
        subject = f"Input {input_name} of asset {asset_key}"
        classified = _classify_refusal(subject, status_code, detail, error_code)
        if classified is None:
            classified = _classify_limit(subject, status_code, detail, error_code, limit_bytes)
        if classified is None:
            retryable = status_code >= HTTP_SERVER_ERROR or status_code in {
                401,
                408,
                HTTP_CONFLICT,
                *INPUT_BUSY_STATUSES,
            }
            classified = (
                f"Arco did not serve {subject.lower()} ({detail}).",
                "INFRASTRUCTURE",
                retryable,
            )
        message, category, retryable = classified
        return cls(message, category=category, retryable=retryable)


def _classify_refusal(
    subject: str, status_code: int, detail: str, error_code: str | None
) -> tuple[str, str, bool] | None:
    """Classify a 409 or 422 refusal, or return None for other statuses."""
    if error_code == "input_integrity_mismatch":
        return (f"{subject} failed verification ({detail}).", "INFRASTRUCTURE", False)
    if status_code == HTTP_CONFLICT and error_code == INPUT_NOT_VISIBLE:
        return (
            f"{subject} is not readable yet: the upstream output is not owner-verified "
            f"({detail}). The attempt is retryable.",
            "INFRASTRUCTURE",
            True,
        )
    if status_code == HTTP_CONFLICT and error_code in PERMANENT_ATTEMPT_CONFLICTS:
        return (
            f"Arco refused to serve {subject.lower()} because this attempt can no longer "
            f"read inputs ({error_code}: {detail}).",
            "INFRASTRUCTURE",
            False,
        )
    if status_code == HTTP_UNPROCESSABLE:
        hint = ""
        if error_code == "input_not_in_run":
            hint = (
                " A rerun with `--from-failure` leaves previously successful upstreams out of "
                "the new run. Start a fresh run with `arco-flow run <asset> --include-upstream`."
            )
        return (f"{subject} cannot be read ({detail}).{hint}", "USER_CODE", False)
    return None


def _classify_limit(
    subject: str,
    status_code: int,
    detail: str,
    error_code: str | None,
    limit_bytes: int | None,
) -> tuple[str, str, bool] | None:
    """Classify a 413 or 404 refusal, or return None for other statuses."""
    if status_code == HTTP_PAYLOAD_TOO_LARGE:
        limit = (
            f"the API's input read limit of {limit_bytes} bytes"
            if limit_bytes is not None
            else f"the response limit of the API or of a proxy in front of it ({detail})"
        )
        return (
            f"{subject} is larger than {limit}. Have the upstream asset publish a smaller "
            "table (filter or aggregate it first), or ask the operator to raise "
            "ARCO_FLOW_TASK_INPUT_MAX_BYTES on the API, as far as every proxy in front of "
            "it returns.",
            "USER_CODE",
            False,
        )
    if status_code == HTTP_NOT_FOUND and error_code == "input_not_found":
        return (
            f"{subject} is not bound to this task ({detail}). Declare it as "
            "AssetIn['namespace.name'] and redeploy, so the run's plan binds it.",
            "USER_CODE",
            False,
        )
    if status_code == HTTP_NOT_FOUND and error_code is None:
        return (
            f"{subject} cannot be read: this Arco API does not serve task inputs "
            f"({detail}). Upgrade the API, or run the asset without inputs.",
            "INFRASTRUCTURE",
            False,
        )
    return None


@dataclass(frozen=True)
class TaskInputBinding:
    """One input the run's plan binds to the task."""

    name: str
    """Input name used in the read route."""
    asset_key: str
    """Canonical key of the upstream asset."""
    task_key: str
    """Upstream task key in the same run."""


@dataclass(frozen=True)
class TaskInputs:
    """The dispatch envelope's ``inputs`` field."""

    version: int
    bindings: tuple[TaskInputBinding, ...]
    opaque: dict[str, object] | None = None

    @classmethod
    def from_dict(cls, value: object) -> TaskInputs:
        """Parse the envelope field.

        Args:
            value: The decoded ``inputs`` JSON object.

        Returns:
            The parsed bindings.

        Raises:
            ValueError: If the field is malformed.
        """
        if not isinstance(value, dict):
            msg = "dispatch payload inputs must be an object"
            raise ValueError(msg)
        version = value.get("version")
        if isinstance(version, bool) or not isinstance(version, int):
            msg = "dispatch payload inputs.version must be an integer"
            raise ValueError(msg)
        if version != SUPPORTED_INPUTS_VERSION:
            return cls(version=version, bindings=(), opaque=value)
        raw_bindings = value.get("bindings", [])
        if not isinstance(raw_bindings, list):
            msg = "dispatch payload inputs.bindings must be a list"
            raise ValueError(msg)
        bindings = []
        for raw in raw_bindings:
            if not isinstance(raw, dict):
                msg = "dispatch payload inputs.bindings entries must be objects"
                raise ValueError(msg)
            name = raw.get("name")
            asset_key = raw.get("assetKey", raw.get("asset_key"))
            task_key = raw.get("taskKey", raw.get("task_key"))
            if not (
                isinstance(name, str)
                and name
                and isinstance(asset_key, str)
                and asset_key
                and isinstance(task_key, str)
                and task_key
            ):
                msg = "dispatch payload inputs.bindings entries need name, assetKey and taskKey"
                raise ValueError(msg)
            bindings.append(TaskInputBinding(name=name, asset_key=asset_key, task_key=task_key))
        return cls(version=version, bindings=tuple(bindings))

    def for_asset(self, asset_key: str) -> TaskInputBinding | None:
        """Return the binding of the upstream asset ``asset_key``, if any."""
        return next((b for b in self.bindings if b.asset_key == asset_key), None)


@dataclass(frozen=True)
class InputScope:
    """The attempt that reads its inputs."""

    asset_key: str
    task_id: str
    attempt: int
    attempt_id: str
    task_token: str
    callback_base_url: str
    inputs: TaskInputs | None


def input_name(scope: InputScope, upstream_asset_key: str) -> str:
    """Return the route name of an upstream input.

    Args:
        scope: The reading attempt.
        upstream_asset_key: The upstream asset key from ``AssetIn[...]``.

    Returns:
        The bound name from the envelope; for an envelope without ``inputs``
        or an input it does not bind, the version-1 name, which is the asset
        key itself, so that Arco answers authoritatively.

    Raises:
        TaskInputError: If the envelope uses a binding version this SDK does
            not support.
    """
    if scope.inputs is None:
        return upstream_asset_key
    if scope.inputs.version != SUPPORTED_INPUTS_VERSION:
        msg = (
            f"Input {upstream_asset_key} of asset {scope.asset_key} cannot be read: the dispatch "
            f"envelope uses input binding version {scope.inputs.version}, and this arco-flow "
            f"supports version {SUPPORTED_INPUTS_VERSION}. Upgrade arco-flow on the worker."
        )
        raise TaskInputError(msg, category="INFRASTRUCTURE", retryable=False)
    binding = scope.inputs.for_asset(upstream_asset_key)
    return upstream_asset_key if binding is None else binding.name


def parquet_table(data: bytes, *, asset_key: str, name: str) -> Any:  # noqa: ANN401
    """Decode one Parquet file into a ``pyarrow.Table``.

    Raises:
        TaskInputError: If pyarrow is missing or the bytes are not Parquet.
    """
    try:
        import pyarrow.parquet as pq  # noqa: PLC0415
    except ImportError as err:
        msg = (
            f"Input {name} of asset {asset_key} cannot be read because pyarrow is not "
            f"installed. {PARQUET_EXTRA_HINT}"
        )
        raise TaskInputError(msg, category="USER_CODE", retryable=False) from err
    try:
        return pq.read_table(io.BytesIO(data))
    except Exception as err:  # pyarrow raises several error types
        msg = f"Input {name} of asset {asset_key} is not a readable Parquet file: {err}"
        raise TaskInputError(msg, category="INFRASTRUCTURE", retryable=True) from err


def read_input(
    client: ArcoFlowApiClient,
    scope: InputScope,
    upstream_asset_key: str,
) -> Any:  # noqa: ANN401 - a pyarrow.Table; pyarrow is optional
    """Fetch one upstream input and decode it.

    Args:
        client: API client.
        scope: The reading attempt.
        upstream_asset_key: The upstream asset key from ``AssetIn[...]``.

    Returns:
        The input as a ``pyarrow.Table``.

    Raises:
        TaskInputError: Arco refused the read, or the bytes did not arrive
            intact.
    """
    name = input_name(scope, upstream_asset_key)
    response = _fetch(client, scope, name)
    if (
        response.checksum_sha256 is not None
        and hashlib.sha256(response.data).hexdigest() != response.checksum_sha256
    ):
        msg = (
            f"Input {name} of asset {scope.asset_key} did not arrive intact: its SHA-256 does "
            "not match the checksum Arco sent."
        )
        raise TaskInputError(msg, category="INFRASTRUCTURE", retryable=True)
    return parquet_table(response.data, asset_key=scope.asset_key, name=name)


def _fetch(client: ArcoFlowApiClient, scope: InputScope, name: str) -> TaskInputData:
    for read_attempt in range(1, INPUT_RETRY_ATTEMPTS + 1):
        try:
            return client.read_task_input(
                task_id=scope.task_id,
                input_name=name,
                attempt=scope.attempt,
                attempt_id=scope.attempt_id,
                task_token=scope.task_token,
                callback_base_url=scope.callback_base_url,
            )
        except ApiError as err:
            body = err.body or {}
            code = body.get("error")
            code = code if isinstance(code, str) else None
            waitable = err.status_code in INPUT_BUSY_STATUSES or (
                err.status_code == HTTP_CONFLICT and code == INPUT_NOT_VISIBLE
            )
            if not waitable or read_attempt == INPUT_RETRY_ATTEMPTS:
                limit = body.get("limitBytes")
                raise TaskInputError.from_status(
                    asset_key=scope.asset_key,
                    input_name=name,
                    status_code=err.status_code,
                    detail=str(err),
                    error_code=code,
                    limit_bytes=limit
                    if isinstance(limit, int) and not isinstance(limit, bool)
                    else None,
                ) from err
            time.sleep(min(err.retry_after or 1.0, INPUT_RETRY_MAX_DELAY_SECONDS))
        except httpx.HTTPError as err:
            msg = f"Input {name} of asset {scope.asset_key} could not be read from Arco: {err}"
            raise TaskInputError(msg, category="INFRASTRUCTURE", retryable=True) from err
    msg = "unreachable: the read loop returns or raises"
    raise AssertionError(msg)
