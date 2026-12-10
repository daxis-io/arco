"""Tests for publishing asset output through the attempt-bound upload route."""

from __future__ import annotations

import io
import json
import sys
import threading
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from arco_flow.cli.config import ArcoFlowConfig
from arco_flow.client import PARQUET_CONTENT_TYPE, ApiError, ApiResponse, ArcoFlowApiClient
from arco_flow.context import AssetContext
from arco_flow.types import AssetOut
from arco_flow.worker.output import TaskOutputError, serialize_parquet
from arco_flow.worker.server import DispatchWorker, WorkerDispatchEnvelope

TASK_KEY = "analytics.daily_sales"
TASK_TOKEN = "token-from-envelope"  # noqa: S105 - test fixture, not a credential
PUBLICATION = {
    "version": 1,
    "manifestId": "sha256:" + "a" * 64,
    "objectPath": "outputs/run-123/analytics.daily_sales/attempt-1-att-1/part-00000.parquet",
    "objectVersion": '{"e_tag":"\\"etag\\"","version":null}',
    "checksumSha256": "a" * 64,
    "byteSize": 10,
    "format": "parquet",
    "schemaRef": "sha256:" + "a" * 64 + "#parquet-schema",
}


def _envelope(*, drop: tuple[str, ...] = (), **overrides: Any) -> WorkerDispatchEnvelope:
    payload: dict[str, Any] = {
        "tenantId": "tenant-a",
        "workspaceId": "workspace-b",
        "runId": "run-123",
        "taskId": "ct1_run-123_daily-sales",
        "taskKey": TASK_KEY,
        "attempt": 1,
        "attemptId": "att-1",
        "dispatchId": "dispatch:run-123:analytics.daily_sales:1",
        "workerQueue": "default-queue",
        "callbackBaseUrl": "https://callbacks.example",
        "taskToken": TASK_TOKEN,
        "tokenExpiresAt": "2026-01-01T00:00:00Z",
        "payload": {},
        "requiresVisibleOutput": True,
    }
    payload.update(overrides)
    for key in drop:
        payload.pop(key)
    return WorkerDispatchEnvelope.from_dict(payload)


class _RecordingClient:
    def __init__(
        self,
        upload_error: Exception | None = None,
        upload_errors: list[Exception] | None = None,
    ) -> None:
        self.completed: list[dict[str, Any]] = []
        self.uploads: list[dict[str, Any]] = []
        self.upload_error = upload_error
        self.upload_errors = list(upload_errors or [])
        self.lock = threading.Lock()

    def task_started(self, **kwargs: Any) -> None:
        _ = kwargs

    def task_heartbeat(self, **kwargs: Any) -> None:
        _ = kwargs

    def upload_task_output(self, **kwargs: Any) -> Any:
        with self.lock:
            self.uploads.append(kwargs)
        if self.upload_errors:
            raise self.upload_errors.pop(0)
        if self.upload_error is not None:
            raise self.upload_error

        return ApiResponse(payload={"created": True, "publication": PUBLICATION})

    def task_completed(self, **kwargs: Any) -> None:
        with self.lock:
            self.completed.append(kwargs)

    def upload_task_logs(self, **kwargs: Any) -> None:
        _ = kwargs

    def close(self) -> None:
        return


def _run(
    asset_fn: Any, envelope: WorkerDispatchEnvelope, client: _RecordingClient
) -> dict[str, Any]:
    worker = object.__new__(DispatchWorker)
    worker.config = ArcoFlowConfig(
        debug=True,
        api_url="https://callbacks.example",
        tenant_id="tenant-a",
        workspace_id="workspace-b",
    )
    worker.worker_id = "worker-1"
    worker._client = client
    worker._assets = {TASK_KEY: asset_fn}
    worker._partitioned_assets = set()
    worker._init_dispatch_state()
    worker.handle_dispatch(envelope)
    assert len(client.completed) == 1
    return client.completed[0]


def _table() -> pa.Table:
    return pa.table({"user_id": [1, 2, 3], "events": [10, 0, 7]})


def _read_parquet(data: bytes) -> pa.Table:
    assert data[:4] == b"PAR1"
    assert data[-4:] == b"PAR1"
    return pq.read_table(io.BytesIO(data))


# --- dispatch envelope ------------------------------------------------------


def test_envelope_parses_requires_visible_output_in_both_spellings() -> None:
    assert _envelope().requires_visible_output is True
    snake = _envelope(drop=("requiresVisibleOutput",), requires_visible_output=False)
    assert snake.requires_visible_output is False


def test_envelope_from_an_older_control_plane_leaves_the_requirement_unknown() -> None:
    assert _envelope(drop=("requiresVisibleOutput",)).requires_visible_output is None


def test_envelope_rejects_non_boolean_requires_visible_output() -> None:
    with pytest.raises(ValueError, match="requiresVisibleOutput must be a boolean"):
        _envelope(requiresVisibleOutput="true")


# --- successful publication -------------------------------------------------


@pytest.mark.parametrize(
    "make_result",
    [
        pytest.param(_table, id="table"),
        pytest.param(lambda: _table().to_batches()[0], id="record-batch"),
        pytest.param(lambda: AssetOut(_table(), row_count=99), id="ctx-output-wrapper"),
    ],
)
def test_tabular_output_is_uploaded_and_descriptor_sent_on_completion(make_result: Any) -> None:
    client = _RecordingClient()

    def asset_fn(ctx: AssetContext) -> object:
        _ = ctx
        return make_result()

    completed = _run(asset_fn, _envelope(), client)

    assert completed["outcome"] == "SUCCEEDED", completed
    assert completed["error"] is None
    assert len(client.uploads) == 1
    upload = client.uploads[0]
    assert upload["task_id"] == "ct1_run-123_daily-sales"
    assert upload["attempt"] == 1
    assert upload["attempt_id"] == "att-1"
    assert upload["task_token"] == TASK_TOKEN
    assert upload["callback_base_url"] == "https://callbacks.example"
    assert _read_parquet(upload["data"]).equals(_table())
    assert completed["output"] == {
        "rowCount": 3,
        "byteSize": len(upload["data"]),
        "publication": PUBLICATION,
    }


def test_output_is_published_when_the_control_plane_does_not_say() -> None:
    client = _RecordingClient()

    completed = _run(lambda _ctx: _table(), _envelope(drop=("requiresVisibleOutput",)), client)

    assert completed["outcome"] == "SUCCEEDED"
    assert completed["output"]["publication"] == PUBLICATION


# --- required output missing or unsupported --------------------------------


class _FakePandasFrame:
    pass


_FakePandasFrame.__module__ = "pandas.core.frame"


@pytest.mark.parametrize(
    ("result", "described"),
    [
        pytest.param(None, "returned None", id="none"),
        pytest.param(AssetOut(None, row_count=0), "returned None", id="empty-ctx-output"),
        pytest.param({"rows": [1, 2]}, "returned builtins.dict", id="dict"),
        pytest.param(_FakePandasFrame(), "df.to_arrow()", id="dataframe"),
    ],
)
def test_required_output_missing_fails_the_task_with_an_actionable_error(
    result: object, described: str
) -> None:
    client = _RecordingClient()

    completed = _run(lambda _ctx: result, _envelope(), client)

    assert completed["outcome"] == "FAILED"
    assert completed["output"] is None
    error = completed["error"]
    assert error["category"] == "USER_CODE"
    assert error["retryable"] is False
    assert (
        f"Asset {TASK_KEY} must return a pyarrow.Table or pyarrow.RecordBatch" in error["message"]
    )
    assert described in error["message"]
    assert client.uploads == []


def test_required_output_with_no_columns_fails_before_upload() -> None:
    client = _RecordingClient()

    completed = _run(lambda _ctx: pa.table({}), _envelope(), client)

    assert completed["outcome"] == "FAILED"
    assert "no columns" in completed["error"]["message"]
    assert completed["error"]["retryable"] is False
    assert client.uploads == []


def test_missing_pyarrow_is_named_in_the_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delitem(sys.modules, "pyarrow")
    client = _RecordingClient()

    completed = _run(lambda _ctx: None, _envelope(), client)

    assert completed["outcome"] == "FAILED"
    assert "pip install 'arco-flow[parquet]'" in completed["error"]["message"]


def test_serialize_parquet_without_pyarrow_explains_the_extra(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    with pytest.raises(TaskOutputError, match=r"arco-flow\[parquet\]"):
        serialize_parquet(object(), asset_key=TASK_KEY)


# --- upload rejections --------------------------------------------------------


@pytest.mark.parametrize(
    ("error", "category", "retryable", "fragment"),
    [
        pytest.param(
            ApiError(
                413,
                "413: Task output exceeds the upload limit of 4194304 bytes",
                {"error": "payload_too_large", "limitBytes": 4194304},
            ),
            "USER_CODE",
            False,
            "output exceeds the upload limit 4194304 bytes; its Parquet file is",
            id="too-large",
        ),
        pytest.param(
            ApiError(413, "413: Request Entity Too Large"),
            "USER_CODE",
            False,
            "upload limit of the API or of a proxy in front of it",
            id="too-large-at-a-proxy",
        ),
        pytest.param(ApiError(502, "502: bad gateway"), "INFRASTRUCTURE", True, "502", id="5xx"),
        pytest.param(
            ApiError(409, "409: bound", {"error": "publication_already_bound"}),
            "INFRASTRUCTURE",
            False,
            "can no longer publish",
            id="409-publication-already-bound",
        ),
        pytest.param(
            ApiError(409, "409: terminal", {"error": "task_already_terminal"}),
            "INFRASTRUCTURE",
            False,
            "task_already_terminal",
            id="409-task-already-terminal",
        ),
        pytest.param(
            ApiError(409, "409: stale", {"error": "attempt_id_mismatch"}),
            "INFRASTRUCTURE",
            False,
            "attempt_id_mismatch",
            id="409-other-attempt",
        ),
        pytest.param(
            ApiError(409, "409: different bytes", {"error": "output_conflict"}),
            "INFRASTRUCTURE",
            True,
            "different bytes",
            id="409-output-conflict-is-transient",
        ),
        pytest.param(
            ApiError(400, "400: not a Parquet file"), "INFRASTRUCTURE", False, "400", id="4xx"
        ),
        pytest.param(
            httpx.ConnectError("connection refused"),
            "INFRASTRUCTURE",
            True,
            "did not reach Arco",
            id="network",
        ),
    ],
)
def test_rejected_required_upload_fails_the_task(
    error: Exception, category: str, retryable: bool, fragment: str
) -> None:
    client = _RecordingClient(upload_error=error)

    completed = _run(lambda _ctx: _table(), _envelope(), client)

    assert completed["outcome"] == "FAILED"
    assert completed["output"] is None
    assert completed["error"]["category"] == category
    assert completed["error"]["retryable"] is retryable
    assert fragment in completed["error"]["message"]


# --- output not required --------------------------------------------------------


def test_unrequired_output_keeps_computation_only_completion() -> None:
    client = _RecordingClient()

    completed = _run(
        lambda _ctx: AssetOut([], row_count=4),
        _envelope(requiresVisibleOutput=False),
        client,
    )

    assert completed["outcome"] == "SUCCEEDED"
    assert completed["output"] == {"rowCount": 4}
    assert client.uploads == []


@pytest.mark.parametrize(
    "make_result",
    [
        pytest.param(_table, id="table"),
        pytest.param(lambda: AssetOut(_table(), row_count=3), id="ctx-output-wrapper"),
    ],
)
def test_unrequired_output_never_uploads_a_returned_table(
    make_result: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _RecordingClient()

    completed = _run(lambda _ctx: make_result(), _envelope(requiresVisibleOutput=False), client)

    assert completed["outcome"] == "SUCCEEDED"
    assert client.uploads == []
    output = completed["output"]
    assert output is None or "publication" not in output
    assert "declares no verified output" in capsys.readouterr().out


def test_unknown_requirement_upload_failure_completes_without_publication() -> None:
    client = _RecordingClient(upload_error=ApiError(404, "404: not found"))

    completed = _run(lambda _ctx: _table(), _envelope(drop=("requiresVisibleOutput",)), client)

    assert len(client.uploads) == 1
    assert completed["outcome"] == "SUCCEEDED"
    assert completed["output"] is None


# --- busy API --------------------------------------------------------------------


def test_busy_upload_is_retried_after_retry_after(monkeypatch: pytest.MonkeyPatch) -> None:
    delays: list[float] = []
    monkeypatch.setattr("arco_flow.worker.server.time.sleep", delays.append)
    busy = ApiError(503, "503: busy", {"error": "upload_capacity_exhausted"}, retry_after=2.0)
    client = _RecordingClient(upload_errors=[busy, ApiError(429, "429: slow down")])

    completed = _run(lambda _ctx: _table(), _envelope(), client)

    assert completed["outcome"] == "SUCCEEDED", completed
    assert completed["output"]["publication"] == PUBLICATION
    assert len(client.uploads) == 3
    assert delays == [2.0, 1.0]


def test_persistently_busy_upload_fails_as_retryable(monkeypatch: pytest.MonkeyPatch) -> None:
    delays: list[float] = []
    monkeypatch.setattr("arco_flow.worker.server.time.sleep", delays.append)
    client = _RecordingClient(upload_error=ApiError(503, "503: busy", retry_after=600.0))

    completed = _run(lambda _ctx: _table(), _envelope(), client)

    assert completed["outcome"] == "FAILED"
    assert completed["error"]["category"] == "INFRASTRUCTURE"
    assert completed["error"]["retryable"] is True
    assert len(client.uploads) == 5
    assert delays == [10.0, 10.0, 10.0, 10.0]


# --- HTTP client --------------------------------------------------------------


def test_upload_task_output_sends_raw_parquet_with_the_task_token() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["url"] = request.url
        captured["headers"] = request.headers
        captured["body"] = request.content
        return httpx.Response(201, json={"created": True, "publication": PUBLICATION})

    client = ArcoFlowApiClient(ArcoFlowConfig(api_url="https://api.example"))
    client._client = httpx.Client(transport=httpx.MockTransport(handler))
    data = b"PAR1-bytes-PAR1"

    response = client.upload_task_output(
        task_id="ct1_abc",
        attempt=2,
        attempt_id="att-2",
        data=data,
        task_token=TASK_TOKEN,
        callback_base_url="https://callbacks.example/",
    )

    assert response.payload["publication"] == PUBLICATION
    assert captured["method"] == "PUT"
    assert captured["url"].path == "/api/v1/tasks/ct1_abc/output"
    assert captured["url"].host == "callbacks.example"
    assert dict(captured["url"].params) == {"attempt": "2", "attemptId": "att-2"}
    assert captured["headers"]["authorization"] == f"Bearer {TASK_TOKEN}"
    assert captured["headers"]["content-type"] == PARQUET_CONTENT_TYPE
    assert captured["body"] == data


def test_upload_task_output_surfaces_the_server_message() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        _ = request
        return httpx.Response(
            413,
            content=json.dumps(
                {
                    "error": "payload_too_large",
                    "message": "Task output exceeds the limit",
                    "limitBytes": 4194304,
                }
            ),
        )

    client = ArcoFlowApiClient(ArcoFlowConfig(api_url="https://api.example"))
    client._client = httpx.Client(transport=httpx.MockTransport(handler))

    with pytest.raises(ApiError) as excinfo:
        client.upload_task_output(
            task_id="ct1_abc", attempt=1, attempt_id="att-1", data=b"x", task_token=TASK_TOKEN
        )
    assert excinfo.value.status_code == 413
    assert "Task output exceeds the limit" in str(excinfo.value)
    assert excinfo.value.body is not None
    assert excinfo.value.body["limitBytes"] == 4194304
    assert excinfo.value.retry_after is None


def test_api_error_carries_numeric_retry_after() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        _ = request
        return httpx.Response(
            503,
            headers={"Retry-After": "1"},
            json={"error": "upload_capacity_exhausted", "message": "busy"},
        )

    client = ArcoFlowApiClient(ArcoFlowConfig(api_url="https://api.example"))
    client._client = httpx.Client(transport=httpx.MockTransport(handler))

    with pytest.raises(ApiError) as excinfo:
        client.upload_task_output(
            task_id="ct1_abc", attempt=1, attempt_id="att-1", data=b"x", task_token=TASK_TOKEN
        )
    assert excinfo.value.status_code == 503
    assert excinfo.value.retry_after == 1.0
