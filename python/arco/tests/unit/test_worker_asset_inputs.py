"""Tests for assets that read upstream inputs through the attempt-bound route."""

from __future__ import annotations

import hashlib
import io
import re
import threading
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from arco_flow._internal.registry import get_registry
from arco_flow.cli.config import ArcoFlowConfig
from arco_flow.client import (
    PARQUET_CONTENT_TYPE,
    TASK_INPUT_CHECKSUM_HEADER,
    ApiError,
    ApiResponse,
    ArcoFlowApiClient,
    TaskInputData,
)
from arco_flow.context import AssetContext
from arco_flow.types import AssetIn
from arco_flow.worker.inputs import PERMANENT_ATTEMPT_CONFLICTS, TaskInputError, TaskInputs
from arco_flow.worker.server import DispatchWorker, WorkerDispatchEnvelope

JOINED = "mart.joined"
# Aliases keep the upstream key's string literal out of annotations, where
# linters would read it as a quoted forward reference.
Orders = AssetIn["raw.orders"]
Customers = AssetIn["raw.customers"]
TASK_TOKEN = "token-from-envelope"  # noqa: S105 - test fixture, not a credential
PUBLICATION = {
    "version": 1,
    "manifestId": "sha256:" + "a" * 64,
    "objectPath": "outputs/run-123/mart.joined/attempt-1-att-1/part-00000.parquet",
    "objectVersion": "v1",
    "checksumSha256": "a" * 64,
    "byteSize": 10,
    "format": "parquet",
    "schemaRef": "sha256:" + "a" * 64 + "#parquet-schema",
}
BINDINGS = {
    "version": 1,
    "bindings": [
        {"name": "raw.customers", "assetKey": "raw.customers", "taskKey": "raw.customers"},
        {"name": "raw.orders", "assetKey": "raw.orders", "taskKey": "raw.orders"},
    ],
}


def _orders() -> pa.Table:
    return pa.table({"order_id": [1, 2, 3], "customer_id": [10, 10, 20], "amount": [5, 7, 3]})


def _customers() -> pa.Table:
    return pa.table({"customer_id": [10, 20], "region": ["eu", "us"]})


def _parquet(table: pa.Table) -> bytes:
    sink = io.BytesIO()
    pq.write_table(table, sink)
    return sink.getvalue()


def _envelope(
    *, task_key: str = JOINED, drop: tuple[str, ...] = (), **overrides: Any
) -> WorkerDispatchEnvelope:
    payload: dict[str, Any] = {
        "tenantId": "tenant-a",
        "workspaceId": "workspace-b",
        "runId": "run-123",
        "taskId": "ct1_joined",
        "taskKey": task_key,
        "attempt": 1,
        "attemptId": "att-1",
        "dispatchId": f"dispatch:run-123:{task_key}:1",
        "workerQueue": "default-queue",
        "callbackBaseUrl": "https://callbacks.example",
        "taskToken": TASK_TOKEN,
        "tokenExpiresAt": "2026-01-01T00:00:00Z",
        "payload": {},
        "requiresVisibleOutput": True,
        "inputs": BINDINGS,
    }
    payload.update(overrides)
    for key in drop:
        payload.pop(key)
    return WorkerDispatchEnvelope.from_dict(payload)


class _Client:
    """Serves inputs by name and records every call."""

    def __init__(
        self,
        tables: dict[str, pa.Table] | None = None,
        errors: dict[str, list[Exception]] | None = None,
        checksum: str | None = None,
    ) -> None:
        self.tables = tables if tables is not None else {}
        self.errors = errors if errors is not None else {}
        self.checksum = checksum
        self.reads: list[dict[str, Any]] = []
        self.uploads: list[bytes] = []
        self.completed: list[dict[str, Any]] = []
        self.lock = threading.Lock()

    def task_started(self, **kwargs: Any) -> None:
        _ = kwargs

    def task_heartbeat(self, **kwargs: Any) -> None:
        _ = kwargs

    def read_task_input(self, **kwargs: Any) -> TaskInputData:
        with self.lock:
            self.reads.append(kwargs)
        name = kwargs["input_name"]
        pending = self.errors.get(name)
        if pending:
            raise pending.pop(0)
        data = _parquet(self.tables[name])
        checksum = self.checksum or hashlib.sha256(data).hexdigest()
        return TaskInputData(data=data, checksum_sha256=checksum)

    def upload_task_output(self, **kwargs: Any) -> ApiResponse:
        with self.lock:
            self.uploads.append(kwargs["data"])
        return ApiResponse(payload={"created": True, "publication": PUBLICATION})

    def task_completed(self, **kwargs: Any) -> None:
        with self.lock:
            self.completed.append(kwargs)

    def upload_logs(self, **kwargs: Any) -> None:
        _ = kwargs

    def close(self) -> None:
        return


def _run(asset_fn: Any, envelope: WorkerDispatchEnvelope, client: _Client) -> dict[str, Any]:
    worker = object.__new__(DispatchWorker)
    worker.config = ArcoFlowConfig(
        debug=True,
        api_url="https://callbacks.example",
        tenant_id="tenant-a",
        workspace_id="workspace-b",
    )
    worker.worker_id = "worker-1"
    worker._client = client
    worker._assets = {envelope.task_key: asset_fn}
    worker._partitioned_assets = set()
    worker._init_dispatch_state()
    worker.handle_dispatch(envelope)
    assert len(client.completed) == 1
    return client.completed[0]


def joined(
    ctx: AssetContext,
    orders: Orders,
    customers: Customers,
) -> pa.Table:
    """Join the two inputs and aggregate by region."""
    _ = ctx
    table = orders.read().join(customers.read(), keys="customer_id")
    return table.group_by("region").aggregate([("amount", "sum")]).sort_by("region")


def _expected_join() -> pa.Table:
    return pa.table({"region": ["eu", "us"], "amount_sum": [12, 3]})


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    delays: list[float] = []
    monkeypatch.setattr("arco_flow.worker.inputs.time.sleep", delays.append)
    return delays


# --- AssetIn ----------------------------------------------------------------


def test_asset_in_reads_once_and_caches() -> None:
    calls: list[int] = []

    def reader() -> pa.Table:
        calls.append(1)
        return _orders()

    orders = AssetIn["raw.orders"].bind(reader)
    assert calls == []
    assert orders.read().equals(_orders())
    assert orders.read().equals(_orders())
    assert calls == [1]
    assert isinstance(orders, AssetIn["raw.orders"])
    assert str(orders.asset_key) == "raw.orders"
    assert "raw.orders" in repr(orders)


def test_asset_in_from_table_supports_local_tests() -> None:
    table = _customers()
    customers = AssetIn["raw.customers"].from_table(table)
    assert customers.read() is table
    result = joined(
        AssetContext(partition_key=None, run_id="local", task_id=JOINED),
        AssetIn["raw.orders"].from_table(_orders()),
        customers,
    )
    assert result.equals(_expected_join())


def test_asset_in_still_refuses_direct_instantiation() -> None:
    with pytest.raises(TypeError, match="type hint"):
        AssetIn()
    with pytest.raises(ValueError, match="base AssetIn"):
        AssetIn.bind(_orders)


# --- dispatch envelope -------------------------------------------------------


def test_envelope_parses_input_bindings() -> None:
    inputs = _envelope().inputs
    assert inputs is not None
    assert inputs.version == 1
    binding = inputs.for_asset("raw.orders")
    assert binding is not None
    assert (binding.name, binding.task_key) == ("raw.orders", "raw.orders")
    assert inputs.for_asset("raw.missing") is None

    snake = TaskInputs.from_dict(
        {"version": 1, "bindings": [{"name": "a.b", "asset_key": "a.b", "task_key": "a.b"}]}
    )
    assert snake.bindings[0].asset_key == "a.b"
    assert TaskInputs.from_dict({"version": 1}).bindings == ()


def test_envelope_from_an_older_control_plane_has_no_bindings() -> None:
    assert _envelope(drop=("inputs",)).inputs is None


@pytest.mark.parametrize(
    "inputs",
    [
        [],
        {"bindings": []},
        {"version": "1"},
        {"version": 1, "bindings": {}},
        {"version": 1, "bindings": [{"name": "a.b"}]},
        {"version": 1, "bindings": ["a.b"]},
    ],
)
def test_envelope_rejects_malformed_inputs(inputs: object) -> None:
    with pytest.raises(ValueError, match="inputs"):
        _envelope(inputs=inputs)


# --- multi-parameter assets ---------------------------------------------------


def test_join_reads_both_inputs_with_the_task_token_and_publishes_the_result() -> None:
    client = _Client({"raw.orders": _orders(), "raw.customers": _customers()})

    completed = _run(joined, _envelope(), client)

    assert completed["outcome"] == "SUCCEEDED", completed
    assert completed["output"]["publication"] == PUBLICATION
    assert sorted(read["input_name"] for read in client.reads) == ["raw.customers", "raw.orders"]
    for read in client.reads:
        assert read["task_id"] == "ct1_joined"
        assert read["attempt"] == 1
        assert read["attempt_id"] == "att-1"
        assert read["task_token"] == TASK_TOKEN
        assert read["callback_base_url"] == "https://callbacks.example"
    (uploaded,) = client.uploads
    assert pq.read_table(io.BytesIO(uploaded)).equals(_expected_join())


def test_positional_only_and_keyword_only_asset_inputs() -> None:
    def mixed(
        ctx: AssetContext,
        orders: Orders,
        threshold: int = 3,
        /,
        *,
        customers: Customers,
    ) -> pa.Table:
        assert threshold == 3
        return joined(ctx, orders, customers)

    client = _Client({"raw.orders": _orders(), "raw.customers": _customers()})
    completed = _run(mixed, _envelope(), client)
    assert completed["outcome"] == "SUCCEEDED", completed
    assert [read["input_name"] for read in client.reads] == ["raw.orders", "raw.customers"]


def test_an_input_the_asset_never_reads_is_never_fetched() -> None:
    def only_orders(
        ctx: AssetContext,
        orders: Orders,
        customers: Customers,
    ) -> pa.Table:
        _ = (ctx, customers)
        return orders.read()

    client = _Client({"raw.orders": _orders()})
    completed = _run(only_orders, _envelope(), client)

    assert completed["outcome"] == "SUCCEEDED", completed
    assert [read["input_name"] for read in client.reads] == ["raw.orders"]


def test_bound_names_come_from_the_envelope() -> None:
    renamed = {
        "version": 1,
        "bindings": [
            {"name": "orders-input", "assetKey": "raw.orders", "taskKey": "raw.orders"},
            {"name": "raw.customers", "assetKey": "raw.customers", "taskKey": "raw.customers"},
        ],
    }
    client = _Client({"orders-input": _orders(), "raw.customers": _customers()})

    completed = _run(joined, _envelope(inputs=renamed), client)

    assert completed["outcome"] == "SUCCEEDED", completed
    assert sorted(read["input_name"] for read in client.reads) == [
        "orders-input",
        "raw.customers",
    ]


@pytest.mark.parametrize("inputs", [None, {"version": 1, "bindings": []}])
def test_without_a_binding_the_asset_key_is_read_and_arco_decides(inputs: object) -> None:
    envelope = _envelope(drop=("inputs",)) if inputs is None else _envelope(inputs=inputs)
    client = _Client({"raw.orders": _orders(), "raw.customers": _customers()})

    completed = _run(joined, envelope, client)

    assert completed["outcome"] == "SUCCEEDED", completed
    assert sorted(read["input_name"] for read in client.reads) == ["raw.customers", "raw.orders"]


@pytest.mark.parametrize(
    "future", [{"version": 2, "bindings": {"future": "format"}}, {"version": 2}]
)
def test_an_unsupported_binding_version_only_fails_if_the_asset_reads(future: object) -> None:
    envelope = _envelope(inputs=future)
    assert envelope.inputs is not None
    assert envelope.inputs.opaque == future
    client = _Client()
    completed = _run(lambda _ctx: _orders(), envelope, client)
    assert completed["outcome"] == "SUCCEEDED"
    assert client.reads == []

    client = _Client({"raw.orders": _orders(), "raw.customers": _customers()})
    completed = _run(joined, envelope, client)

    assert completed["outcome"] == "FAILED"
    assert completed["error"]["retryable"] is False
    assert "binding version 2" in completed["error"]["message"]
    assert client.reads == []


def test_a_parameter_the_worker_cannot_supply_fails_the_task() -> None:
    def needs_config(ctx: AssetContext, threshold: int) -> pa.Table:
        _ = (ctx, threshold)
        return _orders()

    def defaulted(ctx: AssetContext, threshold: int = 3) -> pa.Table:
        _ = ctx
        return _orders().slice(0, threshold)

    client = _Client()
    completed = _run(needs_config, _envelope(drop=("inputs",)), client)
    assert completed["outcome"] == "FAILED"
    assert completed["error"]["retryable"] is False
    assert "threshold" in completed["error"]["message"]

    client = _Client()
    completed = _run(defaulted, _envelope(drop=("inputs",)), client)
    assert completed["outcome"] == "SUCCEEDED", completed


# --- error mapping ---------------------------------------------------------


def _api_error(status: int, code: str | None, message: str = "refused", **body: Any) -> ApiError:
    payload = None if code is None else {"error": code, "message": message, **body}
    return ApiError(status, f"{status}: {message}", payload, retry_after=None)


def test_unverified_input_is_waited_for_then_read(_no_sleep: list[float]) -> None:
    not_visible = ApiError(
        409, "409: not verified", {"error": "input_not_visible"}, retry_after=2.0
    )
    busy = ApiError(503, "503: busy", {"error": "input_capacity_exhausted"}, retry_after=1.0)
    client = _Client(
        {"raw.orders": _orders(), "raw.customers": _customers()},
        errors={"raw.orders": [not_visible, busy]},
    )

    completed = _run(joined, _envelope(), client)

    assert completed["outcome"] == "SUCCEEDED", completed
    assert _no_sleep == [2.0, 1.0]


def test_persistently_unverified_input_fails_the_attempt_as_retryable(
    _no_sleep: list[float],
) -> None:
    errors = [
        ApiError(409, "409: not verified", {"error": "input_not_visible"}, retry_after=60.0)
        for _ in range(5)
    ]
    client = _Client({"raw.customers": _customers()}, errors={"raw.orders": errors})

    completed = _run(joined, _envelope(), client)

    assert completed["outcome"] == "FAILED"
    assert completed["error"]["retryable"] is True
    assert completed["error"]["category"] == "INFRASTRUCTURE"
    assert "not readable yet" in completed["error"]["message"]
    assert _no_sleep == [10.0, 10.0, 10.0, 10.0]
    assert client.uploads == []


@pytest.mark.parametrize(
    ("error", "category", "fragment"),
    [
        (
            _api_error(422, "input_not_in_run", "Upstream asset raw.orders is not part"),
            "USER_CODE",
            "--from-failure",
        ),
        (
            _api_error(500, "input_integrity_mismatch", "The stored output does not match"),
            "INFRASTRUCTURE",
            "does not match",
        ),
        (
            _api_error(422, "input_not_servable", "Publish through the task output upload route"),
            "USER_CODE",
            "task output upload route",
        ),
        (
            _api_error(422, "input_not_published", "declares no verified output"),
            "USER_CODE",
            "declares no verified output",
        ),
        (
            _api_error(413, "payload_too_large", "too large", limitBytes=4194304),
            "USER_CODE",
            "input read limit of 4194304 bytes",
        ),
        (
            _api_error(413, None, "Request Entity Too Large"),
            "USER_CODE",
            "proxy in front of it",
        ),
        (
            _api_error(404, "input_not_found", "No input named raw.orders"),
            "USER_CODE",
            "AssetIn['namespace.name']",
        ),
        (
            _api_error(404, None, "Not Found"),
            "INFRASTRUCTURE",
            "does not serve task inputs",
        ),
    ],
)
def test_refusals_fail_the_task_without_retry(
    error: ApiError, category: str, fragment: str, _no_sleep: list[float]
) -> None:
    client = _Client({"raw.customers": _customers()}, errors={"raw.orders": [error]})

    completed = _run(joined, _envelope(), client)

    assert completed["outcome"] == "FAILED"
    assert completed["error"]["retryable"] is False, completed["error"]
    assert completed["error"]["category"] == category
    assert fragment in completed["error"]["message"]
    assert "raw.orders" in completed["error"]["message"]
    assert "mart.joined" in completed["error"]["message"]
    assert _no_sleep == []
    assert client.uploads == []


def test_storage_unavailability_retries_the_read(_no_sleep: list[float]) -> None:
    client = _Client(
        {"raw.orders": _orders(), "raw.customers": _customers()},
        errors={"raw.orders": [_api_error(503, "input_storage_unavailable")]},
    )
    completed = _run(joined, _envelope(), client)
    assert completed["outcome"] == "SUCCEEDED"
    assert len(_no_sleep) == 1


@pytest.mark.parametrize("status", [500, 502, 401])
def test_server_errors_fail_the_attempt_as_retryable(status: int) -> None:
    client = _Client(
        {"raw.customers": _customers()},
        errors={"raw.orders": [_api_error(status, "internal", "boom")]},
    )

    completed = _run(joined, _envelope(), client)

    assert completed["outcome"] == "FAILED"
    assert completed["error"]["retryable"] is True
    assert completed["error"]["category"] == "INFRASTRUCTURE"


def test_unreachable_api_fails_the_attempt_as_retryable() -> None:
    client = _Client(
        {"raw.customers": _customers()},
        errors={"raw.orders": [httpx.ConnectError("connection refused")]},
    )

    completed = _run(joined, _envelope(), client)

    assert completed["outcome"] == "FAILED"
    assert completed["error"]["retryable"] is True
    assert "could not be read from Arco" in completed["error"]["message"]


def test_bytes_that_do_not_match_the_checksum_are_not_used() -> None:
    client = _Client({"raw.orders": _orders(), "raw.customers": _customers()}, checksum="0" * 64)

    completed = _run(joined, _envelope(), client)

    assert completed["outcome"] == "FAILED"
    assert completed["error"]["retryable"] is True
    assert "did not arrive intact" in completed["error"]["message"]
    assert client.uploads == []


@pytest.mark.parametrize("code", sorted(PERMANENT_ATTEMPT_CONFLICTS))
def test_attempt_conflicts_are_classified_as_permanent(code: str) -> None:
    """The worker treats these as a lost lease; other callers use the classification."""
    error = TaskInputError.from_status(
        asset_key="mart.joined",
        input_name="raw.orders",
        status_code=409,
        detail="409: refused",
        error_code=code,
    )
    assert error.retryable is False
    assert "can no longer read inputs" in str(error)


def test_classification_is_exported_for_other_workers() -> None:
    error = TaskInputError.from_status(
        asset_key="mart.joined",
        input_name="raw.orders",
        status_code=409,
        detail="409: not verified",
        error_code="input_not_visible",
    )
    assert error.retryable is True


# --- README ----------------------------------------------------------------


def test_the_readme_quick_start_runs_as_written(tmp_path: Path) -> None:
    readme = (Path(__file__).resolve().parents[2] / "README.md").read_text()
    section = readme.split("## Quick Start", 1)[1].split("\n## ", 1)[0]
    (code,) = re.findall(r"```python\n(.*?)```", section, flags=re.DOTALL)
    module = tmp_path / "readme_quick_start.py"
    module.write_text(code)
    namespace: dict[str, Any] = {"__name__": "readme_quick_start"}
    get_registry().clear()
    try:
        exec(compile(code, str(module), "exec"), namespace)  # noqa: S102 - the README's own code
    finally:
        get_registry().clear()

    sources = {
        "raw.orders": namespace["orders"],
        "raw.customers": namespace["customers"],
    }
    ctx = AssetContext(partition_key=None, run_id="run-123", task_id="source")
    tables = {key: fn(ctx) for key, fn in sources.items()}
    client = _Client(tables)

    completed = _run(
        namespace["revenue_by_region"],
        _envelope(task_key="mart.revenue_by_region"),
        client,
    )

    assert completed["outcome"] == "SUCCEEDED", completed
    (uploaded,) = client.uploads
    result = pq.read_table(io.BytesIO(uploaded)).sort_by("region")
    assert result.column("region").to_pylist() == ["eu", "us"]
    assert result.column("amount_sum").to_pylist() == [12.5, 3.0]


# --- HTTP client -------------------------------------------------------------


def test_read_task_input_sends_the_task_token_and_returns_the_checksum() -> None:
    captured: dict[str, Any] = {}
    data = _parquet(_orders())

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["url"] = request.url
        captured["headers"] = request.headers
        return httpx.Response(
            200,
            content=data,
            headers={
                "content-type": PARQUET_CONTENT_TYPE,
                TASK_INPUT_CHECKSUM_HEADER: hashlib.sha256(data).hexdigest(),
            },
        )

    client = ArcoFlowApiClient(ArcoFlowConfig(api_url="https://api.example"))
    client._client = httpx.Client(transport=httpx.MockTransport(handler))

    response = client.read_task_input(
        task_id="ct1_abc",
        input_name="raw.orders",
        attempt=2,
        attempt_id="att-2",
        task_token=TASK_TOKEN,
        callback_base_url="https://callbacks.example/",
    )

    assert response.data == data
    assert response.checksum_sha256 == hashlib.sha256(data).hexdigest()
    assert captured["method"] == "GET"
    assert captured["url"].host == "callbacks.example"
    assert captured["url"].path == "/api/v1/tasks/ct1_abc/inputs/raw.orders"
    assert dict(captured["url"].params) == {"attempt": "2", "attemptId": "att-2"}
    assert captured["headers"]["authorization"] == f"Bearer {TASK_TOKEN}"


def test_read_task_input_encodes_the_name_and_surfaces_refusals() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["raw_path"] = request.url.raw_path
        return httpx.Response(
            422,
            json={"error": "input_not_in_run", "message": "Upstream asset a/b is not part"},
        )

    client = ArcoFlowApiClient(ArcoFlowConfig(api_url="https://api.example"))
    client._client = httpx.Client(transport=httpx.MockTransport(handler))

    with pytest.raises(ApiError) as excinfo:
        client.read_task_input(
            task_id="ct1_abc",
            input_name="a/b",
            attempt=1,
            attempt_id="att-1",
            task_token=TASK_TOKEN,
        )
    assert captured["raw_path"].startswith(b"/api/v1/tasks/ct1_abc/inputs/a%2Fb?")
    assert excinfo.value.status_code == 422
    assert excinfo.value.body is not None
    assert excinfo.value.body["error"] == "input_not_in_run"
