"""Tests for how the worker ends an attempt whose run was cancelled (issue #900)."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import threading
from typing import TYPE_CHECKING, Any

import httpx
import pyarrow as pa
import pytest

from arco_flow.cli.config import ArcoFlowConfig
from arco_flow.client import ApiError, ApiResponse, ArcoFlowApiClient
from arco_flow.context import AssetContext
from arco_flow.types import AssetIn, AssetOut
from arco_flow.worker.server import (
    CANCEL_GRACE_SECONDS,
    COMPLETION_ATTEMPTS,
    DispatchOutcome,
    DispatchWorker,
    HeartbeatSender,
    WorkerDispatchEnvelope,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

TASK_KEY = "analytics.daily_sales"
CONTINUE = ApiResponse(payload={"acknowledged": True, "shouldCancel": False})
CANCEL = ApiResponse(payload={"acknowledged": True, "shouldCancel": True})
LEASE_EXPIRED = ApiError(410, "gone", {"error": "task_expired", "reason": "lease_expired"})
# An alias keeps the upstream key out of the annotation, where linters would
# read it as a quoted forward reference.
Orders = AssetIn["raw.orders"]


# Every wait a scenario depends on. The worker turns an assertion raised by an
# asset into a task failure, so the fixture checks these after the test instead.
_gates: list[bool] = []
GATE_TIMEOUT = 10


def _gate(reached: bool) -> None:
    _gates.append(reached)
    assert reached, "the scenario did not reach its interleaving in time"


def _envelope() -> WorkerDispatchEnvelope:
    return WorkerDispatchEnvelope.from_dict(
        {
            "tenant_id": "tenant-a",
            "workspace_id": "workspace-b",
            "run_id": "run-123",
            "task_id": "ct1_run-123_daily-sales",
            "task_key": TASK_KEY,
            "attempt": 1,
            "attempt_id": "att-1",
            "dispatch_id": f"dispatch:run-123:{TASK_KEY}:1",
            "heartbeat_timeout_sec": 300,
            "worker_queue": "default-queue",
            "callback_base_url": "https://callbacks.example",
            "task_token": "token-from-envelope",
            "token_expires_at": "2026-01-01T00:00:00Z",
            "payload": {},
        }
    )


class _Client:
    """Scripted control plane; the last heartbeat reply repeats."""

    def __init__(
        self,
        heartbeats: list[ApiResponse | Exception],
        completions: list[Exception] | None = None,
    ) -> None:
        self.heartbeats = heartbeats
        self.completions = completions or []
        self.started = 0
        self.uploads = 0
        self.input_reads = 0
        self.completed: list[dict[str, Any]] = []
        self.events: list[str] = []
        self._beats = 0
        self._beat = threading.Condition()

    def task_started(self, **_kwargs: Any) -> None:
        self.started += 1

    def task_heartbeat(self, **_kwargs: Any) -> ApiResponse:
        with self._beat:
            reply = self.heartbeats[min(self._beats, len(self.heartbeats) - 1)]
            self._beats += 1
            self._beat.notify_all()
        if isinstance(reply, Exception):
            raise reply
        return reply

    def wait_until_processed(self, replies: int) -> None:
        """Wait for one more heartbeat, which proves earlier replies were handled."""
        with self._beat:
            _gate(self._beat.wait_for(lambda: self._beats > replies, timeout=GATE_TIMEOUT))

    def task_completed(self, **kwargs: Any) -> None:
        self.events.append("completed")
        self.completed.append(kwargs)
        if self.completions:
            raise self.completions.pop(0)

    def upload_task_output(self, **_kwargs: Any) -> ApiResponse:
        self.uploads += 1
        return ApiResponse(payload={"publication": {"version": 1}})

    def read_task_input(self, **_kwargs: Any) -> None:
        self.input_reads += 1
        msg = "a cancelled attempt must not read inputs"
        raise AssertionError(msg)

    def upload_task_logs(self, **_kwargs: Any) -> None:
        return

    def close(self) -> None:
        return


def _worker(asset: Callable[..., object], client: Any) -> DispatchWorker:
    worker = object.__new__(DispatchWorker)
    worker.config = ArcoFlowConfig(
        debug=True,
        api_url="https://callbacks.example",
        tenant_id="tenant-a",
        workspace_id="workspace-b",
    )
    worker.worker_id = "worker-1"
    worker._client = client
    worker._assets = {TASK_KEY: asset}
    worker._partitioned_assets = set()
    worker._init_dispatch_state()
    return worker


@pytest.fixture(autouse=True)
def _fast_worker(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    import arco_flow.worker.server as server_module

    monkeypatch.setattr(server_module, "heartbeat_interval_seconds", lambda _timeout: 0.01)
    monkeypatch.setattr(server_module.time, "sleep", lambda _seconds: None)
    _gates.clear()
    yield
    assert all(_gates), "a scenario ran without reaching its interleaving"


def _assert_one_cancelled_report(client: _Client) -> None:
    assert [call["outcome"] for call in client.completed] == ["CANCELLED"]
    call = client.completed[0]
    assert (call["attempt"], call["attempt_id"]) == (1, "att-1")
    assert call["output"] is None
    assert call["error"] is None


def test_cancelled_attempt_reports_cancelled_only_after_its_code_returns() -> None:
    client = _Client([CANCEL])
    duplicates: list[DispatchOutcome] = []

    def asset(_ctx: AssetContext) -> pa.Table:
        client.wait_until_processed(1)
        duplicates.append(worker.handle_dispatch(_envelope()))
        client.events.append("asset returned")
        return pa.table({"value": [1]})

    worker = _worker(asset, client)

    assert worker.handle_dispatch(_envelope()).value == "cancelled"
    _assert_one_cancelled_report(client)
    assert client.events == ["asset returned", "completed"]
    assert client.uploads == 0
    # A duplicate is retried while the code runs and acknowledged afterwards.
    assert duplicates == [DispatchOutcome.RETRY_LATER]
    assert worker.handle_dispatch(_envelope()) is DispatchOutcome.ALREADY_TERMINAL
    assert client.started == 1


def test_failure_after_cancel_is_reported_as_cancelled() -> None:
    client = _Client([CANCEL])

    def asset(_ctx: AssetContext) -> AssetOut:
        client.wait_until_processed(1)
        msg = "stopped halfway"
        raise RuntimeError(msg)

    assert _worker(asset, client).handle_dispatch(_envelope()).value == "cancelled"
    _assert_one_cancelled_report(client)


def test_cancel_stops_the_asset_at_its_next_input_read() -> None:
    client = _Client([CANCEL])
    passed_checkpoint: list[bool] = []

    def asset(_ctx: AssetContext, orders: Orders) -> AssetOut:
        client.wait_until_processed(1)
        orders.read()
        passed_checkpoint.append(True)
        return AssetOut([], row_count=1)

    assert _worker(asset, client).handle_dispatch(_envelope()).value == "cancelled"
    _assert_one_cancelled_report(client)
    assert not passed_checkpoint
    assert client.input_reads == 0


def test_cancel_learned_before_the_report_replaces_a_published_success() -> None:
    client = _Client([CONTINUE])

    def upload_logs(**_kwargs: Any) -> None:
        client.heartbeats = [CANCEL]
        # The beat being answered now may still carry the old reply.
        client.wait_until_processed(client._beats + 1)

    client.upload_task_logs = upload_logs  # type: ignore[method-assign]
    worker = _worker(lambda _ctx: pa.table({"value": [1]}), client)

    assert worker.handle_dispatch(_envelope()).value == "cancelled"
    assert client.uploads == 1
    _assert_one_cancelled_report(client)


class _InFlight(_Client):
    """Holds one heartbeat unanswered past ``stop()`` until ``answer`` is called."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        reply: ApiResponse | Exception,
        completions: list[Exception] | None = None,
    ) -> None:
        super().__init__([reply], completions)
        self.stopped = False
        self._sent = threading.Event()
        self._answered = threading.Event()
        self._thread: threading.Thread | None = None
        original_stop = HeartbeatSender.stop

        def stop(sender: HeartbeatSender) -> None:
            original_stop(sender, timeout_seconds=0.01)
            self.stopped = True

        monkeypatch.setattr(HeartbeatSender, "stop", stop)

    def task_heartbeat(self, **kwargs: Any) -> ApiResponse:
        self._thread = threading.current_thread()
        self._sent.set()
        # The sender swallows errors, so only the recorded gate can fail the test.
        _gate(self._answered.wait(timeout=GATE_TIMEOUT))
        return super().task_heartbeat(**kwargs)

    def answer(self) -> None:
        """Deliver the reply and wait until the sender has handled it."""
        self._answered.set()
        assert self._thread is not None
        self._thread.join(timeout=GATE_TIMEOUT)
        _gate(not self._thread.is_alive())

    def asset(self, _ctx: AssetContext) -> AssetOut:
        _gate(self._sent.wait(timeout=GATE_TIMEOUT))
        return AssetOut([], row_count=1)


@pytest.mark.parametrize(
    ("reply", "outcome", "reports"),
    [(CANCEL, "cancelled", ["CANCELLED"]), (LEASE_EXPIRED, "lease_lost", [])],
    ids=["cancel", "lease lost"],
)
def test_reply_landing_just_before_the_report_is_chosen_decides_it(
    monkeypatch: pytest.MonkeyPatch,
    reply: ApiResponse | Exception,
    outcome: str,
    reports: list[str],
) -> None:
    import arco_flow.worker.server as server_module

    client = _InFlight(monkeypatch, reply)
    main = threading.current_thread()
    now_iso = server_module._now_iso
    landed: list[bool] = []

    def stamp() -> str:
        # The worker stamps the completion after stop() and before sending.
        if client.stopped and not landed and threading.current_thread() is main:
            landed.append(True)
            client.answer()
        return now_iso()

    monkeypatch.setattr(server_module, "_now_iso", stamp)

    assert _worker(client.asset, client).handle_dispatch(_envelope()).value == outcome
    assert landed == [True]
    assert [call["outcome"] for call in client.completed] == reports


@pytest.mark.parametrize(
    ("reply", "outcome", "sends"),
    [(CANCEL, "executed", 2), (LEASE_EXPIRED, "lease_lost", 1)],
    ids=["cancel keeps the report", "lease loss stops the retry"],
)
def test_reply_landing_after_the_report_is_chosen_never_changes_it(
    monkeypatch: pytest.MonkeyPatch,
    reply: ApiResponse | Exception,
    outcome: str,
    sends: int,
) -> None:
    """An uncertain report may already be accepted, so only the same one is resent."""

    class Client(_InFlight):
        def task_completed(self, **kwargs: Any) -> None:
            if not self.completed:
                self.answer()
            super().task_completed(**kwargs)

    client = Client(monkeypatch, reply, [ApiError(503, "unavailable")])

    assert _worker(client.asset, client).handle_dispatch(_envelope()).value == outcome
    assert [call["outcome"] for call in client.completed] == ["SUCCEEDED"] * sends
    assert client.completed[0] == client.completed[-1]


@pytest.mark.parametrize(
    "heartbeats",
    [[LEASE_EXPIRED], [CANCEL, LEASE_EXPIRED]],
    ids=["lease lost", "cancelled, then lease lost"],
)
def test_lost_lease_reports_nothing(
    monkeypatch: pytest.MonkeyPatch, heartbeats: list[ApiResponse | Exception]
) -> None:
    client = _Client(heartbeats)
    fenced = threading.Event()
    original_fence = HeartbeatSender.fence

    def fence(sender: HeartbeatSender) -> None:
        original_fence(sender)
        fenced.set()

    monkeypatch.setattr(HeartbeatSender, "fence", fence)

    def asset(_ctx: AssetContext) -> pa.Table:
        _gate(fenced.wait(timeout=GATE_TIMEOUT))
        return pa.table({"value": [1]})

    assert _worker(asset, client).handle_dispatch(_envelope()) is DispatchOutcome.LEASE_LOST
    assert client._beats == len(heartbeats)
    assert client.completed == []
    assert client.uploads == 0


class _Timeline(_Client):
    """Cancels at once; each heartbeat moves a fake clock to its next tick.

    Only the heartbeat thread moves the clock while it runs, so the number of
    heartbeats and the lease deadline they leave behind are exact.
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        ticks: list[float],
        heartbeats: list[ApiResponse | Exception] | None = None,
    ) -> None:
        super().__init__(heartbeats or [CANCEL])
        self.now = 0.0
        self.ticks = ticks
        self.sender_thread: threading.Thread | None = None
        monkeypatch.setattr(
            HeartbeatSender,
            "__init__",
            functools.partialmethod(HeartbeatSender.__init__, clock=lambda: self.now),
        )

    def task_heartbeat(self, **kwargs: Any) -> ApiResponse:
        self.sender_thread = threading.current_thread()
        self.now = self.ticks[min(self._beats, len(self.ticks) - 1)]
        return super().task_heartbeat(**kwargs)

    def heartbeats_ended(self) -> bool:
        """Wait for the sender to give up on its own."""
        self.wait_until_processed(0)
        assert self.sender_thread is not None
        self.sender_thread.join(timeout=GATE_TIMEOUT)
        return not self.sender_thread.is_alive()


def test_code_that_stops_within_the_grace_period_reports_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _Timeline(monkeypatch, [0.0, CANCEL_GRACE_SECONDS - 1])

    def asset(_ctx: AssetContext) -> AssetOut:
        # Heartbeats continue for as long as the clock stays inside the grace.
        client.wait_until_processed(4)
        return AssetOut([], row_count=1)

    assert _worker(asset, client).handle_dispatch(_envelope()).value == "cancelled"
    assert client._beats > 4
    _assert_one_cancelled_report(client)


# The heartbeat timeout is 300s, so an acknowledged heartbeat holds the lease
# for 200s. The third heartbeat is sent at 20s, inside the grace, but its reply
# lands at 40s, after the 30s cutoff. Only the reply at 20s renews the lease.
PAST_GRACE = [0.0, 20.0, 40.0]
LEASE_DEADLINE = 220.0


@pytest.mark.parametrize(
    ("stops_at", "outcome", "reports"),
    [
        (LEASE_DEADLINE - 1, "cancelled", ["CANCELLED"]),
        (LEASE_DEADLINE, "lease_lost", []),
    ],
    ids=["before the lease deadline", "at the lease deadline"],
)
def test_code_that_stops_after_the_grace_period_reports_only_with_a_lease(
    monkeypatch: pytest.MonkeyPatch, stops_at: float, outcome: str, reports: list[str]
) -> None:
    client = _Timeline(monkeypatch, PAST_GRACE)
    ended: list[bool] = []

    def asset(_ctx: AssetContext) -> AssetOut:
        ended.append(client.heartbeats_ended())
        client.now = stops_at
        return AssetOut([], row_count=1)

    assert _worker(asset, client).handle_dispatch(_envelope()).value == outcome
    assert ended == [True]
    assert client._beats == len(PAST_GRACE)
    assert [call["outcome"] for call in client.completed] == reports


def test_reply_after_the_grace_period_can_still_fence_the_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _Timeline(monkeypatch, PAST_GRACE, [CANCEL, CANCEL, LEASE_EXPIRED])

    def asset(_ctx: AssetContext) -> AssetOut:
        _gate(client.heartbeats_ended())
        return AssetOut([], row_count=1)

    # At 40s the lease deadline is far away, so only the reply can fence it.
    assert _worker(asset, client).handle_dispatch(_envelope()) is DispatchOutcome.LEASE_LOST
    assert client._beats == len(PAST_GRACE)
    assert client.completed == []


def test_code_that_never_stops_loses_its_lease_and_reports_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _Timeline(monkeypatch, PAST_GRACE)
    release = threading.Event()

    def asset(_ctx: AssetContext) -> AssetOut:
        release.wait(timeout=30)
        return AssetOut([], row_count=1)

    worker = _worker(asset, client)
    dispatch = threading.Thread(target=worker.handle_dispatch, args=(_envelope(),), daemon=True)
    dispatch.start()
    try:
        assert client.heartbeats_ended()
        client.now = LEASE_DEADLINE * 100
        assert dispatch.is_alive(), "the code is still running"
        assert client._beats == len(PAST_GRACE)
        assert client.completed == []
    finally:
        release.set()
        dispatch.join(timeout=5)
    # Ending the test's thread must not produce a late report either.
    assert not dispatch.is_alive()
    assert client.completed == []


def _cancelled_worker(client: _Client) -> tuple[DispatchWorker, list[str]]:
    executions: list[str] = []

    def asset(ctx: AssetContext) -> AssetOut:
        executions.append(ctx.run_id)
        client.wait_until_processed(1)
        return AssetOut([], row_count=1)

    return _worker(asset, client), executions


def test_cancelled_report_is_retried_unchanged() -> None:
    client = _Client([CANCEL], [ApiError(503, "unavailable"), httpx.ReadTimeout("no reply")])
    worker, executions = _cancelled_worker(client)

    assert worker.handle_dispatch(_envelope()).value == "cancelled"
    assert [call["outcome"] for call in client.completed] == ["CANCELLED"] * 3
    assert client.completed[0] == client.completed[1] == client.completed[2]
    assert len(executions) == 1


@pytest.mark.parametrize(
    ("error", "sends"),
    [
        (ApiError(409, "refused", {"error": "task_already_terminal"}), 1),
        (ApiError(401, "unauthorized", {"error": "invalid_token"}), 1),
        (ApiError(503, "unavailable"), COMPLETION_ATTEMPTS),
        (httpx.ConnectError("offline"), COMPLETION_ATTEMPTS),
    ],
    ids=["refused", "expired token", "unavailable", "offline"],
)
def test_undelivered_cancelled_report_is_acknowledged_without_re_execution(
    error: Exception, sends: int
) -> None:
    client = _Client([CANCEL], [error] * COMPLETION_ATTEMPTS)
    worker, executions = _cancelled_worker(client)

    assert worker.handle_dispatch(_envelope()).value == "cancelled"
    assert len(client.completed) == sends
    assert worker.handle_dispatch(_envelope()) is DispatchOutcome.ALREADY_TERMINAL
    assert len(executions) == 1
    assert not worker._inflight_dispatch_ids


def test_fenced_cancelled_report_counts_as_a_lost_lease() -> None:
    client = _Client([CANCEL], [ApiError(409, "conflict", {"reason": "lease_expired"})])
    worker, executions = _cancelled_worker(client)

    assert worker.handle_dispatch(_envelope()) is DispatchOutcome.LEASE_LOST
    assert len(client.completed) == 1
    assert worker.handle_dispatch(_envelope()) is DispatchOutcome.ALREADY_TERMINAL
    assert len(executions) == 1


def test_asyncio_cancellation_after_a_run_cancel_reports_cancelled() -> None:
    client = _Client([CANCEL])

    async def asset(_ctx: AssetContext) -> AssetOut:
        client.wait_until_processed(1)
        raise asyncio.CancelledError

    assert _worker(asset, client).handle_dispatch(_envelope()).value == "cancelled"
    _assert_one_cancelled_report(client)


def test_asyncio_cancellation_without_a_run_cancel_is_an_asset_failure() -> None:
    client = _Client([CONTINUE])

    async def asset(_ctx: AssetContext) -> AssetOut:
        raise asyncio.CancelledError

    assert _worker(asset, client).handle_dispatch(_envelope()) is DispatchOutcome.EXECUTED
    assert [call["outcome"] for call in client.completed] == ["FAILED"]
    error = client.completed[0]["error"]
    assert error["category"] == "USER_CODE"
    assert error["message"] == "CancelledError"


@pytest.mark.parametrize("stop", [KeyboardInterrupt, SystemExit])
def test_process_exit_requests_are_not_swallowed(stop: type[BaseException]) -> None:
    client = _Client([CONTINUE])

    def asset(_ctx: AssetContext) -> AssetOut:
        raise stop

    with pytest.raises(stop):
        _worker(asset, client).handle_dispatch(_envelope())
    assert client.completed == []


def _refusal(status: int, body: dict[str, Any] | None) -> ApiError:
    """Parse a refusal exactly as the client parses the HTTP response."""
    response = httpx.Response(status, json=body) if body else httpx.Response(status, text="refused")
    with pytest.raises(ApiError) as raised:
        ArcoFlowApiClient._raise_for_status(response)
    return raised.value


# Bodies as the API serializes them: the `CallbackError` constructors in
# crates/arco-flow/src/orchestration/callbacks/types.rs, rendered as
# `CallbackErrorResponse`, which omits absent fields. None carries a `reason`.
ATTEMPT_MISMATCH = (
    409,
    {
        "error": "attempt_mismatch",
        "message": "Expected attempt 2, received 1",
        "expectedAttempt": 2,
        "receivedAttempt": 1,
    },
)
ATTEMPT_ID_MISMATCH = (
    409,
    {
        "error": "attempt_id_mismatch",
        "message": "Expected attempt_id att-2, received att-1",
        "expectedAttemptId": "att-2",
        "receivedAttemptId": "att-1",
    },
)
ATTEMPT_ALREADY_COMPLETED = (
    409,
    {
        "error": "attempt_already_completed",
        "message": "Attempt 1 already reported a terminal result; task state is RETRY_WAIT",
        "state": "RETRY_WAIT",
        "expectedAttempt": 1,
        "receivedAttempt": 1,
    },
)
TASK_ALREADY_TERMINAL = (
    409,
    {
        "error": "task_already_terminal",
        "message": "Task is already in terminal state: CANCELLED",
        "state": "CANCELLED",
    },
)
ATTEMPT_NOT_ACTIVE = (
    409,
    {
        "error": "attempt_not_active",
        "message": "No attempt is executing; task state is READY",
        "state": "READY",
    },
)
PUBLICATION_ALREADY_BOUND = (
    409,
    {
        "error": "publication_already_bound",
        "message": "This attempt already succeeded with a publication; no further task output "
        "can be published for it",
        "state": "SUCCEEDED",
    },
)
TASK_NOT_FOUND = (
    404,
    {"error": "task_not_found", "message": "Task not found: ct1_run-123_daily-sales"},
)
TASK_EXPIRED = (
    410,
    {"error": "task_expired", "message": "Task is no longer active", "state": "FAILED"},
)

_SHARED_FENCES = [
    ATTEMPT_MISMATCH,
    ATTEMPT_ID_MISMATCH,
    ATTEMPT_ALREADY_COMPLETED,
    ATTEMPT_NOT_ACTIVE,
    TASK_NOT_FOUND,
]
# Every refusal of each route that says the attempt is over:
# `task_input_read_authority`, `task_output_publication_authority` and
# `TaskLogScope::authorize`.
ROUTE_FENCES = {
    "input": [*_SHARED_FENCES, TASK_ALREADY_TERMINAL],
    "output": [*_SHARED_FENCES, TASK_ALREADY_TERMINAL, PUBLICATION_ALREADY_BOUND],
    "logs": [*_SHARED_FENCES, TASK_EXPIRED],
}

# A 401 also covers an expired token, so it does not prove the attempt is over.
INVALID_TOKEN = (401, {"error": "invalid_token", "message": "attempt_mismatch"})
CONCURRENT_PUBLISH = (
    409,
    {"code": "CONCURRENT_PUBLISH", "message": "another writer published first"},
)
_SHARED_FAILURES = [
    INVALID_TOKEN,
    CONCURRENT_PUBLISH,
    (409, {"code": "CONFLICT", "message": "conflict"}),
    (409, {"error": "concurrent_publish", "message": "another writer published first"}),
    (409, {"error": "task_already_terminal", "message": "refused", "reason": "unrelated"}),
    (409, None),
    (403, None),
    (404, None),
    (410, None),
]
ROUTE_FAILURES = {
    "input": [
        *_SHARED_FAILURES,
        (404, {"error": "input_not_found", "message": "No input named raw.orders"}),
    ],
    "output": [
        *_SHARED_FAILURES,
        (409, {"error": "output_conflict", "message": "A different output was already uploaded"}),
    ],
    "logs": [
        *_SHARED_FAILURES,
        (409, {"error": "logs_already_exist", "message": "Logs already exist"}),
    ],
}


def _cases(table: dict[str, list[tuple[int, dict[str, Any] | None]]]) -> list[Any]:
    return [
        pytest.param(
            route,
            status,
            body,
            id=f"{route}-{status}-{(body or {}).get('error') or (body or {}).get('code')}"
            + ("-unknown-reason" if body and "reason" in body else ""),
        )
        for route, refusals in table.items()
        for status, body in refusals
    ]


def _refused_on(route: str, error: ApiError) -> tuple[DispatchWorker, _Client]:
    """A worker whose ``route`` refuses, with an asset that uses all three routes."""
    client = _Client([CONTINUE])

    def refuse(**_kwargs: Any) -> None:
        raise error

    method = {
        "input": "read_task_input",
        "output": "upload_task_output",
        "logs": "upload_task_logs",
    }[route]
    setattr(client, method, refuse)

    def asset(_ctx: AssetContext, orders: Orders) -> pa.Table:
        if route == "input":
            orders.read()
        return pa.table({"value": [1]})

    return _worker(asset, client), client


@pytest.mark.parametrize(("route", "status", "body"), _cases(ROUTE_FENCES))
def test_attempt_fence_on_any_route_is_a_lost_lease(
    route: str, status: int, body: dict[str, Any]
) -> None:
    worker, client = _refused_on(route, _refusal(status, body))

    assert worker.handle_dispatch(_envelope()) is DispatchOutcome.LEASE_LOST
    assert client.completed == []


@pytest.mark.parametrize(("route", "status", "body"), _cases(ROUTE_FAILURES))
def test_other_refusals_are_not_a_lost_lease(
    route: str, status: int, body: dict[str, Any] | None
) -> None:
    worker, client = _refused_on(route, _refusal(status, body))
    envelope = _envelope()
    envelope.requires_visible_output = True

    assert worker.handle_dispatch(envelope) is DispatchOutcome.EXECUTED
    expected = "SUCCEEDED" if route == "logs" else "FAILED"
    assert [call["outcome"] for call in client.completed] == [expected]


def test_input_fence_is_a_lost_lease_even_if_the_run_is_cancelled_and_the_asset_hides_it() -> None:
    client = _Client([CONTINUE])

    def read(**_kwargs: Any) -> None:
        client.heartbeats = [CANCEL]
        client.wait_until_processed(client._beats + 1)
        raise _refusal(*TASK_ALREADY_TERMINAL)

    client.read_task_input = read  # type: ignore[method-assign]

    def asset(_ctx: AssetContext, orders: Orders) -> AssetOut:
        with contextlib.suppress(Exception):
            orders.read()
        return AssetOut([], row_count=1)

    assert _worker(asset, client).handle_dispatch(_envelope()) is DispatchOutcome.LEASE_LOST
    assert client.completed == []
