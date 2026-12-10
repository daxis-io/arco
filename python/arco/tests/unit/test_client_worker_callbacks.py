"""Tests for worker lifecycle callback request shapes."""

from __future__ import annotations

from email.utils import formatdate
from typing import Any

import httpx
import pytest

from arco_flow.cli.config import ArcoFlowConfig
from arco_flow.client import ApiError, ArcoFlowApiClient


def _client_with_capture(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[ArcoFlowApiClient, dict[str, Any]]:
    client = ArcoFlowApiClient(
        ArcoFlowConfig(debug=True, api_url="https://api.example"),
    )
    captured: dict[str, Any] = {}

    def fake_request_json(  # noqa: ANN001
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        base_url: str | None = None,
    ) -> dict[str, Any]:
        captured["method"] = method
        captured["path"] = path
        captured["json_body"] = json_body
        captured["params"] = params
        captured["headers"] = headers
        captured["base_url"] = base_url
        return {"ok": True}

    monkeypatch.setattr(client, "_request_json", fake_request_json)
    return client, captured


def test_task_started_uses_opaque_task_id_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, captured = _client_with_capture(monkeypatch)

    client.task_started(
        task_id="ct1_run-123_daily-sales",
        task_key="analytics.daily_sales",
        attempt=1,
        attempt_id="att-1",
        worker_id="worker-1",
        traceparent=None,
        started_at="2026-01-01T00:00:00Z",
        task_token="token",
        callback_base_url="https://callbacks.example",
    )

    assert captured["method"] == "POST"
    assert captured["path"] == "/tasks/ct1_run-123_daily-sales/started"
    assert captured["base_url"] == "https://callbacks.example"


def test_task_started_falls_back_to_task_key_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, captured = _client_with_capture(monkeypatch)

    client.task_started(
        task_key="analytics.daily_sales",
        attempt=1,
        attempt_id="att-1",
        worker_id="worker-1",
        traceparent=None,
        started_at="2026-01-01T00:00:00Z",
        task_token="token",
        callback_base_url="https://callbacks.example",
    )

    assert captured["path"] == "/tasks/analytics.daily_sales/started"


def test_task_completed_uses_task_id_and_omits_missing_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, captured = _client_with_capture(monkeypatch)

    client.task_completed(
        task_id="ct1_run-123_daily-sales",
        task_key="analytics.daily_sales",
        attempt=1,
        attempt_id="att-1",
        worker_id="worker-1",
        traceparent=None,
        outcome="SUCCEEDED",
        completed_at="2026-01-01T00:01:00Z",
        output=None,
        error=None,
        task_token="token",
        callback_base_url="https://callbacks.example",
    )

    body = captured["json_body"]
    assert captured["method"] == "POST"
    assert captured["path"] == "/tasks/ct1_run-123_daily-sales/completed"
    assert isinstance(body, dict)
    assert "output" not in body
    assert "result" not in body


def test_upload_logs_warns_and_uses_legacy_endpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, captured = _client_with_capture(monkeypatch)
    dispatch_token = "-".join(("dispatch", "token"))

    with pytest.warns(DeprecationWarning, match="upload_task_logs"):
        client.upload_logs(
            workspace_id="workspace-b",
            run_id="run-123",
            task_key="analytics.daily_sales",
            attempt=1,
            stdout="task output",
            stderr="",
            task_token=dispatch_token,
            callback_base_url="https://callbacks.example",
        )

    assert captured["method"] == "POST"
    assert captured["path"] == "/workspaces/workspace-b/runs/run-123/logs"
    assert captured["headers"]["Authorization"] == f"Bearer {dispatch_token}"
    assert captured["base_url"] == "https://callbacks.example"


@pytest.mark.parametrize("mode", ["raw", "stdout-truncated", "both-truncated"])
def test_upload_task_logs_uses_attempt_scoped_callback(mode: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.host == "callbacks.example"
        assert request.url.path == "/api/v1/tasks/ct1_task/logs"
        assert dict(request.url.params) == {"attempt": "1", "attemptId": "attempt-1"}
        assert request.headers["authorization"] == f"Bearer {task_token}"
        assert request.headers["content-type"] == "application/octet-stream"
        assert len(request.content) <= cap + 4
        stdout_size = int.from_bytes(request.content[:4], "big")
        stdout = request.content[4 : 4 + stdout_size].decode("utf-8")
        stderr = request.content[4 + stdout_size :].decode("utf-8")
        marker = "[... log truncated ...]\n"
        if mode == "raw":
            assert stdout == "hello 🦀"
        else:
            assert stdout.startswith(marker)
            assert "drop this" not in stdout
            assert stdout.endswith("keep this 🦀")
        if mode == "both-truncated":
            assert stderr.startswith(marker)
            assert stderr.endswith("stderr stays")
        else:
            assert stderr == "stderr stays"
        return httpx.Response(200, json={"path": "logs/example"})

    cap = 2 * 1024 * 1024
    task_token = "-".join(("task", "token"))
    stdout = "hello 🦀" if mode == "raw" else "drop this" + "🦀" * (cap // 4) + "keep this 🦀"
    stderr = "\x00" * cap + "stderr stays" if mode == "both-truncated" else "stderr stays"
    with ArcoFlowApiClient(ArcoFlowConfig(api_url="https://api.example")) as client:
        client.close()
        client._client = httpx.Client(transport=httpx.MockTransport(handler))
        client.upload_task_logs(
            task_id="ct1_task",
            attempt=1,
            attempt_id="attempt-1",
            stdout=stdout,
            stderr=stderr,
            task_token=task_token,
            callback_base_url="https://callbacks.example",
        )


def _upload_with_responses(
    monkeypatch: pytest.MonkeyPatch,
    replies: list[tuple[int, str | None]],
    expected_waits: list[float],
    expected_status: int | None = None,
) -> None:
    waits: list[float] = []
    bodies: list[bytes] = []
    responses = iter(replies)

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(request.content)
        status, retry_after = next(responses)
        headers = {} if retry_after is None else {"Retry-After": retry_after}
        return httpx.Response(status, headers=headers, json={"path": "logs/example"})

    monkeypatch.setattr("time.sleep", waits.append)
    with ArcoFlowApiClient(ArcoFlowConfig(api_url="https://api.example")) as client:
        client.close()
        client._client = httpx.Client(transport=httpx.MockTransport(handler))
        task_token = "-".join(("task", "token"))

        def send() -> None:
            client.upload_task_logs(
                task_id="ct1_task",
                attempt=1,
                attempt_id="attempt-1",
                stdout="log tail",
                stderr="",
                task_token=task_token,
            )

        if expected_status is None:
            send()
        else:
            with pytest.raises(ApiError) as error:
                send()
            assert error.value.status_code == expected_status

    assert waits == expected_waits
    assert bodies == [b"\x00\x00\x00\x08log tail"] * len(replies)


@pytest.mark.parametrize("status", [429, 503])
def test_log_upload_honors_retry_after(monkeypatch: pytest.MonkeyPatch, status: int) -> None:
    _upload_with_responses(monkeypatch, [(status, "2"), (200, None)], [2.0])


def test_log_upload_honors_http_date_retry_after(monkeypatch: pytest.MonkeyPatch) -> None:
    now = 1_900_000_000
    monkeypatch.setattr("time.time", lambda: now)
    retry_at = formatdate(now + 3, usegmt=True)
    _upload_with_responses(monkeypatch, [(429, retry_at), (200, None)], [3.0])


@pytest.mark.parametrize(
    ("replies", "waits"),
    [
        ([(503, None), (503, None), (503, None)], [1.0, 1.0]),
        ([(503, "8"), (503, "8")], [8.0]),
        ([(503, "16")], []),
    ],
    ids=["attempt-cap", "total-wait-cap", "first-wait-over-cap"],
)
def test_log_upload_gives_up_at_retry_cap(
    monkeypatch: pytest.MonkeyPatch,
    replies: list[tuple[int, str | None]],
    waits: list[float],
) -> None:
    _upload_with_responses(monkeypatch, replies, waits, expected_status=503)


@pytest.mark.parametrize("status", [409, 413])
def test_log_upload_does_not_retry_permanent_rejection(
    monkeypatch: pytest.MonkeyPatch, status: int,
) -> None:
    _upload_with_responses(monkeypatch, [(status, "1")], [], expected_status=status)
