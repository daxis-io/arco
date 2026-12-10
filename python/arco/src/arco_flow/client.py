"""HTTP client for the Arco Flow control plane API."""

from __future__ import annotations

import json
import time
import warnings
from dataclasses import dataclass
from datetime import UTC
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import quote

import httpx

from arco_flow import __version__
from arco_flow.cli.config import ArcoFlowConfig

PARQUET_CONTENT_TYPE = "application/vnd.apache.parquet"
TASK_INPUT_CHECKSUM_HEADER = "x-arco-input-checksum-sha256"
_TASK_LOG_MAX_BYTES = 2 * 1024 * 1024
_TASK_LOG_UPLOAD_ATTEMPTS = 3
_TASK_LOG_RETRY_STATUSES = frozenset({429, 503})
_TASK_LOG_RETRY_WAIT_SECONDS = 15.0
_LOG_TRUNCATION_MARKER = b"[... log truncated ...]\n"


def _log_tail(data: bytes, budget: int) -> bytes:
    if len(data) <= budget:
        return data
    start = len(data) - (budget - len(_LOG_TRUNCATION_MARKER))
    # Move past a partial UTF-8 code point at the cut.
    while data[start] in range(0x80, 0xC0):
        start += 1
    return _LOG_TRUNCATION_MARKER + data[start:]


def _task_log_retry_delay(retry_after: str) -> float:
    try:
        delay = float(retry_after)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(retry_after)
        except ValueError:
            return 1.0
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=UTC)
        return max(0.0, retry_at.timestamp() - time.time())
    return delay if delay >= 0 else 1.0


class ApiError(RuntimeError):
    """HTTP API error."""

    def __init__(
        self,
        status_code: int,
        message: str,
        body: dict[str, Any] | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.body = body
        """Parsed JSON error object, when the response carried one."""
        self.retry_after = retry_after
        """Seconds from a numeric ``Retry-After`` header, when present."""


@dataclass
class ApiResponse:
    """Lightweight wrapper for API responses."""

    payload: dict[str, Any]


@dataclass(frozen=True)
class TaskInputData:
    """The bytes of one upstream input, as served by Arco."""

    data: bytes
    """One Parquet file."""
    checksum_sha256: str | None
    """Lowercase hex SHA-256 Arco sent for the bytes, when it sent one."""


def _resolve_callback_task_id(
    *,
    task_id: str | None,
    task_key: str | None,
) -> str:
    if task_id and task_id.strip():
        return task_id
    if task_key and task_key.strip():
        return task_key
    msg = "task_id or task_key is required"
    raise ValueError(msg)


class ArcoFlowApiClient:
    """HTTP client for Arco Flow API endpoints."""

    def __init__(self, config: ArcoFlowConfig, *, timeout: float = 30.0) -> None:
        self._config = config
        self._base_url = config.api_url.rstrip("/")
        self._client = httpx.Client(timeout=timeout)

    def close(self) -> None:
        """Close the underlying HTTP client."""
        self._client.close()

    def __enter__(self) -> ArcoFlowApiClient:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:  # noqa: ANN001
        self.close()

    def _build_headers(
        self,
        *,
        idempotency_key: str | None = None,
        task_token: str | None = None,
        tenant_id: str | None = None,
        workspace_id: str | None = None,
        user_id: str | None = None,
    ) -> dict[str, str]:
        headers: dict[str, str] = {
            "User-Agent": f"arco-flow-cli/{__version__}",
        }

        if self._config.debug:
            resolved_tenant = self._config.tenant_id if tenant_id is None else tenant_id
            resolved_workspace = self._config.workspace_id if workspace_id is None else workspace_id
            resolved_user = self._config.user_id if user_id is None else user_id
            if resolved_tenant:
                headers["X-Tenant-Id"] = resolved_tenant
            if resolved_workspace:
                headers["X-Workspace-Id"] = resolved_workspace
            if resolved_user:
                headers["X-User-Id"] = resolved_user

        token = task_token or self._config.api_key.get_secret_value()
        if token:
            headers["Authorization"] = f"Bearer {token}"

        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key

        return headers

    def _url(self, path: str, *, base_url: str | None = None) -> str:
        resolved = (base_url or self._base_url).rstrip("/")
        return f"{resolved}/api/v1{path}"

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        base_url: str | None = None,
    ) -> dict[str, Any]:
        response = self._client.request(
            method,
            self._url(path, base_url=base_url),
            json=json_body,
            params=params,
            headers=headers,
        )
        self._raise_for_status(response)
        return response.json()

    def _request_text(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        base_url: str | None = None,
    ) -> str:
        response = self._client.request(
            method,
            self._url(path, base_url=base_url),
            params=params,
            headers=headers,
        )
        self._raise_for_status(response)
        return response.text

    @staticmethod
    def _raise_for_status(response: httpx.Response) -> None:
        if response.is_success:
            return
        message = response.text
        body: dict[str, Any] | None = None
        try:
            data = response.json()
        except json.JSONDecodeError:
            data = None
        if isinstance(data, dict):
            body = data
            message = data.get("message") or data.get("error") or data.get("detail") or message
        retry_after: float | None = None
        try:
            retry_after = float(response.headers.get("Retry-After", ""))
        except ValueError:
            retry_after = None
        if retry_after is not None and retry_after < 0:
            retry_after = None
        raise ApiError(
            response.status_code, f"{response.status_code}: {message}", body, retry_after
        )

    def deploy_manifest(
        self,
        *,
        workspace_id: str,
        manifest_json: str,
        idempotency_key: str | None = None,
    ) -> ApiResponse:
        payload = json.loads(manifest_json)
        headers = self._build_headers(
            idempotency_key=idempotency_key,
            workspace_id=workspace_id,
        )
        response = self._request_json(
            "POST",
            f"/workspaces/{workspace_id}/manifests",
            json_body=payload,
            headers=headers,
        )
        return ApiResponse(payload=response)

    def trigger_run(
        self,
        *,
        workspace_id: str,
        selection: list[str],
        partitions: list[dict[str, str]] | None = None,
        partition_key: str | None = None,
        include_upstream: bool = False,
        include_downstream: bool = False,
        run_key: str | None = None,
    ) -> ApiResponse:
        headers = self._build_headers(workspace_id=workspace_id)

        if partitions is None:
            partitions = []

        if partition_key == "":
            raise ValueError("partition_key cannot be empty")

        if partition_key and partitions:
            raise ValueError("use either partition_key or partitions, not both")

        payload: dict[str, Any] = {
            "selection": selection,
        }
        if partition_key:
            payload["partitionKey"] = partition_key
        elif partitions:
            payload["partitions"] = partitions

        if include_upstream:
            payload["includeUpstream"] = True
        if include_downstream:
            payload["includeDownstream"] = True

        if run_key:
            payload["runKey"] = run_key

        response = self._request_json(
            "POST",
            f"/workspaces/{workspace_id}/runs",
            json_body=payload,
            headers=headers,
        )
        return ApiResponse(payload=response)

    def list_runs(
        self,
        *,
        workspace_id: str,
        limit: int,
    ) -> ApiResponse:
        headers = self._build_headers(workspace_id=workspace_id)
        response = self._request_json(
            "GET",
            f"/workspaces/{workspace_id}/runs",
            params={"limit": limit},
            headers=headers,
        )
        return ApiResponse(payload=response)

    def get_run(self, *, workspace_id: str, run_id: str) -> ApiResponse:
        headers = self._build_headers(workspace_id=workspace_id)
        response = self._request_json(
            "GET",
            f"/workspaces/{workspace_id}/runs/{run_id}",
            headers=headers,
        )
        return ApiResponse(payload=response)

    def rerun_run(
        self,
        *,
        workspace_id: str,
        run_id: str,
        mode: str,  # "fromFailure" or "subset"
        selection: list[str] | None = None,
        include_upstream: bool = False,
        include_downstream: bool = False,
        run_key: str | None = None,
        labels: dict[str, str] | None = None,
    ) -> ApiResponse:
        headers = self._build_headers(workspace_id=workspace_id)

        if selection is None:
            selection = []

        payload: dict[str, Any] = {
            "mode": mode,
            "selection": selection,
        }

        if include_upstream:
            payload["includeUpstream"] = True
        if include_downstream:
            payload["includeDownstream"] = True

        if run_key:
            payload["runKey"] = run_key
        if labels:
            payload["labels"] = labels

        response = self._request_json(
            "POST",
            f"/workspaces/{workspace_id}/runs/{run_id}/rerun",
            json_body=payload,
            headers=headers,
        )
        return ApiResponse(payload=response)

    def upload_logs(
        self,
        *,
        workspace_id: str,
        run_id: str,
        task_key: str,
        attempt: int,
        stdout: str,
        stderr: str,
        task_token: str | None = None,
        callback_base_url: str | None = None,
    ) -> ApiResponse:
        """Upload logs to a legacy server that still accepts workspace uploads."""
        warnings.warn(
            "upload_logs is deprecated. New servers return 410. Use upload_task_logs "
            "with the dispatched attempt's task token before completing the task.",
            DeprecationWarning,
            stacklevel=2,
        )
        headers = self._build_headers(workspace_id=workspace_id, task_token=task_token)
        payload = {
            "taskKey": task_key,
            "attempt": attempt,
            "stdout": stdout,
            "stderr": stderr,
        }
        response = self._request_json(
            "POST",
            f"/workspaces/{workspace_id}/runs/{run_id}/logs",
            json_body=payload,
            headers=headers,
            base_url=callback_base_url,
        )
        return ApiResponse(payload=response)

    def upload_task_logs(
        self,
        *,
        task_id: str,
        attempt: int,
        attempt_id: str,
        stdout: str,
        stderr: str,
        task_token: str,
        callback_base_url: str | None = None,
    ) -> ApiResponse:
        """Upload captured output using the dispatched attempt's token."""
        out, err = stdout.encode(errors="replace"), stderr.encode(errors="replace")
        if len(out) + len(err) > _TASK_LOG_MAX_BYTES:
            half = _TASK_LOG_MAX_BYTES // 2
            out_budget = _TASK_LOG_MAX_BYTES - min(len(err), half)
            err_budget = _TASK_LOG_MAX_BYTES - min(len(out), half)
            out, err = _log_tail(out, out_budget), _log_tail(err, err_budget)
        headers = self._build_headers(task_token=task_token)
        headers["Content-Type"] = "application/octet-stream"
        url = self._url(f"/tasks/{task_id}/logs", base_url=callback_base_url)
        content = b"".join((len(out).to_bytes(4, "big"), out, err))
        remaining_wait = _TASK_LOG_RETRY_WAIT_SECONDS
        for upload_attempt in range(1, _TASK_LOG_UPLOAD_ATTEMPTS + 1):
            response = self._client.request(
                "POST",
                url,
                params={"attempt": attempt, "attemptId": attempt_id},
                content=content,
                headers=headers,
            )
            if (
                response.status_code not in _TASK_LOG_RETRY_STATUSES
                or upload_attempt == _TASK_LOG_UPLOAD_ATTEMPTS
            ):
                break
            delay = _task_log_retry_delay(response.headers.get("Retry-After", ""))
            # Give up rather than retry before the server's requested time.
            if delay > remaining_wait:
                break
            time.sleep(delay)
            remaining_wait -= delay
        self._raise_for_status(response)
        return ApiResponse(payload=response.json())

    def get_logs(
        self,
        *,
        workspace_id: str,
        run_id: str,
        task_key: str | None = None,
    ) -> str:
        headers = self._build_headers(workspace_id=workspace_id)
        params = {"taskKey": task_key} if task_key else None
        return self._request_text(
            "GET",
            f"/workspaces/{workspace_id}/runs/{run_id}/logs",
            params=params,
            headers=headers,
        )

    def task_started(
        self,
        *,
        task_key: str | None = None,
        task_id: str | None = None,
        attempt: int,
        attempt_id: str,
        worker_id: str,
        traceparent: str | None,
        started_at: str,
        task_token: str,
        callback_base_url: str | None = None,
    ) -> ApiResponse:
        callback_task_id = _resolve_callback_task_id(task_id=task_id, task_key=task_key)
        headers = self._build_headers(task_token=task_token)
        payload = {
            "attempt": attempt,
            "attemptId": attempt_id,
            "workerId": worker_id,
            "traceparent": traceparent,
            "startedAt": started_at,
        }
        response = self._request_json(
            "POST",
            f"/tasks/{callback_task_id}/started",
            json_body=payload,
            headers=headers,
            base_url=callback_base_url,
        )
        return ApiResponse(payload=response)

    def task_heartbeat(
        self,
        *,
        task_key: str | None = None,
        task_id: str | None = None,
        attempt: int,
        attempt_id: str,
        worker_id: str,
        traceparent: str | None,
        task_token: str,
        callback_base_url: str | None = None,
        heartbeat_at: str | None = None,
        progress_pct: int | None = None,
        message: str | None = None,
    ) -> ApiResponse:
        callback_task_id = _resolve_callback_task_id(task_id=task_id, task_key=task_key)
        headers = self._build_headers(task_token=task_token)
        payload: dict[str, Any] = {
            "attempt": attempt,
            "attemptId": attempt_id,
            "workerId": worker_id,
            "traceparent": traceparent,
        }
        if heartbeat_at is not None:
            payload["heartbeatAt"] = heartbeat_at
        if progress_pct is not None:
            if isinstance(progress_pct, bool) or not isinstance(progress_pct, int):
                msg = "progress_pct must be an integer from 0 to 100"
                raise ValueError(msg)
            if progress_pct < 0 or progress_pct > 100:
                msg = "progress_pct must be between 0 and 100"
                raise ValueError(msg)
            payload["progressPct"] = progress_pct
        if message is not None:
            payload["message"] = message

        response = self._client.request(
            "POST",
            self._url(f"/tasks/{callback_task_id}/heartbeat", base_url=callback_base_url),
            json=payload,
            headers=headers,
        )
        self._raise_for_status(response)
        if not response.content or not response.text.strip():
            return ApiResponse(
                payload={
                    "acknowledged": True,
                    "shouldCancel": False,
                },
            )
        return ApiResponse(payload=response.json())

    def upload_task_output(
        self,
        *,
        task_key: str | None = None,
        task_id: str | None = None,
        attempt: int,
        attempt_id: str,
        data: bytes,
        task_token: str,
        callback_base_url: str | None = None,
    ) -> ApiResponse:
        """Upload one attempt's Parquet output through the task-token route.

        Arco chooses the storage key from the attempt scope, writes the bytes
        create-only, and answers with the unverified publication descriptor
        to send in the completion callback. No storage credentials are used.

        Args:
            task_key: Legacy task key, used only when ``task_id`` is absent.
            task_id: Opaque callback task id from the dispatch envelope.
            attempt: Current one-indexed attempt number.
            attempt_id: Current attempt identifier.
            data: The bytes of exactly one Parquet file.
            task_token: Task-scoped bearer token from the dispatch envelope.
            callback_base_url: API base URL from the dispatch envelope.

        Returns:
            The ``{"created": bool, "publication": {...}}`` response.
        """
        callback_task_id = _resolve_callback_task_id(task_id=task_id, task_key=task_key)
        headers = self._build_headers(task_token=task_token)
        headers["Content-Type"] = PARQUET_CONTENT_TYPE
        response = self._client.request(
            "PUT",
            self._url(f"/tasks/{callback_task_id}/output", base_url=callback_base_url),
            params={"attempt": attempt, "attemptId": attempt_id},
            content=data,
            headers=headers,
        )
        self._raise_for_status(response)
        return ApiResponse(payload=response.json())

    def read_task_input(
        self,
        *,
        task_key: str | None = None,
        task_id: str | None = None,
        input_name: str,
        attempt: int,
        attempt_id: str,
        task_token: str,
        callback_base_url: str | None = None,
    ) -> TaskInputData:
        """Read one verified upstream input through the task-token route.

        Arco serves the upstream task's owner-verified Parquet output after
        checking it against its verified descriptor. No storage credentials
        are used.

        Args:
            task_key: Legacy task key, used only when ``task_id`` is absent.
            task_id: Opaque callback task id from the dispatch envelope.
            input_name: Input name from the envelope's ``inputs`` bindings.
            attempt: Current one-indexed attempt number.
            attempt_id: Current attempt identifier.
            task_token: Task-scoped bearer token from the dispatch envelope.
            callback_base_url: API base URL from the dispatch envelope.

        Returns:
            The Parquet bytes and the checksum Arco sent for them.
        """
        callback_task_id = _resolve_callback_task_id(task_id=task_id, task_key=task_key)
        headers = self._build_headers(task_token=task_token)
        headers["Accept"] = PARQUET_CONTENT_TYPE
        response = self._client.request(
            "GET",
            self._url(
                f"/tasks/{callback_task_id}/inputs/{quote(input_name, safe='')}",
                base_url=callback_base_url,
            ),
            params={"attempt": attempt, "attemptId": attempt_id},
            headers=headers,
        )
        self._raise_for_status(response)
        return TaskInputData(
            data=response.content,
            checksum_sha256=response.headers.get(TASK_INPUT_CHECKSUM_HEADER),
        )

    def task_completed(
        self,
        *,
        task_key: str | None = None,
        task_id: str | None = None,
        attempt: int,
        attempt_id: str,
        worker_id: str,
        traceparent: str | None,
        outcome: str,
        completed_at: str,
        output: dict[str, Any] | None,
        error: dict[str, Any] | None,
        task_token: str,
        callback_base_url: str | None = None,
    ) -> ApiResponse:
        callback_task_id = _resolve_callback_task_id(task_id=task_id, task_key=task_key)
        headers = self._build_headers(task_token=task_token)
        payload: dict[str, Any] = {
            "attempt": attempt,
            "attemptId": attempt_id,
            "workerId": worker_id,
            "traceparent": traceparent,
            "outcome": outcome,
            "completedAt": completed_at,
        }
        if output is not None:
            payload["output"] = output
        if error is not None:
            payload["error"] = error
        response = self._request_json(
            "POST",
            f"/tasks/{callback_task_id}/completed",
            json_body=payload,
            headers=headers,
            base_url=callback_base_url,
        )
        return ApiResponse(payload=response)
