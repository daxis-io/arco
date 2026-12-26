"""Minimal worker HTTP server for executing dispatched tasks."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import hmac
import inspect
import io
import json
import os
import socket
import sys
import threading
import time
import traceback
from collections import OrderedDict
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from socketserver import ThreadingMixIn
from typing import TYPE_CHECKING, Any, TextIO, cast
from urllib.parse import urlsplit, urlunsplit

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

import httpx
import structlog
from rich.console import Console

from arco_flow._internal.introspection import extract_dependencies
from arco_flow.cli.config import ArcoFlowConfig, get_config
from arco_flow.client import ApiError, ApiResponse, ArcoFlowApiClient
from arco_flow.context import AssetContext
from arco_flow.manifest.discovery import AssetDiscovery, AssetDiscoveryError
from arco_flow.types import AssetIn, AssetOut, PartitionKey
from arco_flow.worker.inputs import InputScope, TaskInputError, TaskInputs, read_input
from arco_flow.worker.output import (
    PERMANENT_UPLOAD_CONFLICTS,
    TaskOutputError,
    TaskOutputUploadError,
    is_tabular,
    missing_output_error,
    serialize_parquet,
    unwrap_output,
)

console = Console()
err_console = Console(stderr=True)
logger = structlog.get_logger()

DISPATCH_SECRET_HEADER = "X-Arco-Dispatch-Secret"


class _ThreadLocalStream:
    """Delegate writes to a task-local buffer without reassigning global streams."""

    def __init__(self, fallback: TextIO) -> None:
        self._fallback = fallback
        self._local = threading.local()

    def _target(self) -> TextIO:
        target = getattr(self._local, "target", None)
        return self._fallback if target is None else target

    def __getattr__(self, name: str) -> object:
        return cast("object", getattr(self._target(), name))

    @contextlib.contextmanager
    def capture(self, target: TextIO) -> Iterator[None]:
        previous = getattr(self._local, "target", None)
        self._local.target = target
        try:
            yield
        finally:
            if previous is None:
                del self._local.target
            else:
                self._local.target = previous

    def write(self, value: str) -> int:
        return self._target().write(value)

    def flush(self) -> None:
        self._target().flush()

    def isatty(self) -> bool:
        return self._target().isatty()

    def fileno(self) -> int:
        return self._target().fileno()

    @property
    def encoding(self) -> str | None:
        return self._fallback.encoding

    @property
    def errors(self) -> str | None:
        return self._fallback.errors


_STREAM_PROXY_LOCK = threading.Lock()


def _install_thread_local_stream_proxies() -> tuple[_ThreadLocalStream, _ThreadLocalStream]:
    """Install one process-wide proxy per stream, preserving thread-local capture targets."""
    with _STREAM_PROXY_LOCK:
        if isinstance(sys.stdout, _ThreadLocalStream):
            stdout_proxy = sys.stdout
        else:
            stdout_proxy = _ThreadLocalStream(sys.stdout)
            sys.stdout = cast("TextIO", stdout_proxy)

        if isinstance(sys.stderr, _ThreadLocalStream):
            stderr_proxy = sys.stderr
        else:
            stderr_proxy = _ThreadLocalStream(sys.stderr)
            sys.stderr = cast("TextIO", stderr_proxy)

    return stdout_proxy, stderr_proxy


@contextlib.contextmanager
def _capture_task_output(stdout: TextIO, stderr: TextIO) -> Iterator[None]:
    stdout_proxy, stderr_proxy = _install_thread_local_stream_proxies()
    with stdout_proxy.capture(stdout), stderr_proxy.capture(stderr):
        yield


# Heartbeat timing. The control plane force-fails a RUNNING task after
# `heartbeat_timeout_sec` (300s at the planner default) plus a 30s grace
# (`RUNNING_TASK_STALENESS_GRACE` in
# crates/arco-flow/src/orchestration/controllers/anti_entropy.rs). The worker
# heartbeats at `heartbeat_timeout_sec / HEARTBEAT_INTERVAL_DIVISOR`, clamped
# to [HEARTBEAT_MIN_INTERVAL_SECONDS, HEARTBEAT_MAX_INTERVAL_SECONDS] — 60s at
# defaults — so several consecutive heartbeats must be lost before the
# force-fail window can expire (issue #367).
DEFAULT_HEARTBEAT_TIMEOUT_SECONDS = 300
HEARTBEAT_INTERVAL_DIVISOR = 5
HEARTBEAT_MIN_INTERVAL_SECONDS = 5.0
HEARTBEAT_MAX_INTERVAL_SECONDS = 60.0

# How long a cancelled attempt keeps renewing its lease while its code stops
# (ADR-023). After that it sends no more heartbeats, so code that ignores the
# cancel cannot hold the lease forever.
CANCEL_GRACE_SECONDS = 30.0

# Smallest heartbeat timeout the control plane will plan, mirroring
# `MIN_HEARTBEAT_TIMEOUT_SEC` in
# crates/arco-flow/src/orchestration/controllers/run_request_processor.rs.
#
# Zero used to be representable and meant two different things: the control
# plane read it as "reap after the 30s grace alone", while this worker read
# `heartbeat_timeout_sec or DEFAULT` and heartbeated as if the timeout were
# 300s. A task planned with zero was therefore reaped roughly a minute before
# its worker's first heartbeat. The planner now refuses to emit a value below
# this floor, and an envelope carrying one is treated as malformed here rather
# than being silently reinterpreted.
MIN_HEARTBEAT_TIMEOUT_SECONDS = 30

# Output uploads that find the API at its concurrent-upload limit (503) or a
# proxy rate limit (429) are retried this many times in total, waiting for the
# response's Retry-After (at most UPLOAD_BUSY_MAX_DELAY_SECONDS) in between.
UPLOAD_BUSY_STATUSES = frozenset({429, 503})
UPLOAD_BUSY_ATTEMPTS = 5
UPLOAD_BUSY_MAX_DELAY_SECONDS = 10.0
COMPLETION_ATTEMPTS = 5

# Bounded memory for dispatch deduplication (issue #328).
RECENT_DISPATCH_LIMIT = 1024

# Control-plane error codes that authoritatively say "this attempt is finished".
#
# Process-local dedup cannot cover the crash window between a durable
# `task_completed` and the worker recording it: the replacement process starts
# with an empty set and would re-execute the asset on redelivery. Only the
# control plane knows the attempt already reported a terminal result, and it
# says so on `task_started`.
LEASE_LOSS_REASONS = frozenset({"lease_expired", "attempt_superseded", "not_running"})
TERMINAL_ATTEMPT_ERROR_CODES = frozenset(
    {
        "task_already_terminal",
        "attempt_already_completed",
        "attempt_mismatch",
        "attempt_id_mismatch",
    }
)


class DispatchClaim(Enum):
    """Outcome of atomically classifying a dispatch id for execution."""

    CLAIMED = "claimed"
    """No other delivery holds this dispatch id; this delivery executes."""

    IN_FLIGHT = "in_flight"
    """Another delivery is executing it right now; its outcome is unknown."""

    COMPLETED = "completed"
    """A previous delivery reported a terminal result for it."""


class LeaseLostError(Exception):
    """Stops execution at a cooperative SDK boundary after lease loss."""


class AttemptCancelledError(Exception):
    """Stops execution at a cooperative SDK boundary after a cancel request."""


class DispatchOutcome(Enum):
    """What the HTTP transport must do after a dispatch delivery."""

    EXECUTED = "executed"
    """The asset ran and its terminal result was reported."""

    ALREADY_TERMINAL = "already_terminal"
    """The attempt was already finished; acknowledge without re-executing."""

    RETRY_LATER = "retry_later"
    """The owner's outcome is not known yet; the delivery must be retried."""

    LEASE_LOST = "lease_lost"
    """The control plane fenced this attempt; acknowledge without another callback."""

    CANCELLED = "cancelled"
    """The run was cancelled and the asset has stopped; acknowledge the delivery."""


def heartbeat_interval_seconds(heartbeat_timeout_sec: int | None) -> float:
    """Choose the heartbeat interval for a task attempt.

    Args:
        heartbeat_timeout_sec: Timeout carried by the dispatch envelope, or
            None for envelopes from older control planes (the planner default
            of 300s is assumed).

    Returns:
        Seconds between heartbeats, well under the staleness threshold.

    Raises:
        ValueError: If the envelope carries a timeout below
            `MIN_HEARTBEAT_TIMEOUT_SECONDS`. Such a value has no consistent
            meaning across the control plane and this worker, so it is
            rejected rather than reinterpreted.
    """
    if heartbeat_timeout_sec is None:
        timeout = DEFAULT_HEARTBEAT_TIMEOUT_SECONDS
    elif heartbeat_timeout_sec < MIN_HEARTBEAT_TIMEOUT_SECONDS:
        msg = (
            f"heartbeat_timeout_sec {heartbeat_timeout_sec} is below the "
            f"{MIN_HEARTBEAT_TIMEOUT_SECONDS}s floor shared with the control plane; "
            "refusing to guess an interval the reaper does not agree with"
        )
        raise ValueError(msg)
    else:
        timeout = heartbeat_timeout_sec
    interval = timeout / HEARTBEAT_INTERVAL_DIVISOR
    return min(HEARTBEAT_MAX_INTERVAL_SECONDS, max(HEARTBEAT_MIN_INTERVAL_SECONDS, interval))


class HeartbeatSender:
    """Posts periodic heartbeats and tracks cancellation and lease loss.

    A cancelled attempt keeps its lease while its code stops, so heartbeats
    continue for ``CANCEL_GRACE_SECONDS`` after the first ``shouldCancel``.
    Then they end, and the attempt is lost once its last deadline passes. A
    reply that lands after the grace period does not renew the lease either.

    The heartbeat thread and the dispatch thread share this state, so every
    change to it, and the choice of the terminal report, happens under a lock.
    """

    def __init__(
        self,
        post: Callable[[], object],
        interval_seconds: float,
        heartbeat_timeout_seconds: int | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._post = post
        self._interval_seconds = interval_seconds
        timeout = heartbeat_timeout_seconds or DEFAULT_HEARTBEAT_TIMEOUT_SECONDS
        self._clock = clock
        self._deadline_seconds = timeout * 2 / 3
        self._deadline = clock() + self._deadline_seconds
        self._lock = threading.RLock()
        self._lost = False
        self._cancelled = False
        self._report_chosen = False
        self._grace_deadline: float | None = None
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run,
            daemon=True,
            name="arco-task-heartbeat",
        )

    @property
    def lost(self) -> bool:
        """Whether lease loss or a local deadline fenced the attempt."""
        with self._lock:
            if self._clock() >= self._deadline:
                self._lost = True
            return self._lost

    @property
    def cancelled(self) -> bool:
        """Whether the control plane asked this attempt to stop."""
        with self._lock:
            return self._cancelled

    @property
    def should_stop(self) -> bool:
        """Whether the attempt must not begin more work."""
        return self.lost or self.cancelled

    def checkpoint(self) -> None:
        """Stop the attempt here if it must not continue; a lost lease wins.

        Raises:
            LeaseLostError: The attempt no longer holds its lease.
            AttemptCancelledError: The run was cancelled.
        """
        if self.lost:
            raise LeaseLostError
        if self.cancelled:
            raise AttemptCancelledError

    def start(self) -> None:
        """Start sending periodic heartbeats."""
        self._thread.start()

    def fence(self) -> None:
        """Fence the attempt before a cooperative SDK boundary."""
        with self._lock:
            self._lost = True

    def choose_report(self, outcome: str) -> str | None:
        """Choose the attempt's one terminal report, once its code has stopped.

        A cancel or lease loss recorded before this call decides the report. A
        cancel that arrives later is ignored, because the chosen report may
        already have been accepted. A later lease loss is still recorded and
        stops further delivery attempts.

        Args:
            outcome: The outcome the attempt reached on its own.

        Returns:
            The outcome to report, or None if the lease is lost and nothing
            may be sent.
        """
        with self._lock:
            self._report_chosen = True
            if self.lost:
                return None
            return "CANCELLED" if self._cancelled else outcome

    def stop(self, timeout_seconds: float = 5.0) -> None:
        """Stop the sender and bound the wait for an in-flight heartbeat."""
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=timeout_seconds)

    def _run(self) -> None:
        while not self._stop.wait(self._interval_seconds):
            if self.lost:
                self.fence()
                return
            if self._grace_deadline is not None and self._clock() >= self._grace_deadline:
                return
            try:
                response = self._post()
                self._record_reply(getattr(response, "payload", response))
            except ApiError as exc:
                if _is_lease_lost(exc):
                    self.fence()
                    return
                err_console.print(f"[yellow]![/yellow] Task heartbeat failed: {exc}")
            except Exception as exc:
                err_console.print(f"[yellow]![/yellow] Task heartbeat failed: {exc}")

    def _record_reply(self, payload: object) -> None:
        """Apply one heartbeat reply: note a cancel, then renew the lease if allowed."""
        if not isinstance(payload, dict):
            return
        with self._lock:
            now = self._clock()
            if payload.get("shouldCancel") and not self._cancelled and not self._report_chosen:
                self._cancelled = True
                self._grace_deadline = now + CANCEL_GRACE_SECONDS
            if payload.get("acknowledged") is not True:
                return
            if now >= self._deadline:
                self.fence()
            elif self._grace_deadline is None or now < self._grace_deadline:
                self._deadline = now + self._deadline_seconds


def _now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _error_code(error: ApiError) -> str | None:
    body = error.body or {}
    code = body.get("error")
    return code if isinstance(code, str) else None


def _is_lease_lost(error: ApiError) -> bool:
    """Whether an authenticated callback has been fenced by the control plane."""
    code = _error_code(error)
    if error.status_code == HTTPStatus.NOT_FOUND:
        return code == "task_not_found"
    if error.status_code not in (HTTPStatus.CONFLICT, HTTPStatus.GONE):
        return False
    reason = (error.body or {}).get("reason")
    if reason is not None:
        return isinstance(reason, str) and reason in LEASE_LOSS_REASONS
    return error.status_code == HTTPStatus.GONE and code in {
        "task_expired",
        "attempt_not_found",
        "attempt_not_active",
    }


def _is_attempt_fenced(error: ApiError) -> bool:
    """Whether an input read, output upload or log upload says the attempt is over.

    These routes send their 409 attempt fences without a ``reason``, so only
    these exact codes count. Any other 409 is an ordinary failure. Heartbeats
    and completions use `_is_lease_lost` instead: there, a 409 without a reason
    deliberately does not report lease loss.
    """
    if _is_lease_lost(error):
        return True
    return (
        error.status_code == HTTPStatus.CONFLICT
        and (error.body or {}).get("reason") is None
        and _error_code(error) in PERMANENT_UPLOAD_CONFLICTS
    )


def _is_terminal_attempt_conflict(error: ApiError) -> bool:
    """Whether task_started says the dispatched attempt must not execute."""
    if _is_lease_lost(error):
        return True
    if error.status_code != HTTPStatus.CONFLICT:
        return False
    if error.body is None:
        return str(error).removeprefix("409: ") in TERMINAL_ATTEMPT_ERROR_CODES
    return error.body.get("reason") is None and _error_code(error) in TERMINAL_ATTEMPT_ERROR_CODES


def _get_field(payload: dict[str, Any], snake: str, camel: str) -> Any:
    if snake in payload:
        return payload[snake]
    return payload.get(camel)


@dataclass
class DispatchPayload:
    run_id: str
    task_key: str
    attempt: int
    attempt_id: str
    traceparent: str | None
    task_token: str | None
    token_expires_at: str | None

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> DispatchPayload:
        run_id = _get_field(payload, "run_id", "runId")
        task_key = _get_field(payload, "task_key", "taskKey")
        attempt = _get_field(payload, "attempt", "attempt")
        attempt_id = _get_field(payload, "attempt_id", "attemptId")
        traceparent = _get_field(payload, "traceparent", "traceparent")
        task_token = _get_field(payload, "task_token", "taskToken")
        token_expires_at = _get_field(payload, "token_expires_at", "tokenExpiresAt")

        if not run_id or not task_key or not attempt or not attempt_id:
            msg = "dispatch payload missing required fields"
            raise ValueError(msg)

        return cls(
            run_id=str(run_id),
            task_key=str(task_key),
            attempt=int(attempt),
            attempt_id=str(attempt_id),
            traceparent=str(traceparent) if traceparent else None,
            task_token=str(task_token) if task_token else None,
            token_expires_at=str(token_expires_at) if token_expires_at else None,
        )


def _select_task_token(payload_token: str | None) -> str:
    if payload_token and payload_token.strip():
        return payload_token
    msg = "dispatch task token is required"
    raise ValueError(msg)


def _secret_value(secret: Any) -> str:
    if secret is None:
        return ""
    get_secret_value = getattr(secret, "get_secret_value", None)
    if callable(get_secret_value):
        return str(get_secret_value() or "")
    return str(secret)


def _extract_bearer_token(header: str | None) -> str | None:
    if not header:
        return None
    scheme, separator, token = header.partition(" ")
    if not separator or scheme.lower() != "bearer":
        return None
    token = token.strip()
    return token or None


def _dispatch_authorized(
    config: Any,
    dispatch_secret_header: str | None,
    authorization_header: str | None,
) -> bool:
    expected = _secret_value(getattr(config, "worker_dispatch_secret", None)).strip()
    if not expected:
        return False
    if dispatch_secret_header and hmac.compare_digest(dispatch_secret_header.strip(), expected):
        return True
    token = _extract_bearer_token(authorization_header)
    if token is None:
        return False
    return hmac.compare_digest(token, expected)


def _normalize_base_url(value: str) -> str:
    parsed = urlsplit(value.strip())
    scheme = parsed.scheme.lower()
    netloc = parsed.netloc.lower()
    path = parsed.path.rstrip("/")
    return urlunsplit((scheme, netloc, path, "", ""))


@dataclass
class WorkerDispatchEnvelope:
    tenant_id: str
    workspace_id: str
    run_id: str
    task_id: str | None
    task_key: str
    attempt: int
    attempt_id: str
    dispatch_id: str
    partition_key: str | None
    heartbeat_timeout_sec: int | None
    worker_queue: str
    callback_base_url: str
    task_token: str
    token_expires_at: str
    traceparent: str | None
    payload: Any
    requires_visible_output: bool | None = None
    """Whether success must carry a verified publication; None when unknown."""
    inputs: TaskInputs | None = None
    """Inputs the run's accepted plan binds to the task; None when unknown."""

    @property
    def callback_task_id(self) -> str:
        return self.task_id or self.task_key

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> WorkerDispatchEnvelope:
        tenant_id = _get_field(payload, "tenant_id", "tenantId")
        workspace_id = _get_field(payload, "workspace_id", "workspaceId")
        run_id = _get_field(payload, "run_id", "runId")
        task_id = _get_field(payload, "task_id", "taskId")
        callback_task_id = _get_field(payload, "callback_task_id", "callbackTaskId")
        task_key = _get_field(payload, "task_key", "taskKey")
        attempt = _get_field(payload, "attempt", "attempt")
        attempt_id = _get_field(payload, "attempt_id", "attemptId")
        dispatch_id = _get_field(payload, "dispatch_id", "dispatchId")
        partition_key = _get_field(payload, "partition_key", "partitionKey")
        heartbeat_timeout_sec = _get_field(payload, "heartbeat_timeout_sec", "heartbeatTimeoutSec")
        worker_queue = _get_field(payload, "worker_queue", "workerQueue")
        callback_base_url = _get_field(payload, "callback_base_url", "callbackBaseUrl")
        task_token = _get_field(payload, "task_token", "taskToken")
        token_expires_at = _get_field(payload, "token_expires_at", "tokenExpiresAt")
        traceparent = _get_field(payload, "traceparent", "traceparent")
        worker_payload = _get_field(payload, "payload", "payload")
        requires_visible_output = _get_field(
            payload, "requires_visible_output", "requiresVisibleOutput"
        )
        if requires_visible_output is not None and not isinstance(requires_visible_output, bool):
            msg = "dispatch payload requiresVisibleOutput must be a boolean"
            raise ValueError(msg)
        raw_inputs = payload.get("inputs")
        inputs = None if raw_inputs is None else TaskInputs.from_dict(raw_inputs)

        required = {
            "tenant_id": tenant_id,
            "workspace_id": workspace_id,
            "run_id": run_id,
            "task_key": task_key,
            "attempt": attempt,
            "attempt_id": attempt_id,
            "dispatch_id": dispatch_id,
            "worker_queue": worker_queue,
            "callback_base_url": callback_base_url,
            "task_token": task_token,
            "token_expires_at": token_expires_at,
            "payload": worker_payload,
        }
        missing = [key for key, value in required.items() if value is None or value == ""]
        if missing:
            msg = "dispatch payload missing required fields"
            raise ValueError(f"{msg}: {', '.join(missing)}")

        if task_id and callback_task_id and task_id != callback_task_id:
            msg = "dispatch payload has conflicting task_id and callback_task_id"
            raise ValueError(msg)
        resolved_task_id = task_id or callback_task_id

        return cls(
            tenant_id=str(tenant_id),
            workspace_id=str(workspace_id),
            run_id=str(run_id),
            task_id=str(resolved_task_id) if resolved_task_id else None,
            task_key=str(task_key),
            attempt=int(attempt),
            attempt_id=str(attempt_id),
            dispatch_id=str(dispatch_id),
            partition_key=str(partition_key) if partition_key else None,
            heartbeat_timeout_sec=(
                int(heartbeat_timeout_sec) if heartbeat_timeout_sec is not None else None
            ),
            worker_queue=str(worker_queue),
            callback_base_url=str(callback_base_url),
            task_token=str(task_token),
            token_expires_at=str(token_expires_at),
            traceparent=str(traceparent) if traceparent else None,
            payload=worker_payload,
            requires_visible_output=requires_visible_output,
            inputs=inputs,
        )


class DispatchWorker:
    """Executes dispatched tasks and reports lifecycle callbacks."""

    def __init__(
        self,
        config: ArcoFlowConfig,
        *,
        root_path: Path,
        worker_id: str | None = None,
    ) -> None:
        self.config = config
        self.worker_id = worker_id or f"{socket.gethostname()}:{os.getpid()}"
        self._client = ArcoFlowApiClient(config)
        self._assets: dict[str, Any] = {}
        self._partitioned_assets: set[str] = set()
        self._load_assets(root_path)
        self._init_dispatch_state()

    def _init_dispatch_state(self) -> None:
        """Initialize the dispatch_id deduplication registry (issue #328)."""
        self._dedup_lock = threading.Lock()
        self._inflight_dispatch_ids: set[str] = set()
        self._recent_dispatch_ids: OrderedDict[str, None] = OrderedDict()

    def _load_assets(self, root_path: Path) -> None:
        discovery = AssetDiscovery(root_path=root_path)
        try:
            assets = discovery.discover(strict=True)
        except AssetDiscoveryError as err:
            err_console.print("[red]✗[/red] Asset discovery failed")
            for failure in err.failures:
                err_console.print(f"  - {failure.file_path}: {failure.error}")
            raise SystemExit(1) from err

        self._assets = {str(asset.key): asset.func for asset in assets}
        self._partitioned_assets = {
            str(asset.key) for asset in assets if asset.definition.partitioning.is_partitioned
        }

    def close(self) -> None:
        """Close worker resources."""
        self._client.close()

    def handle_dispatch(self, payload: WorkerDispatchEnvelope) -> DispatchOutcome:
        """Execute one dispatch delivery, or explain why it was not executed.

        Returns:
            The outcome the HTTP transport must translate into a status code.
            A `RETRY_LATER` outcome must not be acknowledged as success: the
            executing delivery may still crash before reporting anything.
        """
        self._validate_dispatch_envelope(payload)
        claim = self._begin_dispatch(payload.dispatch_id)
        if claim is DispatchClaim.COMPLETED:
            console.print(
                f"[blue]i[/blue] Dispatch {payload.dispatch_id} already reported a "
                "terminal result; acknowledged without re-execution"
            )
            return DispatchOutcome.ALREADY_TERMINAL
        if claim is DispatchClaim.IN_FLIGHT:
            console.print(
                f"[blue]i[/blue] Dispatch {payload.dispatch_id} is still executing; "
                "asking for redelivery instead of acknowledging an unknown outcome"
            )
            return DispatchOutcome.RETRY_LATER
        try:
            return self._run_dispatch(payload)
        finally:
            self._release_dispatch(payload.dispatch_id)

    def _begin_dispatch(self, dispatch_id: str) -> DispatchClaim:
        """Atomically classify and claim a dispatch_id for execution.

        Cloud Tasks delivers at-least-once, so a redelivery can arrive while
        the first delivery is still executing (issue #328). The two duplicate
        cases are *not* equivalent and must not share a response:

        - A completed dispatch has a durable terminal report behind it, so the
          redelivery can be acknowledged.
        - An in-flight dispatch has no outcome yet. Acknowledging it tells the
          queue the work succeeded while the executing request may still crash
          before reporting anything, stranding the attempt until the sweeper's
          much slower repair path notices. The redelivery is therefore told to
          retry, and mirrors whatever the owner ends up reporting.
        """
        with self._dedup_lock:
            if dispatch_id in self._recent_dispatch_ids:
                return DispatchClaim.COMPLETED
            if dispatch_id in self._inflight_dispatch_ids:
                return DispatchClaim.IN_FLIGHT
            self._inflight_dispatch_ids.add(dispatch_id)
            return DispatchClaim.CLAIMED

    def _release_dispatch(self, dispatch_id: str) -> None:
        """Release a dispatch_id's in-flight claim without recording completion.

        Recording into `_recent_dispatch_ids` happens separately, in
        `_record_dispatch_completed`, and only once the terminal report was
        delivered. If `_run_dispatch` raised before that point (for example a
        transient ApiError from the `task_started` callback), the dispatch_id
        must NOT enter the recent set: the worker returns HTTP 500, Cloud
        Tasks redelivers the same deterministic dispatch_id, and the
        redelivery has to re-execute rather than be duplicate-acked — else
        the task is stuck in Dispatched forever and the sweeper's repair
        dispatch (same dispatch_id) cannot rescue it.
        """
        with self._dedup_lock:
            self._inflight_dispatch_ids.discard(dispatch_id)

    def _record_dispatch_completed(self, dispatch_id: str) -> None:
        """Remember dispatches that must be acknowledged without executing again."""
        with self._dedup_lock:
            self._recent_dispatch_ids[dispatch_id] = None
            self._recent_dispatch_ids.move_to_end(dispatch_id)
            while len(self._recent_dispatch_ids) > RECENT_DISPATCH_LIMIT:
                self._recent_dispatch_ids.popitem(last=False)

    def _run_dispatch(self, payload: WorkerDispatchEnvelope) -> DispatchOutcome:
        task_token = _select_task_token(payload.task_token)
        started_at = _now_iso()
        try:
            self._client.task_started(
                task_id=payload.callback_task_id,
                task_key=payload.task_key,
                attempt=payload.attempt,
                attempt_id=payload.attempt_id,
                worker_id=self.worker_id,
                traceparent=payload.traceparent,
                started_at=started_at,
                task_token=task_token,
                callback_base_url=payload.callback_base_url,
            )
        except ApiError as err:
            if not _is_terminal_attempt_conflict(err):
                raise
            # The control plane holds a durable terminal result for this
            # attempt. This is the only signal that covers the crash window
            # between an accepted `task_completed` and this process recording
            # it — a replacement worker has no local memory of the attempt, so
            # the process-local set below is a fast path, never the guarantee.
            console.print(
                f"[blue]i[/blue] Attempt {payload.attempt} of {payload.task_key} is "
                f"already terminal in the control plane ({err}); skipping execution"
            )
            self._record_dispatch_completed(payload.dispatch_id)
            return DispatchOutcome.ALREADY_TERMINAL

        heartbeat = self._start_heartbeat(payload, task_token)

        stdout_buffer = io.StringIO()
        stderr_buffer = io.StringIO()
        output_payload: dict[str, Any] | None = None
        error_payload: dict[str, Any] | None = None
        outcome = "SUCCEEDED"

        try:
            try:
                with _capture_task_output(stdout_buffer, stderr_buffer):
                    result = self._execute_asset(payload, heartbeat)
                if not heartbeat.should_stop:
                    output_payload = self._task_output(payload, result, task_token, heartbeat)
            except LeaseLostError:
                heartbeat.fence()
            except AttemptCancelledError:
                # Reported below, once the heartbeat has stopped.
                console.print(f"[blue]i[/blue] {payload.task_key} stopped after a run cancel")
            except TaskOutputError as exc:
                # Deterministic contract violation: a new attempt cannot fix it.
                outcome = "FAILED"
                error_payload = {"category": "USER_CODE", "message": str(exc), "retryable": False}
                err_console.print(f"[red]✗[/red] {exc}")
            except (TaskOutputUploadError, TaskInputError) as exc:
                outcome = "FAILED"
                error_payload = {
                    "category": exc.category,
                    "message": str(exc),
                    "retryable": exc.retryable,
                }
                err_console.print(f"[red]✗[/red] {exc}")
            except (Exception, asyncio.CancelledError) as exc:
                # An async asset can end in CancelledError, which is not an
                # Exception. KeyboardInterrupt and SystemExit still propagate.
                outcome = "FAILED"
                error_payload = {
                    "category": "USER_CODE",
                    "message": str(exc) or type(exc).__name__,
                    "stackTrace": traceback.format_exc(),
                }
            if not heartbeat.should_stop:
                try:
                    self._client.upload_task_logs(
                        task_id=payload.callback_task_id,
                        attempt=payload.attempt,
                        attempt_id=payload.attempt_id,
                        stdout=stdout_buffer.getvalue(),
                        stderr=stderr_buffer.getvalue(),
                        task_token=task_token,
                        callback_base_url=payload.callback_base_url,
                    )
                except Exception as err:
                    if isinstance(err, ApiError) and _is_attempt_fenced(err):
                        heartbeat.fence()
                    logger.warning(
                        "worker_log_upload_failed",
                        tenant_id=payload.tenant_id,
                        workspace_id=payload.workspace_id,
                        run_id=payload.run_id,
                        task_key=payload.task_key,
                        attempt=payload.attempt,
                        error=str(err),
                    )
                    err_console.print(f"[yellow]![/yellow] Log upload failed: {err}")
        finally:
            heartbeat.stop()

        completed_at = _now_iso()
        report = heartbeat.choose_report(outcome)
        if report is None:
            return self._lease_lost(payload)
        if report == "CANCELLED":
            return self._report_cancelled(payload, task_token, completed_at, heartbeat)
        if not self._complete_task(
            payload=payload,
            task_token=task_token,
            outcome=report,
            completed_at=completed_at,
            output=output_payload,
            error=error_payload,
            heartbeat=heartbeat,
        ):
            return self._lease_lost(payload)
        self._record_dispatch_completed(payload.dispatch_id)
        return DispatchOutcome.EXECUTED

    def _report_cancelled(
        self,
        payload: WorkerDispatchEnvelope,
        task_token: str,
        completed_at: str,
        heartbeat: HeartbeatSender,
    ) -> DispatchOutcome:
        """Report a stopped attempt as CANCELLED, without output or error.

        A report that cannot be delivered is logged and the delivery is still
        acknowledged. The control plane refuses to start a cancelled attempt,
        so a redelivery could neither run the asset nor report it.
        """
        try:
            reported = self._complete_task(
                payload=payload,
                task_token=task_token,
                outcome="CANCELLED",
                completed_at=completed_at,
                output=None,
                error=None,
                heartbeat=heartbeat,
            )
        except Exception as err:
            logger.warning(
                "worker_cancelled_report_failed",
                tenant_id=payload.tenant_id,
                workspace_id=payload.workspace_id,
                run_id=payload.run_id,
                task_key=payload.task_key,
                attempt=payload.attempt,
                error=str(err),
            )
            err_console.print(f"[yellow]![/yellow] Cancellation report failed: {err}")
        else:
            if not reported:
                return self._lease_lost(payload)
        self._record_dispatch_completed(payload.dispatch_id)
        return DispatchOutcome.CANCELLED

    def _lease_lost(self, payload: WorkerDispatchEnvelope) -> DispatchOutcome:
        self._record_dispatch_completed(payload.dispatch_id)
        return DispatchOutcome.LEASE_LOST

    def _complete_task(
        self,
        *,
        payload: WorkerDispatchEnvelope,
        task_token: str,
        outcome: str,
        completed_at: str,
        output: dict[str, Any] | None,
        error: dict[str, Any] | None,
        heartbeat: HeartbeatSender,
    ) -> bool:
        last_error: Exception | None = None
        for retry in range(COMPLETION_ATTEMPTS):
            if heartbeat.lost:
                return False
            try:
                self._client.task_completed(
                    task_id=payload.callback_task_id,
                    task_key=payload.task_key,
                    attempt=payload.attempt,
                    attempt_id=payload.attempt_id,
                    worker_id=self.worker_id,
                    traceparent=payload.traceparent,
                    outcome=outcome,
                    completed_at=completed_at,
                    output=output,
                    error=error,
                    task_token=task_token,
                    callback_base_url=payload.callback_base_url,
                )
                return True
            except ApiError as exc:
                if _is_lease_lost(exc):
                    return False
                if (
                    exc.status_code not in UPLOAD_BUSY_STATUSES
                    and exc.status_code < HTTPStatus.INTERNAL_SERVER_ERROR
                ):
                    raise
                last_error = exc
            except (httpx.HTTPError, json.JSONDecodeError) as exc:
                last_error = exc
            if retry < COMPLETION_ATTEMPTS - 1:
                time.sleep(float(2**retry))
        assert last_error is not None
        raise last_error

    def _task_output(
        self,
        payload: WorkerDispatchEnvelope,
        result: object,
        task_token: str,
        heartbeat: HeartbeatSender,
    ) -> dict[str, Any] | None:
        """Build the completion output, publishing tabular data through Arco.

        A pyarrow Table or RecordBatch (directly or via ``ctx.output``) is
        written as one Parquet file, uploaded through the attempt-bound output
        route, and reported with the descriptor Arco returns. When the envelope
        says the task requires a verified output, anything else fails the
        attempt with an actionable error instead of leaving the run RUNNING.
        When the envelope says the task requires no verified output, nothing
        is uploaded and no descriptor is sent, even for a table. An envelope
        that does not say (an older control plane) publishes a table when it
        can and otherwise completes without one.

        Raises:
            TaskOutputError: A required output is missing or cannot be encoded.
            TaskOutputUploadError: Arco rejected a required output upload.
        """
        data = unwrap_output(result)
        required = payload.requires_visible_output is True
        legacy_output = {"rowCount": result.row_count} if isinstance(result, AssetOut) else None
        if payload.requires_visible_output is False:
            if is_tabular(data):
                logger.info(
                    "task_output_not_published",
                    run_id=payload.run_id,
                    task_key=payload.task_key,
                    attempt=payload.attempt,
                    reason="asset declares no verified output",
                )
                console.print(
                    f"[blue]i[/blue] The table returned by asset {payload.task_key} is not "
                    "published because the asset declares no verified output"
                )
            return legacy_output
        if not is_tabular(data):
            if required:
                raise missing_output_error(payload.task_key, data)
            return legacy_output

        try:
            serialized = serialize_parquet(data, asset_key=payload.task_key)
            heartbeat.checkpoint()
            publication = self._upload_output(payload, serialized.data, task_token, heartbeat)
        except (TaskOutputError, TaskOutputUploadError) as err:
            if required:
                raise
            # The control plane does not require this output; keep the
            # computation-only completion an older control plane expects.
            logger.warning(
                "task_output_not_published",
                run_id=payload.run_id,
                task_key=payload.task_key,
                attempt=payload.attempt,
                error=str(err),
            )
            err_console.print(f"[yellow]![/yellow] Task output was not published: {err}")
            return legacy_output

        return {
            "rowCount": serialized.row_count,
            "byteSize": len(serialized.data),
            "publication": publication,
        }

    def _upload_output(
        self,
        payload: WorkerDispatchEnvelope,
        data: bytes,
        task_token: str,
        heartbeat: HeartbeatSender,
    ) -> dict[str, Any]:
        """Upload one Parquet file and return Arco's publication descriptor.

        An API at its concurrent-upload limit answers 503 (or a proxy 429)
        with ``Retry-After``; the upload is retried a bounded number of times
        before the attempt fails.
        """
        try:
            response = self._send_output(payload, data, task_token, heartbeat)
        except ApiError as err:
            if _is_attempt_fenced(err):
                heartbeat.fence()
                raise LeaseLostError from err
            body = err.body or {}
            limit = body.get("limitBytes")
            code = body.get("error")
            raise TaskOutputUploadError.from_status(
                payload.task_key,
                err.status_code,
                str(err),
                output_bytes=len(data),
                limit_bytes=limit
                if isinstance(limit, int) and not isinstance(limit, bool)
                else None,
                error_code=code if isinstance(code, str) else None,
            ) from err
        except httpx.HTTPError as err:
            msg = f"Output upload for asset {payload.task_key} did not reach Arco: {err}"
            raise TaskOutputUploadError(msg, category="INFRASTRUCTURE", retryable=True) from err

        publication = response.payload.get("publication")
        if not isinstance(publication, dict):
            msg = f"Arco's output upload response for asset {payload.task_key} has no publication"
            raise TaskOutputUploadError(msg, category="INFRASTRUCTURE", retryable=True)
        return cast("dict[str, Any]", publication)

    def _send_output(
        self,
        payload: WorkerDispatchEnvelope,
        data: bytes,
        task_token: str,
        heartbeat: HeartbeatSender,
    ) -> ApiResponse:
        for upload_attempt in range(1, UPLOAD_BUSY_ATTEMPTS + 1):
            heartbeat.checkpoint()
            try:
                return self._client.upload_task_output(
                    task_id=payload.callback_task_id,
                    task_key=payload.task_key,
                    attempt=payload.attempt,
                    attempt_id=payload.attempt_id,
                    data=data,
                    task_token=task_token,
                    callback_base_url=payload.callback_base_url,
                )
            except ApiError as err:
                if (
                    err.status_code not in UPLOAD_BUSY_STATUSES
                    or upload_attempt == UPLOAD_BUSY_ATTEMPTS
                ):
                    raise
                delay = min(err.retry_after or 1.0, UPLOAD_BUSY_MAX_DELAY_SECONDS)
                err_console.print(
                    f"[yellow]![/yellow] Output upload for {payload.task_key} is busy "
                    f"({err.status_code}); retrying in {delay:g}s"
                )
                time.sleep(delay)
        msg = "unreachable: the upload loop returns or raises"
        raise AssertionError(msg)

    def _start_heartbeat(
        self,
        payload: WorkerDispatchEnvelope,
        task_token: str,
    ) -> HeartbeatSender:
        """Start periodic heartbeats for the attempt (issue #367).

        Anti-entropy force-fails a RUNNING task once it has been silent for
        `heartbeat_timeout_sec` plus grace, so long-running assets must
        heartbeat well inside that window. Heartbeat failures never fail the
        task.
        """

        def post_heartbeat() -> object:
            return self._client.task_heartbeat(
                task_id=payload.callback_task_id,
                task_key=payload.task_key,
                attempt=payload.attempt,
                attempt_id=payload.attempt_id,
                worker_id=self.worker_id,
                traceparent=payload.traceparent,
                task_token=task_token,
                callback_base_url=payload.callback_base_url,
                heartbeat_at=_now_iso(),
            )

        heartbeat = HeartbeatSender(
            post=post_heartbeat,
            interval_seconds=heartbeat_interval_seconds(payload.heartbeat_timeout_sec),
            heartbeat_timeout_seconds=payload.heartbeat_timeout_sec,
        )
        heartbeat.start()
        return heartbeat

    def _execute_asset(self, payload: WorkerDispatchEnvelope, heartbeat: HeartbeatSender) -> object:
        asset_func = self._assets.get(payload.task_key)
        if asset_func is None:
            msg = f"asset not found: {payload.task_key}"
            raise RuntimeError(msg)

        ctx = AssetContext(
            partition_key=self._resolve_partition_key(payload),
            run_id=payload.run_id,
            task_id=payload.task_key,
            tenant_id=self.config.tenant_id,
            workspace_id=self.config.workspace_id,
        )

        arguments = self._asset_arguments(payload, asset_func, ctx, heartbeat)
        result = asset_func(*arguments.args, **arguments.kwargs)
        if asyncio.iscoroutine(result):
            result = asyncio.run(result)

        return result

    def _asset_arguments(
        self,
        payload: WorkerDispatchEnvelope,
        asset_func: Callable[..., object],
        ctx: AssetContext,
        heartbeat: HeartbeatSender,
    ) -> inspect.BoundArguments:
        """Bind one lazy input per ``AssetIn[...]`` parameter of the asset.

        Each input reads its upstream's verified output through Arco only when
        the asset calls ``read()``. A parameter after ``ctx`` that is not an
        ``AssetIn[...]`` and has no default cannot be supplied.

        Raises:
            TaskOutputError: A required parameter is not an ``AssetIn[...]``.
        """
        signature = inspect.signature(asset_func)
        upstream_by_parameter = {
            dependency.parameter_name: str(dependency.upstream_key)
            for dependency in extract_dependencies(asset_func)
        }
        parameters = list(signature.parameters.values())
        unsupplied = [
            parameter.name
            for parameter in parameters[1:]
            if parameter.name not in upstream_by_parameter
            and parameter.default is inspect.Parameter.empty
            and parameter.kind
            not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        ]
        if unsupplied:
            msg = (
                f"Asset {payload.task_key} has parameters the worker cannot supply: "
                f"{', '.join(unsupplied)}. Declare each upstream input as "
                "AssetIn['namespace.name'], or give the parameter a default."
            )
            raise TaskOutputError(msg)

        scope = InputScope(
            asset_key=payload.task_key,
            task_id=payload.callback_task_id,
            attempt=payload.attempt,
            attempt_id=payload.attempt_id,
            task_token=_select_task_token(payload.task_token),
            callback_base_url=payload.callback_base_url,
            inputs=payload.inputs,
        )
        def checked_input(upstream: str) -> object:
            heartbeat.checkpoint()
            try:
                return read_input(self._client, scope, upstream)
            except TaskInputError as err:
                if isinstance(err.__cause__, ApiError) and _is_attempt_fenced(err.__cause__):
                    heartbeat.fence()
                    raise LeaseLostError from err
                raise

        inputs = {
            parameter: AssetIn.__class_getitem__(upstream).bind(
                functools.partial(checked_input, upstream)
            )
            for parameter, upstream in upstream_by_parameter.items()
        }
        arguments = signature.bind_partial()
        arguments.arguments[parameters[0].name] = ctx
        arguments.arguments.update(inputs)
        arguments.apply_defaults()
        return arguments

    def _resolve_partition_key(self, payload: WorkerDispatchEnvelope) -> PartitionKey:
        """Build the execution partition scope from the dispatch envelope.

        The envelope's `partition_key` is the exact value the control plane
        records as materialized, so executing with anything else silently
        corrupts materialization identity (issue #339). A partitioned asset
        dispatched without a partition key fails loudly instead of executing
        unpartitioned while the catalog records a partition as materialized.

        Raises:
            RuntimeError: If a partitioned asset was dispatched without a
                partition key, or the partition key cannot be parsed.
        """
        if payload.partition_key is None:
            if payload.task_key in self._partitioned_assets:
                msg = (
                    f"asset {payload.task_key} is partitioned but the dispatch "
                    "envelope carried no partition key; refusing to execute "
                    "unpartitioned"
                )
                raise RuntimeError(msg)
            return PartitionKey()

        try:
            return PartitionKey.from_canonical_string(payload.partition_key)
        except ValueError as err:
            msg = f"invalid partition key in dispatch envelope: {payload.partition_key!r}: {err}"
            raise RuntimeError(msg) from err

    def _validate_dispatch_envelope(self, payload: WorkerDispatchEnvelope) -> None:
        mismatches = []
        if payload.tenant_id != self.config.tenant_id:
            mismatches.append("tenant_id")
        if payload.workspace_id != self.config.workspace_id:
            mismatches.append("workspace_id")
        configured_callback_base_url = str(getattr(self.config, "api_url", "") or "")
        if configured_callback_base_url and _normalize_base_url(
            payload.callback_base_url
        ) != _normalize_base_url(configured_callback_base_url):
            mismatches.append("callback_base_url")
        if mismatches:
            msg = "dispatch envelope scope mismatch: " + ", ".join(mismatches)
            raise ValueError(msg)


class DispatchHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler: type[BaseHTTPRequestHandler],
        worker: DispatchWorker,
    ) -> None:
        self.worker = worker
        super().__init__(server_address, handler)


class DispatchHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path == "/health":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
            return
        self.send_response(404)
        self.end_headers()

    def do_POST(self) -> None:
        if self.path != "/dispatch":
            self.send_response(404)
            self.end_headers()
            return

        if not _dispatch_authorized(
            self.server.worker.config,  # type: ignore[attr-defined]
            self.headers.get(DISPATCH_SECRET_HEADER),
            self.headers.get("Authorization"),
        ):
            self.send_response(401)
            self.end_headers()
            self.wfile.write(b"missing or invalid dispatch authorization")
            return

        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        try:
            payload = json.loads(body.decode("utf-8"))
            dispatch = WorkerDispatchEnvelope.from_dict(payload)
        except Exception as exc:
            self.send_response(400)
            self.end_headers()
            self.wfile.write(str(exc).encode("utf-8"))
            return

        try:
            outcome = self.server.worker.handle_dispatch(dispatch)  # type: ignore[attr-defined]
        except ValueError as exc:
            self.send_response(400)
            self.end_headers()
            self.wfile.write(str(exc).encode("utf-8"))
            return
        except Exception as exc:
            self.send_response(500)
            self.end_headers()
            self.wfile.write(str(exc).encode("utf-8"))
            return

        if outcome is DispatchOutcome.RETRY_LATER:
            # The owner of this dispatch id is still executing. A 200 here
            # would tell the queue the work succeeded before anyone knows
            # whether it did (issue #328); 503 keeps the delivery retryable so
            # a crashed owner is covered by the queue rather than by the much
            # slower anti-entropy repair.
            self.send_response(503)
            self.send_header("Retry-After", "1")
            self.end_headers()
            self.wfile.write(b"dispatch is still executing; retry")
            return

        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, format: str, *args: object) -> None:
        return


def run_worker(
    *,
    host: str,
    port: int,
    root_path: Path | None,
    worker_id: str | None,
) -> None:
    """Start the worker HTTP server."""
    config = get_config()
    if not config.tenant_id:
        err_console.print("[red]✗[/red] Tenant ID not configured. Set ARCO_FLOW_TENANT_ID.")
        raise SystemExit(1)
    if not config.workspace_id:
        err_console.print("[red]✗[/red] Workspace ID not configured. Set ARCO_FLOW_WORKSPACE_ID.")
        raise SystemExit(1)
    if not config.worker_dispatch_secret.get_secret_value():
        err_console.print(
            "[red]✗[/red] Worker dispatch secret not configured. "
            "Set ARCO_FLOW_WORKER_DISPATCH_SECRET."
        )
        raise SystemExit(1)
    root = root_path or Path.cwd()

    console.print(f"[blue]i[/blue] Loading assets from {root}...")
    worker = DispatchWorker(config, root_path=root, worker_id=worker_id)

    server = DispatchHTTPServer((host, port), DispatchHandler, worker)
    console.print(f"[green]✓[/green] Worker listening on http://{host}:{port}")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        console.print("\n[yellow]![/yellow] Shutting down worker.")
        server.shutdown()
    finally:
        worker.close()
