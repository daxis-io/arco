#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "arco-flow[parquet]",
#     "moto[server]==5.2.3",
#     "boto3==1.43.110",
# ]
#
# [tool.uv.sources]
# arco-flow = { path = "../python/arco", editable = true }
# ///
"""One-command local Arco Flow dogfood stack.

LOCAL ONLY. NOT ZERO-IDLE. NOT A DURABLE WAKE.

``uv run scripts/flow_dogfood_stack.py`` builds the packaged binaries and
starts, on loopback:

- an S3 emulator (Moto, as the process proofs use) or an external
  S3-compatible endpoint such as the ``docker-compose.yml`` MinIO;
- the orchestration compactor, with every writer compacting through it;
- ``arco-api``;
- the Flow automation reconciler, sweeper and dispatcher;
- a local operator HTTP ingress that durably accepts dispatches and pushes
  them to the worker;
- the Python SDK worker serving the example project;
- the resident local driver (``scripts/flow_local_driver.py``), which ticks
  the controllers' ``/run`` endpoints so a DAG runs with no external cron.

It then deploys the example two-step DAG and runs until ``Ctrl-C``.

The driver is a resident developer process, not a production wake adapter.
Production wake-up belongs to the stage 2 and 3 activation design, which is
not implemented yet (bounded workspace activations with atomic wake
obligations, managed delivery and an independent repair sweep). See
``docs/runbooks/local-dogfood.md``.

Every secret is generated at start and never leaves the state directory.
No cloud credentials are read: the environment of every child process is
cleared of provider and Arco variables first.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import importlib
import json
import logging
import math
import os
import queue
import secrets
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from flow_local_driver import DriverConfigError, loopback_origin

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence
    from types import FrameType

LOG = logging.getLogger("flow-dogfood-stack")

REPO = Path(__file__).resolve().parents[1]
DRIVER_SCRIPT = REPO / "scripts" / "flow_local_driver.py"
DEFAULT_PROJECT = REPO / "scripts" / "flow_dogfood" / "project"
DEFAULT_PORT_BASE = 5380
BINARIES = (
    "arco-api",
    "arco_flow_dispatcher",
    "arco_flow_sweeper",
    "arco_flow_automation_reconciler",
    "arco_flow_compactor",
)
API_ISSUER = "arco-local-dogfood"
API_AUDIENCE = "arco-api"
TASK_AUDIENCE = "arco-worker"
INTERNAL_AUDIENCE = "arco-flow-compactor"
INTERNAL_SUBJECT = "arco-local-dogfood-writer"
# Generated tokens outlive a working week; restart the stack to renew them.
TOKEN_TTL_SECONDS = 7 * 24 * 3600
LOCAL_ONLY_BANNER = (
    "LOCAL ONLY dogfood stack: the resident driver polls the controllers; this is "
    "not zero-idle, not a durable wake and not a production deployment."
)
STRIPPED_ENV_PREFIXES = ("ARCO_", "AWS_", "GOOGLE_", "GCP_", "AZURE_", "CLOUDSDK_", "MOTO_")
STRIPPED_ENV_NAMES = frozenset(
    {"PORT", "PYTHONOPTIMIZE", "BOTO_CONFIG", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"}
)
HTTP_ACCEPTED = 202
HTTP_CONFLICT = 409
HTTP_TOO_MANY_REQUESTS = 429
HTTP_SERVICE_UNAVAILABLE = 503
HTTP_SERVER_ERROR = 500
HTTP_CLIENT_ERROR = 400
MAX_INGRESS_BODY_BYTES = 1024 * 1024
HTTP_OK = 200
HTTP_MULTIPLE_CHOICES = 300
HTTP_PAYLOAD_TOO_LARGE = 413
MIN_PORT = 1024
MAX_PORT_BASE = 65535 - 8


class StackError(RuntimeError):
    """Raised when the stack cannot start or a component fails."""


class StackInterruptedError(Exception):
    """The launcher received a stop signal."""


def hs256_jwt(secret: str, claims: Mapping[str, object]) -> str:
    """Sign ``claims`` as a compact HS256 JWT."""

    def encode(value: Mapping[str, object]) -> bytes:
        raw = json.dumps(value, separators=(",", ":"), sort_keys=True).encode()
        return base64.urlsafe_b64encode(raw).rstrip(b"=")

    message = encode({"alg": "HS256", "typ": "JWT"}) + b"." + encode(claims)
    signature = hmac.digest(secret.encode(), message, "sha256")
    return (message + b"." + base64.urlsafe_b64encode(signature).rstrip(b"=")).decode()


def clean_environment(source: Mapping[str, str] | None = None) -> dict[str, str]:
    """Build a color-free child environment without ambient service credentials."""
    source = os.environ if source is None else source
    env = {
        key: value
        for key, value in source.items()
        if not key.upper().startswith(STRIPPED_ENV_PREFIXES) and key.upper() not in STRIPPED_ENV_NAMES
    }
    env.update(
        AWS_CONFIG_FILE=os.devnull,
        AWS_SHARED_CREDENTIALS_FILE=os.devnull,
        BOTO_CONFIG=os.devnull,
        AWS_EC2_METADATA_DISABLED="true",
        NO_PROXY="*",
        NO_COLOR="1",
    )
    return env


class _RejectRedirect(HTTPRedirectHandler):
    def redirect_request(  # noqa: PLR0917 - urllib's positional callback signature
        self,
        req: Request,
        fp: object,
        code: int,
        msg: str,
        headers: object,
        newurl: str,
    ) -> Request | None:
        del req, fp, msg, headers, newurl
        raise URLError(f"refusing redirect ({code})")


_OPENER = build_opener(ProxyHandler({}), _RejectRedirect())


def http_status(url: str, timeout: float = 1.0) -> int | None:
    """Return the status of ``GET url``, or None if it is unreachable."""
    try:
        with _OPENER.open(url, timeout=timeout) as response:
            return int(response.status)
    except HTTPError as error:
        error.close()
        return int(error.code)
    except (URLError, OSError):
        return None


@dataclass(frozen=True)
class Ports:
    """Loopback ports of every stack component."""

    api: int
    dispatcher: int
    sweeper: int
    automation: int
    compactor: int
    ingress: int
    worker: int
    grpc: int
    s3: int

    @classmethod
    def from_base(cls, base: int) -> Ports:
        """Assign consecutive ports from ``base``."""
        if not MIN_PORT <= base <= MAX_PORT_BASE:
            msg = f"port base must be between {MIN_PORT} and {MAX_PORT_BASE}"
            raise StackError(msg)
        return cls(
            api=base,
            dispatcher=base + 1,
            sweeper=base + 2,
            automation=base + 3,
            compactor=base + 4,
            ingress=base + 5,
            worker=base + 6,
            grpc=base + 7,
            s3=base + 8,
        )


@dataclass(frozen=True)
class Secrets:
    """Per-start secrets; none is persisted outside the state directory."""

    jwt: str
    task: str
    internal: str
    ingress: str
    dispatch: str

    @classmethod
    def generate(cls) -> Secrets:
        """Generate fresh random secrets."""
        return cls(*(secrets.token_urlsafe(48) for _ in range(5)))


def _sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_private_file(path: Path, data: bytes) -> None:
    """Write ``data`` to ``path`` atomically with mode 0600 and sync it."""
    temporary = path.with_name(f".{path.name}.{secrets.token_hex(8)}.tmp")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    _sync_directory(path.parent)


@dataclass
class IngressStats:
    """Counters the ingress keeps for logging and tests."""

    accepted: int = 0
    duplicates: int = 0
    refused: int = 0
    delivered: int = 0
    retried: int = 0
    dead: int = 0


class LocalIngress:
    """Local operator HTTP ingress for ``ARCO_FLOW_WORKER_TRANSPORT=http``.

    It follows the contract in ``docs/runbooks/operator-owned-flow-dispatcher.md``:
    a named task is persisted (file and directory synced) before ``202``, a
    durable duplicate gets ``409``, and a full spool gets ``429``. It then
    pushes each task to its worker target with bounded retries; a task that
    exhausts them, or that the worker refuses with a non-retryable 4xx, moves
    to ``dead/`` and is logged as an error. It delivers only to the configured
    worker target, so it cannot be used as a relay, and it refuses delayed
    work by contract (the dispatcher never sends timers over HTTP).
    """

    STATES = ("pending", "delivered", "dead")

    def __init__(
        self,
        *,
        spool: Path,
        port: int,
        token: str,
        allowed_targets: frozenset[str],
        max_pending: int = 1000,
        max_attempts: int = 20,
        initial_backoff: float = 1.0,
        max_backoff: float = 30.0,
        delivery_timeout: float = 1860.0,
        delivery_threads: int = 4,
    ) -> None:
        """Configure the ingress; ``start`` binds it."""
        self.spool = spool
        self.port = port
        self._token = token
        self.allowed_targets = allowed_targets
        self.max_pending = max_pending
        self.max_attempts = max_attempts
        self.initial_backoff = initial_backoff
        self.max_backoff = max_backoff
        self.delivery_timeout = delivery_timeout
        self.delivery_threads = delivery_threads
        self.stats = IngressStats()
        self._lock = threading.Lock()
        self._sequence = 0
        self._queue: queue.Queue[str | None] = queue.Queue()
        self._stop = threading.Event()
        self._server: ThreadingHTTPServer | None = None
        self._threads: list[threading.Thread] = []

    @property
    def url(self) -> str:
        """The acceptance URL the dispatcher and sweeper post to."""
        return f"http://127.0.0.1:{self.port}/accept"

    def start(self) -> None:
        """Create the private spool, recover pending tasks, and serve."""
        self.spool.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.spool.chmod(0o700)
        for state in self.STATES:
            directory = self.spool / state
            directory.mkdir(mode=0o700, exist_ok=True)
            directory.chmod(0o700)
        recovered = sorted(
            (self.spool / "pending").glob("*.json"),
            key=lambda path: json.loads(path.read_text())["sequence"],
        )
        for path in self._all_records():
            self._sequence = max(self._sequence, json.loads(path.read_text())["sequence"])
        for path in recovered:
            LOG.info("ingress: recovering pending task %s", path.stem[:16])
            self._queue.put(path.stem)
        handler = type("IngressHandler", (_IngressHandler,), {"ingress": self})
        self._server = ThreadingHTTPServer(("127.0.0.1", self.port), handler)
        self._server.daemon_threads = True
        self.port = int(self._server.server_address[1])
        server_thread = threading.Thread(
            target=self._server.serve_forever, name="ingress-http", daemon=True
        )
        server_thread.start()
        self._threads.append(server_thread)
        for index in range(self.delivery_threads):
            thread = threading.Thread(
                target=self._deliver_loop, name=f"ingress-delivery-{index}", daemon=True
            )
            thread.start()
            self._threads.append(thread)

    def close(self, timeout: float = 5.0) -> None:
        """Stop accepting and delivering; pending tasks stay in the spool."""
        self._stop.set()
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
        for _ in range(self.delivery_threads):
            self._queue.put(None)
        deadline = time.monotonic() + timeout
        for thread in self._threads:
            thread.join(max(0.0, deadline - time.monotonic()))

    def _all_records(self) -> list[Path]:
        return [path for state in self.STATES for path in (self.spool / state).glob("*.json")]

    def records(self) -> list[dict[str, Any]]:
        """Every accepted task record with its state, in acceptance order."""
        with self._lock:
            found = []
            for state in self.STATES:
                for path in (self.spool / state).glob("*.json"):
                    record = json.loads(path.read_text())
                    record["state"] = state
                    found.append(record)
        return sorted(found, key=lambda record: record["sequence"])

    @staticmethod
    def _digest(task_id: str) -> str:
        return hashlib.sha256(task_id.encode()).hexdigest()

    def authorized(self, header: str | None) -> bool:
        """Constant-time check of the dispatcher's bearer token."""
        expected = f"Bearer {self._token}".encode()
        return hmac.compare_digest((header or "").encode(), expected)

    def accept(self, task: Mapping[str, Any]) -> int:
        """Persist a validated task; return the HTTP status for the dispatcher."""
        digest = self._digest(task["taskId"])
        with self._lock:
            if any((self.spool / state / f"{digest}.json").exists() for state in self.STATES):
                self.stats.duplicates += 1
                LOG.info("ingress: duplicate task %s (409)", task["taskId"])
                return HTTP_CONFLICT
            pending = sum(1 for _ in (self.spool / "pending").glob("*.json"))
            if pending >= self.max_pending:
                self.stats.refused += 1
                LOG.warning("ingress: spool full (%d pending); answering 429", pending)
                return HTTP_TOO_MANY_REQUESTS
            self._sequence += 1
            record = {
                "taskId": task["taskId"],
                "targetUrl": task["targetUrl"],
                "body": task["body"],
                "headers": task.get("headers") or {},
                "audience": task.get("audience"),
                "routingKey": task.get("routingKey"),
                "sequence": self._sequence,
                "acceptedAt": datetime.now(UTC).isoformat(),
                "attempts": [],
            }
            _write_private_file(
                self.spool / "pending" / f"{digest}.json", json.dumps(record).encode()
            )
            self.stats.accepted += 1
        LOG.info("ingress: accepted task %s", task["taskId"])
        self._queue.put(digest)
        return HTTP_ACCEPTED

    def _move(self, digest: str, record: dict[str, Any], state: str) -> None:
        with self._lock:
            _write_private_file(self.spool / state / f"{digest}.json", json.dumps(record).encode())
            (self.spool / "pending" / f"{digest}.json").unlink(missing_ok=True)
            _sync_directory(self.spool / "pending")

    def _deliver_loop(self) -> None:
        while not self._stop.is_set():
            digest = self._queue.get()
            if digest is None:
                return
            try:
                self._deliver(digest)
            except Exception:
                LOG.exception("ingress: delivery of %s failed unexpectedly", digest[:16])

    def _deliver(self, digest: str) -> None:
        path = self.spool / "pending" / f"{digest}.json"
        with self._lock:
            if not path.exists():
                return
            record: dict[str, Any] = json.loads(path.read_text())
        task_id = record["taskId"]
        for attempt in range(1, self.max_attempts + 1):
            status, detail = self._post(record)
            record["attempts"].append(
                {"at": datetime.now(UTC).isoformat(), "status": status, "detail": detail}
            )
            if status is not None and HTTP_OK <= status < HTTP_MULTIPLE_CHOICES:
                self._move(digest, record, "delivered")
                LOG.info("ingress: delivered task %s (attempt %d)", task_id, attempt)
                self.stats.delivered += 1
                return
            retryable = status is None or status in (
                HTTP_TOO_MANY_REQUESTS,
                HTTP_SERVICE_UNAVAILABLE,
            )
            retryable = retryable or (status is not None and status >= HTTP_SERVER_ERROR)
            if not retryable or attempt == self.max_attempts:
                break
            wait = min(self.max_backoff, self.initial_backoff * (2 ** (attempt - 1)))
            self.stats.retried += 1
            LOG.warning(
                "ingress: delivery of task %s failed (attempt %d of %d), retrying in %.1fs: %s",
                task_id,
                attempt,
                self.max_attempts,
                wait,
                detail,
            )
            if self._stop.wait(wait):
                LOG.warning("ingress: task %s stays pending for shutdown", task_id)
                return
        self._move(digest, record, "dead")
        LOG.error(
            "ingress: task %s dead-lettered after %d attempts: %s",
            task_id,
            len(record["attempts"]),
            record["attempts"][-1]["detail"],
        )
        self.stats.dead += 1

    def _post(self, record: Mapping[str, Any]) -> tuple[int | None, str]:
        headers = {"Content-Type": "application/json"}
        headers.update(record.get("headers") or {})
        request = Request(  # noqa: S310 - only the configured loopback worker target
            record["targetUrl"], data=record["body"].encode(), method="POST", headers=headers
        )
        try:
            with _OPENER.open(request, timeout=self.delivery_timeout) as response:
                return int(response.status), "ok"
        except HTTPError as error:
            try:
                body = error.read()[:300].decode("utf-8", errors="replace")
            finally:
                error.close()
            return int(error.code), f"HTTP {error.code}: {body}"
        except (URLError, OSError) as error:
            return None, f"transport error: {error}"


class _IngressHandler(BaseHTTPRequestHandler):
    ingress: LocalIngress

    def log_message(self, format: str, *args: object) -> None:
        del format, args

    def _reply(self, status: int, message: str = "") -> None:
        body = json.dumps({"status": status, "message": message}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/health":
            self._reply(200, "ok")
        else:
            self._reply(404, "not found")

    def do_POST(self) -> None:
        status, message, task = self._read_task()
        if task is not None:
            try:
                status = self.ingress.accept(task)
            except OSError as error:
                LOG.exception("ingress: could not persist task %s", task.get("taskId"))
                status, message = HTTP_SERVER_ERROR, f"could not persist task: {error}"
        self._reply(status, message)

    def _content_length(self) -> int:
        try:
            return int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return -1

    def _read_task(self) -> tuple[int, str, dict[str, Any] | None]:
        """Authenticate and parse a task; on refusal the task is None."""
        if self.path != "/accept":
            return 404, "not found", None
        if not self.ingress.authorized(self.headers.get("Authorization")):
            return 401, "missing or invalid ingress token", None
        length = self._content_length()
        if not 0 < length <= MAX_INGRESS_BODY_BYTES:
            return HTTP_PAYLOAD_TOO_LARGE, "task body is missing, invalid or too large", None
        try:
            task = json.loads(self.rfile.read(length))
        except ValueError:
            return HTTP_CLIENT_ERROR, "task is not JSON", None
        problem = _validate_task(task, self.ingress.allowed_targets)
        if problem:
            LOG.error("ingress: refused a task: %s", problem)
            return HTTP_CLIENT_ERROR, problem, None
        return HTTP_ACCEPTED, "", task


def _validate_task(task: object, allowed_targets: frozenset[str]) -> str | None:
    if not isinstance(task, dict):
        return "task must be a JSON object"
    for name in ("taskId", "targetUrl", "body"):
        if not isinstance(task.get(name), str) or not task[name]:
            return f"{name} must be a non-empty string"
    if task["targetUrl"] not in allowed_targets:
        return "targetUrl is not the configured worker target"
    headers = task.get("headers")
    if headers is not None and (
        not isinstance(headers, dict)
        or not all(isinstance(k, str) and isinstance(v, str) for k, v in headers.items())
    ):
        return "headers must map strings to strings"
    return None


@dataclass
class StackConfig:
    """Everything needed to start a stack."""

    bin_dir: Path
    state_dir: Path
    project_dir: Path = DEFAULT_PROJECT
    port_base: int = DEFAULT_PORT_BASE
    tenant: str = "local"
    workspace: str = "dogfood"
    driver_interval: float = 2.0
    s3_endpoint: str | None = None
    s3_bucket: str = "arco-dogfood"
    s3_access_key_id: str = "local-dogfood"
    s3_secret_access_key: str = "local-dogfood"  # noqa: S105 - public emulator value
    s3_region: str = "us-east-1"
    worker_env: dict[str, str] = field(default_factory=dict)
    readiness_timeout: float = 60.0


@dataclass
class ManagedProcess:
    """A child process and its log file."""

    name: str
    popen: subprocess.Popen[bytes]
    log: IO[bytes]
    log_path: Path


class Stack:
    """Starts, supervises and stops the local dogfood stack."""

    def __init__(self, config: StackConfig) -> None:
        """Prepare a stack; ``start`` launches it."""
        self.config = config
        self.ports = Ports.from_base(config.port_base)
        if not 0 < config.driver_interval < math.inf:
            msg = "driver interval must be finite and positive"
            raise StackError(msg)
        try:
            self.local_s3_endpoint = (
                loopback_origin("S3 emulator", config.s3_endpoint)
                if config.s3_endpoint is not None
                else None
            )
        except DriverConfigError as error:
            raise StackError(str(error)) from error
        self.secrets = Secrets.generate()
        self.state_dir = config.state_dir
        self.log_dir = config.state_dir / "logs"
        self.processes: dict[str, ManagedProcess] = {}
        self.ingress = LocalIngress(
            spool=config.state_dir / "ingress",
            port=self.ports.ingress,
            token=self.secrets.ingress,
            allowed_targets=frozenset({self.worker_dispatch_url}),
        )
        self._ingress_started = False
        self._registering = False
        self._closing = False
        self._stop_signal: int | None = None
        # The bundled example is copied so SDK state (`.arco-flow/`) and bytecode
        # stay out of the source tree; a project of your own is served in place.
        self.copy_project = config.project_dir.resolve() == DEFAULT_PROJECT.resolve()
        self.project_dir = config.state_dir / "project" if self.copy_project else config.project_dir

    # Addresses -------------------------------------------------------------

    @property
    def api_url(self) -> str:
        """The API base URL."""
        return f"http://127.0.0.1:{self.ports.api}"

    @property
    def s3_url(self) -> str:
        """The S3 endpoint the binaries use."""
        return self.local_s3_endpoint or f"http://127.0.0.1:{self.ports.s3}"

    @property
    def worker_dispatch_url(self) -> str:
        """The worker's dispatch route."""
        return f"http://127.0.0.1:{self.ports.worker}/dispatch"

    def controller_url(self, name: str) -> str:
        """Base URL of ``dispatcher``, ``sweeper``, ``automation`` or ``compactor``."""
        return f"http://127.0.0.1:{getattr(self.ports, name)}"

    # Credentials -----------------------------------------------------------

    def user_token(self) -> str:
        """A user JWT for the SDK CLI and worker, scoped to the workspace."""
        now = int(time.time())
        return hs256_jwt(
            self.secrets.jwt,
            {
                "sub": "local-dogfood",
                "tenant": self.config.tenant,
                "workspace": self.config.workspace,
                "iss": API_ISSUER,
                "aud": API_AUDIENCE,
                "iat": now,
                "exp": now + TOKEN_TTL_SECONDS,
            },
        )

    def _internal_token(self) -> str:
        now = int(time.time())
        return hs256_jwt(
            self.secrets.internal,
            {
                "sub": INTERNAL_SUBJECT,
                "iss": API_ISSUER,
                "aud": INTERNAL_AUDIENCE,
                "iat": now,
                "nbf": now - 1,
                "exp": now + TOKEN_TTL_SECONDS,
            },
        )

    # Environments ----------------------------------------------------------

    def _storage_env(self) -> dict[str, str]:
        env = {
            "AWS_ACCESS_KEY_ID": self.config.s3_access_key_id,
            "AWS_SECRET_ACCESS_KEY": self.config.s3_secret_access_key,
            "AWS_REGION": self.config.s3_region,
            "AWS_ENDPOINT": self.s3_url,
            "AWS_EC2_METADATA_DISABLED": "true",
            "ARCO_STORAGE_BUCKET": f"s3://{self.config.s3_bucket}",
        }
        if self.s3_url.startswith("http://"):
            env["AWS_ALLOW_HTTP"] = "true"
        return env

    def _scope_env(self) -> dict[str, str]:
        return {
            **clean_environment(),
            "ARCO_TENANT_ID": self.config.tenant,
            "ARCO_WORKSPACE_ID": self.config.workspace,
            "ARCO_FLOW_BIND_IP": "127.0.0.1",
            "RUST_LOG": "info",
        }

    def _compactor_client_url(self, token: str) -> str:
        # The Flow compaction client sends URL userinfo `bearer:<token>` as a
        # bearer credential and strips it from the request URL.
        return f"http://bearer:{token}@127.0.0.1:{self.ports.compactor}"

    def _task_token_env(self, prefix: str) -> dict[str, str]:
        return {
            f"{prefix}_SECRET": self.secrets.task,
            f"{prefix}_ISSUER": API_ISSUER,
            f"{prefix}_AUDIENCE": TASK_AUDIENCE,
            f"{prefix}_TTL_SECS": "3600",
        }

    def _controller_env(self, port: int, compactor_url: str) -> dict[str, str]:
        return {
            **self._scope_env(),
            **self._storage_env(),
            **self._task_token_env("ARCO_FLOW_TASK_TOKEN"),
            "ARCO_FLOW_PORT": str(port),
            "ARCO_FLOW_COMPACTOR_URL": compactor_url,
            "ARCO_FLOW_WORKER_TRANSPORT": "http",
            "ARCO_FLOW_HTTP_INGRESS_URL": self.ingress.url,
            "ARCO_FLOW_HTTP_INGRESS_TOKEN": self.secrets.ingress,
            "ARCO_FLOW_DISPATCH_TARGET_URL": self.worker_dispatch_url,
            "ARCO_FLOW_WORKER_DISPATCH_SECRET": self.secrets.dispatch,
            "ARCO_FLOW_CALLBACK_BASE_URL": self.api_url,
        }

    def sdk_env(self) -> dict[str, str]:
        """Environment for SDK processes: API coordinates only, no storage."""
        return {
            **clean_environment(),
            "ARCO_FLOW_API_URL": self.api_url,
            "ARCO_FLOW_API_KEY": self.user_token(),
            "ARCO_FLOW_TENANT_ID": self.config.tenant,
            "ARCO_FLOW_WORKSPACE_ID": self.config.workspace,
            "ARCO_FLOW_DEBUG": "false",
            "PYTHONUNBUFFERED": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
        }

    # Processes -------------------------------------------------------------

    def interrupt(self, signum: int, _frame: FrameType | None) -> None:
        """Cancel startup or supervision without interrupting registration or cleanup."""
        if self._closing or self._stop_signal is not None:
            return
        self._stop_signal = signum
        if not self._registering:
            raise StackInterruptedError(signum)

    @contextmanager
    def _register_component(self) -> Iterator[None]:
        # Defer cancellation until close() can find the new child or ingress.
        self._registering = True
        try:
            yield
        finally:
            self._registering = False
        if self._stop_signal is not None:
            raise StackInterruptedError(self._stop_signal)

    def _start(
        self,
        name: str,
        argv: Sequence[str],
        env: Mapping[str, str],
        cwd: Path | None = None,
    ) -> ManagedProcess:
        if name in self.processes:
            msg = f"{name} is already managed by the stack"
            raise StackError(msg)
        self.log_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        log_path = self.log_dir / f"{name}.log"
        log = log_path.open("ab")
        log.write(f"--- {datetime.now(UTC).isoformat()} starting {name}\n".encode())
        log.flush()
        with self._register_component():
            try:
                popen = subprocess.Popen(  # noqa: S603 - argv is built by this script
                    list(argv),
                    env=dict(env),
                    cwd=cwd,
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    # The launcher handles terminal Ctrl-C and stops children in order.
                    start_new_session=True,
                )
            except OSError:
                log.close()
                raise
            process = ManagedProcess(name=name, popen=popen, log=log, log_path=log_path)
            self.processes[name] = process
            LOG.info("started %s (pid %d), log %s", name, popen.pid, log_path)
        return process

    def stop_process(self, name: str, timeout: float = 35.0) -> int:
        """Send SIGTERM, wait, then SIGKILL; return the exit status."""
        process = self.processes.pop(name)
        try:
            if process.popen.poll() is None:
                process.popen.send_signal(signal.SIGTERM)
                try:
                    process.popen.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    LOG.error("%s did not stop within %.0fs; killing it", name, timeout)
                    process.popen.kill()
                    process.popen.wait()
        finally:
            process.log.close()
        code = process.popen.returncode
        LOG.info("stopped %s (exit %s)", name, code)
        return int(code)

    def log_tail(self, name: str, lines: int = 30) -> str:
        """Return the last lines of a component's log."""
        path = self.log_dir / f"{name}.log"
        if not path.exists():
            return ""
        return "\n".join(path.read_text(errors="replace").splitlines()[-lines:])

    def exited(self) -> list[str]:
        """Names of managed processes that are no longer running."""
        return [name for name, proc in self.processes.items() if proc.popen.poll() is not None]

    def _wait_ready(self, name: str, url: str) -> None:
        deadline = time.monotonic() + self.config.readiness_timeout
        while time.monotonic() < deadline:
            dead = self.exited()
            if dead:
                tails = "\n".join(f"[{d}]\n{self.log_tail(d)}" for d in dead)
                msg = f"{', '.join(dead)} exited while waiting for {name}:\n{tails}"
                raise StackError(msg)
            if http_status(url) == HTTP_OK:
                return
            time.sleep(0.1)
        msg = f"{name} was not ready at {url} within {self.config.readiness_timeout:.0f}s"
        raise StackError(msg)

    def executable(self, name: str) -> Path:
        """Path of a console script installed next to this Python interpreter."""
        path = Path(sys.executable).with_name(name)
        if not path.exists():
            msg = (
                f"{name} is not installed next to {sys.executable}; run the stack with "
                "`uv run scripts/flow_dogfood_stack.py` so its dependencies are present"
            )
            raise StackError(msg)
        return path

    def _ensure_bucket(self) -> None:
        # boto3 is loaded at runtime so the unit tests need only the standard library.
        boto3 = importlib.import_module("boto3")
        botocore_config = importlib.import_module("botocore.config")
        botocore_exceptions = importlib.import_module("botocore.exceptions")
        client = boto3.client(
            "s3",
            endpoint_url=self.s3_url,
            aws_access_key_id=self.config.s3_access_key_id,
            aws_secret_access_key=self.config.s3_secret_access_key,
            region_name=self.config.s3_region,
            config=botocore_config.Config(proxies={}),
        )
        client_error = botocore_exceptions.ClientError
        try:
            try:
                client.head_bucket(Bucket=self.config.s3_bucket)
            except client_error:
                client.create_bucket(Bucket=self.config.s3_bucket)
                LOG.info("created bucket %s at %s", self.config.s3_bucket, self.s3_url)
        except (botocore_exceptions.BotoCoreError, client_error) as error:
            msg = f"bucket {self.config.s3_bucket} at {self.s3_url} is not usable: {error}"
            raise StackError(msg) from error

    def start(self, *, run_driver: bool = True) -> None:
        """Start the stack, optionally leaving controller activations to the caller."""
        missing = [name for name in BINARIES if not (self.config.bin_dir / name).is_file()]
        if missing:
            msg = f"missing binaries in {self.config.bin_dir}: {', '.join(missing)}"
            raise StackError(msg)
        if not (self.config.project_dir / "assets").is_dir():
            msg = f"{self.config.project_dir} has no assets/ package to serve"
            raise StackError(msg)
        for name, port in vars(self.ports).items():
            if name == "s3" and self.local_s3_endpoint is not None:
                continue
            try:
                with socket.socket() as sock:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    sock.bind(("127.0.0.1", port))
            except OSError as error:
                msg = f"port {port} for {name} is not available; choose another --port-base"
                raise StackError(msg) from error
        if self.copy_project:
            shutil.copytree(
                DEFAULT_PROJECT,
                self.project_dir,
                ignore=shutil.ignore_patterns("__pycache__", ".arco-flow"),
            )
        bin_dir = self.config.bin_dir
        if self.config.s3_endpoint is None:
            self._start(
                "s3",
                [str(self.executable("moto_server")), "-H", "127.0.0.1", "-p", str(self.ports.s3)],
                clean_environment(),
            )
            self._wait_ready("s3", self.s3_url)
        self._ensure_bucket()
        if self.config.s3_endpoint is None:
            # This invocation allocated the private, empty Moto process.
            subprocess.run(  # noqa: S603 - fixed binary and subcommand
                [str(bin_dir / "arco_flow_compactor"), "provision-workspace"],
                env={**self._scope_env(), **self._storage_env()},
                check=True,
            )

        compactor_url = self._compactor_client_url(self._internal_token())
        self._start(
            "compactor",
            [str(bin_dir / "arco_flow_compactor")],
            {
                **self._scope_env(),
                **self._storage_env(),
                "ARCO_FLOW_PORT": str(self.ports.compactor),
                "ARCO_INTERNAL_AUTH_ISSUER": API_ISSUER,
                "ARCO_INTERNAL_AUTH_AUDIENCE": INTERNAL_AUDIENCE,
                "ARCO_INTERNAL_AUTH_ALLOWED_SUBS": INTERNAL_SUBJECT,
                "ARCO_INTERNAL_AUTH_ENFORCE": "true",
                # Explicit local-development posture: HS256 in place of JWKS.
                "ARCO_INTERNAL_AUTH_ALLOW_HS256": "true",
                "ARCO_INTERNAL_AUTH_HS256_SECRET": self.secrets.internal,
            },
        )
        self._wait_ready("compactor", self.controller_url("compactor") + "/health")

        self._start(
            "api",
            [str(bin_dir / "arco-api")],
            {
                **clean_environment(),
                **self._storage_env(),
                **self._task_token_env("ARCO_TASK_TOKEN"),
                "ARCO_ENVIRONMENT": "prod",
                "ARCO_API_PUBLIC": "false",
                "ARCO_DEBUG": "false",
                "ARCO_BIND_IP": "127.0.0.1",
                "ARCO_HTTP_PORT": str(self.ports.api),
                "ARCO_GRPC_PORT": str(self.ports.grpc),
                "ARCO_JWT_SECRET": self.secrets.jwt,
                "ARCO_JWT_ISSUER": API_ISSUER,
                "ARCO_JWT_AUDIENCE": API_AUDIENCE,
                "ARCO_ORCH_COMPACTOR_URL": compactor_url,
            },
        )
        self._wait_ready("api", self.api_url + "/health")

        with self._register_component():
            self.ingress.start()
            self._ingress_started = True
        self._wait_ready("ingress", f"http://127.0.0.1:{self.ports.ingress}/health")

        for name, binary in (
            ("automation", "arco_flow_automation_reconciler"),
            ("sweeper", "arco_flow_sweeper"),
            ("dispatcher", "arco_flow_dispatcher"),
        ):
            port = getattr(self.ports, name)
            if name == "automation":
                env = {
                    **self._scope_env(),
                    **self._storage_env(),
                    "ARCO_FLOW_PORT": str(port),
                    "ARCO_FLOW_COMPACTOR_URL": compactor_url,
                }
            else:
                env = self._controller_env(port, compactor_url)
            self._start(name, [str(bin_dir / binary)], env)
            self._wait_ready(name, self.controller_url(name) + "/health")

        self.start_worker()
        if run_driver:
            self.start_driver()
        self._write_coordinates()

    def start_worker(self) -> ManagedProcess:
        """Start a worker against the existing stack and wait for readiness."""
        worker = self._start(
            "worker",
            [
                str(self.executable("arco-flow")),
                "worker",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.ports.worker),
                "--root",
                str(self.project_dir),
            ],
            {
                **self.sdk_env(),
                "ARCO_FLOW_WORKER_DISPATCH_SECRET": self.secrets.dispatch,
                **self.config.worker_env,
            },
            cwd=self.project_dir,
        )
        self._wait_ready("worker", f"http://127.0.0.1:{self.ports.worker}/health")
        return worker

    def driver_argv(self, *extra: str) -> list[str]:
        """The driver command line for this stack's controllers."""
        return [
            sys.executable,
            str(DRIVER_SCRIPT),
            "--automation-url",
            self.controller_url("automation"),
            "--sweeper-url",
            self.controller_url("sweeper"),
            "--dispatcher-url",
            self.controller_url("dispatcher"),
            "--interval",
            str(self.config.driver_interval),
            *extra,
        ]

    def start_driver(self) -> ManagedProcess:
        """Start the resident local driver."""
        return self._start(
            "driver", self.driver_argv(), {**clean_environment(), "PYTHONUNBUFFERED": "1"}
        )

    def deploy(self) -> str:
        """Deploy the project's manifest with the SDK CLI; return its output."""
        result = subprocess.run(  # noqa: S603 - argv is built by this script
            [str(self.executable("arco-flow")), "deploy"],
            env=self.sdk_env(),
            cwd=self.project_dir,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=120,
            check=False,
        )
        (self.log_dir / "deploy.log").write_text(result.stdout)
        if result.returncode != 0:
            msg = f"arco-flow deploy failed ({result.returncode}):\n{result.stdout}"
            raise StackError(msg)
        return result.stdout

    def _write_coordinates(self) -> None:
        env = self.sdk_env()
        lines = [
            "# Arco Flow local dogfood stack (LOCAL ONLY). Generated; expires with the stack.",
            *(
                f"export {key}={shlex.quote(env[key])}"
                for key in (
                    "ARCO_FLOW_API_URL",
                    "ARCO_FLOW_API_KEY",
                    "ARCO_FLOW_TENANT_ID",
                    "ARCO_FLOW_WORKSPACE_ID",
                )
            ),
        ]
        _write_private_file(self.state_dir / "sdk.env", ("\n".join(lines) + "\n").encode())
        coordinates = {
            "api": self.api_url,
            "s3": self.s3_url,
            "bucket": self.config.s3_bucket,
            "tenant": self.config.tenant,
            "workspace": self.config.workspace,
            "controllers": {
                name: self.controller_url(name)
                for name in ("automation", "sweeper", "dispatcher", "compactor")
            },
            "ingress": self.ingress.url,
            "worker": self.worker_dispatch_url,
            "pids": {name: proc.popen.pid for name, proc in self.processes.items()},
        }
        _write_private_file(
            self.state_dir / "stack.json", (json.dumps(coordinates, indent=2) + "\n").encode()
        )

    def close(self) -> None:
        """Stop the driver first, then the worker, ingress and services."""
        self._closing = True
        for name in ("driver", "worker"):
            if name in self.processes:
                self.stop_process(name)
        if self._ingress_started:
            self.ingress.close()
            self._ingress_started = False
        for name in ("dispatcher", "sweeper", "automation", "api", "compactor", "s3"):
            if name in self.processes:
                self.stop_process(name)
        for name in list(self.processes):
            self.stop_process(name)


def build_binaries() -> Path:
    """Build the packaged binaries with Cargo; return the debug output directory."""
    cargo = ["cargo", "shared"] if shutil.which("cargo-shared") else ["cargo"]
    command = [
        *cargo,
        "build",
        "--locked",
        "-p",
        "arco-api",
        "-p",
        "arco-flow",
        *(f"--bin={name}" for name in BINARIES),
    ]
    LOG.info("building: %s", " ".join(command))
    # Cargo comes from the developer's PATH, like any other cargo invocation.
    subprocess.run(command, cwd=REPO, check=True)  # noqa: S603
    metadata = subprocess.run(  # noqa: S603
        [*cargo, "metadata", "--locked", "--no-deps", "--format-version", "1"],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
    )
    return Path(json.loads(metadata.stdout)["target_directory"]) / "debug"


def build_parser() -> argparse.ArgumentParser:
    """Return the command-line parser."""
    parser = argparse.ArgumentParser(
        description=(
            "Start the LOCAL ONLY Arco Flow dogfood stack: S3 emulator, compactor, "
            "arco-api, Flow controllers, operator ingress, SDK worker and the resident "
            "driver. Not zero-idle and not a durable wake."
        ),
    )
    parser.add_argument(
        "--bin-dir",
        type=Path,
        help="directory with prebuilt binaries; omit to build them with cargo",
    )
    parser.add_argument(
        "--state-dir",
        type=Path,
        help="new directory for logs, the ingress spool and sdk.env "
        "(default target/flow-dogfood/<timestamp>)",
    )
    parser.add_argument("--project", type=Path, default=DEFAULT_PROJECT, help="SDK project root")
    parser.add_argument("--port-base", type=int, default=DEFAULT_PORT_BASE)
    parser.add_argument(
        "--driver-interval",
        type=float,
        default=2.0,
        help="seconds between driver passes (default %(default)s)",
    )
    parser.add_argument(
        "--s3-endpoint",
        help="external S3-compatible endpoint (for example the docker-compose MinIO); "
        "omit to run Moto",
    )
    parser.add_argument("--s3-bucket", default="arco-dogfood")
    parser.add_argument("--s3-access-key-id", default="local-dogfood")
    parser.add_argument("--s3-secret-access-key", default="local-dogfood")
    parser.add_argument("--s3-region", default="us-east-1")
    parser.add_argument("--no-deploy", action="store_true", help="skip `arco-flow deploy`")
    parser.add_argument(
        "--run-dag",
        action="store_true",
        help="after deploying, run dogfood.summary with its upstream once and report",
    )
    return parser


def _run_example_dag(stack: Stack) -> int:
    result = subprocess.run(  # noqa: S603 - argv is built by this script
        [
            str(stack.executable("arco-flow")),
            "run",
            "dogfood.summary",
            "--include-upstream",
            "--wait",
            "--timeout",
            "300",
        ],
        env=stack.sdk_env(),
        cwd=stack.project_dir,
        check=False,
    )
    return result.returncode


def main(argv: Sequence[str] | None = None) -> int:
    """Start the stack and supervise it until a signal; return the exit status."""
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    LOG.warning(LOCAL_ONLY_BANNER)
    try:
        bin_dir = args.bin_dir.resolve() if args.bin_dir else build_binaries()
    except subprocess.CalledProcessError as error:
        LOG.error("building the binaries failed: %s", error)
        return 1
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    state_dir = (args.state_dir or REPO / "target" / "flow-dogfood" / stamp).resolve()
    if state_dir.exists():
        LOG.error("state directory %s already exists; pass a new one", state_dir)
        return 2
    state_dir.mkdir(mode=0o700, parents=True)
    config = StackConfig(
        bin_dir=bin_dir,
        state_dir=state_dir,
        project_dir=args.project.resolve(),
        port_base=args.port_base,
        driver_interval=args.driver_interval,
        s3_endpoint=args.s3_endpoint,
        s3_bucket=args.s3_bucket,
        s3_access_key_id=args.s3_access_key_id,
        s3_secret_access_key=args.s3_secret_access_key,
        s3_region=args.s3_region,
    )
    try:
        stack = Stack(config)
        with ExitStack() as cleanup:
            for signum in (signal.SIGTERM, signal.SIGINT):
                previous = signal.signal(signum, stack.interrupt)
                cleanup.callback(signal.signal, signum, previous)
            cleanup.callback(stack.close)
            stack.start()
            if not args.no_deploy:
                stack.deploy()
                LOG.info("deployed %s", stack.project_dir)
            arco_flow = stack.executable("arco-flow")
            print(
                f"\n{LOCAL_ONLY_BANNER}\n"
                f"  API          {stack.api_url}\n"
                f"  S3           {stack.s3_url} (bucket {config.s3_bucket})\n"
                f"  state, logs  {state_dir}\n"
                f"  SDK env      source {state_dir / 'sdk.env'}\n"
                "Run the example DAG (source -> downstream):\n"
                f"  source {state_dir / 'sdk.env'} && cd {stack.project_dir} && \\\n"
                f"    {arco_flow} run dogfood.summary --include-upstream --wait\n"
                "Ctrl-C stops the stack.\n",
                flush=True,
            )
            if args.run_dag:
                code = _run_example_dag(stack)
                LOG.log(
                    logging.INFO if code == 0 else logging.ERROR,
                    "example DAG run exited %d",
                    code,
                )
                if code != 0:
                    return code
            while True:
                time.sleep(1.0)
                dead = stack.exited()
                if dead:
                    for name in dead:
                        LOG.error(
                            "%s exited unexpectedly; last log lines:\n%s",
                            name,
                            stack.log_tail(name),
                        )
                    return 1
    except StackInterruptedError as interruption:
        LOG.info("signal %d received; stopping the stack", interruption.args[0])
        return 0
    except (StackError, subprocess.CalledProcessError) as error:
        LOG.error("%s", error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
