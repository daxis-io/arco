#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Resident driver for the local Arco Flow dogfood stack.

LOCAL ONLY. NOT ZERO-IDLE. NOT A DURABLE WAKE.

The driver calls the one-shot ``POST /run`` endpoint of three Flow controllers
in a fixed order: the automation reconciler, the anti-entropy sweeper, then the
dispatcher. It repeats on a short interval, so a local stack runs a DAG with
no external cron. Callbacks and user requests go to ``arco-api`` as usual.

What it is not:

- It polls while it runs. Callbacks can finish in-flight tasks while it is
  stopped, but no new controller pass runs.
- It keeps no state. After a restart the controllers re-read object-backed
  state and run any overdue work.
- It is not a production wake adapter, a durable timer, or a zero-idle
  implementation, and must not be deployed. Production wake-up belongs to
  the stage 2 and 3 activation design, which is not implemented yet: a
  bounded workspace activation that commits its next wake together with
  accepted state, a managed delivery adapter, and an independent repair
  sweep. See ``docs/runbooks/local-dogfood.md``.

Authentication: the controllers' ``/run`` routes have no authentication of
their own. Their callers own it through listener placement, for example a
private ingress that only an authorized scheduler can reach. Production
callers authenticate to that placement, not to the binary. So the driver
sends no credential, and it refuses any controller URL that is not loopback.

Run it with ``uv run scripts/flow_local_driver.py`` or plain ``python3``; it
needs only the standard library. ``--once`` runs a single pass and exits
non-zero if any controller call failed. Otherwise it runs until ``SIGTERM`` or
``SIGINT``, lets the current call finish, and exits 0. A second signal exits
immediately with status 1.
"""

from __future__ import annotations

import argparse
import ipaddress
import json
import logging
import math
import random
import signal
import sys
import threading
import time
from dataclasses import dataclass
from http.client import HTTPException
from typing import TYPE_CHECKING
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from types import FrameType
    from urllib.request import OpenerDirector

LOG = logging.getLogger("flow-local-driver")

LOCAL_ONLY_NOTICE = (
    "LOCAL ONLY: resident polling driver for the dogfood stack. It is not "
    "zero-idle, not a durable wake and not a production wake adapter; production "
    "wake-up belongs to the stage 2/3 activation design (docs/runbooks/local-dogfood.md)."
)

# The order in which one pass calls the controllers. The automation reconciler
# turns due schedules, sensors and backfills into run requests, the sweeper
# repairs stuck work and due retries, and the dispatcher enqueues ready tasks.
CONTROLLER_ORDER = ("automation", "sweeper", "dispatcher")

# Defaults match scripts/flow_dogfood_stack.py at its default port base.
DEFAULT_URLS = {
    "automation": "http://127.0.0.1:5383",
    "sweeper": "http://127.0.0.1:5382",
    "dispatcher": "http://127.0.0.1:5381",
}
DEFAULT_INTERVAL_SECONDS = 2.0
DEFAULT_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_ATTEMPTS = 4
DEFAULT_INITIAL_BACKOFF_SECONDS = 0.5
DEFAULT_MAX_BACKOFF_SECONDS = 5.0
DEFAULT_HEARTBEAT_SECONDS = 60.0
BODY_EXCERPT_BYTES = 500
HTTP_TOO_MANY_REQUESTS = 429
HTTP_SERVER_ERROR = 500
HTTP_OK_MIN = 200
HTTP_OK_MAX = 299


class DriverConfigError(ValueError):
    """Raised when the driver is configured with an unusable value."""


@dataclass(frozen=True)
class Controller:
    """One controller endpoint the driver ticks."""

    name: str
    run_url: str


@dataclass(frozen=True)
class RetryPolicy:
    """Bounded retries with capped exponential backoff and jitter."""

    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    initial_backoff: float = DEFAULT_INITIAL_BACKOFF_SECONDS
    max_backoff: float = DEFAULT_MAX_BACKOFF_SECONDS

    def __post_init__(self) -> None:
        """Reject policies that would never call or never back off."""
        if self.max_attempts < 1:
            msg = "max attempts must be at least 1"
            raise DriverConfigError(msg)
        if not (0 < self.initial_backoff < math.inf and 0 < self.max_backoff < math.inf):
            msg = "backoff values must be finite and positive"
            raise DriverConfigError(msg)
        if self.initial_backoff > self.max_backoff:
            msg = "initial backoff must not exceed max backoff"
            raise DriverConfigError(msg)

    def delay(self, failed_attempt: int, rand: Callable[[], float]) -> float:
        """Return the wait after ``failed_attempt`` (1-based): half fixed, half jitter."""
        exponent = min(failed_attempt - 1, 30)
        base = min(self.max_backoff, self.initial_backoff * float(2**exponent))
        return base / 2 + rand() * base / 2


@dataclass(frozen=True)
class HttpResult:
    """Status and body of one controller response."""

    status: int
    body: bytes


@dataclass(frozen=True)
class CallOutcome:
    """Result of one controller call after retries."""

    controller: str
    ok: bool
    attempts: int
    status: int | None = None
    summary: object = None
    error: str | None = None


class _RejectRedirect(HTTPRedirectHandler):
    """Never follow a redirect: a controller answers ``/run`` itself."""

    def redirect_request(  # noqa: PLR0917 - urllib's positional callback signature
        self,
        req: Request,
        fp: object,
        code: int,
        msg: str,
        headers: object,
        newurl: str,
    ) -> Request | None:
        """Refuse every redirect."""
        del req, fp, msg, headers
        raise URLError(f"refusing redirect ({code}) to {redact_url(newurl)}")


def _opener() -> OpenerDirector:
    # No proxies: a proxy from the environment must never see loopback calls.
    return build_opener(ProxyHandler({}), _RejectRedirect())


def post_json(url: str, timeout: float) -> HttpResult:
    """POST ``{}`` to ``url`` and return its status and body.

    HTTP error statuses are returned, not raised; transport failures raise.
    """
    request = Request(  # noqa: S310 - main() admits only loopback http(s) URLs
        url,
        data=b"{}",
        method="POST",
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with _opener().open(request, timeout=timeout) as response:
            return HttpResult(status=response.status, body=response.read())
    except HTTPError as error:
        try:
            body = error.read()
        finally:
            error.close()
        return HttpResult(status=error.code, body=body)


def redact_url(url: str) -> str:
    """Drop any userinfo, query and fragment from ``url`` for logging."""
    parts = urlsplit(url)
    host = parts.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    netloc = f"{host}:{parts.port}" if parts.port else host
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


def _is_loopback_host(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def loopback_origin(name: str, base_url: str) -> str:
    """Validate and normalize a bare loopback origin.

    Raises:
        DriverConfigError: If the URL is not a bare loopback http(s) origin.
    """
    try:
        parts = urlsplit(base_url.strip())
    except ValueError as error:
        msg = f"{name} URL is invalid"
        raise DriverConfigError(msg) from error
    if parts.scheme not in ("http", "https"):
        msg = f"{name} URL must use http or https"
        raise DriverConfigError(msg)
    if parts.username is not None or parts.password is not None:
        msg = f"{name} URL must not carry credentials"
        raise DriverConfigError(msg)
    if parts.query or parts.fragment or parts.path not in ("", "/"):
        msg = f"{name} URL must be a bare origin such as http://127.0.0.1:5381"
        raise DriverConfigError(msg)
    try:
        port = parts.port
    except ValueError as error:
        msg = f"{name} URL has an invalid port"
        raise DriverConfigError(msg) from error
    host = parts.hostname or ""
    if not _is_loopback_host(host):
        msg = f"{name} URL must be loopback"
        raise DriverConfigError(msg)
    netloc = f"[{host}]" if ":" in host else host
    if port is not None:
        netloc = f"{netloc}:{port}"
    return urlunsplit((parts.scheme, netloc, "", "", ""))


def controller_run_url(name: str, base_url: str) -> str:
    """Return the controller's loopback ``/run`` URL."""
    return loopback_origin(name, base_url) + "/run"


def _excerpt(body: bytes) -> str:
    text = body[:BODY_EXCERPT_BYTES].decode("utf-8", errors="replace").strip()
    return text + ("..." if len(body) > BODY_EXCERPT_BYTES else "")


def summarize(summary: object) -> str:
    """Render the non-zero fields of a controller summary compactly."""
    if isinstance(summary, dict):
        busy = {key: value for key, value in summary.items() if value not in (0, [], {}, None)}
        return json.dumps(busy, sort_keys=True, separators=(",", ":"))
    return json.dumps(summary, sort_keys=True, separators=(",", ":"))


def did_work(summary: object) -> bool:
    """Return whether a controller summary reports any action or error."""
    if isinstance(summary, dict):
        return any(
            (isinstance(value, int) and not isinstance(value, bool) and value != 0)
            or (isinstance(value, list | dict) and len(value) > 0)
            for value in summary.values()
        )
    return summary is not None


class Driver:
    """Ticks the controllers in order with bounded retries."""

    def __init__(
        self,
        controllers: Sequence[Controller],
        *,
        policy: RetryPolicy,
        timeout: float,
        stop: threading.Event,
        post: Callable[[str, float], HttpResult] = post_json,
        rand: Callable[[], float] = random.random,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Create a driver; ``stop`` ends retries and the resident loop."""
        if not controllers:
            msg = "at least one controller is required"
            raise DriverConfigError(msg)
        if not 0 < timeout < math.inf:
            msg = "request timeout must be finite and positive"
            raise DriverConfigError(msg)
        self.controllers = tuple(controllers)
        self.policy = policy
        self.timeout = timeout
        self.stop = stop
        self._post = post
        self._rand = rand
        self._clock = clock
        self.ticks = 0
        self.failed_ticks = 0
        self.consecutive_failed_ticks = 0

    def call(self, controller: Controller) -> CallOutcome:
        """Call one controller, retrying transport failures, 429 and 5xx."""
        error = "not attempted"
        status: int | None = None
        for attempt in range(1, self.policy.max_attempts + 1):
            retryable = True
            LOG.debug("POST %s (attempt %d)", controller.run_url, attempt)
            try:
                result = self._post(controller.run_url, self.timeout)
            except (URLError, HTTPException, OSError) as exc:
                reason = exc.reason if isinstance(exc, URLError) else exc
                error = f"transport error: {reason}"
                status = None
            else:
                status = result.status
                if HTTP_OK_MIN <= result.status <= HTTP_OK_MAX:
                    try:
                        summary = json.loads(result.body) if result.body else {}
                    except ValueError:
                        error = (
                            f"HTTP {result.status} with a non-JSON body: {_excerpt(result.body)}"
                        )
                        retryable = False
                    else:
                        return CallOutcome(
                            controller=controller.name,
                            ok=True,
                            attempts=attempt,
                            status=result.status,
                            summary=summary,
                        )
                else:
                    error = f"HTTP {result.status}: {_excerpt(result.body)}"
                    retryable = (
                        result.status == HTTP_TOO_MANY_REQUESTS
                        or result.status >= HTTP_SERVER_ERROR
                    )
            if not retryable:
                LOG.error(
                    "%s /run failed and is not retryable (attempt %d): %s",
                    controller.name,
                    attempt,
                    error,
                )
                break
            if attempt == self.policy.max_attempts:
                LOG.error(
                    "%s /run failed after %d attempts; giving up until the next pass: %s",
                    controller.name,
                    attempt,
                    error,
                )
                break
            wait = self.policy.delay(attempt, self._rand)
            LOG.warning(
                "%s /run failed (attempt %d of %d), retrying in %.2fs: %s",
                controller.name,
                attempt,
                self.policy.max_attempts,
                wait,
                error,
            )
            if self.stop.wait(wait):
                error = f"{error} (retry abandoned for shutdown)"
                LOG.error("%s /run retry abandoned for shutdown: %s", controller.name, error)
                break
        return CallOutcome(
            controller=controller.name,
            ok=False,
            attempts=attempt,
            status=status,
            error=error,
        )

    def tick(self) -> list[CallOutcome]:
        """Run one pass over every controller, in order, until shutdown."""
        outcomes: list[CallOutcome] = []
        for controller in self.controllers:
            if self.stop.is_set() and outcomes:
                break
            outcome = self.call(controller)
            outcomes.append(outcome)
            if outcome.ok and did_work(outcome.summary):
                LOG.info("%s /run: %s", controller.name, summarize(outcome.summary))
            elif outcome.ok:
                LOG.debug("%s /run: idle", controller.name)
        self.ticks += 1
        failed = [outcome.controller for outcome in outcomes if not outcome.ok]
        if failed:
            self.failed_ticks += 1
            self.consecutive_failed_ticks += 1
            LOG.error(
                "pass %d incomplete (failed: %s); %d consecutive incomplete passes",
                self.ticks,
                ", ".join(failed),
                self.consecutive_failed_ticks,
            )
        elif len(outcomes) < len(self.controllers):
            LOG.info("pass %d cut short by shutdown", self.ticks)
        else:
            self.consecutive_failed_ticks = 0
        return outcomes

    def run_forever(self, interval: float, heartbeat: float = DEFAULT_HEARTBEAT_SECONDS) -> int:
        """Tick every ``interval`` seconds until ``stop`` is set; return 0."""
        if not 0 < interval < math.inf:
            msg = "interval must be finite and positive"
            raise DriverConfigError(msg)
        last_heartbeat = self._clock()
        while not self.stop.is_set():
            self.tick()
            now = self._clock()
            if now - last_heartbeat >= heartbeat:
                LOG.info(
                    "driver alive: %d passes, %d incomplete",
                    self.ticks,
                    self.failed_ticks,
                )
                last_heartbeat = now
            self.stop.wait(interval)
        LOG.info(
            "driver stopped cleanly after %d passes (%d incomplete)",
            self.ticks,
            self.failed_ticks,
        )
        return 0


def build_parser() -> argparse.ArgumentParser:
    """Return the command-line parser."""
    parser = argparse.ArgumentParser(
        description=(
            "LOCAL ONLY resident driver: repeatedly POSTs /run to the Flow automation "
            "reconciler, sweeper and dispatcher. Not zero-idle and not a durable wake."
        ),
    )
    for name in CONTROLLER_ORDER:
        parser.add_argument(
            f"--{name}-url",
            default=DEFAULT_URLS[name],
            help=f"loopback base URL of the {name} controller (default {DEFAULT_URLS[name]})",
        )
    parser.add_argument(
        "--interval",
        type=float,
        default=DEFAULT_INTERVAL_SECONDS,
        help="seconds to wait between passes (default %(default)s)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_SECONDS,
        help="per-request timeout in seconds (default %(default)s)",
    )
    parser.add_argument(
        "--max-attempts",
        type=int,
        default=DEFAULT_MAX_ATTEMPTS,
        help="attempts per controller call, including the first (default %(default)s)",
    )
    parser.add_argument(
        "--initial-backoff",
        type=float,
        default=DEFAULT_INITIAL_BACKOFF_SECONDS,
        help="first retry backoff in seconds (default %(default)s)",
    )
    parser.add_argument(
        "--max-backoff",
        type=float,
        default=DEFAULT_MAX_BACKOFF_SECONDS,
        help="retry backoff cap in seconds (default %(default)s)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="run one pass and exit; non-zero if any controller call failed",
    )
    parser.add_argument("--verbose", action="store_true", help="also log idle passes")
    return parser


def _install_signal_handlers(stop: threading.Event) -> None:
    def handle(signum: int, _frame: FrameType | None) -> None:
        if stop.is_set():
            LOG.error("second signal %d; exiting immediately", signum)
            raise SystemExit(1)
        LOG.info("signal %d received; finishing the current call and stopping", signum)
        stop.set()

    signal.signal(signal.SIGTERM, handle)
    signal.signal(signal.SIGINT, handle)


def main(argv: Sequence[str] | None = None) -> int:
    """Run the driver; returns the process exit status."""
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    stop = threading.Event()
    try:
        controllers = [
            Controller(name, controller_run_url(name, getattr(args, f"{name}_url")))
            for name in CONTROLLER_ORDER
        ]
        policy = RetryPolicy(
            max_attempts=args.max_attempts,
            initial_backoff=args.initial_backoff,
            max_backoff=args.max_backoff,
        )
        if not 0 < args.interval < math.inf:
            msg = "--interval must be finite and positive"
            raise DriverConfigError(msg)
        driver = Driver(controllers, policy=policy, timeout=args.timeout, stop=stop)
    except DriverConfigError as error:
        parser.error(str(error))
    LOG.warning(LOCAL_ONLY_NOTICE)
    LOG.info(
        "ticking %s every %.2fs (max %d attempts per call)",
        ", ".join(f"{c.name}={c.run_url}" for c in controllers),
        args.interval,
        policy.max_attempts,
    )
    _install_signal_handlers(stop)
    if args.once:
        outcomes = driver.tick()
        return 0 if all(outcome.ok for outcome in outcomes) else 1
    return driver.run_forever(args.interval)


if __name__ == "__main__":
    sys.exit(main())
