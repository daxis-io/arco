"""Unit tests for the LOCAL ONLY resident Flow driver (scripts/flow_local_driver.py)."""

from __future__ import annotations

import json
import signal
import subprocess
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import URLError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import flow_local_driver as driver

SCRIPT = Path(__file__).resolve().parents[1] / "flow_local_driver.py"
FAST = driver.RetryPolicy(max_attempts=3, initial_backoff=0.001, max_backoff=0.002)


class FakeControllers:
    """Loopback server standing in for the three controllers' /run routes."""

    def __init__(self, statuses: dict[str, list[int]] | None = None) -> None:
        self.calls: list[tuple[str, str, bytes]] = []
        self.statuses = statuses or {}
        self.lock = threading.Lock()
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args: object) -> None:
                pass

            def do_POST(self) -> None:
                name = self.server.name  # type: ignore[attr-defined]
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                with fake.lock:
                    fake.calls.append((name, self.path, body))
                    queued = fake.statuses.get(name, [])
                    status = queued.pop(0) if queued else 200
                payload = json.dumps({"dispatch_enqueued": 1 if name == "dispatcher" else 0})
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(payload.encode())

        self.servers = {}
        for name in driver.CONTROLLER_ORDER:
            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            server.name = name  # type: ignore[attr-defined]
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.servers[name] = server

    def url(self, name: str) -> str:
        return f"http://127.0.0.1:{self.servers[name].server_address[1]}"

    def args(self) -> list[str]:
        return [
            arg for name in driver.CONTROLLER_ORDER for arg in (f"--{name}-url", self.url(name))
        ]

    def close(self) -> None:
        for server in self.servers.values():
            server.shutdown()
            server.server_close()


def controllers() -> list[driver.Controller]:
    return [
        driver.Controller(name, f"http://127.0.0.1:1/{name}") for name in driver.CONTROLLER_ORDER
    ]


class UrlValidationTests(unittest.TestCase):
    def test_loopback_origins_become_run_urls(self) -> None:
        self.assertEqual(
            driver.controller_run_url("dispatcher", "http://127.0.0.1:5381"),
            "http://127.0.0.1:5381/run",
        )
        self.assertEqual(
            driver.controller_run_url("sweeper", "http://localhost:5382/"),
            "http://localhost:5382/run",
        )
        self.assertEqual(
            driver.controller_run_url("automation", "http://[::1]:5383"),
            "http://[::1]:5383/run",
        )

    def test_non_loopback_and_decorated_urls_are_refused(self) -> None:
        for url in (
            "http://10.0.0.5:5381",
            "http://example.com:5381",
            "http://0.0.0.0:5381",
            "ftp://127.0.0.1:5381",
            "http://user:pass@127.0.0.1:5381",
            "http://127.0.0.1:5381/run",
            "http://127.0.0.1:5381?x=1",
            "http://127.0.0.1:notaport",
        ):
            with self.subTest(url=url), self.assertRaises(driver.DriverConfigError):
                driver.controller_run_url("dispatcher", url)


class RetryPolicyTests(unittest.TestCase):
    def test_delay_is_bounded_exponential_with_jitter(self) -> None:
        policy = driver.RetryPolicy(max_attempts=5, initial_backoff=0.5, max_backoff=2.0)
        self.assertEqual(policy.delay(1, lambda: 0.0), 0.25)
        self.assertEqual(policy.delay(1, lambda: 1.0), 0.5)
        self.assertEqual(policy.delay(2, lambda: 1.0), 1.0)
        self.assertEqual(policy.delay(10, lambda: 1.0), 2.0)
        self.assertEqual(policy.delay(10, lambda: 0.0), 1.0)

    def test_unusable_policies_are_refused(self) -> None:
        for kwargs in (
            {"max_attempts": 0},
            {"initial_backoff": 0},
            {"initial_backoff": float("nan")},
            {"max_backoff": float("inf")},
            {"initial_backoff": 3.0, "max_backoff": 1.0},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(driver.DriverConfigError):
                driver.RetryPolicy(**kwargs)


class DriverCallTests(unittest.TestCase):
    def make(self, responses: list[object]) -> tuple[driver.Driver, list[str]]:
        calls: list[str] = []

        def post(url: str, _timeout: float) -> driver.HttpResult:
            calls.append(url)
            response = responses.pop(0)
            if isinstance(response, Exception):
                raise response
            assert isinstance(response, driver.HttpResult)
            return response

        return (
            driver.Driver(
                controllers(), policy=FAST, timeout=1.0, stop=threading.Event(), post=post
            ),
            calls,
        )

    def test_success_parses_summary(self) -> None:
        d, calls = self.make([driver.HttpResult(200, b'{"dispatch_enqueued": 2}')])
        outcome = d.call(d.controllers[2])
        self.assertTrue(outcome.ok)
        self.assertEqual((outcome.attempts, outcome.summary), (1, {"dispatch_enqueued": 2}))
        self.assertEqual(len(calls), 1)

    def test_retryable_failures_are_retried_then_succeed(self) -> None:
        d, calls = self.make(
            [
                driver.HttpResult(503, b"busy"),
                URLError("connection refused"),
                driver.HttpResult(200, b"{}"),
            ]
        )
        with self.assertLogs(driver.LOG, "WARNING") as logs:
            outcome = d.call(d.controllers[0])
        self.assertTrue(outcome.ok)
        self.assertEqual(outcome.attempts, 3)
        self.assertEqual(len(calls), 3)
        self.assertIn("HTTP 503: busy", logs.output[0])
        self.assertIn("connection refused", logs.output[1])

    def test_retries_are_bounded_and_the_failure_is_logged(self) -> None:
        d, calls = self.make([driver.HttpResult(500, b'{"errors":["boom"]}')] * 3)
        with self.assertLogs(driver.LOG, "WARNING") as logs:
            outcome = d.call(d.controllers[2])
        self.assertFalse(outcome.ok)
        self.assertEqual((outcome.attempts, outcome.status, len(calls)), (3, 500, 3))
        self.assertIn("boom", outcome.error or "")
        self.assertTrue(any("ERROR" in line and "after 3 attempts" in line for line in logs.output))

    def test_429_is_retryable(self) -> None:
        d, _calls = self.make([driver.HttpResult(429, b""), driver.HttpResult(200, b"{}")])
        with self.assertLogs(driver.LOG, "WARNING"):
            self.assertTrue(d.call(d.controllers[0]).ok)

    def test_client_errors_and_bad_bodies_are_not_retried(self) -> None:
        for response in (driver.HttpResult(404, b"no route"), driver.HttpResult(200, b"<html>")):
            with self.subTest(status=response.status):
                d, calls = self.make([response])
                with self.assertLogs(driver.LOG, "ERROR") as logs:
                    outcome = d.call(d.controllers[0])
                self.assertFalse(outcome.ok)
                self.assertEqual(len(calls), 1)
                self.assertIn("not retryable", logs.output[0])

    def test_shutdown_abandons_a_retry(self) -> None:
        d, calls = self.make([driver.HttpResult(503, b"")] * 3)
        d.stop.set()
        with self.assertLogs(driver.LOG, "WARNING"):
            outcome = d.call(d.controllers[0])
        self.assertFalse(outcome.ok)
        self.assertEqual(len(calls), 1)
        self.assertIn("shutdown", outcome.error or "")


class DriverTickTests(unittest.TestCase):
    def test_pass_calls_every_controller_in_order_despite_a_failure(self) -> None:
        seen: list[str] = []

        def post(url: str, _timeout: float) -> driver.HttpResult:
            seen.append(url.rsplit("/", 1)[-1])
            if url.endswith("/automation"):
                return driver.HttpResult(400, b"bad")
            return driver.HttpResult(200, b'{"dispatch_enqueued": 1}')

        d = driver.Driver(
            controllers(), policy=FAST, timeout=1.0, stop=threading.Event(), post=post
        )
        with self.assertLogs(driver.LOG, "INFO") as logs:
            outcomes = d.tick()
        self.assertEqual(seen, ["automation", "sweeper", "dispatcher"])
        self.assertEqual([o.ok for o in outcomes], [False, True, True])
        self.assertEqual((d.ticks, d.failed_ticks, d.consecutive_failed_ticks), (1, 1, 1))
        self.assertTrue(any("incomplete (failed: automation)" in line for line in logs.output))

    def test_summaries_report_only_activity(self) -> None:
        self.assertFalse(driver.did_work({"a": 0, "errors": [], "b": False}))
        self.assertTrue(driver.did_work({"a": 0, "errors": ["x"]}))
        self.assertTrue(driver.did_work({"dispatch_enqueued": 2}))
        self.assertEqual(driver.summarize({"a": 0, "b": 2, "errors": []}), '{"b":2}')


class DriverProcessTests(unittest.TestCase):
    def setUp(self) -> None:
        self.fake = FakeControllers()
        self.addCleanup(self.fake.close)

    def test_once_ticks_each_controller_once_and_exits_zero(self) -> None:
        with self.assertLogs(driver.LOG, "INFO"):
            code = driver.main(["--once", *self.fake.args()])
        self.assertEqual(code, 0)
        self.assertEqual(
            [(name, path, body) for name, path, body in self.fake.calls],
            [(name, "/run", b"{}") for name in driver.CONTROLLER_ORDER],
        )

    def test_once_exits_non_zero_when_a_controller_keeps_failing(self) -> None:
        self.fake.statuses["dispatcher"] = [500, 500]
        with self.assertLogs(driver.LOG, "INFO") as logs:
            code = driver.main(
                [
                    "--once",
                    "--max-attempts",
                    "2",
                    "--initial-backoff",
                    "0.01",
                    "--max-backoff",
                    "0.02",
                    *self.fake.args(),
                ]
            )
        self.assertEqual(code, 1)
        self.assertEqual([c[0] for c in self.fake.calls].count("dispatcher"), 2)
        self.assertTrue(any("LOCAL ONLY" in line for line in logs.output))

    def test_resident_mode_stops_cleanly_on_sigterm(self) -> None:
        process = subprocess.Popen(  # noqa: S603 - this repo's script
            [sys.executable, str(SCRIPT), "--interval", "0.05", *self.fake.args()],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(process.kill)
        deadline = time.monotonic() + 10
        while len(self.fake.calls) < 6 and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertGreaterEqual(len(self.fake.calls), 6, "driver did not keep ticking")
        process.send_signal(signal.SIGTERM)
        _stdout, stderr = process.communicate(timeout=10)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertIn("LOCAL ONLY", stderr)
        self.assertIn("driver stopped cleanly", stderr)
        names = [call[0] for call in self.fake.calls]
        self.assertEqual(names[:3], list(driver.CONTROLLER_ORDER))

    def test_non_loopback_url_is_a_usage_error(self) -> None:
        result = subprocess.run(  # noqa: S603 - this repo's script
            [sys.executable, str(SCRIPT), "--once", "--dispatcher-url", "http://192.0.2.1:5381"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("must be loopback", result.stderr)


if __name__ == "__main__":
    unittest.main()
