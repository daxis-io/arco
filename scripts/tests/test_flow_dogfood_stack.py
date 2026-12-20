"""Unit tests for the LOCAL ONLY dogfood stack launcher (scripts/flow_dogfood_stack.py)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import signal
import stat
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import flow_dogfood_stack as stack
import flow_local_driver as driver

TOKEN = "ingress-test-token"  # noqa: S105 - test value
urlopen = build_opener(ProxyHandler({})).open


class FakeWorker:
    """Loopback worker whose /dispatch answers from a scripted list of statuses."""

    def __init__(self, statuses: list[int] | None = None) -> None:
        self.statuses = statuses or []
        self.received: list[tuple[bytes, dict[str, str]]] = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args: object) -> None:
                pass

            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                fake.received.append((body, dict(self.headers.items())))
                status = fake.statuses.pop(0) if fake.statuses else 200
                self.send_response(status)
                self.end_headers()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/dispatch"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def post(url: str, payload: object, token: str | None = TOKEN) -> int:
    headers = {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    request = Request(  # noqa: S310 - loopback test server
        url, data=json.dumps(payload).encode(), headers=headers, method="POST"
    )
    try:
        with urlopen(request, timeout=10) as response:
            return int(response.status)
    except HTTPError as error:
        error.close()
        return int(error.code)


def wait_until(predicate: object, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():  # type: ignore[operator]
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


class IngressTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.spool = Path(self.tmp.name) / "spool"

    def ingress(self, worker: FakeWorker, **kwargs: Any) -> stack.LocalIngress:
        ingress = stack.LocalIngress(
            spool=self.spool,
            port=0,
            token=TOKEN,
            allowed_targets=frozenset({worker.url}),
            initial_backoff=0.01,
            max_backoff=0.02,
            **kwargs,
        )
        ingress.start()
        self.addCleanup(ingress.close)
        return ingress

    def task(self, worker: FakeWorker, task_id: str = "task-1") -> dict[str, object]:
        return {
            "taskId": task_id,
            "targetUrl": worker.url,
            "body": json.dumps({"taskId": task_id}),
            "headers": {"X-Arco-Worker-Dispatch-Secret": "s"},
            "audience": None,
            "routingKey": None,
        }

    def test_accepts_durably_delivers_and_deduplicates(self) -> None:
        worker = FakeWorker()
        self.addCleanup(worker.close)
        with self.assertLogs(stack.LOG, "INFO"):
            ingress = self.ingress(worker)
            self.assertEqual(post(ingress.url, self.task(worker)), 202)
            wait_until(lambda: ingress.stats.delivered == 1)
            self.assertEqual(post(ingress.url, self.task(worker)), 409)
        body, headers = worker.received[0]
        self.assertEqual(json.loads(body), {"taskId": "task-1"})
        self.assertEqual(headers["X-Arco-Worker-Dispatch-Secret"], "s")
        records = ingress.records()
        self.assertEqual([(r["taskId"], r["state"]) for r in records], [("task-1", "delivered")])
        digest = hashlib.sha256(b"task-1").hexdigest()
        delivered = self.spool / "delivered" / f"{digest}.json"
        self.assertEqual(stat.S_IMODE(delivered.stat().st_mode), 0o600)
        for directory in (self.spool, self.spool / "pending", self.spool / "delivered"):
            self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o700)

    def test_refuses_bad_tokens_targets_and_shapes(self) -> None:
        worker = FakeWorker()
        self.addCleanup(worker.close)
        ingress = self.ingress(worker)
        with self.assertLogs(stack.LOG, "ERROR"):
            self.assertEqual(post(ingress.url, self.task(worker), token=None), 401)
            self.assertEqual(post(ingress.url, self.task(worker), TOKEN[::-1]), 401)
            relay = {**self.task(worker), "targetUrl": "http://127.0.0.1:1/elsewhere"}
            self.assertEqual(post(ingress.url, relay), 400)
            self.assertEqual(post(ingress.url, {"taskId": "x"}), 400)
            self.assertEqual(post(ingress.url, [1, 2]), 400)
        self.assertEqual(ingress.records(), [])
        self.assertEqual(worker.received, [])

    def test_full_spool_answers_429(self) -> None:
        worker = FakeWorker()
        self.addCleanup(worker.close)
        ingress = self.ingress(worker, max_pending=0)
        with self.assertLogs(stack.LOG, "WARNING"):
            self.assertEqual(post(ingress.url, self.task(worker)), 429)
        self.assertEqual(ingress.records(), [])

    def test_retryable_delivery_failures_are_retried(self) -> None:
        worker = FakeWorker([503, 500])
        self.addCleanup(worker.close)
        ingress = self.ingress(worker)
        with self.assertLogs(stack.LOG, "WARNING") as logs:
            self.assertEqual(post(ingress.url, self.task(worker)), 202)
            wait_until(lambda: ingress.stats.delivered == 1)
        self.assertEqual(len(worker.received), 3)
        self.assertEqual([a["status"] for a in ingress.records()[0]["attempts"]], [503, 500, 200])
        self.assertTrue(any("retrying" in line for line in logs.output))

    def test_non_retryable_refusal_is_dead_lettered_loudly(self) -> None:
        worker = FakeWorker([401])
        self.addCleanup(worker.close)
        ingress = self.ingress(worker)
        with self.assertLogs(stack.LOG, "INFO") as logs:
            self.assertEqual(post(ingress.url, self.task(worker)), 202)
            wait_until(lambda: ingress.stats.dead == 1)
        self.assertEqual(len(worker.received), 1)
        self.assertEqual(ingress.records()[0]["state"], "dead")
        self.assertTrue(any("ERROR" in line and "dead-lettered" in line for line in logs.output))

    def test_pending_tasks_are_recovered_after_a_restart(self) -> None:
        down = FakeWorker([503] * 1000)
        self.addCleanup(down.close)
        first = self.ingress(down, max_attempts=1000)
        with self.assertLogs(stack.LOG, "INFO"):
            self.assertEqual(post(first.url, self.task(down)), 202)
            wait_until(lambda: len(down.received) >= 1)
            first.close()
        self.assertEqual([r["state"] for r in first.records()], ["pending"])
        down.statuses.clear()
        with self.assertLogs(stack.LOG, "INFO") as logs:
            second = self.ingress(down)
            wait_until(lambda: second.stats.delivered == 1)
            self.assertEqual(post(second.url, self.task(down, "task-2")), 202)
            wait_until(lambda: second.stats.delivered == 2)
        self.assertTrue(any("recovering" in line for line in logs.output))
        self.assertEqual(
            [(r["taskId"], r["state"]) for r in second.records()],
            [("task-1", "delivered"), ("task-2", "delivered")],
        )


class HelperTests(unittest.TestCase):
    def test_hs256_jwt_is_verifiable(self) -> None:
        token = stack.hs256_jwt("secret", {"sub": "x", "exp": 1})
        header, payload, signature = token.split(".")
        expected = hmac.digest(b"secret", f"{header}.{payload}".encode(), "sha256")
        padded = signature + "=" * (-len(signature) % 4)
        self.assertEqual(base64.urlsafe_b64decode(padded), expected)
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        self.assertEqual(claims, {"exp": 1, "sub": "x"})

    def test_clean_environment_drops_provider_and_proxy_settings(self) -> None:
        cleaned = stack.clean_environment(
            {
                "PATH": "/bin",
                "HOME": "/home/x",
                "AWS_PROFILE": "prod",
                "AWS_CONFIG_FILE": "/live/config",
                "AWS_SHARED_CREDENTIALS_FILE": "/live/credentials",
                "AWS_EC2_METADATA_DISABLED": "false",
                "aws_proxy_url": "http://proxy",
                "BOTO_CONFIG": "/live/boto",
                "MOTO_PROXY_ENDPOINT": "http://proxy",
                "GOOGLE_APPLICATION_CREDENTIALS": "/k.json",
                "ARCO_STORAGE_BUCKET": "s3://real",
                "AZURE_CLIENT_ID": "id",
                "HTTPS_PROXY": "http://proxy",
                "http_proxy": "http://proxy",
                "no_proxy": "unrelated",
                "PORT": "80",
            }
        )
        self.assertEqual(
            cleaned,
            {
                "PATH": "/bin",
                "HOME": "/home/x",
                "NO_COLOR": "1",
                "NO_PROXY": "*",
                "AWS_CONFIG_FILE": os.devnull,
                "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
                "AWS_EC2_METADATA_DISABLED": "true",
                "BOTO_CONFIG": os.devnull,
            },
        )

    def test_default_ports_match_the_driver_defaults(self) -> None:
        ports = stack.Ports.from_base(stack.DEFAULT_PORT_BASE)
        for name in driver.CONTROLLER_ORDER:
            self.assertEqual(driver.DEFAULT_URLS[name], f"http://127.0.0.1:{getattr(ports, name)}")
        self.assertEqual(len(set(vars(ports).values())), len(vars(ports)))

    def test_non_loopback_emulator_is_refused(self) -> None:
        config = stack.StackConfig(
            bin_dir=Path("unused"),
            state_dir=Path("unused"),
            s3_endpoint="https://s3.example.com",
        )
        with self.assertRaisesRegex(stack.StackError, "S3 emulator URL must be loopback"):
            stack.Stack(config)

    def test_generated_secrets_are_distinct(self) -> None:
        first, second = stack.Secrets.generate(), stack.Secrets.generate()
        self.assertEqual(len(set(vars(first).values())), 5)
        self.assertNotEqual(first, second)


class ShutdownTests(unittest.TestCase):
    def test_sigint_defers_until_new_child_can_be_cleaned_up(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            launcher = stack.Stack(stack.StackConfig(bin_dir=Path(root), state_dir=Path(root)))
            child = Mock(pid=42)
            child.poll.return_value = None
            child.returncode = 0

            def interrupt_during_spawn(*_args: object, **_kwargs: object) -> Mock:
                launcher.interrupt(signal.SIGINT, None)
                return child

            with (
                patch("flow_dogfood_stack.subprocess.Popen", side_effect=interrupt_during_spawn),
                self.assertRaises(stack.StackInterruptedError),
            ):
                launcher._start("api", ["unused"], {})
            self.assertEqual(list(launcher.processes), ["api"])
            launcher.close()
            child.send_signal.assert_called_once_with(signal.SIGTERM)
            child.wait.assert_called_once()
            self.assertFalse(launcher.processes)

    def test_close_stops_components_in_dependency_order(self) -> None:
        launcher = stack.Stack(stack.StackConfig(bin_dir=Path(), state_dir=Path()))
        order = [
            "driver",
            "worker",
            "ingress",
            "dispatcher",
            "sweeper",
            "automation",
            "api",
            "compactor",
            "s3",
        ]
        launcher.processes = {
            name: Mock(spec=stack.ManagedProcess) for name in reversed(order) if name != "ingress"
        }
        launcher._ingress_started = True
        stopped: list[str] = []

        def stop(name: str) -> None:
            stopped.append(name)
            launcher.processes.pop(name)

        with (
            patch.object(launcher, "stop_process", side_effect=stop),
            patch.object(launcher.ingress, "close", side_effect=lambda: stopped.append("ingress")),
        ):
            launcher.close()
            launcher.close()
        self.assertEqual(stopped, order)

    def test_sigint_aborts_startup_and_second_sigint_does_not_abort_cleanup(self) -> None:
        stopped: list[str] = []

        def interrupt_start(launcher: stack.Stack) -> None:
            launcher.processes["api"] = Mock(spec=stack.ManagedProcess)
            launcher.processes["s3"] = Mock(spec=stack.ManagedProcess)
            signal.raise_signal(signal.SIGINT)
            self.fail("startup continued after Ctrl-C")

        def stop(_launcher: stack.Stack, name: str) -> None:
            if not stopped:
                signal.raise_signal(signal.SIGINT)
            stopped.append(name)
            _launcher.processes.pop(name)

        prior = signal.getsignal(signal.SIGINT)
        with (
            tempfile.TemporaryDirectory() as root,
            patch.object(stack.Stack, "start", autospec=True, side_effect=interrupt_start),
            patch.object(stack.Stack, "stop_process", autospec=True, side_effect=stop),
        ):
            self.assertEqual(
                stack.main(["--bin-dir", root, "--state-dir", str(Path(root) / "state")]),
                0,
            )
        self.assertEqual(stopped, ["api", "s3"])
        self.assertIs(signal.getsignal(signal.SIGINT), prior)


if __name__ == "__main__":
    unittest.main()
