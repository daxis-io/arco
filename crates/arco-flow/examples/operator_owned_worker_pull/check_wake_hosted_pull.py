"""Regression checks for wake_hosted_pull.py using only local fake HTTP servers.

Run with: python3 -B crates/arco-flow/examples/operator_owned_worker_pull/check_wake_hosted_pull.py
"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import contextlib
import io
import json
from pathlib import Path
import signal
import sys
import tempfile
import threading
import time
import unittest

sys.dont_write_bytecode = True
from wake_hosted_pull import (
    ENV_NAME, REPLY_KEYS, bearer_from_env, build_parser, main, origin_url, run,
)

TOKEN = "wake-test-control-token-0000000000000000"
REVISION = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
DEADLINE = "2026-12-11T00:00:15+00:00"


def reply(advanced=1, deadline=DEADLINE, **extra):
    body = {"observedRevision": REVISION, "advanced": advanced,
            "immediateWork": False, "nextDeadline": deadline, **extra}
    return json.dumps(body).encode()


def step(status=200, body=None, delay=0.0):
    return {"status": status, "body": body, "delay": delay}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *_args):
        pass

    def do_POST(self):
        owner = self.server.owner
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        owner.seen.append({"path": self.path, "auth": self.headers.get("Authorization"),
                           "body": body})
        index = min(len(owner.seen), len(owner.responses)) - 1
        action = owner.responses[index]
        if action["delay"]:
            time.sleep(action["delay"])
        payload = action["body"] or b""
        try:
            self.send_response(action["status"])
            if action["status"] in (301, 302, 307, 308):
                self.send_header("Location", owner.location)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        except OSError:
            pass  # the driver may already have timed out and closed the socket


class Fake:
    def __init__(self, responses):
        self.responses = list(responses)
        self.seen = []
        self.location = ""
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.server.owner = self
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server.server_port}/worker-pull/run"

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_exc):
        self.server.shutdown()
        self.server.server_close()


def drive(responses, duration=0.5, interval=0.2, timeout=1.0, token=TOKEN):
    with tempfile.TemporaryDirectory() as root:
        receipt = Path(root) / "receipt.jsonl"
        with Fake(responses) as fake:
            summary = run(fake.url, token, receipt, duration, interval, timeout)
        text = receipt.read_text()
    rows = [json.loads(line) for line in text.splitlines()]
    return summary, fake.seen, rows, text


class WakeDriverTests(unittest.TestCase):
    def test_success_sends_fixed_ticks_with_bearer_and_exact_receipt(self):
        summary, seen, rows, text = drive([step(body=reply(advanced=1))])
        self.assertEqual(len(seen), 3)
        for request in seen:
            self.assertEqual(request["path"], "/worker-pull/run")
            self.assertEqual(request["auth"], "Bearer " + TOKEN)
            self.assertEqual(request["body"], b"{}")
        self.assertTrue(summary["completed"])
        self.assertEqual((summary["ticks"], summary["ok"], summary["advanced"]), (3, 3, 3))
        self.assertEqual([row["event"] for row in rows], ["wake", "wake", "wake", "finished"])
        for row in rows[:3]:
            self.assertEqual(set(row), {"event", "tick", "outcome", "httpStatus",
                                        "elapsedMs"} | REPLY_KEYS)
        self.assertNotIn(TOKEN, text)

    def test_timeout_is_ambiguous_and_never_retried(self):
        summary, seen, rows, _ = drive([step(body=reply(), delay=1.0)],
                                       duration=2.0, interval=0.5, timeout=0.2)
        self.assertFalse(summary["completed"])
        self.assertEqual(summary["reason"], "transport_ambiguous")
        self.assertEqual(len(seen), 1)
        self.assertEqual(rows, [{"event": "stopped", "reason": "transport_ambiguous",
                                 "tick": 0}])

    def test_503_is_retryable_and_the_next_fixed_tick_is_the_retry(self):
        summary, seen, rows, _ = drive([step(status=503), step(body=reply())])
        self.assertTrue(summary["completed"])
        self.assertEqual((summary["retryable"], summary["ok"]), (1, 2))
        self.assertEqual(len(seen), 3)  # one request per tick, none extra
        self.assertEqual([row.get("outcome") for row in rows[:3]], ["retryable", "ok", "ok"])

    def test_unauthorized_stops_after_one_request_without_echoing_the_body(self):
        summary, seen, rows, text = drive([step(status=401, body=b"leaked-secret-body")],
                                          duration=1.0)
        self.assertEqual(summary["reason"], "unexpected_status")
        self.assertEqual(len(seen), 1)
        self.assertEqual(rows[-1], {"event": "stopped", "reason": "unexpected_status",
                                    "tick": 0, "httpStatus": 401})
        self.assertNotIn("leaked-secret-body", text)
        self.assertNotIn(TOKEN, text)
        self.assertNotIn(TOKEN, json.dumps(summary))

    def test_redirect_is_refused_and_the_bearer_is_not_forwarded(self):
        with Fake([step(body=reply())]) as target:
            origin = Fake([step(status=307)])
            origin.location = target.url
            with origin:
                with tempfile.TemporaryDirectory() as root:
                    receipt = Path(root) / "receipt.jsonl"
                    summary = run(origin.url, TOKEN, receipt, 1.0, 0.2, 1.0)
                    text = receipt.read_text()
            self.assertEqual(summary["reason"], "redirect_refused")
            self.assertEqual(len(origin.seen), 1)
            self.assertEqual(target.seen, [])
            self.assertNotIn(target.url, text)
            self.assertNotIn("Location", text)

    def test_malformed_200_replies_are_ambiguous_and_stop_after_one_request(self):
        cases = {
            "extra field": reply(extra=True),
            "naive deadline": reply(deadline="2026-12-11T00:00:15"),
            "boolean advanced": reply(advanced=True),
            "bad revision": json.dumps({"observedRevision": "not-a-ulid", "advanced": 0,
                                        "immediateWork": False, "nextDeadline": None}).encode(),
            "oversized": b"{" + b" " * (64 * 1024 + 1) + b"}",
        }
        for label, body in cases.items():
            with self.subTest(label):
                summary, seen, _rows, _text = drive([step(body=body)], duration=1.0)
                self.assertEqual(summary["reason"], "malformed_response")
                self.assertEqual(len(seen), 1)

    def test_boundaries_reject_out_of_range_cadence_runtime_and_endpoint(self):
        parser = build_parser()
        base = ["--receipt", "r.jsonl", "--endpoint", "https://example.test"]
        quiet = io.StringIO()
        for bad in (["--duration-seconds", "0"], ["--duration-seconds", "1801"],
                    ["--duration-seconds", "5", "--interval-seconds", "0"],
                    ["--duration-seconds", "5", "--interval-seconds", "11"],
                    ["--duration-seconds", "5", "--timeout-seconds", "0"]):
            with self.subTest(bad=bad), self.assertRaises(SystemExit), \
                    contextlib.redirect_stderr(quiet):
                parser.parse_args(base + bad)
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(quiet):
            main(base + ["--duration-seconds", "5", "--interval-seconds", "8",
                         "--timeout-seconds", "9"], environ={ENV_NAME: TOKEN})
        for endpoint in ("http://example.test", "https://user:pw@example.test",
                         "https://example.test/path", "https://example.test?x=1",
                         "ftp://example.test", "https://example.test:notaport"):
            with self.subTest(endpoint=endpoint), self.assertRaises(SystemExit):
                origin_url(endpoint)
        self.assertEqual(origin_url("http://127.0.0.1:8080"),
                         "http://127.0.0.1:8080/worker-pull/run")
        self.assertEqual(origin_url("https://example.test/"),
                         "https://example.test/worker-pull/run")

    def test_bearer_must_come_from_env_and_is_not_echoed(self):
        with self.assertRaises(SystemExit):
            bearer_from_env({})
        for bad in ("", "has space secretvalue", "x" * 513):
            with self.subTest(length=len(bad)), self.assertRaises(SystemExit) as raised:
                bearer_from_env({ENV_NAME: bad})
            self.assertNotIn("secretvalue", str(raised.exception))
        self.assertEqual(bearer_from_env({ENV_NAME: TOKEN}), TOKEN)

    def test_missing_bearer_and_existing_receipt_send_no_request(self):
        previous = signal.getsignal(signal.SIGTERM)
        try:
            with Fake([step(body=reply())]) as fake, tempfile.TemporaryDirectory() as root:
                receipt = Path(root) / "receipt.jsonl"
                argv = ["--endpoint", "http://127.0.0.1:%d" % fake.server.server_port,
                        "--receipt", str(receipt), "--duration-seconds", "1"]
                with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
                    main(argv, environ={})
                self.assertFalse(receipt.exists())
                receipt.write_text("previous evidence\n")
                with contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(main(argv, environ={ENV_NAME: TOKEN}), 2)
                self.assertEqual(receipt.read_text(), "previous evidence\n")
                self.assertEqual(fake.seen, [])
        finally:
            signal.signal(signal.SIGTERM, previous)


if __name__ == "__main__":
    unittest.main(verbosity=2)
