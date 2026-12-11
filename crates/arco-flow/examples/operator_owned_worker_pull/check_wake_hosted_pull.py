"""Regression checks for wake_hosted_pull.py. Loopback fake servers and a fake clock only.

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
ULID_TOKEN = "01ARZ3NDEKTSV4RRFFQ69G5FAV"  # ULID-shaped bearer: reflection must still be caught
REVISION = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
DEADLINE = "2026-12-11T00:00:15.123456789Z"


def ok_body(**changes):
    body = {"observedRevision": REVISION, "advanced": 1, "immediateWork": False,
            "nextDeadline": DEADLINE}
    body.update(changes)
    return json.dumps(body, separators=(",", ":")).encode()


def resp(body=b"", status=200, headers=None, delay=0.0):
    return {"kind": "response", "status": status, "body": body, "headers": headers or {},
            "delay": delay}


def raw(data, delay=0.0):
    return {"kind": "raw", "bytes": data, "delay": delay}


def trickle(body, gap):
    return {"kind": "trickle", "body": body, "gap": gap}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def do_POST(self):
        owner = self.server.owner
        length = int(self.headers.get("Content-Length", 0))
        self.rfile.read(length)
        owner.seen.append({"path": self.path, "auth": self.headers.get("Authorization")})
        action = owner.actions[min(len(owner.seen), len(owner.actions)) - 1]
        self.close_connection = True
        try:
            if action["kind"] == "response":
                time.sleep(action["delay"])
                self.send_response(action["status"])
                for key, value in action["headers"].items():
                    self.send_header(key, value)
                if "Content-Length" not in action["headers"]:
                    self.send_header("Content-Length", str(len(action["body"])))
                self.end_headers()
                self.wfile.write(action["body"])
            elif action["kind"] == "raw":
                time.sleep(action["delay"])
                self.wfile.write(action["bytes"])
            elif action["kind"] == "trickle":
                self.send_response(200)
                self.send_header("Content-Length", str(len(action["body"])))
                self.end_headers()
                for byte in action["body"]:
                    self.wfile.write(bytes([byte]))
                    self.wfile.flush()
                    time.sleep(action["gap"])
            self.wfile.flush()
        except OSError:
            pass  # the driver may already have timed out and closed the socket


class Fake:
    """A loopback server that replays one action per request, repeating the last."""

    def __init__(self, actions):
        self.actions = list(actions)
        self.seen = []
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


def real_run(actions, duration=1.0, interval=0.25, timeout=0.2, token=TOKEN):
    """Run against a real loopback server with the real clock and real curl."""
    with tempfile.TemporaryDirectory() as root, Fake(actions) as fake:
        receipt = Path(root) / "receipt.jsonl"
        started = time.monotonic()
        summary = run(fake.url, token, receipt, duration, interval, timeout)
        elapsed = time.monotonic() - started
        text = receipt.read_text()
    rows = [json.loads(line) for line in text.splitlines()]
    return summary, fake.seen, rows, text, elapsed


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def fake_run(duration, interval, timeout, cost=0.0, sync_extra=(), fail_on=None):
    """Run with a deterministic clock. Attempts cost `cost` seconds; each receipt sync adds
    the next value in sync_extra. fail_on raises from the Nth attempt."""
    clock = FakeClock()
    starts, calls = [], []
    extras = iter(sync_extra)

    def attempt(url, token, max_time):
        starts.append(clock.now)
        calls.append(max_time)
        if fail_on is not None and len(calls) == fail_on:
            raise RuntimeError("injected failure")
        if clock.now + max_time > start + duration + 1e-9:
            raise AssertionError("attempt started without run budget")
        clock.now += cost
        return 200, ok_body()

    def sync(_fd):
        clock.now += next(extras, 0.0)

    with tempfile.TemporaryDirectory() as root:
        receipt = Path(root) / "receipt.jsonl"
        start = clock.now
        error = None
        summary = None
        try:
            summary = run("http://127.0.0.1:9/worker-pull/run", TOKEN, receipt, duration,
                          interval, timeout, clock=clock, sleep=clock.sleep,
                          attempt=attempt, sync=sync)
        except RuntimeError as exc:
            error = exc
        text = receipt.read_text()
    rows = [json.loads(line) for line in text.splitlines()]
    return summary, starts, calls, rows, error


class WakeDriverTests(unittest.TestCase):
    def test_success_sends_fixed_ticks_with_bearer_and_exact_receipt(self):
        summary, seen, rows, text, _ = real_run([resp(ok_body())], duration=1.0,
                                                 interval=0.25, timeout=0.2)
        self.assertEqual(len(seen), 4)
        for request in seen:
            self.assertEqual(request["path"], "/worker-pull/run")
            self.assertEqual(request["auth"], "Bearer " + TOKEN)
        self.assertTrue(summary["completed"])
        self.assertEqual((summary["ticks"], summary["ok"], summary["advanced"]), (4, 4, 4))
        self.assertEqual(rows[-1], {"event": "finished", "ticks": 4})
        for row in rows[:-1]:
            self.assertEqual(set(row), {"event", "tick", "outcome", "httpStatus", "elapsedMs"}
                             | REPLY_KEYS)
        self.assertNotIn(TOKEN, text)

    def test_send_is_refused_when_the_attempt_budget_is_gone(self):
        # Ticks at 0, 0.25, 0.5 each leave room for a 0.2 s attempt before 0.9 s.
        # The tick at 0.75 would end at 0.95, so it must not be sent.
        summary, starts, calls, rows, error = fake_run(0.9, 0.25, 0.2)
        self.assertIsNone(error)
        self.assertEqual(starts, [0.0, 0.25, 0.5])
        self.assertEqual(summary["ticks"], 3)
        self.assertEqual(rows[-1], {"event": "finished", "ticks": 3})

    def test_trickled_body_is_cut_off_by_the_total_budget(self):
        summary, seen, rows, _text, elapsed = real_run(
            [trickle(ok_body(), gap=0.3)], duration=1.0, interval=0.5, timeout=0.5)
        self.assertEqual(summary["reason"], "transport_ambiguous")
        self.assertEqual(len(seen), 1)
        self.assertLess(elapsed, 1.5)  # bounded by timeout, not by the trickle length

    def test_slow_headers_are_cut_off_by_the_total_budget(self):
        summary, seen, _rows, _text, elapsed = real_run(
            [resp(ok_body(), delay=2.0)], duration=1.0, interval=0.5, timeout=0.5)
        self.assertEqual(summary["reason"], "transport_ambiguous")
        self.assertEqual(len(seen), 1)
        self.assertLess(elapsed, 1.5)

    def test_premature_eof_is_ambiguous_even_when_the_bytes_are_valid_json(self):
        body = ok_body()
        cases = {
            "short Content-Length with complete JSON":
                raw(b"HTTP/1.1 200 OK\r\nContent-Length: 500\r\n\r\n" + body),
            "unterminated chunked body":
                raw(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n"
                    % (len(body), body)),
            "oversized chunked body":
                raw(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
                    + b"".join(b"4000\r\n" + b"x" * 16384 + b"\r\n" for _ in range(200))
                    + b"0\r\n\r\n"),
        }
        for label, action in cases.items():
            with self.subTest(label):
                summary, seen, _rows, _text, _elapsed = real_run([action], duration=2.0,
                                                                 interval=1.0, timeout=1.0)
                self.assertEqual(summary["reason"], "transport_ambiguous")
                self.assertEqual(len(seen), 1)

    def test_bare_503_is_never_retried(self):
        summary, seen, rows, _text, _elapsed = real_run(
            [resp(b"", status=503), resp(ok_body()), resp(ok_body())],
            duration=2.0, interval=0.5, timeout=0.2)
        self.assertEqual(summary["reason"], "unexpected_status")
        self.assertEqual(len(seen), 1)
        self.assertEqual(rows[-1], {"event": "stopped", "tick": 0,
                                    "reason": "unexpected_status", "httpStatus": 503})

    def test_no_redirect_is_followed_and_the_bearer_is_not_forwarded(self):
        for status in (300, 301, 302, 303, 305, 307, 308):
            with self.subTest(status=status), Fake([resp(ok_body())]) as target:
                with Fake([resp(b"", status=status, headers={"Location": target.url})]) as origin:
                    summary, seen, rows, text, _elapsed = real_run_against(origin, 1.0, 0.25, 0.2)
                self.assertEqual(summary["reason"], "unexpected_status")
                self.assertEqual(summary["ticks"], 1)
                self.assertEqual(len(seen), 1)
                self.assertEqual(target.seen, [])
                self.assertNotIn(target.url, text)
                self.assertNotIn("Location", text)

    def test_other_non_200_statuses_stop_after_one_request(self):
        for status in (201, 204, 401, 409, 500, 503):
            with self.subTest(status=status):
                summary, seen, _rows, text, _elapsed = real_run(
                    [resp(b"leaked-secret-body", status=status)], duration=1.0,
                    interval=0.25, timeout=0.2)
                self.assertEqual(summary["reason"], "unexpected_status")
                self.assertEqual(len(seen), 1)
                self.assertNotIn("leaked-secret-body", text)
                self.assertNotIn(TOKEN, text)

    def test_malformed_200_replies_stop_after_one_request(self):
        deep = b"[" * 5000 + b"]" * 5000
        cases = {
            "extra field": ok_body(extra=True),
            "absent nextDeadline": json.dumps({"observedRevision": REVISION, "advanced": 0,
                                               "immediateWork": False}).encode(),
            "naive deadline": ok_body(nextDeadline="2026-12-11T00:00:15"),
            "offset-less fraction": ok_body(nextDeadline="2026-12-11T00:00:15.12Z"),
            "boolean advanced": ok_body(advanced=True),
            "float advanced": ok_body(advanced=1.0),
            "negative advanced": ok_body(advanced=-1),
            "bad revision": ok_body(observedRevision="not-a-ulid"),
            "duplicate key": b'{"observedRevision":"%s","advanced":0,"advanced":1,'
                             b'"immediateWork":false,"nextDeadline":null}' % REVISION.encode(),
            "NaN constant": b'{"observedRevision":"%s","advanced":NaN,"immediateWork":false,'
                            b'"nextDeadline":null}' % REVISION.encode(),
            "deep array": deep,
            "nested object": ok_body(nextDeadline={"a": {"b": 1}}),
            "truncated JSON": ok_body()[:-1],
            "trailing bytes": ok_body() + b" trailing",
            "not UTF-8": b"\xff\xfe" + ok_body(),
            "empty body": b"",
        }
        for label, body in cases.items():
            with self.subTest(label):
                summary, seen, _rows, _text, _elapsed = real_run([resp(body)], duration=1.0,
                                                                 interval=0.25, timeout=0.2)
                self.assertEqual(summary["reason"], "malformed_response")
                self.assertEqual(len(seen), 1)

    def test_reflected_bearer_is_refused_even_when_escaped_or_ulid_shaped(self):
        escaped = "".join("\\u%04x" % ord(c) for c in ULID_TOKEN)
        cases = {
            "raw ULID-shaped token as observedRevision":
                ok_body(observedRevision=ULID_TOKEN),
            "escaped token inside observedRevision":
                b'{"observedRevision":"' + escaped.encode() + b'","advanced":0,'
                b'"immediateWork":false,"nextDeadline":null}',
        }
        for label, body in cases.items():
            with self.subTest(label):
                summary, seen, _rows, text, _elapsed = real_run(
                    [resp(body)], duration=1.0, interval=0.25, timeout=0.2, token=ULID_TOKEN)
                self.assertEqual(summary["reason"], "bearer_reflected")
                self.assertEqual(len(seen), 1)
                self.assertNotIn(ULID_TOKEN, text)

    def test_receipt_gap_that_misses_the_next_slot_fails_without_a_second_request(self):
        # The first receipt sync costs 2.5 s, so the next slot at 1.0 s is missed by 1.6 s.
        summary, starts, calls, rows, error = fake_run(
            10.0, 1.0, 0.5, cost=0.1, sync_extra=[2.5])
        self.assertIsNone(error)
        self.assertEqual(summary["reason"], "missed_slot")
        self.assertEqual(starts, [0.0])
        self.assertEqual([row["event"] for row in rows], ["wake", "stopped"])
        self.assertEqual(rows[-1], {"event": "stopped", "tick": 1, "reason": "missed_slot"})

    def test_lateness_at_the_tolerance_is_sent_and_then_cadence_resumes_on_grid(self):
        # Receipt sync for tick 0 costs 1.9 s, so tick 1 starts exactly at tolerance (2.0 s).
        # Its slot is 1.0 s, so the tolerance is one second. Later slots return to the grid.
        summary, starts, _calls, rows, error = fake_run(
            3.5, 1.0, 0.5, cost=0.1, sync_extra=[1.9])
        self.assertIsNone(error)
        self.assertTrue(summary["completed"])
        self.assertEqual(starts, [0.0, 2.0, 2.1, 3.0])

    def test_unexpected_failure_never_leaves_a_finished_receipt(self):
        summary, starts, calls, rows, error = fake_run(
            3.0, 1.0, 0.5, cost=0.1, fail_on=2)
        self.assertIsInstance(error, RuntimeError)
        self.assertEqual(len(calls), 2)
        self.assertNotIn("finished", [row["event"] for row in rows])
        self.assertEqual(rows[-1], {"event": "stopped", "tick": 1,
                                    "reason": "unexpected_error"})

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
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(quiet):
            main(base + ["--duration-seconds", "2", "--interval-seconds", "8",
                         "--timeout-seconds", "5"], environ={ENV_NAME: TOKEN})
        for endpoint in ("http://example.test", "https://user:pw@example.test",
                         "https://example.test/path", "https://example.test?x=1",
                         'https://example.test"', "ftp://example.test",
                         "https://example.test:notaport"):
            with self.subTest(endpoint=endpoint), self.assertRaises(SystemExit):
                origin_url(endpoint)
        self.assertEqual(origin_url("http://127.0.0.1:8080"),
                         "http://127.0.0.1:8080/worker-pull/run")

    def test_bearer_must_come_from_env_and_is_not_echoed(self):
        with self.assertRaises(SystemExit):
            bearer_from_env({})
        for bad in ("", "has space secretvalue", 'quote"secretvalue', "x" * 513):
            with self.subTest(length=len(bad)), self.assertRaises(SystemExit) as raised:
                bearer_from_env({ENV_NAME: bad})
            self.assertNotIn("secretvalue", str(raised.exception))
        self.assertEqual(bearer_from_env({ENV_NAME: TOKEN}), TOKEN)

    def test_missing_bearer_and_existing_receipt_send_no_request(self):
        previous = signal.getsignal(signal.SIGTERM)
        try:
            with Fake([resp(ok_body())]) as fake, tempfile.TemporaryDirectory() as root:
                receipt = Path(root) / "receipt.jsonl"
                argv = ["--endpoint", "http://127.0.0.1:%d" % fake.server.server_port,
                        "--receipt", str(receipt), "--duration-seconds", "5"]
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


def real_run_against(fake, duration, interval, timeout):
    """Like real_run, but against a server the caller already owns."""
    with tempfile.TemporaryDirectory() as root:
        receipt = Path(root) / "receipt.jsonl"
        summary = run(fake.url, TOKEN, receipt, duration, interval, timeout)
        text = receipt.read_text()
    rows = [json.loads(line) for line in text.splitlines()]
    return summary, fake.seen, rows, text, 0.0


if __name__ == "__main__":
    unittest.main(verbosity=2)
