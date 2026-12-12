"""Regression checks for wake_hosted_pull.py. Loopback fake servers, a fake clock, real curl.

Run with: python3 -B crates/arco-flow/examples/operator_owned_worker_pull/check_wake_hosted_pull.py
"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import contextlib
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
from unittest import mock
import unittest

sys.dont_write_bytecode = True
from wake_hosted_pull import (
    ATTEMPT_SECONDS, ENV_NAME, REPLY_KEYS, TRANSFER_SECONDS, ReceiptError,
    bearer_from_env, build_parser, curl_problem, curl_version_ok, curl_wake, main,
    origin_url, run,
    verify_receipt,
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


def raw(data):
    return {"kind": "raw", "bytes": data}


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
            pass  # the driver may already have cut the connection


class Fake:
    """A loopback server that replays one action per request, repeating the last one."""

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


def read_rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def real_run(actions, duration=ATTEMPT_SECONDS, token=TOKEN, sync=None):
    """Run against a real loopback server with the real clock and real curl."""
    with tempfile.TemporaryDirectory() as root, Fake(actions) as fake:
        receipt = Path(root) / "receipt.jsonl"
        started = time.monotonic()
        summary = run(fake.url, token, receipt, duration, sync=sync)
        elapsed = time.monotonic() - started
        text = receipt.read_text() if receipt.exists() else ""
        rows = read_rows(receipt) if text else []
    return summary, fake.seen, rows, text, elapsed


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleeper(self, overshoot):
        def sleep(seconds):
            self.now += seconds + overshoot
        return sleep


def fake_run(duration, interval=8.0, cost=0.0, sync_extra=(), overshoot=0.0, fail_on=None,
              sync_fail_on=None):
    """Deterministic run. Attempts cost `cost` seconds. Each receipt sync adds the next value
    in sync_extra. fail_on raises from that attempt number, and sync_fail_on raises from
    that sync call number."""
    clock = FakeClock()
    starts, calls = [], []
    extras = iter(sync_extra)
    syncs = []

    def attempt(url, token, max_time):
        starts.append(round(clock.now, 6))
        calls.append(max_time)
        if clock.now + TRANSFER_SECONDS > duration + 1e-9:
            raise AssertionError("attempt started without run budget")
        if fail_on is not None and len(calls) == fail_on:
            raise RuntimeError("injected failure")
        clock.now += cost
        return 200, ok_body()

    def sync(_fd):
        syncs.append(1)
        if sync_fail_on is not None and len(syncs) == sync_fail_on:
            raise OSError("injected fsync failure")
        clock.now += next(extras, 0.0)

    with tempfile.TemporaryDirectory() as root:
        receipt = Path(root) / "receipt.jsonl"
        summary, error = None, None
        try:
            summary = run("http://127.0.0.1:9/worker-pull/run", TOKEN, receipt, duration,
                          interval=interval, clock=clock, sleep=clock.sleeper(overshoot),
                          attempt=attempt, sync=sync)
        except (RuntimeError, OSError) as exc:
            error = exc
        rows = read_rows(receipt)
    return summary, starts, rows, error


class WakeDriverTests(unittest.TestCase):
    def test_success_one_slot_and_a_verified_receipt(self):
        summary, seen, rows, text, _ = real_run([resp(ok_body())])
        self.assertEqual(len(seen), 1)
        self.assertEqual(seen[0]["path"], "/worker-pull/run")
        self.assertEqual(seen[0]["auth"], "Bearer " + TOKEN)
        self.assertEqual(summary, {"completed": True, "reason": None, "accepted": 1})
        self.assertEqual(rows[-1], {"event": "finished", "accepted": 1,
                                    "endedBy": "planned_end"})
        self.assertEqual(set(rows[0]), {"event", "tick", "outcome", "httpStatus",
                                        "startOffsetMs", "elapsedMs"} | REPLY_KEYS)
        self.assertNotIn(TOKEN, text)

    def test_fixed_grid_sends_once_per_slot_with_no_catch_up(self):
        summary, starts, rows, _ = fake_run(20.0, cost=0.1)
        self.assertEqual(starts, [0.0, 8.0, 16.0])
        self.assertEqual([row["startOffsetMs"] for row in rows[:-1]], [0.0, 8000.0, 16000.0])
        self.assertEqual(rows[-1], {"event": "finished", "accepted": 3, "endedBy": "planned_end"})

    def test_planned_end_stops_sending_before_a_slot_cannot_finish(self):
        # The slot at 16 s would need its 4 s backstop to end at 20 s, which is past 19.9 s.
        summary, starts, rows, _ = fake_run(19.9, cost=0.1)
        self.assertEqual(starts, [0.0, 8.0])
        self.assertEqual(rows[-1]["endedBy"], "planned_end")

    def test_a_send_starting_half_a_second_late_is_allowed_and_then_the_grid_resumes(self):
        # Tick 0 costs 8.4 s in receipt sync, so tick 1 starts at 8.5 s, exactly 0.5 s late.
        _summary, starts, rows, _ = fake_run(20.0, cost=0.1, sync_extra=[8.4])
        self.assertEqual(starts, [0.0, 8.5, 16.0])
        self.assertEqual(rows[-1]["accepted"], 3)

    def test_slow_final_fsync_after_two_wakes_is_planned_end_not_missed_slot(self):
        # Slots 0 and 8 fit a 12 s cutoff. The fsync of the second wake row takes 8.5 s and
        # ends at 16.6 s. Slot 16 is not planned because 16 + 4 > 12, so the run succeeds.
        summary, starts, rows, error = fake_run(12.0, cost=0.1, sync_extra=[0.0, 8.5])
        self.assertIsNone(error)
        self.assertTrue(summary["completed"])
        self.assertEqual(starts, [0.0, 8.0])
        self.assertEqual([row["event"] for row in rows], ["wake", "wake", "finished"])
        self.assertEqual(rows[-1], {"event": "finished", "accepted": 2, "endedBy": "planned_end"})
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "receipt.jsonl"
            path.write_text("".join(json.dumps(row) + "\n" for row in rows))
            verify_receipt(path)

    def test_a_send_more_than_half_a_second_late_fails_the_run(self):
        summary, starts, rows, _ = fake_run(20.0, cost=0.1, sync_extra=[8.5])
        self.assertIsNone(_)
        self.assertEqual(summary["reason"], "missed_slot")
        self.assertEqual(starts, [0.0])
        self.assertEqual(rows[-1], {"event": "stopped", "tick": 1, "reason": "missed_slot"})

    def test_sleep_overshoot_within_lateness_still_sends_and_beyond_it_is_missed_slot(self):
        # Slot 1 is planned (8 + 4 <= 12.2). A 0.4 s overshoot is within lateness and sends.
        _s, starts, rows, _ = fake_run(12.2, cost=0.1, overshoot=0.4)
        self.assertEqual(starts, [0.0, 8.4])
        self.assertEqual(rows[-1]["endedBy"], "planned_end")
        # A 0.6 s overshoot is one tick later than the lateness limit, so it fails.
        summary, starts, rows, _ = fake_run(12.2, cost=0.1, overshoot=0.6)
        self.assertEqual(summary["reason"], "missed_slot")
        self.assertEqual(starts, [0.0])
        self.assertNotIn("finished", [row["event"] for row in rows])

    def test_trickled_body_is_cut_off_by_the_transfer_budget(self):
        summary, seen, _rows, _text, elapsed = real_run(
            [trickle(ok_body(), gap=0.3)])
        self.assertEqual(summary["reason"], "transport_ambiguous")
        self.assertEqual(len(seen), 1)
        self.assertLess(elapsed, ATTEMPT_SECONDS + 0.5)

    def test_slow_headers_are_cut_off_by_the_transfer_budget(self):
        summary, seen, _rows, _text, elapsed = real_run([resp(ok_body(), delay=5.0)])
        self.assertEqual(summary["reason"], "transport_ambiguous")
        self.assertEqual(len(seen), 1)
        self.assertLess(elapsed, ATTEMPT_SECONDS + 0.5)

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
                summary, seen, _rows, _text, _elapsed = real_run([action])
                self.assertEqual(summary["reason"], "transport_ambiguous")
                self.assertEqual(len(seen), 1)

    def test_bare_503_is_never_retried(self):
        summary, seen, rows, _text, _elapsed = real_run([resp(b"", status=503)])
        self.assertEqual(summary["reason"], "unexpected_status")
        self.assertEqual(len(seen), 1)
        self.assertEqual(rows[-1], {"event": "stopped", "tick": 0,
                                    "reason": "unexpected_status", "httpStatus": 503})

    def test_no_redirect_is_followed_and_the_bearer_is_not_forwarded(self):
        for status in (300, 301, 302, 303, 305, 307, 308):
            with self.subTest(status=status), Fake([resp(ok_body())]) as target:
                with Fake([resp(b"", status=status, headers={"Location": target.url})]) as origin:
                    summary, seen, _rows, text, _elapsed = real_run_against(origin)
                self.assertEqual(summary["reason"], "unexpected_status")
                self.assertEqual(len(seen), 1)
                self.assertEqual(target.seen, [])
                self.assertNotIn(target.url, text)
                self.assertNotIn("Location", text)

    def test_other_non_200_statuses_stop_after_one_request(self):
        for status in (201, 204, 401, 409, 500, 503):
            with self.subTest(status=status):
                summary, seen, _rows, text, _elapsed = real_run(
                    [resp(b"leaked-secret-body", status=status)])
                self.assertEqual(summary["reason"], "unexpected_status")
                self.assertEqual(len(seen), 1)
                self.assertNotIn("leaked-secret-body", text)
                self.assertNotIn(TOKEN, text)

    def test_curl_globbing_cannot_turn_one_config_into_several_posts(self):
        with Fake([resp(ok_body())]) as fake:
            base = fake.url.removesuffix("/worker-pull/run") + "/worker-pull/run/"
            status, body = curl_wake(base + "{a,b}[1-3]", TOKEN, 3.5)
        self.assertEqual((status, len(fake.seen)), (200, 1))
        self.assertEqual(fake.seen[0]["path"], "/worker-pull/run/{a,b}[1-3]")
        self.assertIn(b"observedRevision", body)

    def test_malformed_200_replies_stop_after_one_request(self):
        deep = b"[" * 5000 + b"]" * 5000
        cases = {
            "extra field": ok_body(extra=True),
            "absent nextDeadline": json.dumps({"observedRevision": REVISION, "advanced": 0,
                                               "immediateWork": False}).encode(),
            "naive deadline": ok_body(nextDeadline="2026-12-11T00:00:15"),
            "two-digit fraction": ok_body(nextDeadline="2026-12-11T00:00:15.12Z"),
            "boolean advanced": ok_body(advanced=True),
            "float advanced": ok_body(advanced=1.0),
            "negative advanced": ok_body(advanced=-1),
            "advanced above u64": ok_body(advanced=2 ** 64),
            "revision top digit 8": ok_body(observedRevision="8" + REVISION[1:]),
            "revision top digit 9": ok_body(observedRevision="9" + REVISION[1:]),
            "bad revision alphabet": ok_body(observedRevision="not-a-ulid"),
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
                summary, seen, _rows, _text, _elapsed = real_run([resp(body)])
                self.assertEqual(summary["reason"], "malformed_response")
                self.assertEqual(len(seen), 1)

    def test_u64_and_ulid_edges_are_accepted(self):
        body = ok_body(advanced=2 ** 64 - 1, observedRevision="7" + REVISION[1:])
        summary, seen, rows, _text, _elapsed = real_run([resp(body)])
        self.assertTrue(summary["completed"])
        self.assertEqual(rows[0]["advanced"], 2 ** 64 - 1)

    def test_reflected_bearer_is_refused_even_when_escaped_or_ulid_shaped(self):
        escaped = "".join("\\u%04x" % ord(c) for c in ULID_TOKEN)
        cases = {
            "raw ULID-shaped token as observedRevision": ok_body(observedRevision=ULID_TOKEN),
            "escaped token inside observedRevision":
                b'{"observedRevision":"' + escaped.encode() + b'","advanced":0,'
                b'"immediateWork":false,"nextDeadline":null}',
        }
        for label, body in cases.items():
            with self.subTest(label):
                summary, seen, _rows, text, _elapsed = real_run([resp(body)], token=ULID_TOKEN)
                self.assertEqual(summary["reason"], "bearer_reflected")
                self.assertEqual(len(seen), 1)
                self.assertNotIn(ULID_TOKEN, text)

    def test_unexpected_failure_never_leaves_a_finished_receipt(self):
        summary, starts, rows, error = fake_run(20.0, cost=0.1, fail_on=2)
        self.assertIsInstance(error, RuntimeError)
        self.assertEqual(len(starts), 2)
        self.assertNotIn("finished", [row["event"] for row in rows])
        self.assertEqual(rows[-1], {"event": "stopped", "tick": 1, "reason": "unexpected_error"})

    def test_final_sync_failure_cannot_leave_a_success_marker(self):
        # One slot. Sync call 1 is the wake row, 2 is the finished row, 3 is the stop row.
        summary, starts, rows, error = fake_run(ATTEMPT_SECONDS, cost=0.1, sync_fail_on=2)
        self.assertIsInstance(error, OSError)
        self.assertEqual(starts, [0.0])
        self.assertEqual([row["event"] for row in rows], ["wake", "finished", "stopped"])
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "receipt.jsonl"
            path.write_text("".join(json.dumps(row) + "\n" for row in rows))
            with self.assertRaises(ReceiptError):
                verify_receipt(path)

    def test_verifier_rejects_zero_accepted_and_mismatched_or_unfinished_receipts(self):
        wake = {"event": "wake", "tick": 0, "outcome": "ok", "httpStatus": 200}
        finished = {"event": "finished", "accepted": 1, "endedBy": "planned_end"}
        cases = {
            "zero accepted": [{"event": "finished", "accepted": 0, "endedBy": "planned_end"}],
            "count mismatch": [wake, {**finished, "accepted": 2}],
            "no terminal row": [wake],
            "stop before finish": [wake, {"event": "stopped", "reason": "x"}, finished],
            "not a planned end": [wake, {**finished, "endedBy": "other"}],
        }
        for label, rows in cases.items():
            with self.subTest(label), tempfile.TemporaryDirectory() as root:
                path = Path(root) / "receipt.jsonl"
                path.write_text("".join(json.dumps(row) + "\n" for row in rows))
                with self.assertRaises(ReceiptError):
                    verify_receipt(path)
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "receipt.jsonl"
            path.write_text(json.dumps(wake) + "\n" + json.dumps(finished) + "\n")
            verify_receipt(path)

    def test_curl_version_gate_accepts_8_4_0_and_refuses_older_or_unknown(self):
        self.assertTrue(curl_version_ok("curl 8.4.0 (x86_64) libcurl/8.4.0"))
        self.assertTrue(curl_version_ok("curl 8.7.1 (x86_64-apple-darwin25.0)"))
        self.assertFalse(curl_version_ok("curl 8.3.9 (x86_64)"))
        self.assertFalse(curl_version_ok("curl 7.88.1 (x86_64)"))
        self.assertFalse(curl_version_ok("not curl"))

    def _probe_refusal(self, probe_result):
        """Run main with the version probe replaced. Any other subprocess call is a failure."""
        calls = []

        def fake_run(args, **_kwargs):
            calls.append(list(args))
            if list(args) != ["curl", "-q", "--version"]:
                raise AssertionError("transport attempted after a refused preflight: %r" % args)
            if isinstance(probe_result, BaseException):
                raise probe_result
            return subprocess.CompletedProcess(args, probe_result[0], probe_result[1], b"")

        with tempfile.TemporaryDirectory() as root:
            receipt = Path(root) / "receipt.jsonl"
            err = io.StringIO()
            with mock.patch("wake_hosted_pull.shutil.which", return_value="/usr/bin/curl"), \
                    mock.patch("wake_hosted_pull.subprocess.run", side_effect=fake_run), \
                    contextlib.redirect_stderr(err):
                code = main(["--endpoint", "http://127.0.0.1:9", "--receipt", str(receipt),
                             "--duration-seconds", "5"], environ={ENV_NAME: TOKEN})
            receipt_exists = receipt.exists()
        self.assertEqual(calls, [["curl", "-q", "--version"]])  # exactly one probe, no POST
        self.assertEqual(code, 2)
        self.assertFalse(receipt_exists)
        return err.getvalue()

    def test_parsed_old_curl_version_is_refused_before_any_receipt_or_request(self):
        message = self._probe_refusal((0, b"curl 8.3.9 (x86_64-apple-darwin25.0)\n"))
        self.assertIn("curl 8.4.0 or newer is required", message)

    def test_probe_timeout_and_start_failure_are_refused_with_their_own_messages(self):
        for probe, expected in (
                (subprocess.TimeoutExpired(["curl"], 5), "curl version probe timed out"),
                (OSError("exec failed"), "curl version probe could not start")):
            with self.subTest(expected=expected):
                self.assertIn(expected, self._probe_refusal(probe))

    def test_probe_nonzero_exit_and_unrecognized_output_are_refused(self):
        self.assertIn("exited nonzero", self._probe_refusal((2, b"curl 8.7.1\n")))
        self.assertIn("8.4.0 or newer is required", self._probe_refusal((0, b"not curl\n")))

    def test_a_supported_probe_result_passes_the_gate(self):
        def probe(args, **_kwargs):
            return subprocess.CompletedProcess(args, 0, b"curl 8.7.1 (x86_64)\n", b"")
        with mock.patch("wake_hosted_pull.shutil.which", return_value="/usr/bin/curl"), \
                mock.patch("wake_hosted_pull.subprocess.run", side_effect=probe):
            self.assertIsNone(curl_problem())

    def test_boundaries_reject_ambiguous_hosts_and_out_of_range_runtime(self):
        parser = build_parser()
        base = ["--receipt", "r.jsonl", "--endpoint", "https://example.test"]
        quiet = io.StringIO()
        for duration in ("3", "1801"):  # range is enforced by main, not by argparse types
            with self.subTest(duration=duration), self.assertRaises(SystemExit), \
                    contextlib.redirect_stderr(quiet):
                main(base + ["--duration-seconds", duration], environ={ENV_NAME: TOKEN})
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(quiet):
            parser.parse_args(base + ["--duration-seconds", "5", "--interval-seconds", "8"])
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(quiet):
            main(base + ["--duration-seconds", "3"], environ={ENV_NAME: TOKEN})
        for endpoint in ("http://example.test", "https://user:pw@example.test",
                         "https://example.test/path", "https://example.test?x=1",
                         "https://example.test{a,b}", "https://ex[1-3].test",
                         "https://*.example.test", "https://%41.example.test",
                         'https://example.test"', "https://[::1]:8080", "ftp://example.test",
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
                with contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(main(argv, environ={}), 2)
                self.assertFalse(receipt.exists())
                receipt.write_text("previous evidence\n")
                with contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(main(argv, environ={ENV_NAME: TOKEN}), 2)
                self.assertEqual(receipt.read_text(), "previous evidence\n")
                self.assertEqual(fake.seen, [])
        finally:
            signal.signal(signal.SIGTERM, previous)

    def test_driver_fails_when_the_receipt_cannot_be_persisted_in_main(self):
        previous = signal.getsignal(signal.SIGTERM)
        real_fsync = os.fsync
        calls = []

        def failing_fsync(fd):
            calls.append(fd)
            if len(calls) == 2:  # the finished row
                raise OSError("injected fsync failure")
            real_fsync(fd)

        try:
            with Fake([resp(ok_body())]) as fake, tempfile.TemporaryDirectory() as root:
                receipt = Path(root) / "receipt.jsonl"
                argv = ["--endpoint", "http://127.0.0.1:%d" % fake.server.server_port,
                        "--receipt", str(receipt), "--duration-seconds", "5"]
                out, err = io.StringIO(), io.StringIO()
                with mock.patch("wake_hosted_pull.os.fsync", side_effect=failing_fsync), \
                        contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                    code = main(argv, environ={ENV_NAME: TOKEN})
                self.assertEqual(code, 1)
                self.assertNotIn("accepted", out.getvalue())  # no success summary printed
                self.assertEqual(len(fake.seen), 1)
                self.assertEqual(read_rows(receipt)[-1]["event"], "stopped")
                with self.assertRaises(ReceiptError):
                    verify_receipt(receipt)
        finally:
            signal.signal(signal.SIGTERM, previous)


def real_run_against(fake, duration=ATTEMPT_SECONDS):
    """Like real_run, but against a server the caller already owns."""
    with tempfile.TemporaryDirectory() as root:
        receipt = Path(root) / "receipt.jsonl"
        summary = run(fake.url, TOKEN, receipt, duration)
        text = receipt.read_text()
        rows = read_rows(receipt)
    return summary, fake.seen, rows, text, 0.0


if __name__ == "__main__":
    unittest.main(verbosity=2)
