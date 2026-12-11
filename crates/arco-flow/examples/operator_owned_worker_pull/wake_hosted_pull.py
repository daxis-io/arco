"""Run a finite, fixed-cadence operator wake against an existing worker-pull API.

Each tick sends one POST to {origin}/worker-pull/run with the operator control
bearer and reads only the documented reply fields. The driver never provisions,
never seeds Flow state, never follows redirects, and never retries an ambiguous
result. A 503 is the documented retryable reply: the next fixed tick is the retry.

Who supplies what:
- The operator supplies --endpoint (an origin only: https, or http on loopback)
  and the operator control bearer in ARCO_PULL_BEARER. The bearer is never read
  from argv, printed, or written to a receipt.
- The operator must already have completed the scope provisioning and the
  workspace preflight from #601 before running this driver. The driver does not
  re-verify scope and grants no permissions.
- The bearer's API deployment fixes tenant and workspace. A worker session
  token is refused by this route, so use the control credential only.

Cadence: default 8 s, bounded to 1-10 s, so a wake is observed well inside the
15 s START_LEASE used by the pilot. Runtime is bounded by --duration-seconds
(at most 1800). The timeout is at most one tick, so the last request can end up
to one timeout after the duration. Scheduling uses time.monotonic, and missed
ticks are skipped rather than bursted.

Receipts are JSON lines written to a new file (--receipt, never overwritten). Each
tick records only the outcome, the HTTP status, elapsed time, and the four reply
fields. A stop row records a fixed reason and the status code when there is one.
Response bodies and headers are never stored.

Exit status: 0 completed every tick (503 ticks are counted as retryable), 1 stopped
early, 2 invalid invocation or missing bearer. No request is sent before a valid
bearer and a fresh receipt path are in place.
"""

import argparse
from datetime import datetime
import http.client
import json
import os
from pathlib import Path
import re
import signal
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener

sys.dont_write_bytecode = True
from qualify_minio import NoRedirect

ENV_NAME = "ARCO_PULL_BEARER"
WAKE_PATH = "/worker-pull/run"
REPLY_KEYS = {"observedRevision", "advanced", "immediateWork", "nextDeadline"}
ULID = re.compile(r"[0-9A-HJKMNP-TV-Z]{26}\Z")
MAX_BODY = 64 * 1024
MAX_DURATION = 1800
INTERVAL_RANGE = (1, 10)
TIMEOUT_RANGE = (1, 10)
LOOPBACK = ("127.0.0.1", "localhost")
OPENER = build_opener(ProxyHandler({}), NoRedirect())


class Stop(Exception):
    """A non-retryable outcome: the driver records it and ends the run."""

    def __init__(self, reason, status=None):
        super().__init__(reason)
        self.reason = reason
        self.status = status


def bounded(low, high, label):
    def parse(text):
        try:
            value = int(text)
        except ValueError:
            raise argparse.ArgumentTypeError(f"{label} must be an integer") from None
        if not low <= value <= high:
            raise argparse.ArgumentTypeError(f"{label} must be between {low} and {high}")
        return value
    return parse


def origin_url(endpoint):
    """Return the wake URL for an origin, refusing credentials, paths, and remote http."""
    refusal = "endpoint must be an https origin, or http on loopback, with no credentials"
    try:
        parts = urlsplit(endpoint)
        parts.port  # raises ValueError for an invalid port
    except ValueError:
        raise SystemExit(refusal) from None
    if (parts.scheme not in ("https", "http") or not parts.hostname
            or parts.username is not None or parts.password is not None
            or parts.query or parts.fragment or parts.path not in ("", "/")):
        raise SystemExit(refusal)
    if parts.scheme == "http" and parts.hostname not in LOOPBACK:
        raise SystemExit(refusal)
    return f"{parts.scheme}://{parts.netloc}{WAKE_PATH}"


def bearer_from_env(environ):
    token = environ.get(ENV_NAME, "")
    if not token or len(token) > 512 or not all(33 <= ord(char) <= 126 for char in token):
        raise SystemExit(f"{ENV_NAME} must be set to one printable ASCII token without spaces")
    return token


def parse_reply(raw):
    """Validate the exact documented reply. Anything else is an ambiguous result."""
    if raw is None or len(raw) > MAX_BODY:
        raise Stop("malformed_response", 200)
    try:
        reply = json.loads(raw)
    except ValueError:
        raise Stop("malformed_response", 200) from None
    if not isinstance(reply, dict) or set(reply) != REPLY_KEYS:
        raise Stop("malformed_response", 200)
    revision = reply["observedRevision"]
    advanced = reply["advanced"]
    immediate = reply["immediateWork"]
    deadline = reply["nextDeadline"]
    if not isinstance(revision, str) or not ULID.match(revision):
        raise Stop("malformed_response", 200)
    if type(advanced) is not int or advanced < 0:
        raise Stop("malformed_response", 200)
    if type(immediate) is not bool:
        raise Stop("malformed_response", 200)
    if deadline is not None:
        if not isinstance(deadline, str):
            raise Stop("malformed_response", 200)
        try:
            parsed = datetime.fromisoformat(deadline)
        except ValueError:
            raise Stop("malformed_response", 200) from None
        if parsed.tzinfo is None:
            raise Stop("malformed_response", 200)
    return {"observedRevision": revision, "advanced": advanced,
            "immediateWork": immediate, "nextDeadline": deadline}


def post_wake(url, token, timeout):
    """Send one wake. Returns (status, reply or None). Raises Stop for ambiguous outcomes."""
    request = Request(url, data=b"{}", method="POST", headers={
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "arco-worker-pull-wake",
    })
    try:
        with OPENER.open(request, timeout=timeout) as response:
            status = response.status
            raw = response.read(MAX_BODY + 1) if status == 200 else None
    except HTTPError as error:
        status = error.code
        error.close()
        if 300 <= status < 400:
            raise Stop("redirect_refused", status) from None
        if status == 503:
            return status, None
        raise Stop("unexpected_status", status) from None
    except (OSError, http.client.HTTPException):
        # Timeouts, resets, and TLS failures are ambiguous: the wake may have run.
        raise Stop("transport_ambiguous") from None
    if status == 503:
        return status, None
    if status != 200:
        raise Stop("unexpected_status", status)
    return status, parse_reply(raw)


def run(url, token, receipt_path, duration, interval, timeout, clock=time.monotonic):
    """Run the fixed-cadence wake. Returns the summary dict. Never retries an ambiguous outcome."""
    counts = {"ticks": 0, "ok": 0, "retryable": 0, "advanced": 0}
    last = {"observedRevision": None, "nextDeadline": None}
    with receipt_path.open("x", encoding="utf-8") as receipt:
        def write(row):
            receipt.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
            receipt.flush()
            os.fsync(receipt.fileno())

        start = clock()
        end = start + duration
        index = 0
        stop_reason = None
        try:
            while True:
                due = start + index * interval
                if due >= end:
                    break
                delay = due - clock()
                if delay > 0:
                    time.sleep(delay)
                counts["ticks"] += 1
                began = clock()
                try:
                    status, reply = post_wake(url, token, timeout)
                except Stop as stop:
                    stop_reason = stop.reason
                    write({"event": "stopped", "tick": index, "reason": stop.reason,
                           **({"httpStatus": stop.status} if stop.status else {})})
                    break
                elapsed = round((clock() - began) * 1000, 2)
                if reply is None:
                    counts["retryable"] += 1
                    write({"event": "wake", "tick": index, "outcome": "retryable",
                           "httpStatus": status, "elapsedMs": elapsed})
                else:
                    counts["ok"] += 1
                    counts["advanced"] += reply["advanced"]
                    last.update(observedRevision=reply["observedRevision"],
                                nextDeadline=reply["nextDeadline"])
                    write({"event": "wake", "tick": index, "outcome": "ok",
                           "httpStatus": status, "elapsedMs": elapsed, **reply})
                # Fixed grid: skip ticks that were missed while this one was in flight.
                index = max(index + 1, int((clock() - start) // interval) + 1)
        except (KeyboardInterrupt, SystemExit):
            stop_reason = "interrupted"
            write({"event": "stopped", "tick": index, "reason": stop_reason})
            raise
        finally:
            if stop_reason is None:
                write({"event": "finished", "ticks": counts["ticks"]})
    return {"completed": stop_reason is None, "reason": stop_reason,
            **counts, **last}


def install_sigterm():
    def handler(_signum, _frame):
        raise SystemExit(1)
    signal.signal(signal.SIGTERM, handler)


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--endpoint", required=True,
                        help="API origin, for example https://api.example.test")
    parser.add_argument("--receipt", required=True, type=Path,
                        help="new JSON-lines receipt path; must not exist")
    parser.add_argument("--duration-seconds", required=True,
                        type=bounded(1, MAX_DURATION, "duration"))
    parser.add_argument("--interval-seconds", type=bounded(*INTERVAL_RANGE, "interval"),
                        default=8)
    parser.add_argument("--timeout-seconds", type=bounded(*TIMEOUT_RANGE, "timeout"),
                        default=5)
    return parser


def main(argv=None, environ=os.environ):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.timeout_seconds > args.interval_seconds:
        parser.error("timeout must not exceed interval")
    url = origin_url(args.endpoint)
    token = bearer_from_env(environ)
    install_sigterm()
    try:
        summary = run(url, token, args.receipt, args.duration_seconds,
                      args.interval_seconds, args.timeout_seconds)
    except FileExistsError:
        print("receipt path already exists; choose a new path", file=sys.stderr)
        return 2
    except (KeyboardInterrupt, SystemExit):
        print("wake interrupted; the receipt records the stop", file=sys.stderr)
        return 1
    print(json.dumps(summary, sort_keys=True))
    if not summary["completed"]:
        print(f"wake stopped: {summary['reason']}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
