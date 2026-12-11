"""Run a finite, fixed-cadence operator wake against an existing worker-pull API.

Each tick sends one POST to {origin}/worker-pull/run, with the operator control
bearer, through the system curl binary. The driver never provisions, never seeds
Flow state, never follows redirects, and never retries. Any outcome other than a
valid 200 stops the run after the single request, including a bare 503.

Who supplies what:
- The operator supplies --endpoint (an origin only: https, or http on loopback)
  and the operator control bearer in ARCO_PULL_BEARER. The bearer is sent to curl
  on stdin as a config line, so it never appears in argv, output, or a receipt.
- The operator must already have completed the scope provisioning and workspace
  preflight from #601. The driver does not re-verify scope and grants no
  permissions. A worker session token is refused by this route.

Wire contract, from crates/arco-flow/src/orchestration/worker_pull.rs
(AdvanceReply, #[serde(rename_all = "camelCase")], no skip_serializing_if) and
crates/arco-api/src/worker_pull_pilot/native_delta.rs (advance handler):
- 200 application/json with exactly observedRevision (ULID string), advanced
  (non-negative integer), immediateWork (boolean), nextDeadline (null, or a
  chrono RFC 3339 UTC string with Z and 0, 3, 6 or 9 fractional digits).
- nextDeadline is always present, as null when there is no deadline.
- Every other status, including 503, is treated as ambiguous and stops the run.

Timing:
- Cadence is 1-10 s, default 8 s. The pilot START_LEASE is 15 s.
- A slot is a fixed grid point start + k * interval. A send must begin within
  SLOT_TOLERANCE (1 s) of its slot, including time spent writing and fsyncing the
  receipt. Otherwise the run stops with missed_slot. Catch-up bursts never happen.
  The largest start-to-start gap between wakes is therefore interval + 1 s, at
  most 11 s, which stays under the 15 s lease.
- Each attempt has a total budget: curl --max-time is the per-attempt timeout
  (1-10 s), and it covers DNS, connect, headers, and body. Python's subprocess
  timeout is a 0.5 s backstop above it. A tick is sent only if now + timeout is
  still inside --duration-seconds, so the run ends no later than the duration
  plus the 0.5 s backstop.
- Scheduling uses time.monotonic. Wall-clock time appears only in receipts.

Receipts are JSON lines in a new file (--receipt, never overwritten). A tick row
holds the outcome, HTTP status, elapsed ms, and the four reply fields. A stopped
row holds a fixed reason and, for status failures, the status code. Bodies,
headers, and curl diagnostics are never stored. A finished row is written only
after the whole run succeeds, so a failure can never leave one.

Exit status: 0 completed, 1 stopped, 2 invalid invocation, missing bearer, missing
curl, or an existing receipt. No request is sent before those checks pass.
"""

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
from urllib.parse import urlsplit

sys.dont_write_bytecode = True

ENV_NAME = "ARCO_PULL_BEARER"
WAKE_PATH = "/worker-pull/run"
REPLY_KEYS = frozenset({"observedRevision", "advanced", "immediateWork", "nextDeadline"})
ULID = re.compile(r"[0-9A-HJKMNP-TV-Z]{26}\Z")
DEADLINE = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{3}|\.\d{6}|\.\d{9})?Z\Z")
MAX_BODY = 64 * 1024
MAX_DURATION = 1800
MAX_URL = 2048
INTERVAL_RANGE = (1, 10)
TIMEOUT_RANGE = (1, 10)
SLOT_TOLERANCE = 1.0
KILL_GRACE = 0.5
LOOPBACK = ("127.0.0.1", "localhost")


class Stop(Exception):
    """A non-continuable outcome. The driver records the reason and ends the run."""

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
    """Return the wake URL for an origin. Refuse credentials, paths, and remote http."""
    refusal = "endpoint must be an https origin, or http on loopback, with no credentials"
    if len(endpoint) > MAX_URL or any(c in endpoint for c in '"\\') or any(
            ord(c) <= 32 or ord(c) == 127 for c in endpoint):
        raise SystemExit(refusal)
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
    if (not token or len(token) > 512
            or not all(33 <= ord(char) <= 126 and char not in '"\\' for char in token)):
        raise SystemExit(f"{ENV_NAME} must be one printable token without spaces, quotes, "
                         "or backslashes")
    return token


def parse_deadline(text):
    if not DEADLINE.match(text):
        raise ValueError("deadline shape")
    base = text[:-1]
    fraction = re.search(r"\.(\d+)\Z", base)
    if fraction and len(fraction.group(1)) == 9:
        base = base[:-3]  # trim nine fractional digits to six for fromisoformat
    return datetime.fromisoformat(base + "+00:00")


def _no_duplicate_keys(pairs):
    keys = [key for key, _value in pairs]
    if len(keys) != len(set(keys)):
        raise ValueError("duplicate key")
    return dict(pairs)


def _reject_constant(_name):
    raise ValueError("non-JSON constant")


def parse_reply(raw, token):
    """Validate one 200 body. Anything not exactly the documented reply is ambiguous."""
    malformed = Stop("malformed_response", 200)
    if token.encode() in raw:
        raise Stop("bearer_reflected", 200)
    if not raw or len(raw) > MAX_BODY:
        raise malformed
    # The contract is one flat object of scalars: no arrays, no nested objects.
    if raw.count(b"{") != 1 or raw.count(b"[") != 0:
        raise malformed
    try:
        reply = json.loads(raw.decode("utf-8"), object_pairs_hook=_no_duplicate_keys,
                           parse_constant=_reject_constant)
    except (ValueError, RecursionError):
        raise malformed from None
    if type(reply) is not dict or set(reply) != REPLY_KEYS:
        raise malformed
    revision, advanced = reply["observedRevision"], reply["advanced"]
    immediate, deadline = reply["immediateWork"], reply["nextDeadline"]
    for value in (revision, deadline):
        if isinstance(value, str) and token in value:
            raise Stop("bearer_reflected", 200)
    if not isinstance(revision, str) or not ULID.match(revision):
        raise malformed
    if type(advanced) is not int or advanced < 0:
        raise malformed
    if type(immediate) is not bool:
        raise malformed
    if deadline is not None:
        if not isinstance(deadline, str):
            raise malformed
        try:
            parse_deadline(deadline)
        except ValueError:
            raise malformed from None
    return {"observedRevision": revision, "advanced": advanced,
            "immediateWork": immediate, "nextDeadline": deadline}


def curl_wake(url, token, max_time):
    """One POST through curl. Returns (status, body bytes). Raises Stop for ambiguity.

    The bearer goes in on stdin as a config line, never argv. curl is told not to
    follow redirects, caps the body at MAX_BODY, and ends the whole operation at
    max_time, including DNS, connect, headers, and body. A nonzero curl exit covers
    timeouts, truncated framing (exit 18), and oversize bodies (exit 63), so every
    one of them is ambiguous.
    """
    budget = f"{max_time:.3f}"
    config = "\n".join([
        f'url = "{url}"',
        'request = "POST"',
        f'header = "Authorization: Bearer {token}"',
        'header = "Content-Type: application/json"',
        'header = "Accept: application/json"',
        'header = "User-Agent: arco-worker-pull-wake"',
        'data-binary = "{}"',
        f'max-time = "{budget}"',
        f'connect-timeout = "{budget}"',
        f"max-filesize = {MAX_BODY}",
        "max-redirs = 0",
        'proto = "=https,http"',
        'noproxy = "*"',
        'write-out = "%{stderr}%{http_code}"',
    ]) + "\n"
    try:
        process = subprocess.run(["curl", "-q", "-s", "-K", "-"], input=config.encode(),
                                 capture_output=True, timeout=max_time + KILL_GRACE,
                                 check=False)
    except subprocess.TimeoutExpired:
        raise Stop("transport_ambiguous") from None
    if process.returncode != 0:
        raise Stop("transport_ambiguous")
    code = process.stderr[:16].decode("ascii", "replace").strip()
    if not re.fullmatch(r"\d{3}", code):
        raise Stop("transport_ambiguous")
    return int(code), process.stdout


def run(url, token, receipt_path, duration, interval, timeout, *,
        clock=time.monotonic, sleep=time.sleep, attempt=curl_wake, sync=os.fsync):
    """Run the fixed cadence. Returns a summary. Never retries an ambiguous outcome."""
    if timeout > interval:
        raise ValueError("timeout must not exceed interval")
    counts = {"ticks": 0, "ok": 0, "advanced": 0}
    last = {"observedRevision": None, "nextDeadline": None}
    receipt = receipt_path.open("x", encoding="utf-8")  # refuses an existing file first

    def write(row):
        receipt.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
        receipt.flush()
        sync(receipt.fileno())

    index = 0
    try:
        start = clock()
        end = start + duration
        while True:
            due = start + index * interval
            if due >= end:
                break
            wait = due - clock()
            if wait > 0:
                sleep(wait)
            now = clock()
            if now - due > SLOT_TOLERANCE:
                raise Stop("missed_slot")
            if now + timeout > end:
                break  # not enough run budget left for a full attempt; send nothing
            counts["ticks"] += 1
            began = clock()
            status, body = attempt(url, token, timeout)
            elapsed = round((clock() - began) * 1000, 2)
            if status != 200:
                raise Stop("unexpected_status", status)
            reply = parse_reply(body, token)
            counts["ok"] += 1
            counts["advanced"] += reply["advanced"]
            last.update(observedRevision=reply["observedRevision"],
                        nextDeadline=reply["nextDeadline"])
            write({"event": "wake", "tick": index, "outcome": "ok", "httpStatus": status,
                   "elapsedMs": elapsed, **reply})
            index += 1
            # Writing and fsyncing the receipt counts against the next slot.
            if clock() - (start + index * interval) > SLOT_TOLERANCE:
                raise Stop("missed_slot")
        write({"event": "finished", "ticks": counts["ticks"]})
        return {"completed": True, "reason": None, **counts, **last}
    except Stop as stop:
        _record_stop(write, index, stop.reason, stop.status)
        return {"completed": False, "reason": stop.reason, **counts, **last}
    except BaseException as error:
        # Only the success path writes a finished row, so this can never leave one.
        reason = ("interrupted" if isinstance(error, (KeyboardInterrupt, SystemExit))
                  else "unexpected_error")
        _record_stop(write, index, reason, None)
        raise
    finally:
        receipt.close()


def _record_stop(write, tick, reason, status):
    row = {"event": "stopped", "tick": tick, "reason": reason}
    if status is not None:
        row["httpStatus"] = status
    try:
        write(row)
    except OSError:
        pass  # the receipt stays without a finished row, which is the safe failure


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
    if args.duration_seconds < args.timeout_seconds:
        parser.error("duration must allow at least one full attempt")
    url = origin_url(args.endpoint)
    token = bearer_from_env(environ)
    if shutil.which("curl") is None:
        print("curl must be on PATH", file=sys.stderr)
        return 2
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
