"""Run a finite, fixed-cadence operator wake against an existing worker-pull API.

The pilot uses one cadence: a POST to {origin}/worker-pull/run every 8 s, through the
system curl (8.4.0 or newer). Each tick is exactly one request. There are no retries.
Any outcome other than a valid 200 stops the run, including a bare 503.

Who supplies what:
- The operator supplies --endpoint (an origin only: https, or http on loopback) and
  the control bearer in ARCO_PULL_BEARER. The bearer reaches curl on stdin as a
  config line. It never appears in argv, stdout, stderr, or a receipt.
- The operator completes the #601 scope provisioning and preflight first. This
  driver does not re-verify scope and grants no permissions. The route refuses
  worker session tokens, so use the control credential only.

Wire contract, from crates/arco-flow/src/orchestration/worker_pull.rs (AdvanceReply,
camelCase, no skip_serializing_if) and crates/arco-api/src/worker_pull_pilot/
native_delta.rs (advance returns Json<AdvanceReply>):
- 200 application/json with exactly: observedRevision (ULID: 26 Crockford characters,
  first character 0-7), advanced (usize; accepted as 0 to 2**64-1, the u64 host range),
  immediateWork (bool), nextDeadline (null, or a chrono UTC RFC 3339 string with Z and
  0, 3, 6, or 9 fractional digits). nextDeadline is always present.
- Every other status, including 503, is ambiguous and stops the run.

Timing (pilot constants):
- Slot k starts at start + 8 s * k. The top of the loop first decides whether slot k
  is planned (slot + 4 s fits before the cutoff). Only a planned slot is judged for
  lateness, measured after the sleep. A send that starts more than 0.5 s late stops
  the run with missed_slot. Slots are never caught up. Receipt fsync time after an
  accepted wake creates no slot, so a slow final fsync cannot cause missed_slot for a
  slot that was never planned.
- Each attempt is bounded: curl --max-time 3.5 s covers DNS, connect, headers, and
  body. Python's subprocess timeout is a 4.0 s backstop. A slot is planned only if
  its slot plus 4.0 s fits inside --duration-seconds. Because a send starts at most
  0.5 s after its slot, its 3.5 s transfer always ends before the cutoff. A late
  send stops the run with missed_slot, which is the only way a planned slot can
  be lost. planned_end is the only clean stop.
- Start-to-start gap is at most 8.5 s (8 s plus 0.5 s lateness). Under the documented
  network bound, that every request is delivered within its 3.5 s transfer budget
  after its send starts, consecutive server-side arrivals are at most 12 s apart.
  That bound is below the 15 s START_LEASE. It is an assumption, not a measurement.
  The hosted test must verify server-side attendance from server receipts. The
  driver's receipt only records local sends and the 200 each one got back.
- --duration-seconds is a send cutoff, not a process-exit deadline. After the cutoff
  no new request is started. A request in flight may end up to 4.0 s later. A
  receipt fsync is not bounded, so the process can outlive the cutoff by that
  amount. Operators who need a hard exit deadline can wrap the command with an
  external watchdog, such as coreutils timeout, where it is available.
- Scheduling uses time.monotonic. Wall-clock time is never used.

Outcomes and receipts:
- A receipt is a new JSON-lines file (--receipt, never overwritten). A wake row holds
  the slot, the send start as an offset from run start, the HTTP status, the elapsed
  time, and the four reply fields. A stopped row holds a fixed reason and, for status
  failures, the status code. Bodies, headers, and curl diagnostics are never stored.
- Success needs both parts: the process exits 0, and the receipt verifies. A verified
  receipt ends in a finished row with endedBy planned_end, whose accepted count equals
  the number of wake rows and is at least 1. Zero accepted wakes always fails. Either
  part alone is not success.
- If a receipt write or fsync fails, the run sends nothing more and exits 1. Appending
  a stopped row afterwards is best-effort. If the disk still fails, that append fails
  too, and the receipt has no terminal row, which can never verify. If the append
  succeeds after a finished row was written, that stopped row is last, so the receipt
  still cannot verify as success.

Exit status: 0 succeeded (see above), 1 stopped or failed, 2 invalid invocation,
missing bearer, unsupported curl, or an existing receipt. No request is sent before
those checks pass.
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
ULID = re.compile(r"[0-7][0-9A-HJKMNP-TV-Z]{25}\Z")
DEADLINE = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{3}|\.\d{6}|\.\d{9})?Z\Z")
HOST = re.compile(r"[A-Za-z0-9.-]+\Z")
MAX_BODY = 64 * 1024
MAX_ADVANCED = 2 ** 64 - 1
MAX_DURATION = 1800
MAX_URL = 2048
SLOT_SECONDS = 8.0
LATE_SECONDS = 0.5
TRANSFER_SECONDS = 3.5
ATTEMPT_SECONDS = 4.0
CURL_MINIMUM = (8, 4, 0)
LOOPBACK = ("127.0.0.1", "localhost")


class Stop(Exception):
    """A non-continuable outcome. The driver records the reason and ends the run."""

    def __init__(self, reason, status=None):
        super().__init__(reason)
        self.reason = reason
        self.status = status


class ReceiptError(Exception):
    """The receipt does not prove a successful run."""


def origin_url(endpoint):
    """Return the wake URL for an origin. Refuse anything with ambiguous host syntax."""
    refusal = "endpoint must be an https origin, or http on loopback, with a plain host"
    if len(endpoint) > MAX_URL or any(ord(c) <= 32 or ord(c) == 127 for c in endpoint) or any(
            c in endpoint for c in '"\\{}[]*%@'):
        raise SystemExit(refusal)
    try:
        parts = urlsplit(endpoint)
        parts.port  # raises ValueError for an invalid port
    except ValueError:
        raise SystemExit(refusal) from None
    if (parts.scheme not in ("https", "http") or not parts.hostname
            or not HOST.match(parts.hostname)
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


def curl_version_ok(version_text):
    match = re.match(r"curl (\d+)\.(\d+)\.(\d+)", version_text)
    return bool(match) and tuple(int(part) for part in match.groups()) >= CURL_MINIMUM


def curl_problem(runner=None):
    """Return None when curl 8.4.0 or newer is usable, else a reason to refuse before any I/O.

    The probe is one bounded `curl -q --version`. Each failure mode has its own message, so
    a log shows whether the probe could not start, timed out, exited nonzero, or printed an
    unrecognized version. runner is resolved at call time so tests can inject the probe.
    """
    if shutil.which("curl") is None:
        return "curl 8.4.0 or newer must be on PATH"
    runner = runner or subprocess.run
    try:
        result = runner(["curl", "-q", "--version"], capture_output=True, timeout=5,
                        check=False)
    except subprocess.TimeoutExpired:
        return "curl version probe timed out"
    except OSError:
        return "curl version probe could not start"
    if result.returncode != 0:
        return "curl version probe exited nonzero"
    first_line = result.stdout.decode("ascii", "replace").splitlines()[:1]
    if not first_line or not curl_version_ok(first_line[0]):
        return "curl 8.4.0 or newer is required"
    return None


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
    if token.encode() in raw:
        raise Stop("bearer_reflected", 200)
    malformed = Stop("malformed_response", 200)
    if not raw or len(raw) > MAX_BODY:
        raise malformed
    # The contract is one flat object of scalars: no arrays and no nested objects.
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
    if type(advanced) is not int or not 0 <= advanced <= MAX_ADVANCED:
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

    The bearer goes in on stdin, never argv. globoff stops curl from expanding {} or []
    in the URL, so the config sends at most one request. Redirects are not followed.
    The body is capped by max-filesize, and proxies are off. max_time ends the whole
    operation. A Python subprocess timeout at ATTEMPT_SECONDS is a backstop.
    """
    budget = f"{max_time:.3f}"
    config = "\n".join([
        f'url = "{url}"',
        "globoff",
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
        process = subprocess.run(["curl", "-q", "-g", "-s", "-K", "-"], input=config.encode(),
                                 capture_output=True, timeout=ATTEMPT_SECONDS, check=False)
    except subprocess.TimeoutExpired:
        raise Stop("transport_ambiguous") from None
    if process.returncode != 0:
        raise Stop("transport_ambiguous")
    code = process.stderr[:16].decode("ascii", "replace").strip()
    if not re.fullmatch(r"\d{3}", code):
        raise Stop("transport_ambiguous")
    return int(code), process.stdout


def run(url, token, receipt_path, duration, *, interval=SLOT_SECONDS,
        clock=time.monotonic, sleep=time.sleep, attempt=curl_wake, sync=None):
    """Run the fixed cadence. Returns a summary. Never retries, never catches up."""
    sync = sync or os.fsync
    receipt = receipt_path.open("x", encoding="utf-8")  # refuses an existing file first
    accepted = 0
    index = 0

    def write(row):
        receipt.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
        receipt.flush()
        sync(receipt.fileno())

    try:
        start = clock()
        end = start + duration
        while True:
            due = start + index * interval
            if due + ATTEMPT_SECONDS > end:
                ended = "planned_end"  # the next slot does not fit inside the cutoff
                break
            wait = due - clock()
            if wait > 0:
                sleep(wait)
            now = clock()
            if now - due > LATE_SECONDS:
                raise Stop("missed_slot")
            began = clock()
            status, body = attempt(url, token, TRANSFER_SECONDS)
            elapsed = round((clock() - began) * 1000, 2)
            if status != 200:
                raise Stop("unexpected_status", status)
            reply = parse_reply(body, token)
            accepted += 1
            write({"event": "wake", "tick": index, "outcome": "ok", "httpStatus": status,
                   "startOffsetMs": round((began - start) * 1000, 2),
                   "elapsedMs": elapsed, **reply})
            index += 1
        if accepted == 0:
            raise Stop("no_accepted_wake")
        write({"event": "finished", "accepted": accepted, "endedBy": ended})
        return {"completed": True, "reason": None, "accepted": accepted}
    except Stop as stop:
        _record_stop(write, index, stop.reason, stop.status)
        return {"completed": False, "reason": stop.reason, "accepted": accepted}
    except BaseException as error:
        # Only the success path writes a finished row. Any other exit records a stop.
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
        pass  # the receipt keeps no finished row, which is the safe failure


def verify_receipt(path):
    """A successful run needs a terminal finished row with a matching, nonzero count."""
    try:
        rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    except (OSError, ValueError):
        raise ReceiptError("receipt is unreadable") from None
    if not rows or rows[-1].get("event") != "finished":
        raise ReceiptError("receipt has no terminal finished row")
    wakes = rows[:-1]
    if any(row.get("event") != "wake" for row in wakes):
        raise ReceiptError("receipt has a stop or unknown row before finished")
    if not wakes or rows[-1].get("accepted") != len(wakes):
        raise ReceiptError("accepted count does not match wake rows, or is zero")
    if rows[-1].get("endedBy") != "planned_end":
        raise ReceiptError("finished row does not record a planned end")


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
    parser.add_argument("--duration-seconds", required=True, type=int,
                        help=f"send cutoff, {int(ATTEMPT_SECONDS)} to {MAX_DURATION} seconds")
    return parser


def main(argv=None, environ=os.environ):
    parser = build_parser()
    args = parser.parse_args(argv)
    if not ATTEMPT_SECONDS <= args.duration_seconds <= MAX_DURATION:
        parser.error(f"duration must be between {int(ATTEMPT_SECONDS)} and {MAX_DURATION}")
    try:
        url = origin_url(args.endpoint)
        token = bearer_from_env(environ)
    except SystemExit as refusal:
        print(refusal.code, file=sys.stderr)
        return 2
    problem = curl_problem()
    if problem is not None:
        print(problem, file=sys.stderr)
        return 2
    install_sigterm()
    try:
        summary = run(url, token, args.receipt, args.duration_seconds)
    except FileExistsError:
        print("receipt path already exists; choose a new path", file=sys.stderr)
        return 2
    except (KeyboardInterrupt, SystemExit):
        print("wake interrupted; the receipt records the stop", file=sys.stderr)
        return 1
    except OSError:
        print("receipt could not be persisted; the run sent nothing more", file=sys.stderr)
        return 1
    if not summary["completed"]:
        print(f"wake stopped: {summary['reason']}", file=sys.stderr)
        return 1
    try:
        verify_receipt(args.receipt)
    except ReceiptError as error:
        print(f"receipt does not prove success: {error}", file=sys.stderr)
        return 1
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
