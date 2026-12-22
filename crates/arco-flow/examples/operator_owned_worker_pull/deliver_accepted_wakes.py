"""Discover and deliver the pending accepted wakes of one worker-pull API, then exit.

The driver keeps no state. Each run reads the selected pending wakes from
GET {origin}/worker-pull/wakes and sends each one back unchanged to
POST {origin}/worker-pull/wakes/deliver. The API must run the durable wake draft.

A 503 or a lost reply is ambiguous, so the driver sends the same bytes again, up to
--attempts times. Flow returns the recorded result when an earlier try took effect. Any
other status, or a reply that names another wake, stops the run. After a crash of the
API or of this driver, start the driver again.

The control bearer comes from ARCO_PULL_BEARER. It is never printed. Stdout gets one JSON
line per discovery, try and result. Exit status: 0 when every discovered wake is
acknowledged, 1 when the run stopped, 2 for an invalid invocation.
"""

import argparse
from http.client import HTTPException
import json
import os
import sys
import time
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

sys.dont_write_bytecode = True
from wake_hosted_pull import bearer_from_env, origin_url

MAX_BODY = 1024 * 1024
TIMEOUT_SECONDS = 15


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_args):
        return None


OPENER = build_opener(ProxyHandler({}), NoRedirect())


def emit(event, **details):
    print(json.dumps({"event": event, **details}, sort_keys=True), flush=True)


def call(url, token, body, attempts, delay, label):
    """Return the JSON of the first 200. Repeat identical bytes only after an ambiguous result."""
    for attempt in range(1, attempts + 1):
        if attempt > 1:
            time.sleep(delay)
        request = Request(url, data=body, headers={
            "Authorization": "Bearer " + token, "Content-Type": "application/json"})
        try:
            with OPENER.open(request, timeout=TIMEOUT_SECONDS) as response:
                status, content = response.status, response.read(MAX_BODY + 1)
        except HTTPError as error:
            status, content = error.code, b""
        except (OSError, HTTPException):
            status, content = None, b""
        emit("try", request=label, attempt=attempt, httpStatus=status)
        if status == 200 and len(content) <= MAX_BODY:
            return json.loads(content)
        if status not in (None, 503):
            raise RuntimeError(f"{label} returned {status}")
    raise RuntimeError(f"{label} stayed ambiguous after {attempts} attempts")


def run(base, token, attempts, delay):
    pending = call(base + "/wakes", token, None, attempts, delay, "discover")
    emit("discovered", wakes=pending)
    for wake in pending:
        result = call(base + "/wakes/deliver", token, json.dumps(wake).encode(),
                      attempts, delay, wake["deliveryId"])
        if result["wake"] != wake:
            raise RuntimeError("the acknowledgement names another wake")
        emit("acknowledged", result=result)


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--endpoint", required=True,
                        help="API origin: https, or http on loopback")
    parser.add_argument("--attempts", type=int, default=10)
    # The defaults outlast the 30 s lock lease that a crashed API can leave behind.
    parser.add_argument("--retry-delay-seconds", type=float, default=5.0)
    args = parser.parse_args()
    if args.attempts < 1 or args.retry_delay_seconds < 0:
        parser.error("attempts must be positive and the delay must not be negative")
    try:
        base = origin_url(args.endpoint).removesuffix("/run")
        token = bearer_from_env(os.environ)
    except SystemExit as refusal:
        print(refusal.code, file=sys.stderr)
        return 2
    try:
        run(base, token, args.attempts, args.retry_delay_seconds)
    except (RuntimeError, ValueError, KeyError, TypeError) as error:
        print(f"wake delivery stopped: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
