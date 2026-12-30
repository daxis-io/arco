"""Discover and deliver the pending accepted wakes of one worker-pull API, then exit.

The driver keeps no state. By default it reads the selected pending wakes from
GET {origin}/worker-pull/wakes and sends each one back unchanged to
POST {origin}/worker-pull/wakes/deliver. The API must run the durable wake draft.

A 503 or a lost reply is ambiguous, so the driver sends the same bytes again, up to
--attempts times. Flow returns the recorded result when an earlier try took effect. Any
other status, or a reply that names another wake, stops the run. After a crash of the
API or of this driver, start the driver again.

With --repair-once, inspect one selected revision, deliver at most one wake and
invoke the owner-aware /run once if due. The final "repair" event reports demand
for fresh worker pulls even if a previous wake was acknowledged before a crash.
The caller supplies workers and independent scheduling. A /run error stops the
pass without retrying that mutation. Start a fresh pass to reconcile.

The control bearer comes from ARCO_PULL_BEARER. It is never printed. Stdout gets one JSON
line per discovery, try and result. Exit status: 0 on completed delivery or repair pass, 1 when the run stopped, 2 for an invalid invocation.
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
from wake_hosted_pull import ULID, bearer_from_env, origin_url, parse_deadline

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


def repair_once(base, token, attempts, delay):
    """Use selected state after every effect. Never infer execution from a wake ACK."""
    def inspect():
        plan = call(base + "/wakes/repair-plan", token, None, attempts, delay, "inspect")
        revision = plan["observedRevision"]
        deadline = plan["nextDeadline"]
        if deadline is not None:
            parse_deadline(deadline)
        counts = (plan["pendingWakes"], plan["waitingDispatches"], plan["pullSlots"])
        if (not ULID.fullmatch(revision) or type(plan["advanceDue"]) is not bool
                or not all(type(n) is int and n >= 0 for n in counts)
                or plan["pullSlots"] > min(8, plan["waitingDispatches"])
                or (plan["nextWake"] is None) != (plan["pendingWakes"] == 0)):
            raise RuntimeError("invalid wake repair plan")
        return plan

    selected = inspect()
    wake = selected["nextWake"]
    if wake is not None:
        result = call(base + "/wakes/deliver", token, json.dumps(wake).encode(),
                      attempts, delay, "deliver")
        if result["wake"] != wake:
            raise RuntimeError("the acknowledgement names another wake")
        selected = inspect()
    if selected["advanceDue"]:
        # /run may also reconcile a native Delta publication. After ambiguity the
        # next invocation starts with discovery, never a blind repeated advance.
        call(base + "/run", token, b"{}", 1, delay, "advance")
        selected = inspect()
    emit("repair", observedRevision=selected["observedRevision"],
         pendingWakes=selected["pendingWakes"], advanceDue=selected["advanceDue"],
         nextDeadline=selected["nextDeadline"], waitingDispatches=selected["waitingDispatches"],
         pullSlots=selected["pullSlots"])
    return selected


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--endpoint", required=True,
                        help="API origin: https, or http on loopback")
    parser.add_argument("--repair-once", action="store_true",
                        help="repair one wake and one due control batch, then report pull capacity")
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
        action = repair_once if args.repair_once else run
        action(base, token, args.attempts, args.retry_delay_seconds)
    except (RuntimeError, ValueError, KeyError, TypeError) as error:
        print(f"wake delivery stopped: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
