"""Sweep one activated Flow pilot independently of worker traffic.

A persistent timer can invoke this with --passes 1 at a bounded cadence. The
optional finite loop can also supervise a short session. Each pass inspects
selected state before launching at most one local pull-once child. Only the
worker session and public scope enter that child's environment. The parent does
not execute task payloads or infer completion from a process exit.
"""

import argparse
import os
from pathlib import Path
import secrets
import subprocess
import sys
from threading import Timer
import time

sys.dont_write_bytecode = True
from deliver_accepted_wakes import bearer_from_env, emit, origin_url, repair_once


def worker_environment(origin, control):
    env = {"PATH": os.defpath, "ARCO_FLOW_API_URL": origin}
    for key in ("ARCO_FLOW_TENANT_ID", "ARCO_FLOW_WORKSPACE_ID", "ARCO_FLOW_WORKER_ID",
                "ARCO_FLOW_WORKER_PULL_SESSION_TOKEN"):
        value = os.environ.get(key, "")
        if not value or value == control:
            raise SystemExit(f"missing or invalid {key}")
        env[key] = value
    return env


def reap(child, watchdog):
    status = child.wait()
    watchdog.cancel()
    emit("worker_exit", status=status)
    if status:
        raise RuntimeError("worker stopped before a clean exit")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--worker", required=True, type=Path, help="absolute pull-once executable")
    parser.add_argument("--passes", type=int, default=1)
    parser.add_argument("--interval-seconds", type=int, default=8)
    parser.add_argument("--timeout-seconds", type=int, default=120)
    args = parser.parse_args()
    if not args.worker.is_absolute() or not args.worker.is_file() or not os.access(args.worker, os.X_OK):
        parser.error("an operator-owned absolute executable is required")
    if (not 1 <= args.passes <= 3600 or not 1 <= args.interval_seconds <= 300
            or not 1 <= args.timeout_seconds <= 3600):
        parser.error("passes, interval or timeout out of bounds")
    base = origin_url(args.endpoint).removesuffix("/run")
    token = bearer_from_env(os.environ)
    env = worker_environment(base.removesuffix("/worker-pull"), token)
    child = None
    watchdog = None
    try:
        for index in range(args.passes):
            if index:
                time.sleep(args.interval_seconds)
            if child and child.poll() is not None:
                reap(child, watchdog)
                child = None
            # Ambiguous effects must go through a fresh inspection on the next sweep.
            plan = repair_once(base, token, attempts=1, delay=0)
            if plan["pullSlots"] and child is None:
                child = subprocess.Popen(
                    [str(args.worker), "pull-once", "sweep-" + secrets.token_hex(16)],
                    env=env, stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                )
                # Enforce the lifetime even during a slow inspection or long interval.
                watchdog = Timer(args.timeout_seconds, child.kill)
                watchdog.start()
                emit("worker_start", observedRevision=plan["observedRevision"])
        if child:
            reap(child, watchdog)
    except (OSError, subprocess.SubprocessError, RuntimeError, ValueError, KeyError, TypeError) as error:
        emit("stopped", reason=type(error).__name__)
        return 1
    finally:
        if watchdog:
            watchdog.cancel()
        if child and child.poll() is None:
            child.kill()
            child.wait()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
