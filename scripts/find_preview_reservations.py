#!/usr/bin/env python3
"""List coordinator reservations that the old Unity Catalog preview route may own.

Read-only. See "Unfinished Unity Catalog preview reservations" in
docs/runbooks/delta-coordinator-root-migration.md.

You supply three commands for your storage provider. Each gets one argument and
must exit nonzero when it fails or its result is incomplete:

  --list-command     prefix -> every key below it, one full key per line
  --read-command     key -> the object's bytes
  --version-command  key -> {"e_tag": ..., "version": ...} as the provider reports

Findings are JSON lines on stdout and the summary is on stderr.

Exit status: 0 only for a complete inventory without candidates, 3 for a
complete inventory with candidates, 2 for an incomplete inventory. Do not
upgrade on any nonzero status.
"""

from __future__ import annotations

import argparse
import json
import re
import shlex
import subprocess
import sys
import time

COMMIT_INFO_FIELDS = {
    "version",
    "timestamp",
    "file_name",
    "file_size",
    "file_modification_timestamp",
}
ENVELOPE_FIELDS = {"commitInfo", "tableUri", "metadata", "uniform"}
STATE_KEY = re.compile(r"([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})\.json")


class Unresolved(Exception):
    """The evidence for one table is missing or cannot be trusted."""


def run(args: argparse.Namespace, name: str, argument: str) -> bytes:
    command = getattr(args, f"{name}_command")
    try:
        result = subprocess.run([*command, argument], stdout=subprocess.PIPE, check=False)
    except OSError as error:
        raise Unresolved(f"cannot run the {name} command: {error}") from error
    if result.returncode != 0:
        raise Unresolved(f"{name} command exited with status {result.returncode} for {argument}")
    return result.stdout


def parse_object(data: bytes | str, what: str) -> dict:
    try:
        value = json.loads(data)
    except ValueError as error:
        raise Unresolved(f"{what} is not valid JSON") from error
    if not isinstance(value, dict):
        raise Unresolved(f"{what} is not a JSON object")
    return value


def field(source: dict, name: str, kind: type):
    value = source.get(name)
    if type(value) is not kind or value == "":
        raise Unresolved(f"{name} is missing or invalid")
    return value


def require_version(recorded: str, reported: dict) -> None:
    """Requires the staged object to be the one that the reservation recorded."""
    try:
        token = json.loads(recorded)
    except ValueError:
        token = recorded
    if isinstance(token, dict):
        expected = {
            name: token[name] for name in ("e_tag", "version") if token.get(name) is not None
        }
        matches = bool(expected) and all(
            str(reported.get(name)) == str(value) for name, value in expected.items()
        )
    else:
        matches = recorded in (str(reported.get("e_tag")), str(reported.get("version")))
    if not matches:
        raise Unresolved("staged object version differs from inflight.staged_version")


def is_preview_envelope(table_id: str, inflight: dict, payload: bytes) -> bool:
    """Whether the staged bytes have every feature of the old route's object."""
    lines = [line for line in payload.split(b"\n") if line.strip()]
    if not lines:
        raise Unresolved("staged object is empty")
    actions = [parse_object(line, "staged object line") for line in lines]
    if not any("tableUri" in action for action in actions):
        return False
    envelope = actions[0]
    info = envelope.get("commitInfo")
    if (
        len(actions) == 1
        and set(envelope) <= ENVELOPE_FIELDS
        and isinstance(envelope["tableUri"], str)
        and isinstance(info, dict)
        and set(info) == COMMIT_INFO_FIELDS
        and info["version"] == inflight["version"]
        and inflight["staged_path"] == f"delta/staging/{table_id}/{inflight['commit_id']}.json"
    ):
        return True
    raise Unresolved("staged object has tableUri but is not the preview route's envelope")


def inspect(args: argparse.Namespace, prefix: str, key: str, now_ms: int) -> dict | None:
    """Returns the candidate for one coordinator state, or None when it has none."""
    match = STATE_KEY.fullmatch(key.removeprefix(prefix)) if key.startswith(prefix) else None
    if match is None:
        raise Unresolved("key is not a coordinator state key below the workspace root")
    table_id = match[1]
    state = parse_object(run(args, "read", key), "coordinator state")
    latest = field(state, "latest_version", int)
    if "inflight" not in state:
        raise Unresolved("inflight is missing")
    if state["inflight"] is None:
        return None
    inflight = state["inflight"]
    if not isinstance(inflight, dict):
        raise Unresolved("inflight is not a JSON object")
    for name in ("commit_id", "staged_path", "staged_version"):
        field(inflight, name, str)
    for name in ("version", "expires_at_ms"):
        field(inflight, name, int)
    if inflight["version"] != latest + 1:
        raise Unresolved("inflight.version does not follow latest_version")
    if inflight["expires_at_ms"] > now_ms:
        raise Unresolved("reservation is still live")
    staged = inflight["staged_path"]
    if not staged.startswith(
        (f"delta/staging/{table_id}/", f"delta/staging/owner-batches/{table_id}/")
    ):
        raise Unresolved("staged_path is outside the table's staging prefix")
    staged_key = f"{args.workspace_root}/{staged}"
    payload = run(args, "read", staged_key)
    reported = parse_object(run(args, "version", staged_key), "reported object version")
    require_version(inflight["staged_version"], reported)
    if not is_preview_envelope(table_id, inflight, payload):
        return None
    return {"table_root": state.get("table_root"), "latest_version": latest, "inflight": inflight}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--workspace-root", required=True, help="tenant=.../workspace=...")
    for name in ("list", "read", "version"):
        parser.add_argument(f"--{name}-command", required=True, type=shlex.split)
    args = parser.parse_args(argv)
    args.workspace_root = args.workspace_root.rstrip("/")

    prefix = f"{args.workspace_root}/delta/coordinator/"
    try:
        keys = run(args, "list", prefix).decode("utf-8").split("\n")
        if keys.pop() != "":
            raise Unresolved("listing does not end with a newline, so it may be cut off")
        if not keys:
            # A wrong workspace root lists nothing too.
            raise Unresolved("listing found no coordinator state, check the workspace root")
    except (Unresolved, UnicodeDecodeError) as error:
        print(f"INCOMPLETE: {prefix}: {error}. Do not upgrade.", file=sys.stderr)
        return 2

    now_ms = int(time.time() * 1000)
    candidates = unresolved = 0
    for key in keys:
        try:
            candidate = inspect(args, prefix, key, now_ms)
        except Unresolved as error:
            unresolved += 1
            print(json.dumps({"status": "unresolved", "key": key, "reason": str(error)}))
            continue
        if candidate is not None:
            candidates += 1
            print(json.dumps({"status": "candidate", "key": key, **candidate}))

    counts = f"{len(keys)} states, {candidates} candidates, {unresolved} unresolved"
    if unresolved:
        print(f"INCOMPLETE: {counts}. Do not upgrade.", file=sys.stderr)
        return 2
    if candidates:
        print(f"CANDIDATES: {counts}. Do not upgrade without a reviewed plan.", file=sys.stderr)
        return 3
    print(f"COMPLETE: {counts}.", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
