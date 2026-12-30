#!/usr/bin/env python3
"""List every unfinished Delta commit reservation in one workspace.

Read-only. See "Unfinished reservations" in
docs/runbooks/delta-coordinator-root-migration.md.

You supply two commands for your storage provider. Each gets one argument and
must exit nonzero when it fails or its result is incomplete:

  --list-command  prefix -> every key below it, all pages, one full key per line
  --read-command  key -> the object's bytes

Findings are JSON lines on stdout and the summary is on stderr. The script does
not read staged objects or judge who made a reservation.

Exit status: 0 only when every listed state is valid and has no reservation,
3 when every state is valid and at least one has a reservation, 2 when the
inventory is incomplete. Do not upgrade on any nonzero status.
"""

from __future__ import annotations

import argparse
import json
import re
import shlex
import subprocess
import sys

HYPHENATED = "[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
STATE_KEY = re.compile(rf"({HYPHENATED})\.json")
SHA256 = re.compile(r"[0-9a-f]{64}")
# The spellings that Rust's Uuid parser accepts.
UUID = re.compile(
    rf"[0-9a-f]{{32}}|(?:urn:uuid:)?{HYPHENATED}|\{{{HYPHENATED}\}}", re.ASCII | re.IGNORECASE
)
I64_MAX = 2**63 - 1
# MAX_PINNED_DELTA_VERSION + 1 in crates/arco-core/src/managed_delta_snapshot.rs.
MAX_DIGESTS = 16


class Unresolved(Exception):
    """The evidence is missing or cannot be trusted."""


def run(args: argparse.Namespace, name: str, argument: str) -> bytes:
    command = getattr(args, f"{name}_command")
    try:
        result = subprocess.run([*command, argument], stdout=subprocess.PIPE, check=False)
    except OSError as error:
        raise Unresolved(f"cannot run the {name} command: {error}") from error
    if result.returncode != 0:
        raise Unresolved(f"{name} command exited with status {result.returncode} for {argument}")
    return result.stdout


def unique_members(pairs: list[tuple[str, object]]) -> dict:
    members = dict(pairs)
    if len(members) != len(pairs):
        raise Unresolved("coordinator state has a duplicate JSON member name")
    return members


def reject_constant(name: str) -> None:
    raise ValueError(f"{name} is not JSON")


def parse_state(data: bytes) -> dict:
    try:
        state = json.loads(
            data.decode("utf-8"),
            object_pairs_hook=unique_members,
            parse_constant=reject_constant,
        )
        json.dumps(state, ensure_ascii=False).encode()  # Fails on an unpaired surrogate.
    except (ValueError, RecursionError) as error:
        raise Unresolved("coordinator state is not valid JSON") from error
    if not isinstance(state, dict):
        raise Unresolved("coordinator state is not a JSON object")
    return state


def integer(source: dict, name: str, minimum: int) -> int:
    value = source.get(name)
    # bool is a subclass of int, so compare the exact type.
    if type(value) is not int or not minimum <= value <= I64_MAX:
        raise Unresolved(f"{name} is missing or invalid")
    return value


def text(source: dict, name: str) -> str:
    value = source.get(name)
    if not isinstance(value, str) or not value:
        raise Unresolved(f"{name} is missing or invalid")
    return value


def check_optional_fields(state: dict, latest: int) -> None:
    """Checks the fields that states from older releases do not have."""
    for name in ("table_root", "inflight_request_fingerprint"):
        if state.get(name) is not None:
            text(state, name)
    digests = state.get("canonical_log_sha256", [])
    if (
        not isinstance(digests, list)
        or not all(isinstance(digest, str) and SHA256.fullmatch(digest) for digest in digests)
        or len(digests) > min(latest + 1 + (state["inflight"] is not None), MAX_DIGESTS)
    ):
        raise Unresolved("canonical_log_sha256 is invalid")
    batch = state.get("owner_append_batch")
    if batch is not None and not (
        isinstance(batch, dict)
        and isinstance(batch.get("event_ids"), list)
        and all(isinstance(item, str) and UUID.fullmatch(item) for item in batch["event_ids"])
        and isinstance(batch.get("log_sha256"), str)
        and SHA256.fullmatch(batch["log_sha256"])
    ):
        raise Unresolved("owner_append_batch is invalid")


def inspect(args: argparse.Namespace, prefix: str, key: str) -> dict | None:
    """Returns the reservation in one coordinator state, or None without one."""
    match = STATE_KEY.fullmatch(key.removeprefix(prefix)) if key.startswith(prefix) else None
    if match is None:
        raise Unresolved("key is not a coordinator state key below the workspace root")
    table_id = match[1]
    state = parse_state(run(args, "read", key))
    latest = integer(state, "latest_version", -1)
    if "inflight" not in state:
        raise Unresolved("inflight is missing")
    check_optional_fields(state, latest)
    inflight = state["inflight"]
    if inflight is None:
        return None
    if not isinstance(inflight, dict):
        raise Unresolved("inflight is not a JSON object")
    commit_id = text(inflight, "commit_id")
    staged_path = text(inflight, "staged_path")
    text(inflight, "staged_version")
    version = integer(inflight, "version", 0)
    if version != latest + 1:
        raise Unresolved("inflight.version does not follow latest_version")
    # Older states have no read_version.
    if (
        inflight.get("read_version") is not None
        and integer(inflight, "read_version", -1) != latest
    ):
        raise Unresolved("inflight.read_version differs from latest_version")
    started = integer(inflight, "started_at_ms", 0)
    expires = integer(inflight, "expires_at_ms", started)
    if not staged_path.startswith(
        (f"delta/staging/{table_id}/", f"delta/staging/owner-batches/{table_id}/")
    ):
        raise Unresolved("staged_path is outside the table's staging prefix")
    return {
        "table_id": table_id,
        "reserved_version": version,
        "staged_path": staged_path,
        "expires_at_ms": expires,
        # A hint for the reviewer only.
        "old_preview_path": staged_path == f"delta/staging/{table_id}/{commit_id}.json",
    }


def list_states(args: argparse.Namespace, prefix: str) -> list[str]:
    try:
        keys = run(args, "list", prefix).decode("utf-8").split("\n")
    except UnicodeDecodeError as error:
        raise Unresolved("listing is not UTF-8") from error
    if keys.pop() != "":
        raise Unresolved("listing does not end with a newline, so it may be cut off")
    if not keys:
        # A wrong workspace root lists nothing too.
        raise Unresolved("listing found no coordinator state, check the workspace root")
    distinct = len(set(keys))
    if distinct != len(keys):
        raise Unresolved(f"listing repeats keys: {len(keys)} lines, {distinct} distinct states")
    return keys


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--workspace-root", required=True, help="tenant=.../workspace=...")
    for name in ("list", "read"):
        parser.add_argument(f"--{name}-command", required=True, type=shlex.split)
    args = parser.parse_args(argv)

    prefix = f"{args.workspace_root.rstrip('/')}/delta/coordinator/"
    try:
        keys = list_states(args, prefix)
    except Unresolved as error:
        print(f"INCOMPLETE: {prefix}: {error}. Do not upgrade.", file=sys.stderr)
        return 2

    reservations = unresolved = 0
    for key in keys:
        try:
            reservation = inspect(args, prefix, key)
        except Unresolved as error:
            unresolved += 1
            print(json.dumps({"status": "unresolved", "key": key, "reason": str(error)}))
            continue
        if reservation is not None:
            reservations += 1
            print(json.dumps({"status": "reservation", **reservation}))

    counts = (
        f"{len(keys)} distinct states, {reservations} reservations, {unresolved} unresolved"
    )
    if unresolved:
        print(f"INCOMPLETE: {counts}. Do not upgrade.", file=sys.stderr)
        return 2
    if reservations:
        print(f"RESERVATIONS: {counts}. Do not upgrade without a reviewed plan.", file=sys.stderr)
        return 3
    print(f"COMPLETE: {counts}.", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
