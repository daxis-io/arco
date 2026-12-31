"""Runs find_unfinished_delta_reservations.py against mocked storage commands."""

from __future__ import annotations

import json
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "find_unfinished_delta_reservations.py"
ROOT = "tenant=t/workspace=w"
TABLE = "0190f5d4-6a2b-7c3d-8e4f-0123456789ab"
OTHER = "0190f5d4-6a2b-7c3d-8e4f-0123456789ac"
KEY = "0190f5d4-6a2b-7c3d-8e4f-00000000000a"
PREVIEW_PATH = f"delta/staging/{TABLE}/{KEY}.json"
NATIVE_PATH = f"delta/staging/{TABLE}/01ARZ3NDEKTSV4RRFFQ69G5FAV.json"
OWNER_PATH = f"delta/staging/owner-batches/{TABLE}/{KEY}.json"
BATCH = {"event_ids": [KEY], "log_sha256": "b" * 64}
ABSENT = object()

# argv: mode, storage directory, key. A mode can fail the way a real tool does.
MOCK = """
import pathlib, sys
mode, base, key = sys.argv[1:]
base = pathlib.Path(base)
if mode == "list-cut":
    sys.stdout.write(key + "part")
elif mode == "read":
    sys.stdout.buffer.write((base / key).read_bytes())
else:
    for path in sorted((base / key).glob("*")):
        print(path.relative_to(base))
        if mode == "list-repeats":
            print(path.relative_to(base))
    if mode == "list-fails":
        sys.exit(1)
"""


def changed(source: dict, changes: dict) -> dict:
    merged = {**source, **changes}
    return {name: value for name, value in merged.items() if value is not ABSENT}


def state(**changes) -> dict:
    return changed({"table_root": "orders", "latest_version": 0, "inflight": None}, changes)


def reserved(**changes) -> dict:
    inflight = {
        "commit_id": KEY,
        "read_version": 0,
        "version": 1,
        "staged_path": PREVIEW_PATH,
        "staged_version": "7",
        "started_at_ms": 1,
        "expires_at_ms": 2,
    }
    return state(inflight=changed(inflight, changes))


class FindUnfinishedDeltaReservationsTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.mock = self.base / "mock.py"
        self.mock.write_text(MOCK)
        self.put_state(state(latest_version=3), OTHER)

    def state_file(self, table: str = TABLE) -> Path:
        return self.base / ROOT / f"delta/coordinator/{table}.json"

    def put_state(self, value, table: str = TABLE) -> None:
        path = self.state_file(table)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(value if isinstance(value, bytes) else json.dumps(value).encode())

    def scan(
        self, status: int, summary: str, *, listing: str = "list", root: str = ROOT
    ) -> list[dict]:
        command = [sys.executable, str(SCRIPT), "--workspace-root", root]
        for name, mode in (("list", listing), ("read", "read")):
            mock = shlex.join([sys.executable, str(self.mock), mode, str(self.base)])
            command += [f"--{name}-command", mock]
        result = subprocess.run(command, capture_output=True, text=True, check=False)
        last = result.stderr.strip().splitlines()[-1]
        self.assertEqual(result.returncode, status, result.stdout + result.stderr)
        self.assertIn(summary, last)
        return [json.loads(line) for line in result.stdout.splitlines()]

    def assert_unresolved(self, value, reason: str) -> None:
        self.put_state(value)
        findings = self.scan(2, "INCOMPLETE: 2 distinct states")
        self.assertEqual([finding["status"] for finding in findings], ["unresolved"])
        self.assertIn(TABLE, findings[0]["key"])
        self.assertIn(reason, findings[0]["reason"])

    def assert_reservation(self, value, staged_path: str, *, hint: bool) -> None:
        self.put_state(value)
        self.assertEqual(
            self.scan(3, "RESERVATIONS: 2 distinct states, 1 reservations, 0 unresolved"),
            [
                {
                    "status": "reservation",
                    "table_id": TABLE,
                    "reserved_version": 1,
                    "staged_path": staged_path,
                    "expires_at_ms": value["inflight"]["expires_at_ms"],
                    "old_preview_path": hint,
                }
            ],
        )

    def test_no_reservation(self) -> None:
        self.put_state(state(canonical_log_sha256=["a" * 64]))
        self.assertEqual(self.scan(0, "COMPLETE: 2 distinct states"), [])

    def test_older_state_without_optional_fields(self) -> None:
        self.put_state({"latest_version": -1, "inflight": None})
        self.assertEqual(self.scan(0, "COMPLETE: 2 distinct states"), [])

    def test_preview_reservation(self) -> None:
        self.assert_reservation(reserved(), PREVIEW_PATH, hint=True)

    def test_native_reservation(self) -> None:
        self.assert_reservation(reserved(staged_path=NATIVE_PATH), NATIVE_PATH, hint=False)

    def test_owner_batch_reservation(self) -> None:
        value = {**reserved(staged_path=OWNER_PATH), "owner_append_batch": BATCH}
        self.assert_reservation(value, OWNER_PATH, hint=False)

    def test_owner_batch_uuid_spellings(self) -> None:
        for event_id in (KEY.upper(), KEY.replace("-", ""), f"{{{KEY}}}", f"urn:uuid:{KEY}"):
            with self.subTest(event_id):
                self.put_state(state(owner_append_batch={**BATCH, "event_ids": [event_id]}))
                self.assertEqual(self.scan(0, "COMPLETE"), [])

    def test_digest_limit(self) -> None:
        digests = ["a" * 64] * 17
        self.put_state(state(latest_version=20, canonical_log_sha256=digests[:16]))
        self.assertEqual(self.scan(0, "COMPLETE"), [])
        self.assert_unresolved(
            state(latest_version=20, canonical_log_sha256=digests), "canonical_log_sha256"
        )
        # The reservation of version 15 owns the last digest that can exist.
        for latest in (14, 15):
            value = reserved(version=latest + 1, read_version=latest)
            value.update(latest_version=latest, canonical_log_sha256=digests[:16])
            with self.subTest(latest=latest):
                self.put_state(value)
                self.assertEqual(len(self.scan(3, "RESERVATIONS")), 1)
                value["canonical_log_sha256"] = digests
                self.assert_unresolved(value, "canonical_log_sha256")

    def test_live_reservation(self) -> None:
        self.assert_reservation(reserved(expires_at_ms=2**53), PREVIEW_PATH, hint=True)

    def test_older_reservation_without_read_version(self) -> None:
        self.assert_reservation(reserved(read_version=ABSENT), PREVIEW_PATH, hint=True)

    def test_listing_failure(self) -> None:
        self.assertEqual(self.scan(2, "list command exited", listing="list-fails"), [])

    def test_listing_cut_off(self) -> None:
        self.assertEqual(self.scan(2, "may be cut off", listing="list-cut"), [])

    def test_listing_with_repeated_keys(self) -> None:
        summary = "2 lines, 1 distinct states"
        self.assertEqual(self.scan(2, summary, listing="list-repeats"), [])

    def test_wrong_or_empty_workspace_root(self) -> None:
        self.assertEqual(self.scan(2, "found no coordinator state", root="tenant=x"), [])

    def test_unexpected_key(self) -> None:
        self.state_file("notes").write_text("{}")
        findings = self.scan(2, "INCOMPLETE")
        self.assertIn("not a coordinator state key", findings[0]["reason"])

    def test_state_read_failure(self) -> None:
        # A directory lists like a key but cannot be read.
        self.state_file().mkdir()
        findings = self.scan(2, "INCOMPLETE: 2 distinct states")
        self.assertIn("read command exited", findings[0]["reason"])

    def test_malformed_state(self) -> None:
        nested = b'{"latest_version":0,"inflight":null,"x":' + b"[" * 200_000
        for value in (b'{"latest_version": 0, "inflight"', b"", b"\xff", b'{"x":NaN}', b'{"x":"\\ud800"}', nested):
            with self.subTest(value[:40]):
                self.assert_unresolved(value, "not valid JSON")
        self.assert_unresolved(b"[]", "not a JSON object")

    def test_duplicate_member_names(self) -> None:
        inflight = json.dumps(reserved()["inflight"]).encode()
        for value in (
            b'{"latest_version":0,"inflight":' + inflight + b',"inflight":null}',
            b'{"latest_version":0,"inflight":{"version":1,"version":1}}',
        ):
            with self.subTest(value[:60]):
                self.assert_unresolved(value, "duplicate JSON member name")

    def test_invalid_state_fields(self) -> None:
        for name, value in (
            ("latest_version", ABSENT),
            ("latest_version", -2),
            ("latest_version", True),
            ("latest_version", 1.0),
            ("latest_version", 2**63),
            ("inflight", ABSENT),
            ("inflight", []),
            ("inflight", False),
            ("table_root", []),
            ("canonical_log_sha256", None),
            ("canonical_log_sha256", ["x"]),
            ("canonical_log_sha256", ["a" * 64] * 2),
            ("owner_append_batch", []),
            ("owner_append_batch", {**BATCH, "event_ids": ["not-a-uuid"]}),
            ("owner_append_batch", {**BATCH, "event_ids": [f"{{{KEY.replace('-', '')}}}"]}),
            ("owner_append_batch", {**BATCH, "log_sha256": "b" * 63}),
            ("inflight_request_fingerprint", 1),
        ):
            with self.subTest(name=name, value=value):
                self.assert_unresolved(state(**{name: value}), name)

    def test_invalid_reservation_fields(self) -> None:
        self.assert_unresolved(reserved(read_version=[], started_at_ms=False), "read_version")
        for name, value in (
            ("commit_id", ABSENT),
            ("read_version", []),
            ("read_version", 5),
            ("version", 2),
            ("version", True),
            ("staged_path", ABSENT),
            ("staged_path", f"delta/staging/{OTHER}/{KEY}.json"),
            ("staged_version", None),
            ("started_at_ms", False),
            ("expires_at_ms", ABSENT),
            ("expires_at_ms", 0),
        ):
            with self.subTest(name=name, value=value):
                self.assert_unresolved(reserved(**{name: value}), name)

    def test_one_unresolved_state_outranks_a_reservation(self) -> None:
        self.put_state(reserved())
        self.put_state(b"[]", OTHER)
        findings = self.scan(2, "2 distinct states, 1 reservations, 1 unresolved")
        self.assertEqual([f["status"] for f in findings], ["reservation", "unresolved"])


if __name__ == "__main__":
    unittest.main()
