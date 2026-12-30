"""Runs find_preview_reservations.py against mocked storage commands."""

from __future__ import annotations

import json
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "find_preview_reservations.py"
ROOT = "tenant=t/workspace=w"
TABLE = "0190f5d4-6a2b-7c3d-8e4f-0123456789ab"
OTHER = "0190f5d4-6a2b-7c3d-8e4f-0123456789ac"
KEY = "0190f5d4-6a2b-7c3d-8e4f-00000000000a"
STAGED = f"delta/staging/{TABLE}/{KEY}.json"
TOKEN = {"e_tag": '"abc"', "version": "7"}

# argv: mode, storage directory, key. A mode can fail the way a real tool does.
MOCK = """
import json, pathlib, sys
mode, base, key = sys.argv[1:]
base = pathlib.Path(base)
if mode == "list-fails":
    print(key + "partial.json")
    sys.exit(1)
if mode == "list-cut":
    sys.stdout.write(key + "part")
elif mode == "list":
    for path in sorted((base / key).glob("*")):
        print(path.relative_to(base))
elif mode == "read":
    sys.stdout.buffer.write((base / key).read_bytes())
elif mode == "version":
    print((base / (key + "#version")).read_text())
"""


def envelope(**changes) -> dict:
    info = {
        "version": 1,
        "timestamp": 1,
        "file_name": "00000000000000000001.json",
        "file_size": 42,
        "file_modification_timestamp": 1,
    }
    return {"commitInfo": info, "tableUri": "gs://bucket/orders", **changes}


def state(**inflight_changes) -> dict:
    inflight = {
        "commit_id": KEY,
        "read_version": 0,
        "version": 1,
        "staged_path": STAGED,
        "staged_version": json.dumps(TOKEN),
        "started_at_ms": 1,
        "expires_at_ms": 2,
    }
    inflight.update(inflight_changes)
    inflight = {name: value for name, value in inflight.items() if value is not None}
    return {"table_root": "orders", "latest_version": 0, "inflight": inflight}


class FindPreviewReservationsTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.mock = self.base / "mock.py"
        self.mock.write_text(MOCK)
        self.put_state({"latest_version": 3, "inflight": None}, OTHER)

    def put(self, key: str, value) -> None:
        path = self.base / ROOT / key
        path.parent.mkdir(parents=True, exist_ok=True)
        if not isinstance(value, bytes):
            value = json.dumps(value).encode() + b"\n"
        path.write_bytes(value)

    def put_state(self, value, table: str = TABLE) -> None:
        self.put(f"delta/coordinator/{table}.json", value)

    def put_staged(self, value, path: str = STAGED, token=TOKEN) -> None:
        self.put(path, value)
        self.put(f"{path}#version", token)

    def scan(self, status: int, summary: str, *, listing: str = "list") -> list[dict]:
        command = [sys.executable, str(SCRIPT), "--workspace-root", ROOT]
        for name, mode in (("list", listing), ("read", "read"), ("version", "version")):
            mock = shlex.join([sys.executable, str(self.mock), mode, str(self.base)])
            command += [f"--{name}-command", mock]
        result = subprocess.run(command, capture_output=True, text=True, check=False)
        last = result.stderr.strip().splitlines()[-1]
        self.assertEqual(result.returncode, status, result.stderr)
        self.assertTrue(last.startswith(summary), last)
        return [json.loads(line) for line in result.stdout.splitlines()]

    def assert_unresolved(self, reason: str) -> None:
        findings = self.scan(2, "INCOMPLETE")
        self.assertEqual([finding["status"] for finding in findings], ["unresolved"])
        self.assertIn(TABLE, findings[0]["key"])
        self.assertIn(reason, findings[0]["reason"])

    def test_no_reservation_is_a_complete_empty_result(self) -> None:
        self.assertEqual(self.scan(0, "COMPLETE"), [])

    def test_preview_reservation_is_a_candidate(self) -> None:
        self.put_state(state())
        self.put_staged(envelope())
        findings = self.scan(3, "CANDIDATES")
        self.assertEqual([finding["status"] for finding in findings], ["candidate"])
        self.assertEqual(findings[0]["inflight"]["commit_id"], KEY)

    def test_valid_native_payload_is_unrelated(self) -> None:
        self.put_state(state())
        self.put_staged(b'{"commitInfo":{"timestamp":1}}\n{"add":{"path":"a"}}\n')
        self.assertEqual(self.scan(0, "COMPLETE"), [])

    def test_listing_failure(self) -> None:
        self.scan(2, "INCOMPLETE", listing="list-fails")

    def test_listing_cut_off(self) -> None:
        self.scan(2, "INCOMPLETE", listing="list-cut")

    def test_listing_without_any_state(self) -> None:
        (self.base / ROOT / f"delta/coordinator/{OTHER}.json").unlink()
        self.scan(2, "INCOMPLETE")

    def test_coordinator_read_failure(self) -> None:
        # A directory lists like a key but cannot be read.
        (self.base / ROOT / f"delta/coordinator/{TABLE}.json").mkdir()
        self.assert_unresolved("read command exited with status")

    def test_malformed_state(self) -> None:
        self.put_state(b'{"latest_version": 0, "inflight"')
        self.assert_unresolved("coordinator state is not valid JSON")

    def test_state_without_inflight_field(self) -> None:
        self.put_state({"latest_version": 0})
        self.assert_unresolved("inflight is missing")

    def test_reservation_without_staged_path(self) -> None:
        self.put_state(state(staged_path=None))
        self.assert_unresolved("staged_path is missing")

    def test_missing_staged_object(self) -> None:
        self.put_state(state())
        self.assert_unresolved("read command exited with status")

    def test_malformed_staged_object(self) -> None:
        self.put_state(state())
        self.put_staged(b'{"tableUri": ')
        self.assert_unresolved("staged object line is not valid JSON")

    def test_empty_staged_object(self) -> None:
        self.put_state(state())
        self.put_staged(b"")
        self.assert_unresolved("staged object is empty")

    def test_replaced_staged_object(self) -> None:
        self.put_state(state())
        self.put_staged(envelope(), token={"e_tag": '"abc"', "version": "8"})
        self.assert_unresolved("staged object version differs")

    def test_live_reservation(self) -> None:
        self.put_state(state(expires_at_ms=2**53))
        self.put_staged(envelope())
        self.assert_unresolved("still live")

    def test_native_payload_with_table_uri_is_not_called_a_candidate(self) -> None:
        path = f"delta/staging/{TABLE}/01ARZ3NDEKTSV4RRFFQ69G5FAV.json"
        self.put_state(state(staged_path=path))
        self.put_staged(envelope(), path)
        self.assert_unresolved("not the preview route's envelope")

    def test_one_unresolved_table_outranks_a_candidate(self) -> None:
        self.put_state(state())
        self.put_staged(envelope())
        self.put_state(b"[]", OTHER)
        findings = self.scan(2, "INCOMPLETE")
        self.assertEqual({f["status"] for f in findings}, {"candidate", "unresolved"})


if __name__ == "__main__":
    unittest.main()
