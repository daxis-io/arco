"""Offline launcher admission checks for the observer fixture."""

from contextlib import ExitStack
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "preview", Path(__file__).with_name("local_governed_delta_preview.py"),
)
preview = importlib.util.module_from_spec(spec)
spec.loader.exec_module(preview)
read_campaign_identity = preview.campaign_identity


class ObserverHandoffTest(unittest.TestCase):
    def setUp(self):
        contexts = ExitStack()
        self.addCleanup(contexts.close)
        root = Path(contexts.enter_context(tempfile.TemporaryDirectory()))
        self.receipt = root / "receipt.json"
        self.setup = root / "benchmark-setup.json"
        self.marker = root / "observer-admitted"
        self.nonce = "ab" * 16
        self.run = "cd" * 16
        self.campaign = {"nonce": self.nonce, "boot_id": "boot", "time_namespace": "time:[123]",
                         "clock": "CLOCK_MONOTONIC", "unit": "ns"}
        contexts.enter_context(patch.object(preview, "campaign_identity", return_value=self.campaign))
        contexts.enter_context(patch.object(preview.time, "clock_gettime_ns", return_value=400))
        files = [{"path": "orders-0.parquet", "byte_size": 5, "sha256": "file-sha"}]
        manifest = {"fixture": "fixture", "manifest_version": 1,
                    "delta": {"table_id": "delta-id", "version": 0}, "files": files}
        manifest_bytes = json.dumps(manifest).encode()
        self.packet = {"manifest.json": manifest_bytes}
        self.manifest_sha = preview.sha256(manifest_bytes).hexdigest()
        self.files_sha = preview.canonical_digest(files)
        table = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        workspace = f"preview-{self.run}"
        identity = {"tenant": "tenant1", "workspace": workspace, "table_id": table,
                    "delta_table_id": "delta-id", "delta_version": 0, "byte_size": 5,
                    "manifest_sha256": self.files_sha}
        identity["snapshot_id"] = preview.canonical_digest(identity)
        self.owner = {
            "fixture_profile": "benchmark-orders", "input_identity": identity, "manifest": files,
            "control_socket": str(root / "control.sock"),
            "fixture_pin": {"fixture": "fixture", "manifest_version": 1, "delta_table_id": "delta-id",
                            "delta_version": 0, "manifest_sha256": self.manifest_sha,
                            "files_sha256": self.files_sha},
            "benchmark_observer": {"schema_version": 1, "bucket": f"arco-preview-{self.run}",
                                   "prefix": f"tenant=tenant1/workspace={workspace}/tables/{table}/",
                                   "paths": ["orders-0.parquet"], "clock": "host-monotonic",
                                   "owner_request_id_header": "x-request-id",
                                   "journal": str(root / "arco-provider-attempts.jsonl")},
        }
        self.handoff = {"schema_version": 1, "campaign": self.campaign.copy(),
                        "fixture_run_id": self.run, "fixture_manifest_sha256": self.manifest_sha,
                        "fixture_files_sha256": self.files_sha, "seed": {"start_ns": 200, "end_ns": 300},
                        "reader_a": {"principal": "user_reader", "input_identity": identity}}

    def admit(self):
        raw = json.dumps(self.owner).encode()
        self.receipt.write_bytes(raw)
        self.handoff.setdefault("owner_receipt_sha256", preview.sha256(raw).hexdigest())
        self.setup.write_text(json.dumps(self.handoff))
        self.setup.chmod(0o600)
        preview.admit_observer(self.receipt, self.nonce, self.run, self.packet, 100)

    def test_valid_handoff_creates_private_activation_marker(self):
        self.admit()
        self.assertEqual(self.marker.stat().st_mode & 0o777, 0o600)

    def test_wrong_boot_namespace_or_clock_prevents_activation(self):
        for field in ("boot_id", "time_namespace", "clock", "unit", "nonce"):
            with self.subTest(field=field):
                self.handoff["campaign"] = dict(self.campaign, **{field: "wrong"})
                with self.assertRaisesRegex(RuntimeError, "host, campaign and receipt"):
                    self.admit()
                self.assertFalse(self.marker.exists())

    def test_runtime_campaign_identity_uses_procfs(self):
        with patch.object(preview.Path, "read_text", return_value="AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA\n") as boot:
            with patch.object(preview.os, "readlink", return_value="time:[234]") as namespace:
                identity = read_campaign_identity(self.nonce)
        self.assertEqual(identity["boot_id"], "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
        self.assertEqual(identity["time_namespace"], "time:[234]")
        boot.assert_called_once()
        namespace.assert_called_once_with("/proc/self/ns/time")

    def test_wrong_run_fixture_packet_or_receipt_prevents_activation(self):
        for field in ("fixture_run_id", "fixture_manifest_sha256", "fixture_files_sha256",
                      "owner_receipt_sha256"):
            with self.subTest(field=field):
                old = self.handoff.get(field)
                self.handoff[field] = "wrong"
                with self.assertRaisesRegex(RuntimeError, "does not bind"):
                    self.admit()
                self.assertFalse(self.marker.exists())
                self.handoff.pop("owner_receipt_sha256", None)
                if old is not None and field != "owner_receipt_sha256":
                    self.handoff[field] = old
        self.owner["benchmark_observer"]["bucket"] = "different-bucket"
        with self.assertRaisesRegex(RuntimeError, "launched fixture"):
            self.admit()
        self.assertFalse(self.marker.exists())

    def test_seed_interval_must_be_strict_and_inside_launch(self):
        for start, end in ((200, 200), (300, 200), (99, 200), (200, 400), (True, 300), (200.0, 300)):
            with self.subTest(start=start, end=end):
                self.handoff["seed"] = {"start_ns": start, "end_ns": end}
                with self.assertRaisesRegex(RuntimeError, "seed interval"):
                    self.admit()
                self.assertFalse(self.marker.exists())

    def test_malformed_origin_never_reaches_control_socket(self):
        with patch.object(preview.socket, "socket") as connection:
            for origin in ("http://localhost:9001", "http://127.0.0.1:09001",
                           "http://127.0.0.1:9001/x", "http://127.0.0.1:9001#f",
                           "http://user:secret@127.0.0.1:9001", "http://127.0.0.1:65536"):
                with self.subTest(origin=origin), self.assertRaisesRegex(ValueError, "canonical"):
                    preview.control(self.receipt, "observe", origin, 42)
            with self.assertRaisesRegex(ValueError, "recorder-pid"):
                preview.control(self.receipt, "observe", "http://127.0.0.1:9001")
            connection.assert_not_called()


if __name__ == "__main__":
    unittest.main()
