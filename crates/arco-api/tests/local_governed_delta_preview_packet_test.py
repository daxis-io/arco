"""Verify the Arco launcher admission against a retained Turntable benchmark packet."""

import importlib.util
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest


spec = importlib.util.spec_from_file_location(
    "preview", Path(__file__).with_name("local_governed_delta_preview.py"),
)
preview = importlib.util.module_from_spec(spec)
spec.loader.exec_module(preview)


class BenchmarkPacketTest(unittest.TestCase):
    def test_actor_flags_are_fixture_specific(self):
        self.assertEqual(preview.fixture_actor(None, None), (preview.TEST, {}))
        self.assertEqual(preview.fixture_actor(self.packet / "delta", None),
                         (preview.TEST, {"ARCO_PREVIEW_ORDERS": "1"}))
        self.assertEqual(preview.fixture_actor(None, self.packet), (preview.BENCHMARK_TEST, {}))
        with self.assertRaisesRegex(ValueError, "mutually exclusive"):
            preview.fixture_actor(self.packet / "delta", self.packet)

    def test_reviewed_packet(self):
        members = preview.benchmark_packet_members(self.packet)
        log, data = preview.ORDERS_FILES
        self.assertEqual({name: len(blob) for name, blob in members.items()},
                         {"manifest.json": 4758, log: 888, data: 1461653})
        manifest = json.loads(members["manifest.json"])
        self.assertEqual(manifest["parquet"]["row_count"], 32768)
        self.assertEqual([group["row_count"] for group in manifest["parquet"]["row_groups"]],
                         [8192] * 4)
        self.assertEqual(manifest["native_expected"]["rows"], [
            {"day": "2026-01-01", "total_cents": "1638400", "order_count": 4096},
            {"day": "2026-01-02", "total_cents": "819200", "order_count": 4096},
        ])

    def test_same_size_tampering(self):
        paths = ["manifest.json", *(f"delta/{name}" for name in preview.ORDERS_FILES)]
        with tempfile.TemporaryDirectory() as temp:
            packet = shutil.copytree(self.packet, Path(temp) / "packet")
            for name in paths:
                with self.subTest(path=name):
                    member = packet / name
                    original = member.read_bytes()
                    member.write_bytes(bytes([original[0] ^ 1]) + original[1:])
                    with self.assertRaisesRegex(ValueError, "pin mismatch"):
                        preview.benchmark_packet_members(packet)
                    member.write_bytes(original)

    def test_rejects_extra_log_version(self):
        with tempfile.TemporaryDirectory() as temp:
            packet = shutil.copytree(self.packet, Path(temp) / "packet")
            (packet / "delta/_delta_log/00000000000000000001.json").touch()
            with self.assertRaisesRegex(ValueError, "inventory mismatch"):
                preview.benchmark_packet_members(packet)


if __name__ == "__main__":
    BenchmarkPacketTest.packet = Path(sys.argv.pop(1))
    unittest.main()
