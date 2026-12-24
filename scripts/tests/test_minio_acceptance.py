"""Harmless controls for ignored-case selection, execution, and evidence."""

import importlib.util
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().parents[1] / "storage-emulators" / "minio_acceptance.py"
SPEC = importlib.util.spec_from_file_location("minio_acceptance", SCRIPT)
acceptance = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(acceptance)


class MinioAcceptanceTest(unittest.TestCase):
    def test_discovery_includes_future_module_cases(self):
        names = acceptance.discover("case: test\nfuture::nested::case: test\n\n2 tests, 0 benchmarks\n")
        self.assertEqual(names, ["case", "future::nested::case"])
        self.assertEqual(acceptance.select(names, [("case", "fixture not available")]),
                         {"case": "fixture not available"})

    def test_discovery_selects_the_fixture_backed_and_generic_cases(self):
        skipped = (
            "datafusion_delta_read::external_datafusion_reads_pinned_delta_and_resumes_over_loopback_http",
            "local_governed_delta_preview::local_governed_delta_preview_benchmark_orders_minio",
            "local_governed_delta_preview::local_governed_delta_preview_minio",
            "event_streams::performance::event_stream_append_cost",
            "event_streams::production_event_stream_replays_legacy_logfood_minio",
            *acceptance.R2_GOVERNED_RANGE,
            acceptance.R2_ASYMMETRIC_VERSION,
            *acceptance.R2_CATALOG_LIFECYCLE,
        )
        runnable = (
            "packaged_logfood::packaged_logfood_put_output",
            "packaged_logfood::packaged_logfood_seed",
            "worker_pull_freezes_the_exact_managed_delta_snapshot_on_r2_profile_minio",
            "usage::production_usage_completion_owner_minio",
        )
        names = acceptance.discover("\n".join([
            *(f"{name}: test" for name in (*skipped, *runnable)),
            "",
            f"{len(skipped) + len(runnable)} tests, 0 benchmarks",
        ]))
        excluded = acceptance.select(names, acceptance.EXCLUSIONS)
        self.assertEqual(set(names) - excluded.keys(), set(runnable))

    def test_only_the_exact_retention_case_uses_the_dedicated_driver(self):
        binary = Path("test-binary")
        service = {"image": "pinned-minio"}
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with patch.object(acceptance, "run_retention") as retention, patch.object(acceptance, "run_s3_case") as s3:
                acceptance.run_case(binary, acceptance.R2_RETENTION, directory / "retention", service)
                similarly_named = acceptance.R2_RETENTION + "_other"
                acceptance.run_case(binary, similarly_named, directory / "generic", service)
                retention.assert_called_once_with(binary, directory / "retention", service)
                s3.assert_called_once_with(binary, similarly_named, directory / "generic", service)

    def test_discovery_rejects_zero_duplicates_and_incomplete_listing(self):
        for listing in ("0 tests, 0 benchmarks", "case: test\ncase: test\n2 tests, 0 benchmarks",
                        "case: test\n2 tests, 0 benchmarks", "case: benchmark\n1 test, 0 benchmarks"):
            with self.subTest(listing=listing), self.assertRaises(ValueError):
                acceptance.discover(listing)

    def test_exclusions_reject_unknown_partial_duplicate_and_blank_entries(self):
        for exclusions in ([("future", "reason")], [("future::*", "reason")],
                           [("future::case", "reason"), ("future::case", "same case")],
                           [("future::case", " ")], [("future::case", "reason"), ("case", "reason")]):
            with self.subTest(exclusions=exclusions), self.assertRaises(ValueError):
                acceptance.select(["case", "future::case"], exclusions)

    def test_execution_rejects_zero_wrong_case_and_duplicates(self):
        passed = "\nrunning 1 test\ntest future::case ... ok\n\n"
        result = "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 5 filtered out; finished in 0.00s\n"
        acceptance.verify_execution("future::case", passed + result)
        for output in ("running 0 tests\n", passed.replace("future::case", "other") + result,
                       passed + passed + result, passed + result.replace("1 passed", "0 passed")):
            with self.subTest(output=output), self.assertRaises(ValueError):
                acceptance.verify_execution("future::case", output)

    def test_evidence_rejects_missing_empty_and_empty_json(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            v0, v1 = acceptance.DELTA_DECODE
            (directory / v0).write_text('{"delta_version": 0}')
            with self.assertRaisesRegex(ValueError, v1):
                acceptance.verify_evidence(directory, acceptance.DELTA_DECODE)
            for empty in ("", "{}", "null"):
                (directory / v1).write_text(empty)
                with self.subTest(empty=empty), self.assertRaisesRegex(ValueError, v1):
                    acceptance.verify_evidence(directory, acceptance.DELTA_DECODE)
            (directory / v1).write_text('{"delta_version": 1}')
            acceptance.verify_evidence(directory, acceptance.DELTA_DECODE)

    def test_seed_rejects_a_reused_store_before_provisioning(self):
        with patch.object(acceptance, "run", return_value="[timestamp] 0B arco-acceptance/\n") as command:
            with self.assertRaisesRegex(ValueError, "not empty"):
                acceptance.seed_buckets("container")
            command.assert_called_once()

    def test_seed_only_provisions_after_signed_empty_listing(self):
        not_ready = subprocess.CalledProcessError(1, "mc ls")
        with patch.object(acceptance, "run", side_effect=[not_ready, "", ""]) as command:
            with patch.object(acceptance.time, "sleep"):
                acceptance.seed_buckets("container")
        self.assertEqual(command.call_count, 3)
        self.assertEqual(command.call_args.args[-4:],
                         ("mc", "mb", "emulator/arco-acceptance", "emulator/arco-acceptance-analytics"))


if __name__ == "__main__":
    unittest.main()
