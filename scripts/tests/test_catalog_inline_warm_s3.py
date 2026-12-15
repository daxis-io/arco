"""Negative controls for the warm-client evidence replay."""

import unittest
from pathlib import Path
from unittest.mock import patch

from catalog_inline_warm_s3 import (
    FAMILIES,
    HEAD,
    MARKER,
    canonical_debt,
    marker_heads,
    median_pair_delta_ms,
    request_counts,
)
from moraine_one_put_staging import build, source_build_id, verify_actor_build


def marker_response(status, retry=0):
    return [
        {"dispatch": "HEAD", "object": MARKER},
        {"method": "HEAD", "retry": retry, "status": status},
    ]


class EvidenceTests(unittest.TestCase):
    def test_invalid_build_profile_is_rejected_before_build_or_provider_work(self):
        with (
            patch.dict("os.environ", {"ARCO_QUALIFICATION_PROFILE": "custom"}),
            patch("moraine_one_put_staging.capture") as capture,
            self.assertRaisesRegex(ValueError, "expected dev or release"),
        ):
            build(Path("unused"), True)
        capture.assert_not_called()

    def test_actor_must_report_the_source_identity_compiled_into_its_executable(self):
        manifest = {"head": "pinned-head", "sources": {"actor.rs": "source-digest"}}
        expected = source_build_id(manifest["head"], manifest["sources"])
        manifest["build_id"] = expected
        verify_actor_build([{"build_id": expected}], manifest)
        for rows in ([], [{}], [{"build_id": "old-build"}], [{"build_id": None}]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                verify_actor_build(rows, manifest)
        manifest["sources"]["actor.rs"] = "changed-source"
        with self.assertRaises(ValueError):
            verify_actor_build([{"build_id": expected}], manifest)

    def test_marker_is_one_absent_check_with_retries_accounted(self):
        absent = marker_response(404)
        self.assertEqual(marker_heads(absent, True), 1)
        self.assertEqual(
            marker_heads(marker_response(503) + marker_response(404, 1), True), 2
        )
        self.assertEqual(marker_heads([], False), 0)
        for events, create in (
            ([], True),
            (absent, False),
            (absent + absent, True),
            (marker_response(200), True),
            (marker_response(403), True),
        ):
            with (
                self.subTest(events=events, create=create),
                self.assertRaises(AssertionError),
            ):
                marker_heads(events, create)

    def test_debt_requires_exact_displaced_writes_and_final_absence_checks(self):
        def paths(label):
            return [
                f"control/v1/domains/catalog/{family}/{label}" for family in FAMILIES
            ]

        first, second = paths("first"), paths("second")
        writes = {"seed": paths("seed"), "first": [], "second": first}
        acks = [{"deferred": first}, {"deferred": second}]
        self.assertEqual(
            canonical_debt("inline", writes, acks, second, set(second)), [4, 4]
        )
        with self.assertRaises(AssertionError):
            canonical_debt(
                "inline", {**writes, "second": second}, acks, second, set(second)
            )
        with self.assertRaises(AssertionError):
            canonical_debt("inline", writes, acks, second, set(second[:-1]))
        self.assertEqual(
            canonical_debt(
                "canonical",
                {**writes, "second": first + second},
                [acks[0], {"deferred": []}],
                [],
                set(),
            ),
            [4, 0],
        )

    def test_delta_pairs_blocks_before_taking_median(self):
        stock = [[0, 0, ms * 1_000_000] for ms in (10, 20, 90)]
        inline = [[0, 0, ms * 1_000_000] for ms in (1, 35, 70)]
        # Within-block deltas are 9, -15 and 20, unlike the median difference -15.
        self.assertEqual(median_pair_delta_ms(stock, inline), 9)

    def test_fixture_accounting_requires_matching_requests_and_applied_conditions(self):
        path = "control/v1/domains/catalog/transactions/sample"
        reads = [
            {
                "method": "GET",
                "object": path,
                "status": status,
                "applied": False,
                "if_match": False,
                "if_none_match": None,
                "range": "bytes=0-500",
            }
            for status in (503, 206, 206)
        ]
        cas = {
            "method": "PUT",
            "object": HEAD,
            "status": 200,
            "applied": True,
            "if_match": True,
            "if_none_match": None,
        }
        requests = [*reads, cas]
        dispatches = [
            {"dispatch": r["method"], "object": r["object"]} for r in requests
        ]
        counts = request_counts("second", dispatches, requests, requests)
        self.assertEqual(counts["GET transactions requested"], 3)
        self.assertEqual(counts["GET transactions served"], 2)
        self.assertEqual(counts["GET transactions repeats after first success"], 1)
        self.assertEqual(counts["PUT applied"], 1)
        self.assertEqual(counts["PUT If-Match"], 1)
        for changed in (
            {"status": 412},
            {"applied": False},
            {"if_match": False},
            {"object": path},
        ):
            with self.subTest(changed=changed), self.assertRaises(AssertionError):
                request_counts(
                    "second", dispatches, requests, [*reads, {**cas, **changed}]
                )


if __name__ == "__main__":
    unittest.main()
