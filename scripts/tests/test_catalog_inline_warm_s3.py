"""Negative controls for the warm-client evidence replay."""

import unittest

from catalog_inline_warm_s3 import (
    FAMILIES,
    MARKER,
    canonical_debt,
    marker_heads,
    median_pair_delta_ms,
)


def marker_response(status, retry=0):
    return [
        {"dispatch": "HEAD", "object": MARKER},
        {"method": "HEAD", "retry": retry, "status": status},
    ]


class EvidenceTests(unittest.TestCase):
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


if __name__ == "__main__":
    unittest.main()
