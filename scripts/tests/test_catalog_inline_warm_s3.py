"""Negative controls for the warm-client evidence replay."""

import unittest
from pathlib import Path
from unittest.mock import patch

from catalog_inline_warm_s3 import (
    FAMILIES,
    HEAD,
    MARKER,
    canonical_debt,
    check_replay,
    marker_heads,
    median_pair_delta_ms,
    publication_pipeline,
    request_counts,
)
from moraine_one_put_staging import build, source_build_id, verify_actor_build


def marker_response(status, retry=0):
    return [
        {"dispatch": "HEAD", "object": MARKER},
        {"method": "HEAD", "retry": retry, "status": status},
    ]


class EvidenceTests(unittest.TestCase):
    def test_actor_identity_binds_profile_and_publication_features(self):
        sources = {"actor.rs": "source-digest"}
        options = {"profile": "dev", "features": ["moraine-staging"]}
        parallel = {
            **options,
            "features": options["features"]
            + ["arco-catalog/experimental-parallel-publication"],
        }
        release = {**options, "profile": "release"}
        identities = [
            source_build_id("head", sources, value)
            for value in (options, parallel, release)
        ]
        self.assertEqual(len(set(identities)), 3)
        manifest = {
            "head": "head",
            "sources": sources,
            "build_options": options,
            "build_id": identities[0],
        }
        rows = [{"build_id": identities[0]}]
        verify_actor_build(rows, manifest)
        manifest["build_options"] = parallel
        with self.assertRaises(ValueError):
            verify_actor_build(rows, manifest)

    def test_invalid_publication_mode_is_rejected_before_build(self):
        with (
            patch.dict(
                "os.environ", {"ARCO_QUALIFICATION_PARALLEL_PUBLICATION": "fast"}
            ),
            patch("moraine_one_put_staging.capture") as capture,
            self.assertRaisesRegex(ValueError, "expected parallel publication mode"),
        ):
            build(Path("unused"), True)
        capture.assert_not_called()

    def test_publication_pipeline_accepts_serial_and_parallel_children(self):
        children, manifest, head, response = self.publication_events()
        tail = [manifest, response, head, response]
        serial = [row for child in children for row in (child, response)]
        self.assertEqual(publication_pipeline(serial + tail), 1)
        self.assertEqual(publication_pipeline(children + [response] * 3 + tail), 3)

    def test_publication_pipeline_rejects_early_manifest_head_or_missing_response(self):
        children, manifest, head, response = self.publication_events()
        for rows in (
            children + [manifest] + [response] * 4 + [head, response],
            children + [response] * 3 + [manifest, head, response, response],
            children + [response] * 3 + [manifest, response, head],
        ):
            with self.subTest(rows=rows), self.assertRaises(AssertionError):
                publication_pipeline(rows)

    @staticmethod
    def publication_events():
        prefix = "control/v1/domains/catalog/"
        children = [
            {"dispatch": "PUT", "object": prefix + path}
            for path in (
                "transactions/tx.json",
                "segments/l0/tx.arrow",
                "indexes/tx.idx",
            )
        ]
        return (
            children,
            {"dispatch": "PUT", "object": prefix + "manifests/manifest.json"},
            {"dispatch": "PUT", "object": HEAD},
            {"method": "PUT", "status": 200, "retry": 0},
        )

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

    def test_canonical_replay_requires_the_selected_layout_receipt_and_full_read_set(
        self,
    ):
        base = HEAD.removesuffix("head/current.json")

        def artifacts(revision):
            return [f"{base}{family}/{revision}.json" for family in FAMILIES]

        receipt = {"logicalSequence": 2, "requestDigest": "first-key-digest"}
        value = {
            "id": "catalog",
            "name": "first",
            "description": "description of first",
        }
        latest = [{"workspace_id": "canonical-root"}, 3, "second", "digest"]
        verified = {"second": {"receipts": [receipt]}, "revisions": [latest]}
        replay = {
            "status": "replayed",
            "value": value,
            "receipt": receipt,
            "selected_revision": latest,
            "slot_objects": 0,
        }
        writes = {
            "seed": artifacts("seed"),
            "second": artifacts("first") + artifacts("second"),
        }
        paths = [HEAD, f"{base}manifests/second.json"]
        paths.extend(
            path
            for paths in writes.values()
            for path in paths
            if "/manifests/" not in path
        )
        reads = [{"dispatch": "GET", "object": path} for path in paths]
        check_replay("canonical", replay, {"value": value}, verified, reads, writes)
        for changed, events in (
            ({"slot_objects": 4}, reads),
            (
                {"selected_revision": [{"workspace_id": "inline-root"}, *latest[1:]]},
                reads,
            ),
            ({"value": {**value, "description": "description of second"}}, reads),
            ({"receipt": {**receipt, "requestDigest": "other-key-digest"}}, reads),
            ({}, reads[:-1]),
            ({}, [*reads, {"dispatch": "PUT", "object": HEAD}]),
        ):
            with (
                self.subTest(changed=changed, attempts=len(events)),
                self.assertRaises(AssertionError),
            ):
                check_replay(
                    "canonical",
                    {**replay, **changed},
                    {"value": value},
                    verified,
                    events,
                    writes,
                )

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
