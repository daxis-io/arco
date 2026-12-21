import unittest
from types import SimpleNamespace

from catalog_paired_http import (
    CATALOG,
    HEAD,
    ROOT,
    VersionedFixture,
    family_attempt_deltas,
    family_attempts,
    reconcile,
)


class PairedHTTPTests(unittest.TestCase):
    def test_seed_snapshot_preserves_version_and_cas(self):
        fixture = VersionedFixture()
        actor = SimpleNamespace(label="seed")
        request = {
            "path": ROOT + HEAD,
            "method": "PUT",
            "if_match": None,
            "if_none_match": "*",
        }
        status, headers, _ = fixture.dispatch(actor, request, b"seed")
        self.assertEqual(status, 200)
        self.assertTrue(request["applied"])
        restored = VersionedFixture(fixture.snapshot())
        self.assertEqual(fixture.snapshot(), restored.snapshot())
        bad_cas = {**request, "if_match": '"other"', "if_none_match": None}
        self.assertEqual(restored.dispatch(actor, bad_cas, b"wrong")[0], 412)
        read = {**request, "method": "HEAD", "range": None}
        self.assertEqual(
            restored.dispatch(actor, read, b"")[1]["ETag"], headers["ETag"]
        )
        self.assertEqual(
            restored.dispatch(actor, read, b"")[1]["x-amz-version-id"],
            headers["x-amz-version-id"],
        )

    def test_reconciliation_requires_the_same_request_and_versioned_response(self):
        observer = [
            {"phase": "create"},
            {"dispatch": "HEAD", "object": HEAD},
            {"method": "HEAD", "status": 200, "retry": 0},
        ]
        actual = {
            "method": "HEAD",
            "path": ROOT + HEAD,
            "response": 200,
            "response_etag": '"etag"',
            "response_version": "version-0000",
        }
        self.assertEqual(
            reconcile(observer, [actual], ["create"]), {"create": [actual]}
        )
        for mismatch in ({"response_version": None}, {"path": ROOT + "other"}):
            with self.subTest(mismatch=mismatch), self.assertRaises(AssertionError):
                reconcile(observer, [{**actual, **mismatch}], ["create"])

    def test_family_deltas_keep_signed_changes_and_omit_matches(self):
        selected = f"{CATALOG}/indexes/seed.idx"
        other = f"{CATALOG}/indexes/other.idx"
        marker = "manifests/format-capability-marker.json"
        base = [
            {"path": ROOT + path, "method": method}
            for path, method in ((selected, "HEAD"), (other, "PUT"), (marker, "HEAD"))
        ]
        candidate = [*base[:2], {"path": ROOT + HEAD, "method": "GET"}]
        reference_counts = family_attempts(base, selected)
        candidate_counts = family_attempts(candidate, selected)
        self.assertEqual(reference_counts["selected-directory"], {"HEAD": 1})
        self.assertEqual(reference_counts["indexes"], {"PUT": 1})
        self.assertEqual(
            family_attempt_deltas(reference_counts, candidate_counts),
            {"head": {"GET": 1}, marker: {"HEAD": -1}},
        )
        self.assertEqual(family_attempt_deltas(reference_counts, reference_counts), {})
