import unittest
from types import SimpleNamespace

from catalog_paired_http import HEAD, ROOT, VersionedFixture, reconcile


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
