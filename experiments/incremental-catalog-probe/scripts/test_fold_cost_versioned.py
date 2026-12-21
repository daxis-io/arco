"""Regression tests for wire-to-version evidence reconciliation."""

from hashlib import sha256
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from fold_cost_versioned import VersionedFoldFixture, check_reopened_head, check_versions


class VersionEvidenceTests(TestCase):
    def test_reconciliation_requires_the_exact_applied_versions_and_current_read(self):
        key = "tenant=moraine/workspace=fold-index/head.json"
        trace = [
            dict(path=key, method="PUT", listing=False, storage_status=200, applied=True,
                 etag='"a"', version_id="v1", bytes=12, if_match=None, if_none_match="*"),
            dict(path=key, method="PUT", listing=False, storage_status=200, applied=True,
                 etag='"b"', version_id="v2", bytes=12, if_match='"a"', if_none_match=None),
            dict(path=key, method="GET", listing=False, storage_status=200, applied=False,
                 etag='"b"', version_id="v2"),
        ]
        versions = [
            dict(Key=key, ETag='"a"', VersionId="v1", Size=12, IsLatest=False),
            dict(Key=key, ETag='"b"', VersionId="v2", Size=12, IsLatest=True),
        ]
        check_versions(trace, versions)
        with self.assertRaises(AssertionError):
            check_versions(trace, versions[1:])
        with self.assertRaises(AssertionError):
            check_versions(trace, [*versions, versions[1]])
        with self.assertRaises(AssertionError):
            check_versions([*trace[:2], dict(trace[2], version_id="v1")], versions)

    def test_scoped_listing_is_recorded_separately_from_object_version_reads(self):
        fixture = VersionedFoldFixture()
        actor = SimpleNamespace(workspace="fold-index")
        row = dict(method="GET", path="/moraine-loopback")
        target = (
            "/moraine-loopback?list-type=2"
            "&prefix=tenant%3Dmoraine%2Fworkspace%3Dfold-index%2Fexperiments%2Findexed-journal-v3%2F"
        )
        with patch("fold_cost_versioned.HTTPConnection") as connection:
            response = connection.return_value.getresponse.return_value
            response.status = 200
            response.read.return_value = b"<ListBucketResult/>"
            response.getheader.return_value = None
            fixture.forward(actor, row, b"", target, {})
            check_versions([row], [])
            with self.assertRaises(AssertionError):
                fixture.forward(actor, row, b"", target.replace("fold-index", "fold-stock"), {})

    def test_reopened_full_head_must_match_the_applied_body_and_version(self):
        key = "tenant=moraine/workspace=fold-index/experiments/indexed-journal-v3/head.json"
        body = b"applied body"
        cas = dict(path=key, etag='"b"', version_id="v2", body_sha256=sha256(body).hexdigest())
        get = dict(path=key, method="GET", response=200, range=None)
        fixture = VersionedFoldFixture()
        actor = SimpleNamespace(workspace="fold-index", label="inline-fold-reopen")
        with patch("fold_cost_versioned.HTTPConnection") as connection:
            response = connection.return_value.getresponse.return_value
            response.status = 200
            response.read.return_value = body
            response.getheader.side_effect = {"ETag": '"b"', "x-amz-version-id": "v2"}.get
            fixture.forward(actor, get, b"", f"/moraine-loopback/{key}", {})
        check_reopened_head([get], cas)
        for field in ("etag", "version_id", "body_sha256"):
            with self.subTest(field=field), self.assertRaises(AssertionError):
                check_reopened_head([dict(get, **{field: "other"})], cas)
        with self.assertRaises(AssertionError):
            check_reopened_head([], cas)
