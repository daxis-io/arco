"""Regression tests for wire-to-version evidence reconciliation."""

from unittest import TestCase

from fold_cost_versioned import check_versions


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
