"""Regression tests for the hosted selector evidence verifier."""

from copy import deepcopy
import importlib.util
from pathlib import Path
import unittest


SCRIPT = Path(__file__).resolve().parents[2] / ".github/scripts/catalog_shared_selector_s3.py"
SPEC = importlib.util.spec_from_file_location("selector_evidence", SCRIPT)
EVIDENCE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(EVIDENCE)


class SelectorEvidenceTests(unittest.TestCase):
    def test_structured_rows_skip_the_stock_writer_text_log(self):
        log = [
            'catalog-shared-selector {"order":"direct-first"}',
            "catalog-shared-selector stale task puts_at_resume=13 additional_puts=0",
            'catalog-shared-selector {"order":"attachment-first"}',
        ]
        self.assertEqual(EVIDENCE.rows(log, "catalog-shared-selector"), [
            {"order": "direct-first"}, {"order": "attachment-first"},
        ])

    def test_inventory_binds_latest_and_stale_versions(self):
        scope = "selector-1-1/"
        key = "synthetic-tenant/direct-wins" + EVIDENCE.HEAD
        initial = {"e_tag": "initial", "version": "version-1"}
        winner = {"e_tag": "winner", "version": "version-2"}
        writes = [
            {"key": key, "status": 200, "observed": initial, "expected": None,
             "if_match": False, "create_only": True},
            {"key": key, "status": 200, "observed": winner, "expected": initial,
             "if_match": True, "create_only": False},
            {"key": key, "status": 412, "observed": winner, "expected": initial,
             "if_match": True, "create_only": False},
        ]
        inventory = {"Prefix": scope, "IsTruncated": False, "Versions": [
            {"Key": scope + key, "ETag": "initial", "VersionId": "version-1", "IsLatest": False},
            {"Key": scope + key, "ETag": "winner", "VersionId": "version-2", "IsLatest": True},
        ]}
        EVIDENCE.verify_inventory(inventory, scope, writes)
        for field, value in [("ETag", "changed"), ("VersionId", "changed"), ("IsLatest", False)]:
            with self.subTest(field=field), self.assertRaises(SystemExit):
                changed = deepcopy(inventory)
                changed["Versions"][1][field] = value
                EVIDENCE.verify_inventory(changed, scope, writes)
        writes[-1]["expected"] = winner
        with self.assertRaises(SystemExit):
            EVIDENCE.verify_inventory(inventory, scope, writes)

    def test_receipt_hashes_both_version_identifiers(self):
        version = {"e_tag": "private-etag", "version": "private-version"}
        result = EVIDENCE.public_version(version)
        self.assertEqual(set(result), {"etag_sha256", "version_id_sha256"})
        self.assertTrue(all(len(value) == 64 for value in result.values()))
        self.assertNotEqual(result, EVIDENCE.public_version(version | {"version": "other-version"}))
