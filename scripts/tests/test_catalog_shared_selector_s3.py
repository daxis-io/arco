"""Regression tests for the hosted selector evidence verifier."""

from copy import deepcopy
import importlib.util
import json
from pathlib import Path
import unittest


SCRIPT = Path(__file__).resolve().parents[2] / ".github/scripts/catalog_shared_selector_s3.py"
SPEC = importlib.util.spec_from_file_location("selector_evidence", SCRIPT)
EVIDENCE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(EVIDENCE)


class SelectorEvidenceTests(unittest.TestCase):
    def attachment_first(self):
        key = "tenant=synthetic/workspace=attachment-wins" + EVIDENCE.HEAD
        initial = {"e_tag": "seed", "version": "v1"}
        selected = {"e_tag": "attached", "version": "v2"}

        def checkpoint(phase, trace, parked=()):
            return "boundary", {
                "key": key, "pid": 42, "phase": phase, "trace_puts": trace, "parked": list(parked),
            }

        def put(path, body, expected=None, version=initial, status=200):
            return "put", {
                "key": path, "pid": 42, "body_sha256": body, "expected": expected,
                "observed": version, "status": status, "if_match": expected is not None,
                "create_only": expected is None,
            }

        def pending(fmt, body):
            return {"key": key, "format": fmt, "version": json.dumps(initial),
                    "candidate_sha256": body, "outcome": None}

        direct, attach = pending(9, "stock"), pending(10, "attachment")
        case = {
            "order": "attachment-first", "selector_key": key, "initial_sha256": "seed",
            "initial_version": json.dumps(initial), "selected_version": json.dumps(selected),
            "selected_sha256": "attachment", "observed_sequence": 2, "receipts": 2, "intents": 2,
            "mutations": [{"receipt_sha256": "receipt"}], "selector_attempts": [
                attach | {"outcome": "accepted:" + json.dumps(selected)},
                direct | {"outcome": "rejected:" + json.dumps(selected)},
            ],
        }
        events = [
            put(key, "seed"), checkpoint("seeded", 1),
            put("fixture-immutable", "candidate"), checkpoint("prepared", 4, [direct, attach]),
            put(key, "attachment", initial, selected), checkpoint("winner-complete", 4),
            put(key, "stock", initial, selected, 412), checkpoint("stale-complete", 4),
            checkpoint("warm-refused", 4), checkpoint("cold-refused", 4),
        ]
        return case, events

    def verify_attachment_first(self, case, events):
        cursor, log = 0, []
        for kind, event in events:
            if kind == "boundary":
                row = event | {"wire_puts": cursor}
            else:
                statuses = event.get("responses", [event["status"]])
                row = event | {"attempts": [
                    {"sequence": cursor + retry + 1, "retry": retry, "status": status}
                    for retry, status in enumerate(statuses)
                ]}
                cursor += len(statuses)
            log.append(f"selector-s3-{kind} " + json.dumps(row))
        writes, boundaries = EVIDENCE.wire_journal(log)
        return EVIDENCE.verify_race(case, "attachment-first", writes,
                                    boundaries[case["selector_key"]], [(10, 200), (9, 412)])

    def test_race_rejects_extra_non_selector_put_in_each_refusal_window(self):
        case, events = self.attachment_first()
        self.verify_attachment_first(case, events)
        for index in (7, 8, 9):
            with self.subTest(index=index), self.assertRaisesRegex(SystemExit, "PUT budget"):
                self.verify_attachment_first(case, [
                    *events[:index], events[2], *events[index:],
                ])

    def test_parked_write_retry_spends_an_extra_wire_attempt(self):
        case, events = self.attachment_first()
        kind, parked = events[6]
        events[6] = kind, parked | {"responses": [503, 412]}
        with self.assertRaisesRegex(SystemExit, "winner-complete to stale-complete PUT budget"):
            self.verify_attachment_first(case, events)

    def test_race_rejects_selector_put_outside_the_windows(self):
        case, events = self.attachment_first()
        with self.assertRaisesRegex(SystemExit, "every selector PUT"):
            self.verify_attachment_first(case, [*events, events[6]])

    def test_race_rejects_missing_and_misordered_boundaries(self):
        case, events = self.attachment_first()
        for changed in ([*events[:8], events[9]], [*events[:8], events[9], events[8]]):
            with self.subTest(events=len(changed)), self.assertRaisesRegex(SystemExit, "ordered race boundaries"):
                self.verify_attachment_first(case, changed)

    def test_race_rejects_wrong_parked_version(self):
        case, events = self.attachment_first()
        events = deepcopy(events)
        events[3][1]["parked"][0]["version"] = "{}"
        with self.assertRaisesRegex(SystemExit, "both exact contenders parked"):
            self.verify_attachment_first(case, events)

    def test_boundary_must_match_actual_wire_cursor(self):
        with self.assertRaisesRegex(SystemExit, "boundary at observed wire cursor"):
            EVIDENCE.wire_journal(['selector-s3-boundary {"pid":42,"wire_puts":1,"key":"head"}'])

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
