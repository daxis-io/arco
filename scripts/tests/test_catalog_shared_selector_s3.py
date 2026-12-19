"""Regression tests for the hosted selector evidence verifier."""

from collections import Counter
from copy import deepcopy
import importlib.util
import json
from pathlib import Path
import unittest


SCRIPT = Path(__file__).resolve().parents[2] / ".github/scripts/catalog_shared_selector_s3.py"
SPEC = importlib.util.spec_from_file_location("selector_evidence", SCRIPT)
EVIDENCE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(EVIDENCE)


INITIAL = {"e_tag": "seed", "version": "v1"}
WINNER = {"e_tag": "winner", "version": "v2"}
RESELECTED = {"e_tag": "reselected", "version": "v3"}
CLAIM = "00000000-0000-0000-0000-000000000001"
OTHER_CLAIM = "00000000-0000-0000-0000-000000000002"


def checkpoint(key, phase, trace, parked=(), pid=42):
    return "boundary", {"key": key, "pid": pid, "phase": phase, "trace_puts": trace, "parked": list(parked)}


def put(key, body="candidate", expected=None, observed=INITIAL, status=200, pid=42):
    return "put", {"key": key, "pid": pid, "body_sha256": body, "expected": expected,
                   "observed": observed, "status": status, "if_match": expected is not None,
                   "create_only": expected is None}


def mutation(key, name, pid=42):
    catalog = EVIDENCE.catalog_prefix(key)
    return [put(catalog + path, pid=pid) for path in (
        f"transactions/{name}.json", f"segments/l0/{name}.arrow",
        f"indexes/{name}.idx", f"manifests/{name}.json",
    )]


def seed(key):
    scope = key.removesuffix(EVIDENCE.HEAD)
    return [checkpoint(key, "seed-start", 0), put(scope + "/manifests/format-capability-marker.json"),
            *mutation(key, "seed"), put(key, "seed"), checkpoint(key, "seeded", 6)]


def claim_key(key, nonce=CLAIM):
    return EVIDENCE.catalog_prefix(key) + f"synthetic-attachment/attempts/{nonce}.json"


def slot_key(key):
    return EVIDENCE.catalog_prefix(key) + f"synthetic-attachment/wal/1-{CLAIM}/00000000000000000001"


def receipt(name, sequence):
    return {"receipt_manifest": name, "receipt_sequence": sequence, "receipt_sha256": name,
            "matching_replay_puts": 0, "different_caller_puts": 0}


def journal(events):
    cursor, log = Counter(), []
    for kind, event in events:
        if kind == "boundary":
            row = event | {"wire_puts": cursor[event["pid"]]}
        elif kind == "put":
            statuses = event.get("responses", [event["status"]])
            row = event | {"attempts": [
                {"sequence": cursor[event["pid"]] + retry + 1, "retry": retry, "status": status}
                for retry, status in enumerate(statuses)
            ]}
            cursor[event["pid"]] += len(statuses)
        else:
            row = event
        log.append(f"selector-s3-{kind} " + json.dumps(row))
    return log


def phase(events, name):
    return next(i for i, (kind, row) in enumerate(events) if kind == "boundary" and row["phase"] == name)


def race(direct_first=False):
    order = "direct-first" if direct_first else "attachment-first"
    key = f"tenant=synthetic/workspace={order}" + EVIDENCE.HEAD

    def candidate(fmt, body, expected):
        return {"key": key, "format": fmt, "version": json.dumps(expected),
                "candidate_sha256": body, "outcome": None}

    direct = candidate(9, "stock", INITIAL)
    attach = candidate(10, "attachment", INITIAL)
    approved = candidate(10, "approved", WINNER)
    result = "accepted:" + json.dumps(WINNER)
    rejection = "rejected:" + json.dumps(WINNER)
    events = [*seed(key), put(claim_key(key), "attachment"), *mutation(key, "stock"),
              checkpoint(key, "prepared", 13, [direct, attach])]
    first, stale = (direct, attach) if direct_first else (attach, direct)
    events += [
        put(key, first["candidate_sha256"], INITIAL, WINNER), checkpoint(key, "winner-complete", 13),
        put(key, stale["candidate_sha256"], INITIAL, WINNER, 412), checkpoint(key, "stale-complete", 13),
    ]
    attempts = [first | {"outcome": result}, stale | {"outcome": rejection}]
    selected = WINNER
    if direct_first:
        selected = RESELECTED
        events += [put(claim_key(key, OTHER_CLAIM), "approved"), checkpoint(key, "revalidated", 14),
                   put(key, "approved", WINNER, selected), checkpoint(key, "reselected", 15),
                   checkpoint(key, "finished", 15)]
        attempts.append(approved | {"outcome": "accepted:" + json.dumps(selected)})
    else:
        events += [checkpoint(key, name, 13) for name in
                   ("warm-refused", "cold-refused", "epoch-refused", "claim-refused", "owner-start")]
        events += [*mutation(key, "owner"), put(slot_key(key)), checkpoint(key, "owner-appended", 18),
                   checkpoint(key, "finished", 18)]
    return {"order": order, "selector_key": key, "initial_sha256": "seed",
            "initial_version": json.dumps(INITIAL), "selected_version": json.dumps(selected),
            "selected_sha256": attempts[-1 if direct_first else 0]["candidate_sha256"],
            "observed_sequence": 2, "receipts": 2, "intents": 2,
            "mutations": [receipt("stock", 2)] if direct_first else [receipt("seed", 1), receipt("owner", 2)],
            "selector_attempts": attempts}, events


def verify_race(case, events):
    writes, boundaries = EVIDENCE.wire_journal(journal(events))
    order = case["order"]
    expected = [(9, 200), (10, 412), (10, 200)] if order == "direct-first" else [(10, 200), (9, 412)]
    return EVIDENCE.verify_race(case, order, writes, boundaries[case["selector_key"]], expected)


def restart():
    key = "tenant=synthetic/workspace=process-gap" + EVIDENCE.HEAD
    recovery = {"selector_key": key, "selected": WINNER, "selected_sha256": "attachment",
                "sequence": 2, "seed": receipt("seed", 1)}
    events = [
        *seed(key), put(claim_key(key), "attachment"), put(claim_key(key, OTHER_CLAIM), "other"),
        checkpoint(key, "process-prepared", 8), checkpoint(key, "attach-start", 0, pid=43),
        put(key, "attachment", INITIAL, WINNER, pid=43), checkpoint(key, "attach-complete", 1, pid=43),
        ("ack", {"nonce": CLAIM, "version": WINNER, "pid": 43, "cut": "after-attach-before-route"}),
        ("exit", {"phase": "attach", "code": 73, "pid": 43}),
    ]
    for pid, route in enumerate(("absent", "stale", "wrong", "verified"), 44):
        restored = route == "verified"
        count = 5 if restored else 0
        events += [checkpoint(key, "route-start", 0, pid=pid)]
        if restored:
            events += [*mutation(key, "owner", pid), put(slot_key(key), pid=pid)]
        events += [
            checkpoint(key, "route-complete", count, pid=pid), checkpoint(key, "route-finished", count, pid=pid),
            ("route", {"phase": route, "pid": pid, "read_sequence": 1, "wire_puts": count,
                       "boundary": {"puts": count, "attached_dispatches": int(restored), "direct_dispatches": 0},
                       "status": "acknowledged" if restored else "retryable_unavailable",
                       "mutation": receipt("owner", 2) if restored else None}),
            ("exit", {"phase": route, "code": 0, "pid": pid}),
        ]
    events.append(checkpoint(key, "process-complete", 8))
    return recovery, events


def verify_restart(recovery, events):
    log = journal(events)
    writes, boundaries = EVIDENCE.wire_journal(log)
    return EVIDENCE.verify_restart(log, writes, boundaries[recovery["selector_key"]], recovery)


class SelectorEvidenceTests(unittest.TestCase):
    def test_both_winner_orders_and_restart(self):
        for order in (False, True):
            verify_race(*race(order))
        verify_restart(*restart())

    def test_race_rejects_extra_non_selector_put_in_each_refusal_window(self):
        case, events = race()
        for name in ("stale-complete", "warm-refused", "cold-refused", "epoch-refused", "claim-refused"):
            index = phase(events, name)
            with self.subTest(phase=name), self.assertRaisesRegex(SystemExit, "PUT budget"):
                verify_race(case, [*events[:index], put("extra"), *events[index:]])

    def test_parked_write_retry_spends_an_extra_wire_attempt(self):
        case, events = race()
        index = phase(events, "stale-complete") - 1
        kind, parked = events[index]
        events[index] = kind, parked | {"responses": [503, 412]}
        with self.assertRaisesRegex(SystemExit, "winner-complete to stale-complete .*PUT budget"):
            verify_race(case, events)

    def test_race_rejects_selector_put_outside_the_windows(self):
        case, events = race()
        with self.assertRaisesRegex(SystemExit, "every selector PUT"):
            verify_race(case, [*events, events[phase(events, "stale-complete") - 1]])

    def test_race_rejects_missing_and_misordered_boundaries(self):
        case, events = race()
        warm = phase(events, "warm-refused")
        for changed in ([*events[:warm], *events[warm + 1:]],
                        [*events[:warm], events[warm + 1], events[warm], *events[warm + 2:]]):
            with self.subTest(events=len(changed)), self.assertRaisesRegex(SystemExit, "ordered race boundaries"):
                verify_race(case, changed)

    def test_race_rejects_wrong_parked_version(self):
        case, events = race()
        events[phase(events, "prepared")][1]["parked"][0]["version"] = "{}"
        with self.assertRaisesRegex(SystemExit, "both exact contenders parked"):
            verify_race(case, events)

    def test_both_orders_reject_wrong_seed_and_prepare_classes_or_counts(self):
        for direct_first in (False, True):
            case, events = race(direct_first)
            for name in ("seeded", "prepared"):
                index = phase(events, name)
                with self.subTest(direct_first=direct_first, phase=name):
                    with self.assertRaisesRegex(SystemExit, "PUT budget"):
                        verify_race(case, [*events[:index], put("extra"), *events[index:]])
                    changed = deepcopy(events)
                    changed[index - 1][1]["key"] = "other-scope/artifact.json"
                    with self.assertRaisesRegex(SystemExit, "PUT key classes"):
                        verify_race(case, changed)
                    changed = deepcopy(events)
                    changed[index - 1][1]["create_only"] = False
                    with self.assertRaisesRegex(SystemExit, "immutable create-only PUT"):
                        verify_race(case, changed)

    def test_direct_first_revalidation_requires_a_claim_and_matching_reselection(self):
        case, events = race(True)
        candidate = phase(events, "revalidated") - 1
        selection = phase(events, "reselected") - 1
        for index, field, value, error in [
            (candidate, "key", slot_key(case["selector_key"]), "PUT key classes"),
            (selection, "body_sha256", "other", "reselection publishes"),
            (selection, "expected", INITIAL, "attach revalidated winner"),
        ]:
            with self.subTest(field=field), self.assertRaisesRegex(SystemExit, error):
                changed = deepcopy(events)
                changed[index][1][field] = value
                verify_race(case, changed)

    def test_owner_append_rejects_wrong_slot_nonce_or_manifest(self):
        case, events = race()
        index = phase(events, "owner-appended") - 1
        events[index][1]["key"] = events[index][1]["key"].replace(CLAIM, OTHER_CLAIM)
        with self.assertRaisesRegex(SystemExit, "selected claim's slot"):
            verify_race(case, events)
        case, events = race()
        case["mutations"][-1]["receipt_manifest"] = "foreign"
        with self.assertRaisesRegex(SystemExit, "append manifest"):
            verify_race(case, events)

    def test_restart_rejects_bad_ack_and_claim_binding(self):
        for field, value, error in [
            ("nonce", OTHER_CLAIM, "acknowledged nonce"),
            ("version", INITIAL, "preserved selected authority"),
        ]:
            recovery, events = restart()
            ack = next(row for kind, row in events if kind == "ack")
            ack[field] = value
            with self.subTest(field=field), self.assertRaisesRegex(SystemExit, error):
                verify_restart(recovery, events)

    def test_restart_rejects_extra_attach_put_and_wrong_route_artifacts(self):
        recovery, events = restart()
        index = phase(events, "attach-complete")
        with self.assertRaisesRegex(SystemExit, "attach-start to attach-complete .*PUT budget"):
            verify_restart(recovery, [*events[:index], put("extra", pid=43), *events[index:]])
        slot = next(row for kind, row in events if kind == "put" and row["key"] == slot_key(recovery["selector_key"]))
        slot["key"] = claim_key(recovery["selector_key"])
        with self.assertRaisesRegex(SystemExit, "route-start to route-complete PUT key classes"):
            verify_restart(recovery, events)

    def test_restart_rejects_route_summary_count_that_disagrees_with_wire(self):
        recovery, events = restart()
        route = next(row for kind, row in events if kind == "route" and row["phase"] == "verified")
        route["wire_puts"] = route["boundary"]["puts"] = 4
        with self.assertRaisesRegex(SystemExit, "route admission and wire PUT budget"):
            verify_restart(recovery, events)

    def test_journal_rejects_gaps_and_invalid_dispositions(self):
        (line,) = journal([put("key")])
        for field, value, error in [
            ("sequence", 2, "contiguous"),
            ("status", 412, "disposition"),
        ]:
            record = json.loads(line.removeprefix("selector-s3-put "))
            record["attempts"][0][field] = value
            with self.subTest(field=field), self.assertRaisesRegex(SystemExit, error):
                EVIDENCE.wire_journal(["selector-s3-put " + json.dumps(record)])
        record["status"] = record["attempts"][0]["status"] = 500
        with self.assertRaisesRegex(SystemExit, "disposition"):
            EVIDENCE.wire_journal(["selector-s3-put " + json.dumps(record)])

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
