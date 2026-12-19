"""Bind emulator wire attempts to the complete version inventory and export receipts."""

from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import sys


HEAD = "/control/v1/domains/catalog/head/current.json"


def require(condition, check):
    if not condition:
        raise SystemExit(f"shared selector evidence check failed: {check}")


def load(path):
    return json.loads(path.read_text())


def rows(log, label):
    prefix = label + " "
    return [json.loads(line[len(prefix):]) for line in log if line.startswith(prefix + "{")]


def exact(version):
    etag, version_id = version["e_tag"], version["version"]
    require(isinstance(etag, str) and etag and isinstance(version_id, str)
            and version_id not in ("", "null"), "ETag and VersionId")
    return etag, version_id


def public_version(version):
    if version is None:
        return None
    etag, version_id = exact(version)
    return {"etag_sha256": sha256(etag.encode()).hexdigest(),
            "version_id_sha256": sha256(version_id.encode()).hexdigest()}


def verify_inventory(inventory, scope, writes):
    require(inventory["Prefix"] == scope and inventory["IsTruncated"] is False
            and not inventory.get("NextKeyMarker") and not inventory.get("NextVersionIdMarker")
            and not inventory.get("DeleteMarkers"), "bounded inventory with zero delete markers")
    observed = Counter()
    latest = {}
    for row in inventory["Versions"]:
        require(row["Key"].startswith(scope), "inventory key scope")
        key = row["Key"][len(scope):]
        version = row["ETag"], row["VersionId"]
        observed[(key, version)] += 1
        if row["IsLatest"]:
            require(key not in latest, "one current version for each key")
            latest[key] = version

    expected = Counter()
    current = {}
    for row in writes:
        key, version = row["key"], exact(row["observed"])
        require(row["if_match"] != row["create_only"], "conditional request")
        if row["if_match"]:
            matched = exact(row["expected"]) == current[key]
            require(key.endswith(HEAD) and matched == (row["status"] == 200),
                    "selector CAS matched only the current version")
        else:
            require(row["expected"] is None, "create-only request")
        if row["status"] == 200:
            require(row["if_match"] or key not in current, "immutable version creation")
            current[key] = version
            expected[(key, version)] += 1
        else:
            require(row["status"] == 412 and row["if_match"] and version == current[key]
                    and exact(row["expected"])[0] != version[0],
                    "stale selector refusal and winner readback")
    require(expected == observed and current == latest, "full inventory and latest versions")


def verify_race(case, order, writes, expected):
    heads = [row for row in writes if row["key"] == case["selector_key"]]
    attempts = [row for row in heads if row["expected"] is not None]
    # Seed initialization can also use a CAS. Only the last records are from
    # the contention window, whose exact boundaries are in the fixture trace.
    attempts = attempts[-len(expected):]
    require(len(case["selector_attempts"]) == len(expected), "fixture CAS count")
    require(len(attempts) == len(expected), "wire CAS count")
    require(case["order"] == order and case["observed_sequence"] == 2
            and case["receipts"] == case["intents"] == 2, "recovered sequence and durable records")
    initial = json.loads(case["initial_version"])
    selected = json.loads(case["selected_version"])
    require(attempts[0]["expected"] == attempts[1]["expected"] == initial,
            "both contenders used the exact same original version")
    require(attempts[-1]["observed"] == selected, "wire result and fresh selected version")
    if order == "direct-first":
        require(attempts[2]["expected"] == attempts[0]["observed"], "attach revalidated winner")
    for (fmt, status), layer, wire in zip(expected, case["selector_attempts"], attempts, strict=True):
        result = "accepted:" if status == 200 else "rejected:"
        require(layer["key"] == wire["key"] and layer["format"] == fmt
                and layer["candidate_sha256"] == wire["body_sha256"]
                and json.loads(layer["version"]) == wire["expected"]
                and layer["outcome"].startswith(result)
                and json.loads(layer["outcome"][len(result):]) == wire["observed"]
                and wire["status"] == status, "stock/fixture CAS bound to wire evidence")
    return {
        "order": order,
        "selector_key": HEAD[1:],
        "initial": public_version(initial),
        "selected": public_version(selected),
        "selected_sha256": case["selected_sha256"],
        "read_sequence": case["observed_sequence"],
        "receipt_count": case["receipts"],
        "intent_count": case["intents"],
        "receipt_sha256": [mutation["receipt_sha256"] for mutation in case["mutations"]],
        "selector_attempts": [
            {"format": fmt, "status": status, "if_match": wire["if_match"],
             "body_sha256": wire["body_sha256"], "expected": public_version(wire["expected"]),
             "observed": public_version(wire["observed"])}
            for (fmt, status), wire in zip(expected, attempts, strict=True)
        ],
    }


def verify_restart(log, writes):
    exits = rows(log, "selector-s3-exit")
    (ack,) = rows(log, "selector-s3-ack")
    phases = ["absent", "stale", "wrong", "verified"]
    require([(row["phase"], row["code"]) for row in exits]
            == [("attach", 73), *((phase, 0) for phase in phases)]
            and len({row["pid"] for row in exits}) == 5 and ack["pid"] == exits[0]["pid"],
            "acknowledged selector and five distinct OS exits")
    routes = rows(log, "selector-s3-route")
    require([(row["phase"], row["pid"]) for row in routes]
            == [(row["phase"], row["pid"]) for row in exits[1:]], "restart route receipts")
    for row in routes:
        restored = row["phase"] == "verified"
        require(row["read_sequence"] == 1 and row["boundary"]["direct_dispatches"] == 0
                and row["boundary"]["attached_dispatches"] == int(restored)
                and row["boundary"]["puts"] == row["wire_puts"]
                and (row["wire_puts"] > 0 if restored else row["wire_puts"] == 0)
                and row["status"] == ("acknowledged" if restored else "retryable_unavailable"),
                "fresh reads, route admission and wire PUT budget")
    (recovery,) = rows(log, "selector-s3-recovery")
    process_heads = [row for row in writes if row["key"] == recovery["selector_key"]]
    selected = process_heads[-1]
    require(selected["status"] == 200 and selected["observed"] == recovery["selected"]
            and selected["body_sha256"] == recovery["selected_sha256"] and recovery["sequence"] == 2,
            "preserved selected authority after restart and fixture append")
    public_routes = [
        {"phase": row["phase"], "pid": row["pid"], "status": row["status"],
         "read_sequence": row["read_sequence"], "attached_dispatches": row["boundary"]["attached_dispatches"],
         "direct_dispatches": row["boundary"]["direct_dispatches"], "wire_puts": row["wire_puts"]}
        for row in routes
    ]
    public_routes[-1]["receipt_sha256"] = routes[-1]["mutation"]["receipt_sha256"]
    return {"operator_exit": exits[0]["code"], "cut": ack["cut"], "routes": public_routes,
            "selected": public_version(recovery["selected"]), "fresh_read_sequence": 2}


def main(scratch, evidence):
    log = (scratch / "actor.log").read_text().splitlines()
    puts = rows(log, "selector-s3-put")
    direct, attached = rows(log, "catalog-shared-selector")
    (refusals,) = rows(log, "catalog-shared-selector-stock-refusals")
    require(refusals == {"stale_resume_additional_puts": 0, "next_requests": 2,
                         "next_request_puts": 0}, "stock writer PUT budget after loss")
    require(direct["selector_key"] != attached["selector_key"], "independent race fixtures")
    inventory = load(scratch / "after.json")
    scope = os.environ["ARCO_SELECTOR_EMULATOR_PREFIX"] + "/"
    verify_inventory(inventory, scope, puts)
    slots = [row for row in puts if "/synthetic-attachment/wal/" in row["key"]]
    require(len(slots) == 2 and all(row["status"] == 200 and row["create_only"] for row in slots),
            "one immutable append in each selected-owner case")
    result = {
        "transport": "versioned loopback S3 emulator",
        "ordering": "both contenders prepared before ordered network dispatch",
        "route": "synthetic fixture",
        "stock_refusal_after_attachment": refusals,
        "races": [
            verify_race(direct, "direct-first", puts, [(9, 200), (10, 412), (10, 200)]),
            verify_race(attached, "attachment-first", puts, [(10, 200), (9, 412)]),
        ],
        "process_gap": verify_restart(log, puts),
        "inventory_versions": len(inventory["Versions"]),
        "inventory_delete_markers": 0,
        "append_versions": [public_version(row["observed"]) for row in slots],
        "build_sha256": sha256((evidence / "build.txt").read_bytes()).hexdigest(),
    }
    output = json.dumps(result, indent=2) + "\n"
    (evidence / "qualification.json").write_text(output)
    print(output, end="")


if __name__ == "__main__":
    main(*(Path(arg) for arg in sys.argv[1:]))
