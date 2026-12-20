"""Bind emulator wire attempts to the complete version inventory and export receipts."""

from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import re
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


def wire_journal(log):
    """Reconcile ordered adapter results and boundaries with observer attempts."""
    cursor = Counter()
    writes, boundaries = [], {}
    for line in log:
        if line.startswith("selector-s3-put {"):
            row = json.loads(line.removeprefix("selector-s3-put "))
            attempts = row["attempts"]
            require(attempts and row["status"] in (200, 412) and attempts[-1]["status"] == row["status"],
                    "last wire response matches adapter disposition")
            for retry, attempt in enumerate(attempts):
                cursor[row["pid"]] += 1
                require(attempt["sequence"] == cursor[row["pid"]] and attempt["retry"] == retry,
                        "contiguous per-process observer attempts")
            writes.append(row)
        elif line.startswith("selector-s3-boundary {"):
            row = json.loads(line.removeprefix("selector-s3-boundary "))
            require(row["wire_puts"] == cursor[row["pid"]], "boundary at observed wire cursor")
            boundaries.setdefault(row["key"], []).append(row)
    return writes, boundaries


MUTATION = ("transaction", "l0_segment", "l0_index", "manifest")
SEED = ("format_marker", *MUTATION, "selector_create")
APPEND = (*MUTATION, "slot")
CLAIM_PATH = "synthetic-attachment/attempts/"
SLOT_PATH = "synthetic-attachment/wal/"
UUID = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
ID = r"[a-zA-Z0-9_-]+"
OBJECT_CLASSES = {
    "transaction": rf"transactions/{ID}\.json",
    "l0_segment": rf"segments/l0/{ID}\.arrow",
    "l0_index": rf"indexes/{ID}\.idx",
    "manifest": rf"manifests/{ID}\.json",
    "claim": rf"{CLAIM_PATH}{UUID}\.json",
    "slot": rf"{SLOT_PATH}1-{UUID}/00000000000000000001",
}


def catalog_prefix(selector):
    return selector.removesuffix("/head/current.json") + "/"


def put_class(selector, row):
    key = row["key"]
    if key == selector and row["if_match"] and not row["create_only"]:
        require(row["expected"] is not None and row["status"] in (200, 412), "selector CAS predicate")
        return "selector_cas"
    require(row["create_only"] and not row["if_match"]
            and row["expected"] is None and row["status"] == 200, "immutable create-only PUT")
    if key == selector:
        return "selector_create"
    if key == selector.removesuffix(HEAD) + "/manifests/format-capability-marker.json":
        return "format_marker"
    prefix = catalog_prefix(selector)
    return next((name for name, pattern in OBJECT_CLASSES.items()
                 if key.startswith(prefix) and re.fullmatch(pattern, key[len(prefix):])), None)


def bounded_writes(writes, begin, end, classes=(), parked_delta=0):
    phase = f'{begin["phase"]} to {end["phase"]}'
    require(begin["pid"] == end["pid"] and begin["key"] == end["key"], f"{phase} scope")
    window = [row for row in writes if row["pid"] == begin["pid"]
              and begin["wire_puts"] < row["attempts"][0]["sequence"] <= end["wire_puts"]]
    require(end["wire_puts"] - begin["wire_puts"] == len(window) == len(classes)
            and end["trace_puts"] - begin["trace_puts"] == len(classes) + parked_delta,
            f"{phase} adapter, wire and fixture PUT budget")
    require(Counter(put_class(begin["key"], row) for row in window) == Counter(classes),
            f"{phase} PUT key classes")
    return window


def verify_append(writes, begin, end, claim, receipt):
    append = bounded_writes(writes, begin, end, APPEND)
    nonce = claim["key"].rsplit("/", 1)[1].removesuffix(".json")
    slot = catalog_prefix(begin["key"]) + f"{SLOT_PATH}1-{nonce}/00000000000000000001"
    require(append[-1]["key"] == slot, "append publishes the selected claim's slot")
    require(any(row["key"] == catalog_prefix(begin["key"])
                + f'manifests/{receipt["receipt_manifest"]}.json' for row in append),
            "append manifest matches its durable receipt")
    return append[-1]


def verify_receipts(mutations, sequences):
    require([row["receipt_sequence"] for row in mutations] == sequences
            and all(row["matching_replay_puts"] == row["different_caller_puts"] == 0
                    for row in mutations), "receipt sequences and replay PUT counts")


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


def verify_race(case, order, writes, boundaries, expected):
    key = case["selector_key"]
    require(key.endswith(HEAD), "explicit authority selector key")
    heads = [row for row in writes if row["key"] == key]
    direct_first = order == "direct-first"
    phases = ["seed-start", "seeded", "prepared", "winner-complete", "stale-complete"]
    phases += (["revalidated", "reselected"] if direct_first else [
        "warm-refused", "cold-refused", "epoch-refused", "claim-refused", "owner-start", "owner-appended",
    ])
    require([row["phase"] for row in boundaries] == [*phases, "finished"]
            and len({row["pid"] for row in boundaries}) == 1
            and all(not row["parked"] for row in boundaries if row["phase"] != "prepared"),
            "complete ordered race boundaries in one process")
    start, seeded, prepared, winner, stale, *post, finished = boundaries
    initial = json.loads(case["initial_version"])
    selected = json.loads(case["selected_version"])
    seed = bounded_writes(writes, start, seeded, SEED)[-1]
    require(seed["key"] == key and seed["observed"] == initial
            and seed["body_sha256"] == case["initial_sha256"], "seed selected the shared pin")
    prepare = bounded_writes(writes, seeded, prepared, (*MUTATION, "claim"), parked_delta=2)
    claim = next(row for row in prepare if put_class(key, row) == "claim")
    attempts = bounded_writes(writes, prepared, winner, ("selector_cas",), parked_delta=-1)
    attempts += bounded_writes(writes, winner, stale, ("selector_cas",), parked_delta=-1)
    require(claim["body_sha256"] == attempts[int(direct_first)]["body_sha256"],
            "prepared claim matches the attachment contender")
    verify_receipts(case["mutations"], [2] if direct_first else [1, 2])
    result = {}
    if direct_first:
        revalidated, reselected = post
        (new_claim,) = bounded_writes(writes, stale, revalidated, ("claim",))
        require(new_claim["key"] != claim["key"], "revalidation prepared a new immutable claim")
        (selection,) = bounded_writes(writes, revalidated, reselected, ("selector_cas",))
        require(selection["body_sha256"] == new_claim["body_sha256"],
                "reselection publishes the revalidated claim")
        attempts.append(selection)
        bounded_writes(writes, reselected, finished)
    else:
        warm, cold, epoch, authority, owner, appended = post
        for begin, end in zip([stale, warm, cold, epoch, authority], post[:5], strict=True):
            bounded_writes(writes, begin, end)
        slot = verify_append(writes, owner, appended, claim, case["mutations"][-1])
        bounded_writes(writes, appended, finished)
        result["append_version"] = public_version(slot["observed"])
        result["stock_refusal_after_attachment"] = {
            "stale_cas_wire_puts": stale["wire_puts"] - winner["wire_puts"],
            "stale_resume_additional_puts": stale["wire_puts"] - winner["wire_puts"] - 1,
            "next_requests": 2,
            "next_request_puts": cold["wire_puts"] - stale["wire_puts"],
            "warm_puts": warm["wire_puts"] - stale["wire_puts"],
            "cold_puts": cold["wire_puts"] - warm["wire_puts"],
            "at_current_writer_epoch_puts": epoch["wire_puts"] - cold["wire_puts"],
            "claim_writer_authority_puts": authority["wire_puts"] - epoch["wire_puts"],
        }
    require(heads == [seed, *attempts], "every selector PUT belongs to seed or an admitted window")
    require(len(case["selector_attempts"]) == len(expected), "fixture CAS count")
    require(len(attempts) == len(expected), "wire CAS count")
    require(case["order"] == order and case["observed_sequence"] == 2
            and case["receipts"] == case["intents"] == 2, "recovered sequence and durable records")
    parked = sorted(prepared["parked"], key=lambda record: record["format"])
    completed = sorted(case["selector_attempts"][:2], key=lambda record: record["format"])
    require([row["format"] for row in parked] == [9, 10]
            and parked == [row | {"outcome": None} for row in completed]
            and all(row["key"] == key and json.loads(row["version"]) == initial for row in parked),
            "both exact contenders parked against the initial pin before release")
    require(attempts[0]["expected"] == attempts[1]["expected"] == initial,
            "both contenders used the exact same original version")
    require(attempts[-1]["observed"] == selected, "wire result and fresh selected version")
    if order == "direct-first":
        require(attempts[2]["expected"] == attempts[0]["observed"], "attach revalidated winner")
    for (fmt, status), layer, wire in zip(expected, case["selector_attempts"], attempts, strict=True):
        disposition = "accepted:" if status == 200 else "rejected:"
        require(layer["key"] == wire["key"] and layer["format"] == fmt
                and layer["candidate_sha256"] == wire["body_sha256"]
                and json.loads(layer["version"]) == wire["expected"]
                and layer["outcome"].startswith(disposition)
                and json.loads(layer["outcome"][len(disposition):]) == wire["observed"]
                and wire["status"] == status, "stock/fixture CAS bound to wire evidence")
    return {
        **result,
        "order": order,
        "selector_key": HEAD[1:],
        "initial": public_version(initial),
        "selected": public_version(selected),
        "selected_sha256": case["selected_sha256"],
        "read_sequence": case["observed_sequence"],
        "receipt_count": case["receipts"],
        "intent_count": case["intents"],
        "seed_wire_attempts": seed["attempts"],
        "prepared_candidates": [
            {"format": row["format"], "body_sha256": row["candidate_sha256"],
             "expected": public_version(json.loads(row["version"]))}
            for row in parked
        ],
        "put_boundaries": [
            {"phase": row["phase"], "wire_puts": row["wire_puts"], "trace_puts": row["trace_puts"]}
            for row in boundaries
        ],
        "receipt_sha256": [mutation["receipt_sha256"] for mutation in case["mutations"]],
        "selector_attempts": [
            {"format": fmt, "status": status, "if_match": wire["if_match"],
             "body_sha256": wire["body_sha256"], "expected": public_version(wire["expected"]),
             "observed": public_version(wire["observed"]), "wire_attempts": wire["attempts"]}
            for (fmt, status), wire in zip(expected, attempts, strict=True)
        ],
    }


def verify_restart(log, writes, boundaries, recovery):
    exits = rows(log, "selector-s3-exit")
    (ack,) = rows(log, "selector-s3-ack")
    phases = ["absent", "stale", "wrong", "verified"]
    require([(row["phase"], row["code"]) for row in exits]
            == [("attach", 73), *((phase, 0) for phase in phases)]
            and len({row["pid"] for row in exits}) == 5 and ack["pid"] == exits[0]["pid"]
            and ack["cut"] == "after-attach-before-route", "acknowledged selector and five distinct OS exits")
    routes = rows(log, "selector-s3-route")
    require([(row["phase"], row["pid"]) for row in routes]
            == [(row["phase"], row["pid"]) for row in exits[1:]], "restart route receipts")
    route_boundaries = ["route-start", "route-complete", "route-finished"]
    require([row["phase"] for row in boundaries] == [
        "seed-start", "seeded", "process-prepared", "attach-start", "attach-complete",
        *(route_boundaries * len(phases)), "process-complete",
    ] and all(not row["parked"] for row in boundaries), "complete ordered process boundaries")
    start, seeded, prepared, attach_start, attach_end, *route_marks, finish = boundaries
    require(start["pid"] not in {row["pid"] for row in exits}
            and attach_start["pid"] == ack["pid"] and attach_start["wire_puts"] == 0,
            "attach begins in a fresh child")
    seed = bounded_writes(writes, start, seeded, SEED)[-1]
    claims = bounded_writes(writes, seeded, prepared, ("claim", "claim"))
    bounded_writes(writes, prepared, finish)
    (selected,) = bounded_writes(writes, attach_start, attach_end, ("selector_cas",))

    key = recovery["selector_key"]
    require(seed["key"] == key and seed["observed"] == selected["expected"]
            and [row for row in writes if row["key"] == key] == [seed, selected],
            "one process-gap seed and one acknowledged attachment")
    claim_key = catalog_prefix(key) + f'{CLAIM_PATH}{ack["nonce"]}.json'
    matching = [row for row in claims if row["key"] == claim_key]
    require(len(matching) == 1 and len({row["key"] for row in claims}) == 2
            and matching[0]["body_sha256"] == selected["body_sha256"],
            "acknowledged nonce belongs to the selected fixture claim")
    (claim,) = matching
    require(selected["status"] == 200 and selected["pid"] == ack["pid"]
            and selected["observed"] == ack["version"] == recovery["selected"]
            and selected["body_sha256"] == recovery["selected_sha256"] and recovery["sequence"] == 2,
            "preserved selected authority after restart and fixture append")

    public_routes = []
    actor_puts = attach_end["wire_puts"]
    route_windows = zip(route_marks[::3], route_marks[1::3], route_marks[2::3], strict=True)
    for row, (begin, end, final) in zip(routes, route_windows, strict=True):
        restored = row["phase"] == "verified"
        require(begin["pid"] == row["pid"] and begin["wire_puts"] == 0 and begin["trace_puts"] == 0,
                "each restart begins the route with zero PUTs")
        require((row["mutation"] is not None) == restored, "only verified route acknowledges a mutation")
        if restored:
            verify_receipts([recovery["seed"], row["mutation"]], [1, 2])
            slot = verify_append(writes, begin, end, claim, row["mutation"])
        else:
            bounded_writes(writes, begin, end)
        bounded_writes(writes, end, final)
        wire_count = end["wire_puts"] - begin["wire_puts"]
        actor_puts += final["wire_puts"]
        require(row["read_sequence"] == 1 and row["boundary"]["direct_dispatches"] == 0
                and row["boundary"]["attached_dispatches"] == int(restored)
                and row["boundary"]["puts"] == row["wire_puts"] == wire_count
                and row["status"] == ("acknowledged" if restored else "retryable_unavailable"),
                "fresh reads, route admission and wire PUT budget")
        public_routes.append({
            "phase": row["phase"], "pid": row["pid"], "status": row["status"],
            "read_sequence": row["read_sequence"],
            "attached_dispatches": row["boundary"]["attached_dispatches"],
            "direct_dispatches": row["boundary"]["direct_dispatches"], "wire_puts": wire_count,
        })
    child_pids = {actor["pid"] for actor in exits}
    require(sum(len(row["attempts"]) for row in writes if row["pid"] in child_pids)
            == actor_puts, "all child PUTs fit the admitted phase windows")
    public_routes[-1]["receipt_sha256"] = routes[-1]["mutation"]["receipt_sha256"]
    return {"operator_exit": exits[0]["code"], "cut": ack["cut"], "routes": public_routes,
            "selected": public_version(recovery["selected"]), "fresh_read_sequence": 2,
            "actor_wire_puts": actor_puts, "append_version": public_version(slot["observed"])}


def verify_http(log, puts, pids):
    pending, counts, wire_puts, initialized = {}, Counter(), [], set()
    for line in log:
        if line.startswith("selector-s3-http-send "):
            row = json.loads(line.removeprefix("selector-s3-http-send "))
            pid, method, key = row["pid"], row["method"], row["key"]
            require(pid in pids and pid not in pending and method in ("GET", "HEAD", "PUT")
                    and re.fullmatch(r"tenant=synthetic-tenant/workspace=(?:direct-wins|attachment-wins|process-gap)/.+", key),
                    "every wire send has an admitted process, method and object")
            require(method == "PUT" or not key.endswith(HEAD) or key in initialized,
                    "selector read preceded its create-only setup write")
            match, create = row["if_match_sha256"], row["if_none_match_star"]
            require((match is None or re.fullmatch(r"[0-9a-f]{64}", match))
                    and type(create) is bool and (match is not None or create) == (method == "PUT")
                    and not (match is not None and create), "admitted wire conditions")
            pending[pid] = (method, key, match, create)
        elif line.startswith("selector-s3-http-response "):
            row = json.loads(line.removeprefix("selector-s3-http-response "))
            pid, method, status = row["pid"], row["method"], row["status"]
            sent_method, key, match, create = pending.pop(pid, (None, None, None, None))
            require(sent_method == method and row["retry"] == 0
                    and status in ((200, 412) if method == "PUT" else (200, 206, 404)),
                    "one response and zero retries for every observed send")
            counts[method] += 1
            if method == "PUT":
                wire_puts.append((pid, key, status, match, create))
                if status == 200 and create and key.endswith(HEAD):
                    initialized.add(key)
    expected = [
        (row["pid"], row["key"], row["status"],
         sha256(exact(row["expected"])[0].encode()).hexdigest() if row["if_match"] else None,
         row["create_only"])
        for row in puts
    ]
    require(not pending and counts["GET"] > 0 and counts["HEAD"] > 0 and wire_puts == expected,
            "complete HTTP journal and exact wire If-Match aligned to adapter pin")
    return dict(counts)


def verify(log, inventory, scope, parent_pid=None):
    puts, boundaries = wire_journal(log)
    direct, attached = rows(log, "catalog-shared-selector")
    (refusals,) = rows(log, "catalog-shared-selector-stock-refusals")
    (recovery,) = rows(log, "selector-s3-recovery")
    keys = [row["selector_key"] for row in (direct, attached, recovery)]
    require(len(set(keys)) == 3 and set(boundaries) == set(keys), "three independent selector fixtures")
    direct_marks, attached_marks, process_marks = (boundaries[key] for key in keys)
    first = verify_race(direct, "direct-first", puts, direct_marks, [(9, 200), (10, 412), (10, 200)])
    second = verify_race(attached, "attachment-first", puts, attached_marks, [(10, 200), (9, 412)])
    restart = verify_restart(log, puts, process_marks, recovery)
    starts = [marks[0] for marks in (direct_marks, attached_marks, process_marks)]
    ends = [marks[-1] for marks in (direct_marks, attached_marks, process_marks)]
    require(len({mark["pid"] for mark in starts + ends}) == 1 and starts[0]["wire_puts"] == 0
            and [mark["wire_puts"] for mark in starts[1:]] == [mark["wire_puts"] for mark in ends[:2]]
            and len(puts) == ends[-1]["wire_puts"] + restart["actor_wire_puts"]
            and all(len(row["attempts"]) == 1 for row in puts), "complete single-attempt PUT accounting")
    stock_refusal = second.pop("stock_refusal_after_attachment")
    require(refusals == {key: stock_refusal[key] for key in (
        "stale_resume_additional_puts", "next_requests", "next_request_puts",
    )}, "stock refusal summary agrees with wire counters")
    parent = starts[0]["pid"]
    require(parent_pid is None or parent == parent_pid, "receipts belong to launched parent")
    pids = {parent, *(row["pid"] for row in rows(log, "selector-s3-exit"))}
    http = verify_http(log, puts, pids)
    verify_inventory(inventory, scope, puts)
    for key, summary in zip(keys, [first, second, restart], strict=True):
        summary["selector_key_sha256"] = sha256((scope + key).encode()).hexdigest()
    return {
        "wire_attempts_by_method": http,
        "verified_if_match_attempts": sum(row["if_match"] for row in puts),
        "ordering": "both contenders prepared before ordered network dispatch",
        "route": "synthetic fixture",
        "stock_refusal_after_attachment": stock_refusal,
        "put_class_budgets": {
            "seed": SEED,
            "race_prepare": (*MUTATION, "claim"),
            "process_prepare": ("claim", "claim"),
            "attach_child": ("selector_cas",),
            "owner_append": APPEND,
        },
        "races": [first, second],
        "process_gap": restart,
        "inventory_versions": len(inventory["Versions"]),
        "inventory_delete_markers": 0,
        "adapter_puts": len(puts),
        "wire_put_attempts": sum(len(row["attempts"]) for row in puts),
        "append_versions": [second["append_version"], restart["append_version"]],
    }


def main(scratch, evidence):
    result = verify((scratch / "actor.log").read_text().splitlines(), load(scratch / "after.json"),
                    os.environ["ARCO_SELECTOR_EMULATOR_PREFIX"] + "/")
    result.update(transport="versioned loopback S3 emulator",
                  build_sha256=sha256((evidence / "build.txt").read_bytes()).hexdigest(),
                  emulator_sha256=sha256((evidence / "emulator.json").read_bytes()).hexdigest())
    output = json.dumps(result, indent=2) + "\n"
    (evidence / "qualification.json").write_text(output)
    print(output, end="")


if __name__ == "__main__":
    main(*(Path(arg) for arg in sys.argv[1:]))
