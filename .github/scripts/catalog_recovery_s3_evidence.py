"""Verify and export the loopback recovery proof without copying private traces."""

import hashlib
import json
import os
import re
import subprocess
import sys
from copy import deepcopy
from pathlib import Path

from catalog_recovery_s3_wire import HEAD, WIRE_CASES

CASES = {
    "claim-only": ("claim", 71, "claimed_attempt_missing"),
    "unapplied-cas": ("head-unapplied", 72, "unresolved"),
    "applied-handler-interrupted": ("head-handler-interrupted", 73, "unresolved"),
    "exact-witness": ("witness", 74, "committed"),
    "superseded-witness": ("witness", 74, "unresolved"),
}
RACE = ("reconcile-race-left", "reconcile-race-right")
WIRE_CUT = "loopback_socket_closed_before_http_response"
TRANSPORT_CUTS = {
    "transport-applied": "client_transport_error_injected_after_upstream_http_response_before_adapter_success",
    "transport-unforwarded": "client_transport_error_injected_before_dispatch",
}
TRANSPORT_CASES = tuple(TRANSPORT_CUTS)


def require(condition, check):
    if not condition:
        raise SystemExit(f"recovery evidence check failed: {check}")


def load(path):
    return json.loads(path.read_text())


def trace(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def sha256(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest() if value is not None else None


def outcome_version(token):
    record = json.loads(token)
    require(record["version"] not in ("", "null", None) and record["e_tag"], "exact S3 token")
    return record


def validate_transport_receipt(name, receipt):
    digests = {"precondition_etag_sha256", "request_sha256", "upstream_etag_sha256",
               "upstream_version_id_sha256"}
    require(isinstance(receipt, dict) and set(receipt) == digests | {
        "cut", "injected", "sdk_authorization_present", "if_none_match_present",
        "forwarded", "upstream_status",
    }, "transport receipt fields")
    require(receipt["cut"] == TRANSPORT_CUTS[name] and receipt["injected"] is True,
            "distinct injected transport cut")
    require(receipt["sdk_authorization_present"] is True and receipt["if_none_match_present"] is False,
            "matched request signing and conditional metadata")
    status = receipt["upstream_status"]
    require(type(receipt["forwarded"]) is bool and
            (status is None or (type(status) is int and 100 <= status <= 599)),
            "transport dispatch metadata")
    require(all(value is None or (isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value))
                for value in (receipt[key] for key in digests)), "sanitized transport identity digests")
    return receipt


def verify_actors(root):
    pids = set()
    summaries = {}
    for name, (cut, code, disposition) in CASES.items():
        case = root / name
        phases = RACE if name == "exact-witness" else ("reconcile",)
        retired = {cut: code, **dict.fromkeys((*phases, "reconcile-replay"), 0)}
        if name == "claim-only":
            retired["retry-claim"] = 0
        reconciliation_puts = 0
        for phase, exit_code in retired.items():
            receipt = load(case / f"{phase}.exit.json")
            pid = receipt["pid"]
            require(pid not in pids and pid != receipt["parent_pid"], "distinct child")
            require(receipt["phase"] == phase and receipt["os_exit"] == exit_code, "child exit")
            pids.add(pid)
            if phase.startswith("reconcile"):
                events = trace(case / f"{phase}.http.jsonl")
                puts = [event for event in events if event.get("send") == "PUT"]
                expected = int(phase in RACE)
                require(len(puts) == expected, "reconciliation PUT budget")
                reconciliation_puts += len(puts)
                result = trace(case / f"{phase}.jsonl")[-1]
                require(result["status"] == (200 if disposition == "committed" else 503)
                        and result["reply"]["disposition"] == disposition, "reconciliation reply")
        initial = load(case / f"{cut}.verified.json")
        first = load(case / "reconcile.verified.json")
        replay = load(case / "reconcile-replay.verified.json")
        require(first == replay, "independent rereads agree")
        require(first["head_before_sha256"] == first["head_sha256"]
                and first["head_before_version"] == first["head_version"], "unchanged HEAD")
        outcome_version(first["head_version"])
        require(bool(first["outcome_version"]) == (disposition == "committed"), "outcome state")
        if name in ("applied-handler-interrupted", "unapplied-cas"):
            require(initial["attempt_version"] and initial["witness_version"] is None
                    and first["witness_version"] is None, "accepted attempt without witness")
        if name == "applied-handler-interrupted":
            require(any(row.get("adapter_success_version") == first["head_version"]
                        for row in trace(case / f"{cut}.jsonl")), "HEAD adapter success before exit")
        summaries[name] = {
            "processes_retired": len(retired),
            "interrupted_actor_exit": code,
            "cut": cut,
            "disposition": disposition,
            "head_bytes_etag_version_unchanged": True,
            "reconciliation_outcome_puts": reconciliation_puts,
            "reconciliation_authority_puts": 0,
        }
    require(len(pids) == 17, "all expected processes retired")
    return summaries


def verify_inventory(root, inventory, scope):
    require(inventory["Prefix"] == scope and inventory["IsTruncated"] is False,
            "complete exact-witness inventory")
    require(not inventory.get("DeleteMarkers"), "no markers in the race case")
    versions = inventory["Versions"]
    require(all(row["Key"].startswith(scope) for row in versions), "scoped version rows")
    case = root / "exact-witness"
    selected = load(case / "reconcile-replay.verified.json")
    outcomes = [row for row in versions if "/decision-audit/v1/outcomes/" in row["Key"]]
    require(len(outcomes) == 1, "exactly one committed outcome version")
    (outcome,) = outcomes
    head_key = scope + selected["head_key"]
    heads = [row for row in versions if row["Key"] == head_key]
    require(len(heads) == 2 and sum(row["IsLatest"] for row in heads) == 1,
            "one initial and one acknowledged HEAD version")
    head = next(row for row in heads if row["IsLatest"])
    initial = next(row for row in heads if not row["IsLatest"])
    approved = load(case / "approval.json")
    for row, key, token, latest in (
        (initial, head_key, approved["expectedVersion"], False),
        (head, head_key, selected["head_version"], True),
        (outcome, scope + selected["outcome_key"], selected["outcome_version"], True),
    ):
        version = outcome_version(token)
        require(row["IsLatest"] is latest and row["Key"] == key and row["VersionId"] == version["version"]
                and row["ETag"] == version["e_tag"], "inventory agrees with independently read object")
    return {"case": "exact-witness", "linked_outcome_versions": 1, "head_versions": 2,
            "delete_markers": 0, "head_history_and_current_outcome_match": True}


def fault_observations(root, scratch, prefix, names=(*WIRE_CASES, *TRANSPORT_CASES)):
    journal = scratch / "wire.jsonl"
    rows = trace(journal) if journal.is_file() else []
    evidence = {}
    for name in names:
        case = root / name
        inventory_path = scratch / f"{name}.versions.json"
        inventory = load(inventory_path) if inventory_path.is_file() else {}
        scope = f"{prefix}/{name}/"
        objects = []
        for row in inventory.get("Versions", []):
            key = row["Key"]
            role = "fixture_seed"
            if key == scope + HEAD:
                role = "authority_head"
            else:
                for segment, label in (
                    ("/test-recovery/approvals/", "claim"),
                    ("/decision-audit/v1/attempts/", "attempt"),
                    ("/test-recovery/acknowledged-effects/", "witness"),
                    ("/decision-audit/v1/outcomes/", "outcome"),
                ):
                    if segment in key:
                        role = label
                        break
            objects.append({
                "object_role": role,
                "etag": row["ETag"],
                "version_id": row["VersionId"],
                "latest": row["IsLatest"],
                "size": row["Size"],
            })
        phases = {}
        for phase in (name, "reconcile", "reconcile-replay"):
            http = case / f"{phase}.http.jsonl"
            exchanges = trace(http) if http.is_file() else []
            actor = case / f"{phase}.jsonl"
            events = trace(actor) if actor.is_file() else []
            exit_path = case / f"{phase}.exit.json"
            proof = case / f"{phase}.verified.json"
            readback = load(proof) if proof.is_file() else {}
            phases[phase] = {
                "exit": load(exit_path) if exit_path.is_file() else None,
                "adapter_success_versions": [row["adapter_success_version"] for row in events
                                             if "adapter_success_version" in row],
                "adapter_storage_errors": sum(row.get("adapter_storage_error", False) for row in events),
                "operator_replies": [{"status": row["status"], "disposition": row["reply"].get("disposition")}
                                     for row in events if "reply" in row],
                "sdk_put_count": sum(row.get("send") == "PUT" for row in exchanges),
                "sdk_head_put_attempts": [response for request, response in zip(exchanges[::2], exchanges[1::2])
                                          if request.get("send") == "PUT" and request.get("object") == HEAD],
                "independent_read": {key: value for key, value in readback.items() if not key.endswith("_key")},
            }
        approval = case / "approval.json"
        evidence[name] = {
            "approved_head_version": json.loads(load(approval)["expectedVersion"]) if approval.is_file() else None,
            "cut": WIRE_CUT,
            "direct_s3_version_inventory": {
                "complete": inventory.get("Prefix") == scope and inventory.get("IsTruncated") is False,
                "all_rows_scoped": all(row["Key"].startswith(scope) for row in inventory.get("Versions", [])),
                "delete_markers": len(inventory.get("DeleteMarkers", [])),
                "versions": objects,
            },
            "phases": phases,
        }
        if name in TRANSPORT_CASES:
            receipt = case / "transport.receipt.json"
            observed = validate_transport_receipt(name, load(receipt)) if receipt.is_file() else None
            evidence[name]["transport_receipt"] = observed
            evidence[name]["cut"] = observed["cut"] if observed is not None else None
        else:
            evidence[name]["wire_head_put_attempts"] = [row for row in rows if row["case"] == name]
    return evidence


def verify_faults(root, observations):
    pids = {load(path)["pid"] for name in CASES for path in (root / name).glob("*.exit.json")}
    verify_fault_cases(observations, pids)
    require(len(pids) == 29, "all legacy, wire and transport actors retired")


def verify_fault_cases(observations, pids):
    match = {}
    for name, case in observations.items():
        applied = name in ("wire-applied", "transport-applied")
        initial = case["phases"][name]["independent_read"]
        original = case["approved_head_version"]
        selected = outcome_version(initial["head_version"])
        if name in TRANSPORT_CASES:
            require(case["cut"] == TRANSPORT_CUTS[name], "transport cut agrees with the observed receipt")
            require(case["transport_receipt"] == {
                "cut": TRANSPORT_CUTS[name],
                "injected": True,
                "sdk_authorization_present": True,
                "if_none_match_present": False,
                "precondition_etag_sha256": digest(original["e_tag"]),
                "request_sha256": initial["proposed_head_sha256"],
                "forwarded": applied,
                "upstream_status": 200 if applied else None,
                "upstream_etag_sha256": digest(selected["e_tag"]) if applied else None,
                "upstream_version_id_sha256": digest(selected["version"]) if applied else None,
            }, "exact conditional PUT at the client transport and verified upstream receipt")
        else:
            require(case["cut"] == WIRE_CUT, "actual loopback socket cut")
            require(case["wire_head_put_attempts"] == [{
                "case": name,
                "wire_attempt": 1,
                "if_match": original["e_tag"],
                "if_none_match_present": False,
                "request_sha256": initial["proposed_head_sha256"],
                "forwarded": applied,
                "upstream_status": 200 if applied else None,
                "upstream_etag": selected["e_tag"] if applied else None,
                "upstream_version_id": selected["version"] if applied else None,
                "downstream_response_bytes": 0,
            }], "exact conditional wire PUT and upstream/downstream split")
        require((selected["e_tag"] != original["e_tag"]) == applied
                and (selected["version"] != original["version"]) == applied
                and initial["head_sha256"] == initial[
                    "proposed_head_sha256" if applied else "original_head_sha256"],
                "HEAD bytes, ETag and VersionId after the cut")
        match[name] = initial["original_head_sha256"], initial["proposed_head_sha256"], original["e_tag"]
        require(initial["claim_version"] and initial["attempt_version"] and initial["witness_version"] is None,
                "accepted claim/attempt without a durable witness")
        for phase, events in case["phases"].items():
            receipt = events["exit"]
            pid = receipt["pid"]
            require(pid not in pids and pid != receipt["parent_pid"] and receipt["phase"] == phase
                    and receipt["os_exit"] == 0, "distinct retired fault actors")
            pids.add(pid)
            interrupted = phase == name
            require(events["adapter_success_versions"] == []
                    and events["adapter_storage_errors"] == int(interrupted)
                    and events["operator_replies"] == [{"status": 503, "disposition": "unresolved"}]
                    and events["sdk_put_count"] == (3 if interrupted else 0)
                    and events["sdk_head_put_attempts"] == (
                        [{"method": "PUT", "retry": 0, "status": None}] if interrupted else []),
                    "unresolved, no adapter success, exact SDK attempts and recovery PUT budget")
            if not interrupted:
                readback = events["independent_read"]
                require(readback["head_before_version"] == readback["head_version"] == initial["head_version"]
                        and readback["head_before_sha256"] == readback["head_sha256"] == initial["head_sha256"]
                        and readback["claim_version"] == initial["claim_version"]
                        and readback["attempt_version"] == initial["attempt_version"]
                        and readback["witness_version"] is None and readback["outcome_version"] is None,
                        "read-only recovery with unchanged HEAD, claim and attempt and no witness or outcome")
        inventory = case["direct_s3_version_inventory"]
        require(inventory["complete"] and inventory["all_rows_scoped"] and inventory["delete_markers"] == 0,
                "complete, marker-free fault case inventory")
        versions = inventory["versions"]
        heads = [row for row in versions if row["object_role"] == "authority_head"]
        require(len(heads) == 1 + applied and sum(row["latest"] for row in heads) == 1,
                "only one new HEAD version in the applied case")
        for row in heads:
            token = selected if row["latest"] else original
            require(row["etag"] == token["e_tag"] and row["version_id"] == token["version"],
                    "version inventory matches direct HEAD identity")
        for role in ("claim", "attempt", "witness", "outcome"):
            stored = [row for row in versions if row["object_role"] == role]
            if role in ("claim", "attempt"):
                token = outcome_version(initial[f"{role}_version"])
                require(len(stored) == 1 and stored[0]["latest"]
                        and stored[0]["etag"] == token["e_tag"] and stored[0]["version_id"] == token["version"],
                        "version inventory confirms accepted claim and attempt")
            else:
                require(not stored, "no historical witness or linked outcome")
    require(len(set(match.values())) == 1, "matched original and proposed HEAD bytes and If-Match")


def sanitize(case):
    def token_hashes(token):
        return {"etag_sha256": digest(token["e_tag"]), "version_id_sha256": digest(token["version"])}

    case = deepcopy(case)
    if case["approved_head_version"] is not None:
        case["approved_head_version"] = token_hashes(case["approved_head_version"])
    for row in case.get("wire_head_put_attempts", []):
        row["precondition_etag_sha256"] = digest(row.pop("if_match"))
        row["upstream_etag_sha256"] = digest(row.pop("upstream_etag"))
        row["upstream_version_id_sha256"] = digest(row.pop("upstream_version_id"))
    for row in case["direct_s3_version_inventory"]["versions"]:
        row["etag_sha256"] = digest(row.pop("etag"))
        row["version_id_sha256"] = digest(row.pop("version_id"))
    for phase in case["phases"].values():
        if phase["exit"] is not None:
            phase["exit"] = {"phase": phase["exit"]["phase"], "os_exit": phase["exit"]["os_exit"]}
        phase["adapter_success_versions"] = [
            token_hashes(outcome_version(token)) for token in phase["adapter_success_versions"]
        ]
        for key, value in phase["independent_read"].items():
            if key.endswith("_version") and value is not None:
                phase["independent_read"][key] = token_hashes(outcome_version(value))
    return case


def main():
    scratch, actor, output = map(Path, sys.argv[1:])
    (root,) = [path for path in scratch.iterdir() if (path / "exact-witness").is_dir()]
    require(not subprocess.check_output(
        ["git", "status", "--porcelain", "--untracked-files=all"], text=True
    ).strip(), "clean checked-out source tree")
    checkout, tree = subprocess.check_output(
        ["git", "rev-parse", "HEAD", "HEAD^{tree}"], text=True
    ).splitlines()
    require(checkout == os.environ["SOURCE_HEAD"], "exact head checkout")
    binary = sha256(actor)
    require(binary == os.environ["ACTOR_SHA256"], "tested binary hash")
    emulator = os.environ["EMULATOR_IMAGE"]
    require(os.environ["AWS_ENDPOINT"] == "http://127.0.0.1:9000"
            and os.environ["ARCO_RECOVERY_S3_BUCKET"] == "arco-conformance"
            and os.environ["AWS_REGION"] == "us-east-1"
            and emulator.startswith("pgsty/minio:") and "@sha256:" in emulator, "loopback target")
    observations = fault_observations(root, scratch, os.environ["ARCO_RECOVERY_S3_PREFIX"])
    output.mkdir()
    wire = output / "wire-observations.json"
    transport = output / "transport-observations.json"
    wire_rows = {name: sanitize(observations[name]) for name in WIRE_CASES}
    transport_rows = {name: sanitize(observations[name]) for name in TRANSPORT_CASES}
    wire.write_text(json.dumps(wire_rows, indent=2) + "\n")
    transport.write_text(json.dumps(transport_rows, indent=2) + "\n")
    write_manifest(output, checkout, tree, binary, [wire, transport])
    require(os.environ["RECOVERY_ACTOR_STATUS"] == "0", "recovery process test passed")
    proof = load(root / "exact-witness" / "race.verified.json")
    require(proof["both_ready_before_first_dispatch"] is True, "both actors ready before dispatch")
    actors = []
    for phase, status, row in zip(RACE, (200, 412), proof["actors"], strict=True):
        expected = {
            "phase": phase,
            "outcome_get_status": 404,
            "witness_get_status": 200,
            "witness_bytes_match": True,
            "witness_version_matches": True,
            "if_none_match": "*",
            "put_status": status,
            "loser_reread_matching_outcome": status == 412,
        }
        require(row == expected, "exact pinned witness and conditional PUT by each actor")
        actors.append({key: value for key, value in expected.items() if key != "if_none_match"}
                      | {"if_none_match_star": True})
    scope = os.environ["ARCO_RECOVERY_S3_PREFIX"] + "/exact-witness/"
    inventory = verify_inventory(root, load(scratch / "exact-witness.versions.json"), scope)
    cases = verify_actors(root)
    verify_faults(root, observations)
    summary = {
        "actors_retired": sum(case["processes_retired"] for case in cases.values()) + 3 * len(observations),
        "wire_cases": list(WIRE_CASES),
        "transport_cases": list(TRANSPORT_CASES),
        "cases": cases,
        "race": {"both_ready_before_first_dispatch": True, "actors": actors},
        "version_inventory": inventory,
    }
    evidence = output / "qualification.json"
    evidence.write_text(json.dumps(summary, indent=2) + "\n")
    write_manifest(output, checkout, tree, binary, [wire, transport, evidence])
    require(load(evidence) == summary and load(wire) == wire_rows
            and load(transport) == transport_rows, "export verification")


def write_manifest(output, checkout, tree, binary, files):
    emulator = os.environ["EMULATOR_IMAGE"]
    manifest = {
        "source_head_sha": os.environ["SOURCE_HEAD"],
        "checkout_sha": checkout,
        "checkout_tree": tree,
        "binary_sha256": binary,
        "cargo_lock_sha256": sha256(Path("Cargo.lock")),
        "rust_toolchain_file_sha256": sha256(Path("rust-toolchain.toml")),
        "rustc": subprocess.check_output(["rustc", "-Vv"], text=True).strip(),
        "cargo": subprocess.check_output(["cargo", "-V"], text=True).strip(),
        "target": {"kind": "versioned_loopback_s3_emulator",
                   "emulator_image_digest": emulator.rsplit("@", 1)[1], "addressing": "path-style",
                   "transport": "http", "aws_tls_qualified": False},
        "evidence": {path.name: sha256(path) for path in files},
    }
    manifest_path = output / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    require(load(manifest_path) == manifest
            and all(sha256(path) == manifest["evidence"][path.name] for path in files), "manifest verification")


if __name__ == "__main__":
    main()
