"""Verify and export the loopback recovery proof without copying private traces."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

CASES = {
    "claim-only": ("claim", 71, "claimed_attempt_missing"),
    "unapplied-cas": ("head-unapplied", 72, "unresolved"),
    "applied-handler-interrupted": ("head-handler-interrupted", 73, "unresolved"),
    "exact-witness": ("witness", 74, "committed"),
    "superseded-witness": ("witness", 74, "unresolved"),
}
RACE = ("reconcile-race-left", "reconcile-race-right")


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


def outcome_version(token):
    record = json.loads(token)
    require(record["version"] not in ("", "null", None) and record["e_tag"], "exact S3 token")
    return record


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


def main():
    scratch, actor, output = map(Path, sys.argv[1:])
    (root,) = [path for path in scratch.iterdir() if (path / "exact-witness").is_dir()]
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
        actors.append(expected)
    scope = os.environ["ARCO_RECOVERY_S3_PREFIX"] + "/exact-witness/"
    inventory = verify_inventory(root, load(scratch / "versions.json"), scope)
    emulator = os.environ["EMULATOR_IMAGE"]
    require(os.environ["AWS_ENDPOINT"] == "http://127.0.0.1:9000"
            and os.environ["ARCO_RECOVERY_S3_BUCKET"] == "arco-conformance"
            and emulator.startswith("pgsty/minio:") and "@sha256:" in emulator, "loopback target")
    cases = verify_actors(root)
    checkout, tree = subprocess.check_output(
        ["git", "rev-parse", "HEAD", "HEAD^{tree}"], text=True
    ).splitlines()
    require(checkout == os.environ["SOURCE_HEAD"], "exact head checkout")
    binary = sha256(actor)
    require(binary == os.environ["ACTOR_SHA256"], "tested binary hash")
    summary = {
        "actors_retired": sum(case["processes_retired"] for case in cases.values()),
        "cases": cases,
        "race": {"both_ready_before_first_dispatch": True, "actors": actors},
        "version_inventory": inventory,
    }
    output.mkdir()
    evidence = output / "qualification.json"
    evidence.write_text(json.dumps(summary, indent=2) + "\n")
    manifest = {
        "source_head_sha": os.environ["SOURCE_HEAD"],
        "checkout_sha": checkout,
        "checkout_tree": tree,
        "binary_sha256": binary,
        "cargo_lock_sha256": sha256(Path("Cargo.lock")),
        "rust_toolchain_file_sha256": sha256(Path("rust-toolchain.toml")),
        "rustc": subprocess.check_output(["rustc", "-Vv"], text=True).strip(),
        "cargo": subprocess.check_output(["cargo", "-V"], text=True).strip(),
        "target": {"kind": "versioned_loopback_s3_emulator", "container_image": emulator,
                   "endpoint": "http://127.0.0.1:9000", "addressing": "path-style"},
        "evidence": {evidence.name: sha256(evidence)},
    }
    manifest_path = output / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    require(load(evidence) == summary and load(manifest_path) == manifest
            and sha256(evidence) == manifest["evidence"][evidence.name], "export verification")


if __name__ == "__main__":
    main()
