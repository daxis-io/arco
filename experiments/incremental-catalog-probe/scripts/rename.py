#!/usr/bin/env python3
"""Compare stock, indexed repin and indexed continuation over loopback S3."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts/tests"))
from moraine_one_put_loopback import Actor, Fixture  # noqa: E402


def run(fixture, executable, workspace, command, args):
    with Actor(fixture, executable, command, workspace, f"framed-{command}", args) as actor:
        result, rows = actor.collect()
    assert result["status"] == "passed", result
    return result["value"], rows


def arm(executable, workspace, count):
    fixture = Fixture()
    run_result, trace = run(fixture, executable, workspace, "rename-run", (str(count),))
    acks = run_result["acks"]
    samples = run_result["samples"]
    phases = {}
    previous = 0
    for sample in samples:
        end = sample["attempt_end"]
        assert previous <= end <= len(trace), sample
        rows = trace[previous:end]
        previous = end
        phase = sample["phase"]
        sample["http"] = dict(Counter(row["method"] for row in rows))
        sample["request_body_bytes"] = sum(row["bytes"] for row in rows)
        sample["response_body_bytes"] = sum(row["response_bytes"] for row in rows)
        phases.setdefault(phase, []).append(sample)
        if phase == "foreground":
            puts = [row for row in rows if row["method"] == "PUT"]
            assert len(puts) == (5 if workspace == "rename-stock" else 1), rows
            assert puts[-1]["if_match"] and puts[-1]["applied"], puts
            if workspace != "rename-stock":
                work = sample["work"]["storage"]
                assert work["put_attempts"] == 1, work
                assert (
                    sum(row["method"] == "GET" and row["path"].endswith("/head.json") for row in rows)
                    == work["head_reads"]
                ), rows
    assert len(acks) == len(phases["foreground"]) == count
    if workspace == "rename-repin":
        assert all(s["work"]["storage"]["head_reads"] == 1 for s in phases["foreground"])
    if workspace == "rename-continuation":
        assert phases["foreground"][0]["work"]["storage"]["head_reads"] == 1
        assert all(
            s["work"]["offered_successor"] and s["work"]["storage"]["head_reads"] == 0
            for s in phases["foreground"][1:]
        )
    if workspace != "rename-stock":
        assert len(phases["pack"]) == count // 3 and len(phases["checkpoint"]) == 1
    verification, verify_trace = run(
        fixture, executable, workspace, "rename-verify",
        (str(count), json.dumps(acks, separators=(",", ":"))),
    )
    assert verification["verified"] == count
    assert all(row["method"] in ("GET", "HEAD") for row in verify_trace), verify_trace
    return {
        "phases": phases,
        "unmeasured_seed_history_check_http": dict(Counter(r["method"] for r in trace[previous:])),
        "responses": [ack["response"] for ack in acks],
        "trace": trace,
        "verification_trace": verify_trace,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executable", required=True, type=Path)
    args = parser.parse_args()
    actor = args.executable.resolve(strict=True)
    workloads = {}
    for count in (6, 12):
        arms = {
            workspace: arm(actor, workspace, count)
            for workspace in ("rename-stock", "rename-repin", "rename-continuation")
        }
        reference = arms["rename-stock"]["responses"]
        assert all(result["responses"] == reference for result in arms.values())
        workloads[count] = arms
    with actor.open("rb") as stream:
        actor_sha = hashlib.file_digest(stream, "sha256").hexdigest()
    print(json.dumps({
        "actor_sha256": actor_sha,
        "workloads": workloads,
        "scope": "loopback only, no Parquet or reclamation, scheduled packs between renames",
    }, indent=2))


if __name__ == "__main__":
    main()
