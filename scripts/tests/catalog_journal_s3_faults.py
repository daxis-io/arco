#!/usr/bin/env python3
"""Run real-S3 lost-acknowledgment and same-HEAD race checks."""

import argparse
import json
import os
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from catalog_journal_staging import ROOT, Run, Staging, digest, make_target, require, save

LOST_WORKSPACE = "catalog-journal-lost-ack"
RACE_WORKSPACE = "catalog-journal-race"


def record_for(run, label):
    return next(record for record in run.trials if record["label"] == label)


def initialize(run, workspace, label):
    outcome = run.call(label + "-init", "journal-init", workspace=workspace)
    require(outcome == {"status": "initialized"}, f"{label}: initialization failed")
    outcome = run.call(
        label + "-seed",
        "journal-create",
        "hot",
        "seed",
        label + "-seed",
        workspace=workspace,
    )
    require(outcome["status"] == "applied", f"{label}: seed failed")


def list_objects(target):
    from moraine_one_put_staging import aws

    listing = aws(
        [
            "s3api",
            "list-objects-v2",
            "--bucket",
            target.bucket,
            "--prefix",
            target.prefix + "/",
            "--max-keys",
            "1000",
            "--no-paginate",
        ],
        target.cli_env(),
    )
    return [
        {"key": row["Key"], "bytes": row.get("Size", 0)}
        for row in listing.get("Contents", [])
        if "Key" in row
    ]


def exercise(run, evidence):
    initialize(run, LOST_WORKSPACE, "lost-ack")
    lost = run.call(
        "lost-ack-create",
        "journal-create",
        "hot",
        "orders",
        "lost-ack-request",
        workspace=LOST_WORKSPACE,
        extra_env={"MORAINE_DROP_HEAD_ACK": "1"},
        require_success=False,
    )
    require(lost["exit"] == 97, "lost-ack actor did not stop at the successful HEAD PUT")
    require(
        lost["http"]["responses"].get("PUT 200", 0) == 1,
        "lost-ack receipt did not record the applied HEAD PUT",
    )
    lost_replay = run.call(
        "lost-ack-replay",
        "journal-create",
        "hot",
        "orders",
        "lost-ack-request",
        workspace=LOST_WORKSPACE,
    )
    require(lost_replay["status"] == "replayed", "lost-ack replay did not recover the mutation")
    require(
        record_for(run, "lost-ack-replay")["http"]["methods"].get("PUT", 0) == 0,
        "lost-ack replay issued a write",
    )

    initialize(run, RACE_WORKSPACE, "race")
    barrier = evidence / "same-head-race-barrier"
    barrier.mkdir(mode=0o700)
    race_env = {
        "MORAINE_RACE_DIR": str(barrier),
        "MORAINE_RACE_PARTICIPANTS": "2",
    }

    def race_call(participant, name, request_id):
        return run.call(
            f"race-{participant}",
            "journal-create",
            "hot",
            name,
            request_id,
            workspace=RACE_WORKSPACE,
            extra_env={**race_env, "MORAINE_RACE_PARTICIPANT": participant},
            require_success=False,
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(race_call, "a", "winner_a", "race-request-a"),
            executor.submit(race_call, "b", "winner_b", "race-request-b"),
        ]
        results = [future.result() for future in futures]
    successes = [result for result in results if "outcome" in result]
    failures = [result for result in results if "outcome" not in result]
    require(len(successes) == 1 and len(failures) == 1, "race did not produce one winner and one loser")
    loser = failures[0]
    require(loser["exit"] != 0, "race loser unexpectedly succeeded")
    conditional_failures = sum(
        loser["http"]["responses"].get(f"PUT {status}", 0) for status in (409, 412)
    )
    require(conditional_failures == 1, "race loser did not receive a conditional HEAD failure")
    winner = successes[0]["outcome"]
    winner_record = successes[0]
    winner_name, winner_request = winner_record["command"][2:4]
    race_replay = run.call(
        "race-winner-replay",
        "journal-create",
        "hot",
        winner_name,
        winner_request,
        workspace=RACE_WORKSPACE,
    )
    require(race_replay["status"] == "replayed", "race winner replay failed")
    require(
        record_for(run, "race-winner-replay")["http"]["methods"].get("PUT", 0) == 0,
        "race winner replay issued a write",
    )
    read = run.call(
        "race-exact-read",
        "journal-read",
        "hot",
        str(winner["revision"]),
        winner["witness"],
        workspace=RACE_WORKSPACE,
    )
    require(
        read["value"][winner["table"]["name"]] == winner["table"]["id"],
        "race winner is not present in the selected exact revision",
    )
    return {
        "lost_ack": {
            "actor_exit": lost["exit"],
            "applied_head_puts": lost["http"]["responses"].get("PUT 200", 0),
            "replay_status": lost_replay["status"],
            "replay_puts": record_for(run, "lost-ack-replay")["http"]["methods"].get("PUT", 0),
        },
        "same_head_race": {
            "winner": winner["table"],
            "loser_stderr": loser.get("stderr", ""),
            "loser_put_conditional_failure": conditional_failures,
            "replay_status": race_replay["status"],
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("actor", type=Path)
    parser.add_argument("--base-target", type=Path, required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--actor-timeout", type=int, default=45)
    args = parser.parse_args()
    require(__debug__, "assertions required")
    require(5 <= args.actor_timeout <= 300, "actor timeout must be between 5 and 300 seconds")
    actor = args.actor.resolve(strict=True)
    evidence = args.evidence.resolve()
    require(not evidence.is_relative_to(ROOT), "use private evidence outside the checkout")
    require(not evidence.exists(), "evidence directory must be new")
    os.umask(0o077)
    evidence.mkdir(mode=0o700, parents=True)
    actor_sha256 = digest(actor)
    source_head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    target_input = make_target(args.base_target.resolve(strict=True), evidence, args.prefix)
    target = Staging(target_input, evidence)
    target.admit()
    run = Run(
        target,
        str(actor),
        evidence,
        actor_timeout=args.actor_timeout,
        actor_sha256=actor_sha256,
        source_head=source_head,
    )
    try:
        summary = {
            "status": "passed",
            "campaign": "catalog-journal-real-s3-faults",
            "actor_timeout": args.actor_timeout,
            "actor_sha256": actor_sha256,
            "source_head": source_head,
            "target_prefix": target.prefix,
            "bucket": target.bucket,
            "faults": exercise(run, evidence),
            "objects": list_objects(target),
        }
        save(evidence / "summary.json", summary)
        print(json.dumps(summary, indent=2))
    except Exception as exc:
        save(evidence / "failed.json", {"error": str(exc), "source_head": source_head})
        raise


if __name__ == "__main__":
    main()
