#!/usr/bin/env python3
"""Run a matched stock control/v1 versus journal-and-pack S3 pilot."""

import argparse
import json
import math
import os
import subprocess
from collections import Counter
from pathlib import Path

from catalog_journal_staging import ROOT, Run, Staging, digest, make_target, require, save

JOURNAL_WORKSPACE = "catalog-journal-hot"
STOCK_WORKSPACE = "catalog-stock-hot"


def percentile(values, percentage):
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * percentage / 100) - 1)]


def call(run, arm, index, command, *args, workspace, tag=None):
    return run.call(
        f"{arm}-{index:03d}-{tag or command}",
        command,
        *args,
        workspace=workspace,
    )


def prepare(run):
    require(
        call(run, "journal", 0, "journal-init", workspace=JOURNAL_WORKSPACE)
        == {"status": "initialized"},
        "journal initialization failed",
    )
    seed = call(
        run,
        "journal",
        0,
        "journal-create",
        "hot",
        "seed",
        "journal-seed",
        workspace=JOURNAL_WORKSPACE,
    )
    require(seed["status"] == "applied", "journal seed failed")

    require(
        call(run, "stock", 0, "stock-init", workspace=STOCK_WORKSPACE)
        == {"status": "initialized"},
        "stock initialization failed",
    )
    stock_seed = call(
        run,
        "stock",
        0,
        "catalog-create",
        "hot",
        "seed",
        "stock-seed",
        workspace=STOCK_WORKSPACE,
    )
    require(stock_seed["status"] == "returned", "stock seed failed")


def exercise_pair(run, index, consolidate_every):
    suffix = f"{index:03d}"
    journal_name = f"orders_{suffix}"
    journal_renamed = f"orders_v2_{suffix}"
    stock_name = f"orders_{suffix}"
    stock_renamed = f"orders_v2_{suffix}"

    journal_create = call(
        run,
        "journal",
        index,
        "journal-create",
        "hot",
        journal_name,
        f"journal-create-{suffix}",
        workspace=JOURNAL_WORKSPACE,
    )
    journal_rename = call(
        run,
        "journal",
        index,
        "journal-rename",
        "hot",
        journal_name,
        journal_renamed,
        f"journal-rename-{suffix}",
        workspace=JOURNAL_WORKSPACE,
    )
    require(
        journal_create["table"]["id"] == journal_rename["table"]["id"],
        "journal rename changed table identity",
    )
    replay = call(
        run,
        "journal",
        index,
        "journal-create",
        "hot",
        journal_name,
        f"journal-create-{suffix}",
        workspace=JOURNAL_WORKSPACE,
        tag="journal-replay",
    )
    require(replay["status"] == "replayed", "journal replay failed")
    before = call(
        run,
        "journal",
        index,
        "journal-read",
        "hot",
        str(journal_rename["revision"]),
        journal_rename["witness"],
        workspace=JOURNAL_WORKSPACE,
        tag="journal-read-before-pack",
    )
    require(before["status"] == "read", "journal pre-pack read failed")
    if consolidate_every and (index - 1) % consolidate_every == 0:
        require(
            call(
                run,
                "journal",
                index,
                "journal-consolidate",
                workspace=JOURNAL_WORKSPACE,
            )
            == {"status": "consolidated"},
            "journal consolidation failed",
        )
    require(
        call(
            run,
            "journal",
            index,
            "journal-pack",
            "2",
            workspace=JOURNAL_WORKSPACE,
        )
        == {"status": "packed"},
        "journal pack failed",
    )
    after = call(
        run,
        "journal",
        index,
        "journal-read",
        "hot",
        str(journal_rename["revision"]),
        journal_rename["witness"],
        workspace=JOURNAL_WORKSPACE,
        tag="journal-read-after-pack",
    )
    require(after == before, "journal pack changed the exact read")

    stock_create = call(
        run,
        "stock",
        index,
        "catalog-create",
        "hot",
        stock_name,
        f"stock-create-{suffix}",
        workspace=STOCK_WORKSPACE,
    )
    stock_rename = call(
        run,
        "stock",
        index,
        "catalog-rename",
        "hot",
        stock_name,
        stock_renamed,
        f"stock-rename-{suffix}",
        workspace=STOCK_WORKSPACE,
    )
    require(
        stock_create["table"]["id"] == stock_rename["table"]["id"],
        "stock rename changed table identity",
    )
    stock_replay = call(
        run,
        "stock",
        index,
        "catalog-create",
        "hot",
        stock_name,
        f"stock-create-{suffix}",
        workspace=STOCK_WORKSPACE,
        tag="stock-replay",
    )
    require(stock_replay["status"] == "returned", "stock replay failed")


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
    return {
        "key_count": listing.get("KeyCount", 0),
        "is_truncated": listing.get("IsTruncated", False),
        "objects": [
            {"key": row["Key"], "bytes": row.get("Size", 0)}
            for row in listing.get("Contents", [])
            if "Key" in row
        ],
    }


def summarize(run, pairs, target):
    arms = {}
    objects = list_objects(target)["objects"]
    for arm, workspace in (("journal", JOURNAL_WORKSPACE), ("stock", STOCK_WORKSPACE)):
        records = [row for row in run.trials if row["workspace"] == workspace]
        if arm == "journal":
            mutations = [
                row
                for row in records
                if (
                    row["label"].endswith("-journal-create")
                    and row["command"][2] != "seed"
                )
                or row["label"].endswith("-journal-rename")
            ]
        else:
            mutations = [
                row
                for row in records
                if (
                    row["label"].endswith("-catalog-create")
                    and row["command"][2] != "seed"
                )
                or row["label"].endswith("-catalog-rename")
            ]
        responses = Counter()
        methods = Counter()
        for row in records:
            methods.update(row["http"]["methods"])
            responses.update(row["http"]["responses"])
        scoped_objects = [
            row for row in objects if f"workspace={workspace}/" in row["key"]
        ]
        latencies = [row["elapsed_ms"] for row in mutations]
        arms[arm] = {
            "records": len(records),
            "foreground_mutations": len(mutations),
            "latency_ms": {
                "p50": percentile(latencies, 50),
                "p95": percentile(latencies, 95),
                "max": max(latencies),
            },
            "http": {
                "attempts": sum(row["http"]["attempts"] for row in records),
                "methods": dict(methods),
                "responses": dict(responses),
            },
            "final_objects": len(scoped_objects),
            "final_object_bytes": sum(row["bytes"] for row in scoped_objects),
            "final_object_bytes_per_pair": sum(row["bytes"] for row in scoped_objects)
            / pairs,
        }
    return arms


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("actor", type=Path)
    parser.add_argument("--base-target", type=Path, required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--pairs", type=int, default=4)
    parser.add_argument("--consolidate-every", type=int, default=0)
    parser.add_argument("--actor-timeout", type=int, default=45)
    args = parser.parse_args()
    require(__debug__, "assertions required")
    require(3 <= args.pairs <= 8, "pairs must be between 3 and 8")
    require(
        args.consolidate_every == 0 or args.consolidate_every >= 2,
        "consolidate-every must be zero or at least two",
    )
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
        prepare(run)
        for index in range(1, args.pairs + 1):
            exercise_pair(run, index, args.consolidate_every)
        summary = {
            "status": "passed",
            "campaign": "matched-stock-vs-journal-pilot",
            "pairs": args.pairs,
            "consolidate_every": args.consolidate_every,
            "actor_timeout": args.actor_timeout,
            "actor_sha256": actor_sha256,
            "source_head": source_head,
            "target_prefix": target.prefix,
            "bucket": target.bucket,
            "arms": summarize(run, args.pairs, target),
        }
        save(evidence / "summary.json", summary)
        print(json.dumps(summary, indent=2))
    except Exception as exc:
        save(evidence / "failed.json", {"error": str(exc), "source_head": source_head})
        raise


if __name__ == "__main__":
    main()
