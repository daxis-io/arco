#!/usr/bin/env python3
"""Run a narrow on-demand SlateDB writer lifecycle against scoped S3."""

import argparse
import json
import os
import subprocess
from pathlib import Path

from catalog_journal_staging import ROOT, Run, Staging, digest, list_versions, make_target, require, save
from moraine_one_put_staging import aws


def list_objects(target):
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("actor", type=Path)
    parser.add_argument("--base-target", type=Path, required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--mutations", type=int, default=4)
    parser.add_argument("--actor-timeout", type=int, default=90)
    args = parser.parse_args()
    require(__debug__, "assertions required")
    require(1 <= args.mutations <= 16, "mutations must be between 1 and 16")
    actor = args.actor.resolve(strict=True)
    evidence = args.evidence.resolve()
    require(not evidence.is_relative_to(ROOT), "use private evidence outside the checkout")
    require(not evidence.exists(), "evidence directory must be new")
    os.umask(0o077)
    evidence.mkdir(mode=0o700, parents=True)
    source_head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    target_input = make_target(args.base_target.resolve(strict=True), evidence, args.prefix)
    target = Staging(target_input, evidence)
    target.admit()
    run = Run(
        target,
        str(actor),
        evidence,
        actor_timeout=args.actor_timeout,
        actor_sha256=digest(actor),
        source_head=source_head,
    )
    workspace = "slatedb-writer-smoke"
    try:
        initialized = run.call("slatedb-init", "slatedb-init", workspace=workspace)
        require(initialized["status"] == "initialized", "SlateDB initialization failed")
        mutations = []
        for index in range(1, args.mutations + 1):
            request_id = f"slatedb-create-{index:04d}"
            table = f"orders_{index:04d}"
            result = run.call(
                f"slatedb-create-{index:04d}",
                "slatedb-create",
                table,
                request_id,
                workspace=workspace,
            )
            require(result["status"] == "applied", f"mutation {index} was not applied")
            mutations.append(result)
        replay = run.call(
            "slatedb-replay",
            "slatedb-create",
            "orders_0001",
            "slatedb-create-0001",
            workspace=workspace,
        )
        require(replay["status"] == "replayed", "replay was not idempotent")
        reads = []
        for index in range(1, args.mutations + 1):
            result = run.call(
                f"slatedb-read-{index:04d}",
                "slatedb-read",
                f"orders_{index:04d}",
                workspace=workspace,
            )
            require(result["value"] == f"slatedb-create-{index:04d}", "read mismatch")
            reads.append(result)
        objects = list_objects(target)
        summary = {
            "status": "passed",
            "campaign": "slatedb-on-demand-s3-writer-smoke",
            "workspace": workspace,
            "mutations": args.mutations,
            "source_head": source_head,
            "actor_sha256": digest(actor),
            "target_prefix": target.prefix,
            "bucket": target.bucket,
            "mutations_outcomes": mutations,
            "replay": replay,
            "reads": reads,
            "final_objects": len(objects),
            "final_object_bytes": sum(row["bytes"] for row in objects),
            "http_trace": "not instrumented for SlateDB's object_store 0.14 dependency",
            "version_state": list_versions(target),
        }
        save(evidence / "summary.json", summary)
        print(json.dumps(summary, indent=2))
    except Exception as exc:
        save(evidence / "failed.json", {"error": str(exc), "source_head": source_head})
        raise


if __name__ == "__main__":
    main()
