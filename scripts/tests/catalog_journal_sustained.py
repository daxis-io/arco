#!/usr/bin/env python3
"""Run a bounded concurrent hot-root stock versus journal pilot on S3."""

import argparse
import json
import math
import os
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
from pathlib import Path

from catalog_journal_staging import ROOT, Run, Staging, digest, make_target, require, save

JOURNAL_WORKSPACE = "catalog-journal-sustained"
STOCK_WORKSPACE = "catalog-stock-sustained"


def percentile(values, percentage):
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * percentage / 100) - 1)]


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


def call(run, label, command, *args, workspace, require_success=False):
    return run.call(
        label,
        command,
        *args,
        workspace=workspace,
        require_success=require_success,
    )


def initialize(run, workspace, prefix):
    require(
        call(run, f"{prefix}-init", "journal-init", workspace=workspace, require_success=True)
        == {"status": "initialized"},
        f"{prefix}: journal initialization failed",
    )
    seed = call(
        run,
        f"{prefix}-seed",
        "journal-create",
        "hot",
        "seed",
        f"{prefix}-seed",
        workspace=workspace,
        require_success=True,
    )
    require(seed["status"] == "applied", f"{prefix}: journal seed failed")


def initialize_stock(run, workspace):
    require(
        call(
            run,
            "stock-init",
            "stock-init",
            workspace=workspace,
            require_success=True,
        )
        == {"status": "initialized"},
        "stock initialization failed",
    )
    seed = call(
        run,
        "stock-seed",
        "catalog-create",
        "hot",
        "seed",
        "stock-seed",
        workspace=workspace,
        require_success=True,
    )
    require(seed["status"] == "returned", "stock seed failed")


def invoke(run, arm, index, command, args, workspace, retries):
    started = time.monotonic()
    conflicts = 0
    backpressure = 0
    for attempt in range(retries + 1):
        record = call(
            run,
            f"{arm}-op-{index:04d}-{command}-{attempt}",
            command,
            *args,
            workspace=workspace,
        )
        if record["exit"] == 0:
            return {
                "elapsed_ms": round((time.monotonic() - started) * 1000, 3),
                "attempts": attempt + 1,
                "conflicts": conflicts,
                "backpressure": backpressure,
                "outcome": record["outcome"],
            }
        stderr = record.get("stderr", "")
        if "CasConflict" in stderr or "CasFailed" in stderr:
            conflicts += 1
            time.sleep(0.03)
            continue
        if "Backpressure" in stderr:
            backpressure += 1
            time.sleep(0.1)
            continue
        raise RuntimeError(f"{record['label']}: non-retryable actor failure")
    raise RuntimeError(f"{arm} operation {index} exhausted {retries} CAS retries")


def maintenance(run, workspace, workers_done, committed, stop, stats):
    label_index = 0
    idle = 0
    while not stop.is_set():
        if not workers_done.is_set() and committed[0] < 2:
            time.sleep(0.05)
            continue
        count = "1" if workers_done.is_set() else "2"
        record = call(
            run,
            f"journal-maint-{label_index:04d}-pack-{count}",
            "journal-pack",
            count,
            workspace=workspace,
        )
        label_index += 1
        if record["exit"] == 0:
            stats["packs"] += 1
            committed[1] += 1
            idle = 0
            if stats["packs"] % 3 == 0:
                consolidated = call(
                    run,
                    f"journal-maint-{label_index:04d}-consolidate",
                    "journal-consolidate",
                    workspace=workspace,
                )
                label_index += 1
                if consolidated["exit"] == 0:
                    stats["consolidations"] += 1
            continue
        stderr = record.get("stderr", "")
        if "selected pack read path" in stderr:
            consolidated = call(
                run,
                f"journal-maint-{label_index:04d}-bound-consolidate",
                "journal-consolidate",
                workspace=workspace,
            )
            label_index += 1
            if consolidated["exit"] == 0:
                stats["consolidations"] += 1
                idle = 0
                continue
        elif "cannot pack" in stderr:
            if workers_done.is_set():
                idle += 1
                if idle >= 3:
                    stop.set()
                    break
            time.sleep(0.08)
            continue
        elif "CasConflict" in stderr or "Precondition" in stderr:
            time.sleep(0.08)
            continue
        else:
            stats["error"] = stderr
            stop.set()
            break


def run_arm(run, arm, workspace, mutations, workers, retries, journal):
    operations = []
    workers_done = threading.Event()
    stop = threading.Event()
    committed = [0, 0]
    maintenance_stats = {"packs": 0, "consolidations": 0, "error": ""}
    maintenance_thread = None
    if journal:
        maintenance_thread = threading.Thread(
            target=maintenance,
            args=(run, workspace, workers_done, committed, stop, maintenance_stats),
            daemon=True,
        )
        maintenance_thread.start()

    def task(index):
        suffix = f"{index:04d}"
        name = f"orders_{suffix}"
        renamed = f"orders_v2_{suffix}"
        create = invoke(
            run,
            arm,
            index,
            "journal-create" if journal else "catalog-create",
            ("hot", name, f"{arm}-create-{suffix}"),
            workspace,
            retries,
        )
        rename = invoke(
            run,
            arm,
            index,
            "journal-rename" if journal else "catalog-rename",
            ("hot", name, renamed, f"{arm}-rename-{suffix}"),
            workspace,
            retries,
        )
        require(
            create["outcome"]["table"]["id"] == rename["outcome"]["table"]["id"],
            f"{arm} rename changed table identity for {suffix}",
        )
        committed[0] += 2
        operations.extend(
            [
                {
                    "elapsed_ms": create["elapsed_ms"],
                    "attempts": create["attempts"],
                    "conflicts": create["conflicts"],
                    "backpressure": create["backpressure"],
                },
                {
                    "elapsed_ms": rename["elapsed_ms"],
                    "attempts": rename["attempts"],
                    "conflicts": rename["conflicts"],
                    "backpressure": rename["backpressure"],
                },
            ]
        )

    try:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = [executor.submit(task, index) for index in range(1, mutations + 1)]
            for future in futures:
                future.result()
    finally:
        workers_done.set()
        if maintenance_thread:
            maintenance_thread.join(timeout=180)
            stop.set()
            require(not maintenance_thread.is_alive(), "journal maintenance did not drain")
            require(not maintenance_stats["error"], maintenance_stats["error"])

    return {
        "foreground_mutations": len(operations),
        "latency_ms": {
            "p50": percentile([row["elapsed_ms"] for row in operations], 50),
            "p95": percentile([row["elapsed_ms"] for row in operations], 95),
            "p99": percentile([row["elapsed_ms"] for row in operations], 99),
            "max": max(row["elapsed_ms"] for row in operations),
        },
        "foreground_attempts": sum(row["attempts"] for row in operations),
        "cas_conflicts": sum(row["conflicts"] for row in operations),
        "backpressure_retries": sum(row["backpressure"] for row in operations),
        "maintenance": maintenance_stats,
    }


def summarize_http(run, workspace):
    records = [record for record in run.trials if record["workspace"] == workspace]
    methods = Counter()
    responses = Counter()
    for record in records:
        methods.update(record["http"]["methods"])
        responses.update(record["http"]["responses"])
    return {
        "records": len(records),
        "attempts": sum(record["http"]["attempts"] for record in records),
        "methods": dict(methods),
        "responses": dict(responses),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("actor", type=Path)
    parser.add_argument("--base-target", type=Path, required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--mutations", type=int, default=16)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--cas-retries", type=int, default=32)
    parser.add_argument("--actor-timeout", type=int, default=45)
    args = parser.parse_args()
    require(__debug__, "assertions required")
    require(1 <= args.mutations <= 32, "mutations must be between 1 and 32")
    require(1 <= args.workers <= 8, "workers must be between 1 and 8")
    require(1 <= args.cas_retries <= 32, "cas-retries must be between 1 and 32")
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
        initialize(run, JOURNAL_WORKSPACE, "journal")
        journal = run_arm(run, "journal", JOURNAL_WORKSPACE, args.mutations, args.workers, args.cas_retries, True)
        initialize_stock(run, STOCK_WORKSPACE)
        stock = run_arm(run, "stock", STOCK_WORKSPACE, args.mutations, args.workers, args.cas_retries, False)
        objects = list_objects(target)
        summary = {
            "status": "passed",
            "campaign": "sustained-hot-root-stock-vs-journal",
            "mutations_per_arm": args.mutations,
            "workers": args.workers,
            "cas_retries": args.cas_retries,
            "actor_timeout": args.actor_timeout,
            "actor_sha256": actor_sha256,
            "source_head": source_head,
            "target_prefix": target.prefix,
            "bucket": target.bucket,
            "arms": {
                "journal": {**journal, "http": summarize_http(run, JOURNAL_WORKSPACE)},
                "stock": {**stock, "http": summarize_http(run, STOCK_WORKSPACE)},
            },
            "final_objects": len(objects),
            "final_object_bytes": sum(row["bytes"] for row in objects),
        }
        save(evidence / "summary.json", summary)
        print(json.dumps(summary, indent=2))
    except Exception as exc:
        save(evidence / "failed.json", {"error": str(exc), "source_head": source_head})
        raise


if __name__ == "__main__":
    main()
