#!/usr/bin/env python3
"""Run the four attached-writer arms against one scoped staging S3 target."""

import argparse
import json
import os
import subprocess
from pathlib import Path

from catalog_journal_staging import ROOT, Run, Staging, digest, make_target, require, save


def percentile(values, quantile):
    ordered = sorted(values)
    rank = max(1, min(len(ordered), int((quantile * len(ordered)) + 0.999999)))
    return ordered[rank - 1]


def stats(values):
    return {
        "samples": len(values),
        "p50_us": percentile(values, 0.50),
        "p95_us": percentile(values, 0.95),
        "p99_us": percentile(values, 0.99),
        "max_us": max(values),
    }


def http_totals(trials):
    methods = {}
    attempts = 0
    for trial in trials:
        http = trial.get("http", {})
        attempts += http.get("attempts", 0)
        for method, count in http.get("methods", {}).items():
            methods[method] = methods.get(method, 0) + count
    return {"attempts": attempts, "methods": methods}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arco-actor", type=Path, required=True)
    parser.add_argument("--slatedb-actor", type=Path, required=True)
    parser.add_argument("--base-target", type=Path, required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--mutations", type=int, default=16)
    parser.add_argument(
        "--arrival-spacing-us",
        type=int,
        default=0,
        help="deterministic nondecreasing spacing between concurrent submissions",
    )
    parser.add_argument("--actor-timeout", type=int, default=180)
    args = parser.parse_args()
    require(4 <= args.mutations <= 256, "mutations must be between 4 and 256")
    require(args.arrival_spacing_us >= 0, "arrival spacing must be non-negative")
    require(args.actor_timeout > 1, "actor timeout must be greater than one second")
    last_offset_us = (args.mutations - 1) * args.arrival_spacing_us
    require(
        last_offset_us < (args.actor_timeout - 1) * 1_000_000,
        "arrival trace must finish at least one second before the actor timeout",
    )
    require(__debug__, "assertions required")
    arco_actor = args.arco_actor.resolve(strict=True)
    slatedb_actor = args.slatedb_actor.resolve(strict=True)
    evidence = args.evidence.resolve()
    require(not evidence.is_relative_to(ROOT), "use private evidence outside the checkout")
    require(not evidence.exists(), "evidence directory must be new")
    os.umask(0o077)
    evidence.mkdir(mode=0o700, parents=True)
    source_head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    target_input = make_target(args.base_target.resolve(strict=True), evidence, args.prefix)
    target = Staging(target_input, evidence)
    target.admit()
    arco = Run(
        target,
        str(arco_actor),
        evidence,
        actor_timeout=args.actor_timeout,
        actor_sha256=digest(arco_actor),
        source_head=source_head,
    )
    slatedb = Run(
        target,
        str(slatedb_actor),
        evidence,
        actor_timeout=args.actor_timeout,
        actor_sha256=digest(slatedb_actor),
        source_head=source_head,
    )
    try:
        arrival_trace = ",".join(
            str(index * args.arrival_spacing_us) for index in range(args.mutations)
        )
        arco.call("arm-a-init", "sealed-init", workspace="writer-arm-a")
        independent = []
        for index in range(args.mutations):
            receipt = arco.call(
                f"arm-a-{index:04}",
                "sealed-append",
                f"arm-a-{index:04}",
                f"arm-a-request-{index:04}",
                f"catalog/arm-a-{index:04}",
                f"table-arm-a-{index:04}",
                workspace="writer-arm-a",
            )
            require(receipt["status"] == "applied", "independent Arco mutation failed")
            independent.append(arco.trials[-1]["elapsed_ms"] * 1000.0)

        arco.call("arm-b-init", "sealed-init", workspace="writer-arm-b")
        attached = arco.call(
            "arm-b-batch",
            "sealed-scheduled",
            "arm-b",
            str(args.mutations),
            "arm-b",
            "1",
            arrival_trace,
            workspace="writer-arm-b",
        )
        require(attached["status"] == "scheduled_applied", "attached Arco scheduler failed")

        slate_100 = slatedb.call(
            "arm-c-scheduled",
            "slatedb-scheduled",
            str(args.mutations),
            "arm-c",
            arrival_trace,
            workspace="writer-arm-c",
            extra_env={"SLATEDB_FLUSH_INTERVAL_MS": "100"},
        )
        require(slate_100["status"] == "scheduled_applied", "SlateDB 100 ms scheduler failed")

        slate_1 = slatedb.call(
            "arm-d-scheduled",
            "slatedb-scheduled",
            str(args.mutations),
            "arm-d",
            arrival_trace,
            workspace="writer-arm-d",
            extra_env={"SLATEDB_FLUSH_INTERVAL_MS": "1"},
        )
        require(slate_1["status"] == "scheduled_applied", "SlateDB 1 ms scheduler failed")

        summary = {
            "status": "passed",
            "benchmark": "sealed-wal-attached-writer-four-arms-s3",
            "source_head": source_head,
            "arco_actor_sha256": digest(arco_actor),
            "slatedb_actor_sha256": digest(slatedb_actor),
            "bucket": target.bucket,
            "target_prefix": target.prefix,
            "mutations_per_arm": args.mutations,
            "arrival_trace_us": [
                index * args.arrival_spacing_us for index in range(args.mutations)
            ],
            "arms": {
                "arco_independent": {
                    "architecture": "fresh process and attach per mutation; untraced sequential control",
                    "latency": stats(independent),
                    "http": http_totals(arco.trials[: args.mutations + 1]),
                },
                "arco_attached": {
                    "architecture": "one attached owner, bounded queue with 1 ms flush",
                    "latency": stats(attached["samples_us"]),
                    "batch_service": {
                        "batch_elapsed_us": attached["batch_elapsed_us"],
                        "amortized_service_us_per_mutation": attached[
                            "amortized_service_us_per_mutation"
                        ],
                    },
                    "http": http_totals([arco.trials[-1]]),
                },
                "slatedb_flush_100ms": {
                    "architecture": "one shared SlateDB writer, concurrent callers serialized by the writer, 100 ms flush",
                    "latency": stats(slate_100["samples_us"]),
                    "batch_service": {
                        "batch_elapsed_us": slate_100["batch_elapsed_us"],
                        "amortized_service_us_per_mutation": slate_100[
                            "amortized_service_us_per_mutation"
                        ],
                    },
                    "http": "not instrumented: SlateDB uses object_store 0.14",
                },
                "slatedb_flush_1ms": {
                    "architecture": "one shared SlateDB writer, concurrent callers serialized by the writer, 1 ms flush",
                    "latency": stats(slate_1["samples_us"]),
                    "batch_service": {
                        "batch_elapsed_us": slate_1["batch_elapsed_us"],
                        "amortized_service_us_per_mutation": slate_1[
                            "amortized_service_us_per_mutation"
                        ],
                    },
                    "http": "not instrumented: SlateDB uses object_store 0.14",
                },
            },
            "limitations": [
                "synthetic key/value mutations, not format-9 catalog commands",
                "SlateDB request accounting is unavailable through Arco's object_store 0.11 observer",
                "one deterministic arrival trace per warm arm; both attached writers serialize durable calls internally",
                "no drained maintenance or pricing result",
            ],
            "trials": len(arco.trials) + len(slatedb.trials),
        }
        save(evidence / "summary.json", summary)
        print(json.dumps(summary, indent=2))
    except Exception as exc:
        save(evidence / "failed.json", {"error": str(exc), "source_head": source_head})
        raise


if __name__ == "__main__":
    main()
