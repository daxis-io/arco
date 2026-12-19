#!/usr/bin/env python3
"""Qualify the experimental sealed WAL owner against a scoped staging S3 prefix."""

import argparse
import json
import os
import subprocess
from pathlib import Path

from catalog_journal_staging import ROOT, Run, Staging, digest, make_target, require, save


WORKSPACE = "sealed-wal-staging"


def exercise_gc(run, first):
    orphan_a = run.call(
        "sealed-gc-seed-a",
        "sealed-gc-seed-orphan",
        first["epoch"],
        str(first["slot"]),
        "orphan-a",
        workspace=WORKSPACE,
    )
    orphan_b = run.call(
        "sealed-gc-seed-b",
        "sealed-gc-seed-orphan",
        first["epoch"],
        str(first["slot"]),
        "orphan-b",
        workspace=WORKSPACE,
    )
    require(
        orphan_a["status"] == orphan_b["status"] == "orphan_seeded",
        "sealed WAL orphan seed failed",
    )
    armed = run.call("sealed-gc-arm", "sealed-gc-arm", workspace=WORKSPACE)
    require(
        armed["status"] == "gc_armed" and armed["candidate_count"] == 2,
        "sealed WAL GC arm mismatch",
    )
    blocked = run.call(
        "sealed-gc-blocked-append",
        "sealed-append",
        "blocked-claim",
        "blocked-request",
        "catalog/blocked",
        "table-blocked",
        workspace=WORKSPACE,
        require_success=False,
    )
    require(
        blocked["exit"] != 0 and "reclamation fence" in blocked["stderr"],
        "sealed WAL GC did not block a new writer",
    )
    partial = run.call(
        "sealed-gc-delete-one", "sealed-gc-delete", "1", workspace=WORKSPACE
    )
    require(
        partial["deleted"] == 1 and partial["remaining"] == 1,
        "sealed WAL partial GC delete mismatch",
    )
    blocked_release = run.call(
        "sealed-gc-release-blocked",
        "sealed-gc-release",
        workspace=WORKSPACE,
        require_success=False,
    )
    require(
        blocked_release["exit"] != 0 and "candidate remains" in blocked_release["stderr"],
        "sealed WAL GC released with a candidate remaining",
    )
    finished = run.call(
        "sealed-gc-delete-rest", "sealed-gc-delete", "99", workspace=WORKSPACE
    )
    require(
        finished["deleted"] == 1 and finished["remaining"] == 0,
        "sealed WAL GC resume mismatch",
    )
    released = run.call("sealed-gc-release", "sealed-gc-release", workspace=WORKSPACE)
    require(released["status"] == "gc_released", "sealed WAL GC release failed")
    after = run.call(
        "sealed-gc-exact-read",
        "sealed-read",
        first["epoch"],
        str(first["slot"]),
        str(first["revision"]),
        first["digest"],
        workspace=WORKSPACE,
    )
    require(
        after["value"] == {"catalog/orders": "table-1"},
        "sealed WAL GC changed exact history",
    )
    resumed = run.call(
        "sealed-gc-resumed-write",
        "sealed-append",
        "post-gc-claim",
        "post-gc-request",
        "catalog/post-gc",
        "table-post-gc",
        workspace=WORKSPACE,
    )
    require(resumed["status"] == "applied", "sealed WAL writer did not resume after GC")
    return {
        "status": "passed",
        "candidate_count": armed["candidate_count"],
        "partial_delete": partial["deleted"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("actor", type=Path)
    parser.add_argument("--base-target", type=Path, required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--actor-timeout", type=int, default=90)
    parser.add_argument("--gc", action="store_true", help="run the sealed WAL GC exercise")
    args = parser.parse_args()
    require(__debug__, "assertions required")
    require(5 <= args.actor_timeout <= 300, "actor timeout must be between 5 and 300 seconds")
    actor = args.actor.resolve(strict=True)
    evidence = args.evidence.resolve()
    require(not evidence.is_relative_to(ROOT), "use private evidence outside the checkout")
    require(not evidence.exists(), "evidence directory must be new")
    os.umask(0o077)
    evidence.mkdir(mode=0o700, parents=True)
    source_head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    actor_sha256 = digest(actor)
    target_input = make_target(
        args.base_target.resolve(strict=True), evidence, args.prefix, enable_gc=args.gc
    )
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
        initialized = run.call("sealed-init", "sealed-init", workspace=WORKSPACE)
        require(initialized == {"status": "initialized"}, "sealed WAL initialization failed")

        first = run.call(
            "sealed-first",
            "sealed-append",
            "claim-a",
            "request-1",
            "catalog/orders",
            "table-1",
            workspace=WORKSPACE,
        )
        require(first["status"] == "applied" and not first["duplicate"], "first append failed")

        second = run.call(
            "sealed-second",
            "sealed-append",
            "claim-b",
            "request-2",
            "catalog/customers",
            "table-2",
            workspace=WORKSPACE,
        )
        require(second["status"] == "applied" and second["revision"] == 2, "successor append failed")

        replay = run.call(
            "sealed-replay",
            "sealed-append",
            "claim-c",
            "request-1",
            "catalog/orders",
            "table-1",
            workspace=WORKSPACE,
        )
        require(
            replay["status"] == "replayed"
            and replay["duplicate"]
            and replay["revision"] == first["revision"]
            and replay["digest"] == first["digest"],
            "replay did not recover the original record",
        )

        lost = run.call(
            "sealed-lost-ack",
            "sealed-append",
            "claim-d",
            "lost-request",
            "catalog/lost",
            "table-lost",
            workspace=WORKSPACE,
            extra_env={"MORAINE_DROP_WAL_ACK": "1"},
            require_success=False,
        )
        require(lost["exit"] == 97, "lost-ack actor did not stop after durable append")
        lost_replay = run.call(
            "sealed-lost-ack-replay",
            "sealed-append",
            "claim-e",
            "lost-request",
            "catalog/lost",
            "table-lost",
            workspace=WORKSPACE,
        )
        require(lost_replay["status"] == "replayed", "lost-ack replay did not recover")

        fenced = run.call("sealed-stale-fence", "sealed-stale-fence", workspace=WORKSPACE)
        require(fenced == {"status": "fenced"}, "stale owner was not fenced")

        race = run.call("sealed-same-head-race", "sealed-same-head-race", workspace=WORKSPACE)
        require(race == {"status": "one_claim_won"}, "same-HEAD race did not have one winner")

        first_read = run.call(
            "sealed-read-first",
            "sealed-read",
            first["epoch"],
            str(first["slot"]),
            str(first["revision"]),
            first["digest"],
            workspace=WORKSPACE,
        )
        require(
            first_read["value"] == {"catalog/orders": "table-1"},
            "historical revision 1 read mismatch",
        )
        second_read = run.call(
            "sealed-read-second",
            "sealed-read",
            second["epoch"],
            str(second["slot"]),
            str(second["revision"]),
            second["digest"],
            workspace=WORKSPACE,
        )
        require(
            second_read["value"]
            == {"catalog/customers": "table-2", "catalog/orders": "table-1"},
            "historical revision 2 read mismatch",
        )
        lost_read = run.call(
            "sealed-read-lost",
            "sealed-read",
            lost_replay["epoch"],
            str(lost_replay["slot"]),
            str(lost_replay["revision"]),
            lost_replay["digest"],
            workspace=WORKSPACE,
        )
        require(
            lost_read["value"]
            == {
                "catalog/customers": "table-2",
                "catalog/lost": "table-lost",
                "catalog/orders": "table-1",
            },
            "lost-ack historical read mismatch",
        )

        gc_summary = exercise_gc(run, first) if args.gc else None

        summary = {
            "status": "passed",
            "campaign": "sealed-wal-real-s3-owner",
            "workspace": WORKSPACE,
            "source_head": source_head,
            "actor_sha256": actor_sha256,
            "target_prefix": target.prefix,
            "bucket": target.bucket,
            "checks": {
                "append_and_successor": True,
                "replay_exact_identity": True,
                "lost_ack_recovery": True,
                "stale_owner_fencing": True,
                "same_head_single_winner": True,
                "exact_historical_reads": True,
                "gc_fence_and_orphan_reclamation": args.gc,
            },
            "trials": len(run.trials),
        }
        if gc_summary is not None:
            summary["gc"] = gc_summary
        save(evidence / "summary.json", summary)
        print(json.dumps(summary, indent=2))
    except Exception as exc:
        save(evidence / "failed.json", {"error": str(exc), "source_head": source_head})
        raise


if __name__ == "__main__":
    main()
