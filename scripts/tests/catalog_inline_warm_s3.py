#!/usr/bin/env python3
"""Warm-client, matched stock and inline two-create experiment on scoped S3."""

import argparse
import json
import math
import os
from collections import Counter, defaultdict
from contextlib import nullcontext
from itertools import permutations
from pathlib import Path

from catalog_inline_successor import HEAD, MODES, check_exact, request
from moraine_one_put_rehearsal import rehearsal
from moraine_one_put_staging import (
    ROOT,
    STORAGE,
    Run,
    Staging,
    build,
    digest,
    require,
    save,
)

ORDERS = tuple(permutations(MODES))
PHASES = ("seed", "first", "second")
FAMILIES = ["indexes", "segments", "transactions", "manifests"]
EXTRA = [
    Path(__file__).resolve(),
    Path(__file__).with_name("catalog_inline_successor.py"),
    *(
        STORAGE / "examples/moraine" / name
        for name in ("keyed.rs", "warm.rs", "inline.rs", "retention.rs")
    ),
]


def load(path):
    return json.loads(path.read_text())


def actors(run, blocks):
    for block in range(blocks):
        keys = [request(name)[0] for name in PHASES]
        for arm in ORDERS[block % len(ORDERS)]:
            workspace = f"inline-proof-retention-{block:02}-{arm:x<9}"
            run.target.renew()
            run.call(
                "pair", arm, workspace, "pair", "warm-pair", arm, *keys, want="paired"
            )
            run.call(
                "verify", arm, workspace, "verify", "warm-verify", arm, want="verified"
            )
            # Check each arm before authorizing further provider work.
            inspect(run.evidence, workspace, arm, keys)


def inspect(evidence, workspace, arm, keys):
    attempts, dispatch = defaultdict(list), defaultdict(list)
    outcomes = []
    for label, expected in (("pair", PHASES), ("verify", ("verify",))):
        stem = f"{workspace}-{label}"
        actor = load(evidence / f"{stem}.json")
        assert actor["command"] == [
            f"warm-{label}",
            arm,
            *(keys if label == "pair" else []),
        ]
        assert (
            actor["exit"] == 0
            and actor["workspace"] == workspace
            and actor["arm"] == arm
        )
        rows = [
            json.loads(line)
            for line in (evidence / actor["trace"]).read_text().splitlines()
        ]
        seen = []
        for row in rows[:-1]:
            if "phase" in row:
                seen.append(row["phase"])
            elif "dispatch" in row:
                dispatch[seen[-1]].append(row)
            else:
                attempts[seen[-1]].append(row)
        assert tuple(seen) == expected
        outcomes.append(rows[-1]["outcome"])
    pair, verified = outcomes
    assert pair["status"] == "paired" and verified["status"] == "verified"
    revisions = verified["revisions"]
    assert len(revisions) == len(pair["value"]) == 3
    expected = []
    for seq, (key, phase, revision, measured) in enumerate(
        zip(keys, PHASES, revisions, pair["value"]), 1
    ):
        ack = measured["ack"]
        assert ack["status"] == "returned" and measured["elapsed_ns"] > 0
        assert (
            revision[0]["workspace_id"] == workspace
            and revision[1] == seq
            and len(revision[3]) == 64
        )
        if arm != "stock" and seq > 1:
            assert revision == ack["revision"]
        value = ack["value"]
        assert (
            value["id"]
            and value["name"] == phase
            and value["description"] == f"description of {phase}"
        )
        expected.append(
            ((key, phase, value["description"]), {**ack, "revision": revision})
        )
    check_exact(verified["first"], expected[:2])
    check_exact(verified["second"], expected)
    assert verified["debt"] == (4 if arm == "inline" else 0)

    for phase in (*PHASES, "verify"):
        rows = attempts[phase]
        assert rows and Counter(r["dispatch"] for r in dispatch[phase]) == Counter(
            r["method"] for r in rows
        )
        written = [r["object"] for r in dispatch[phase] if r["dispatch"] == "PUT"]
        if phase == "verify":
            assert not written
            continue
        assert all(
            r["status"] == 200 and r["retry"] == 0 for r in rows if r["method"] == "PUT"
        )
        assert written[-1] == HEAD and len(written) == len(set(written))
        groups = {"stock": (1, 1, 1), "inline": (1, 0, 1), "canonical": (1, 0, 2)}[arm][
            PHASES.index(phase)
        ]
        families = [
            p.removeprefix("control/v1/domains/catalog/").split("/")[0]
            for p in written[:-1]
        ]
        # Stock can prewrite its immutables concurrently.
        assert sorted(families) == sorted(FAMILIES * groups), (phase, arm, families)
        if phase == "second" and arm != "stock":
            assert sorted(families[:4]) == sorted(FAMILIES)
        assert any(r["method"] in {"GET", "HEAD"} for r in rows)
    elapsed = [m["elapsed_ns"] for m in pair["value"][1:]]
    return [*elapsed, sum(elapsed)], attempts


def summarize(evidence, blocks, mode):
    counts, retries, latencies = defaultdict(Counter), Counter(), defaultdict(list)
    all_keys = set()
    for i in range(blocks):
        keys = None
        last_end = None
        for arm in ORDERS[i % len(ORDERS)]:
            ws = f"inline-proof-retention-{i:02}-{arm:x<9}"
            writer = load(evidence / f"{ws}-pair.json")
            reader = load(evidence / f"{ws}-verify.json")
            assert writer["started"] < reader["started"] and (
                last_end is None or last_end < writer["started"]
            )
            last_end = reader["started"]
            matched = writer["command"][2:]
            if keys is None:
                keys = matched
                assert len(set(keys)) == 3 and all_keys.isdisjoint(keys)
                all_keys.update(keys)
            assert keys == matched
            times, attempts = inspect(evidence, ws, arm, keys)
            latencies[arm].append(times)
            for phase, rows in attempts.items():
                group = f"{arm}/{phase}"
                counts[group].update(
                    f"{r['method']} {r['status'] or 'transport-error'}" for r in rows
                )
                retries[group] += sum(r["retry"] > 0 for r in rows)
    assert len(list(evidence.glob("*.jsonl"))) == 6 * blocks
    manifest = load(evidence / "build.json")
    assert digest(evidence / "moraine_one_put_staging") == manifest["executable_sha256"]
    return {
        "mode": mode,
        "blocks": blocks,
        "head": manifest["head"],
        "actor_sha256": manifest["executable_sha256"],
        "actors": blocks * 6,
        "http": counts,
        "attempts": sum(c.total() for c in counts.values()),
        "retry_attempts": retries,
        "canonical_puts_outstanding_at_first_second_ack": {
            "stock": [0, 0],
            "inline": [4, 4],
            "canonical": [4, 0],
        },
        "latency_ms": {
            arm: {
                phase: {
                    f"p{p}": sorted(values)[math.ceil(p * blocks / 100) - 1] / 1e6
                    for p in (50, 95)
                }
                for phase, values in zip(("first", "second", "pair"), zip(*samples))
            }
            for arm, samples in latencies.items()
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--target", type=Path)
    mode.add_argument("--rehearse", action="store_true")
    mode.add_argument(
        "--verify", action="store_true", help="recompute the saved summary offline"
    )
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--blocks", type=int, default=36)
    args = parser.parse_args()
    require(__debug__, "qualification requires assertions")
    evidence = args.evidence.resolve()
    if args.verify:
        saved = load(evidence / "summary.json")
        require(
            saved == summarize(evidence, saved["blocks"], saved["mode"]),
            "summary differs from actor evidence",
        )
        print("Reconciled all actors, phases, exact results and quantiles.")
        return
    require(
        args.blocks in (6, 12, 18, 24, 30, 36) and (args.rehearse or args.blocks == 36),
        "expected balanced bounded blocks",
    )
    os.umask(0o077)
    require(not evidence.is_relative_to(ROOT), "use private evidence outside checkout")
    evidence.mkdir(mode=0o700)
    try:
        actor = build(evidence, bool(args.target), EXTRA)
        provider = (
            nullcontext(Staging(args.target, evidence))
            if args.target
            else rehearsal(evidence)
        )
        with provider as target:
            target.admit()
            actors(Run(target, actor, evidence), args.blocks)
        summary = summarize(evidence, args.blocks, target.mode)
        save(evidence / "summary.json", summary)
        print(json.dumps(summary, indent=2))
    except Exception as exc:
        save(evidence / "failed.json", {"error": str(exc), "type": type(exc).__name__})
        raise


if __name__ == "__main__":
    main()
