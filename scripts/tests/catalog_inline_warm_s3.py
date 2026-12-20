#!/usr/bin/env python3
"""Warm-client, matched stock and inline two-create experiment on scoped S3."""

import argparse
import hashlib
import json
import math
import os
import re
import subprocess
from collections import Counter, defaultdict
from contextlib import nullcontext
from itertools import chain, permutations
from pathlib import Path
from statistics import median

from catalog_inline_successor import HEAD, MODES, check_exact, request
from moraine_one_put_rehearsal import rehearsal
from moraine_one_put_staging import (
    ROOT,
    STORAGE,
    Run,
    Staging,
    build,
    build_sources,
    capture,
    digest,
    require,
    save,
    verify_actor_build,
)

ORDERS = tuple(permutations(MODES))
PHASES = ("seed", "first", "second")
MARKER = "manifests/format-capability-marker.json"
FAMILIES = ["indexes", "manifests", "segments", "transactions"]
EXTRA = [
    Path(__file__).resolve(),
    Path(__file__).with_name("catalog_inline_successor.py"),
    *(
        ROOT / name
        for name in (
            ".cargo/config.toml",
            "Cargo.toml",
            "rust-toolchain.toml",
            "crates/arco-catalog/src/authz/formats.rs",
            "crates/arco-catalog/src/catalog_authority.rs",
            "vendor/object_store-0.14.3/src/client/retry.rs",
            "vendor/object_store-0.14.3/src/lib.rs",
        )
    ),
    STORAGE / "Cargo.toml",
    *(
        STORAGE / "examples/moraine" / name
        for name in ("keyed.rs", "warm.rs", "inline.rs", "retention.rs")
    ),
]


def load(path):
    return json.loads(path.read_text())


def verify_build(evidence, expected_head=None):
    manifest = load(evidence / "build.json")
    head = manifest["head"]
    require(
        manifest["dirty"] is False
        and re.fullmatch(r"[0-9a-f]{40}", head)
        and capture("git", "rev-parse", "--verify", f"{head}^{{commit}}") == head
        and (expected_head is None or expected_head == head),
        "expected a clean, pinned build commit",
    )
    sources = manifest["sources"]
    require(
        sources.keys() == {str(p.relative_to(ROOT)) for p in build_sources(EXTRA)},
        "incomplete source inventory",
    )
    for path, expected in sources.items():
        blob = subprocess.check_output(
            ["git", "cat-file", "blob", f"{head}:{path}"], cwd=ROOT
        )
        require(
            hashlib.sha256(blob).hexdigest() == expected,
            f"source differs at {head}:{path}",
        )
    require(
        digest(evidence / "moraine_one_put_staging") == manifest["executable_sha256"],
        "retained executable digest differs",
    )
    return manifest


def marker_heads(events, create):
    count = sum(row.get("object") == MARKER for row in events)
    if not create:
        assert count == 0, "verification must not access the format marker"
        return 0
    assert count, "timed create or seed is missing its scoped marker HEAD"
    # The gate is awaited before any other provider request, so its dispatches
    # pair directly with these responses, even when later requests overlap.
    for retry in range(count):
        before, after = events[retry * 2 : retry * 2 + 2]
        assert before == {"dispatch": "HEAD", "object": MARKER}
        assert after["method"] == "HEAD" and after["retry"] == retry
        if retry + 1 == count:
            assert after["status"] == 404, "qualification requires an absent marker"
        else:
            assert after["status"] != 404
    return count


def families(paths):
    prefix = "control/v1/domains/catalog/"
    assert all(p.startswith(prefix) for p in paths)
    return sorted(p.removeprefix(prefix).split("/")[0] for p in paths)


def request_counts(phase, dispatches, responses, requests):
    # Requests can overlap within a phase. Each phase drains before the next one starts.
    assert Counter((r["method"], r["object"]) for r in requests) == Counter(
        (r["dispatch"], r["object"]) for r in dispatches
    )
    assert Counter((r["method"], r["status"]) for r in requests) == Counter(
        (r["method"], r["status"]) for r in responses
    )
    counts = Counter(
        {
            "HEAD requested": 0,
            "GET requested": 0,
            "GET served": 0,
            "PUT requested": 0,
            "PUT applied": 0,
            "PUT If-Match": 0,
            "PUT If-None-Match": 0,
        }
    )
    successful_immutable_gets = Counter()
    for row in requests:
        method, path = row["method"], row["object"]
        family = "marker" if path == MARKER else families([path])[0]
        counts[f"{method} requested"] += 1
        counts[f"{method} {family} requested"] += 1
        if row["if_match"]:
            counts[f"{method} If-Match"] += 1
        if row["if_none_match"] is not None:
            counts[f"{method} If-None-Match"] += 1
        if method == "PUT":
            cas = path == HEAD and phase != "seed"
            assert row["if_match"] is cas
            assert row["if_none_match"] == (None if cas else "*")
            assert row["applied"] is True and row["status"] == 200
            counts["PUT applied"] += 1
            counts[f"PUT {family} applied"] += 1
        if method == "GET" and row["status"] in (200, 206):
            counts["GET served"] += 1
            counts[f"GET {family} served"] += 1
            if family in FAMILIES and not (row["if_match"] or row["if_none_match"]):
                successful_immutable_gets[family, path, row["range"]] += 1
    for (family, _, _), copies in successful_immutable_gets.items():
        counts[f"GET {family} repeats after first success"] += copies - 1
    return counts


def canonical_debt(arm, immutables, acks, verified, absent):
    first, second = [ack.get("deferred", []) for ack in acks]
    assert len(first) == len(set(first)) and len(second) == len(set(second))
    assert families(first) == ([] if arm == "stock" else FAMILIES)
    assert families(second) == (FAMILIES if arm == "inline" else [])
    assert second == verified and set(second) == absent
    assert not (set(immutables["seed"]) | set(immutables["first"])) & set(first)
    assert all(set(second).isdisjoint(writes) for writes in immutables.values())
    assert set(immutables["second"][: len(first)]) == set(first)
    assert families(immutables["second"][len(first) :]) == (
        [] if arm == "inline" else FAMILIES
    )
    return [len(first), len(second)]


def median_pair_delta_ms(stock, experiment):
    return median(s[2] - e[2] for s, e in zip(stock, experiment, strict=True)) / 1e6


def replay_args(key):
    return [key, "first", "description of first"]


def check_replay(arm, replay, first, verified, events, immutables):
    assert replay["status"] == ("returned" if arm == "stock" else "replayed")
    assert replay["value"] == first["value"]
    if arm == "stock":
        return
    (receipt,) = (
        r for r in verified["second"]["receipts"] if r["logicalSequence"] == 2
    )
    latest = verified["revisions"][-1]
    assert replay["receipt"] == receipt
    assert replay["selected_revision"] == latest
    assert replay["slot_objects"] == (4 if arm == "inline" else 0)

    # Only the selected manifest is opened. Earlier transaction triples are canonical.
    manifests = HEAD.removesuffix("head/current.json") + "manifests/"
    reads = [HEAD]
    if arm == "canonical":
        reads.append(f"{manifests}{latest[2]}.json")
    reads.extend(
        path
        for path in chain(immutables["seed"], immutables["second"])
        if not path.startswith(manifests)
    )
    assert Counter(
        (r["dispatch"], r["object"]) for r in events if "dispatch" in r
    ) == Counter(("GET", path) for path in reads)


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
            requests = None
            if run.target.mode == "rehearsal":
                run.call(
                    "replay",
                    arm,
                    workspace,
                    "replay",
                    "warm-replay",
                    arm,
                    *replay_args(keys[1]),
                    want="returned" if arm == "stock" else "replayed",
                )
                requests = run.target.requests[workspace]
            # Check each arm before authorizing further provider work.
            inspect(run.evidence, workspace, arm, keys, requests)


def publication_pipeline(events):
    """Prove child -> manifest -> HEAD ordering and count outstanding PUTs."""
    active = completed = peak = 0
    for row in events:
        if row.get("dispatch") == "PUT":
            path = row["object"]
            if path == HEAD:
                assert completed == 4 and active == 0, "HEAD precedes dependencies"
            elif "/manifests/" in path:
                assert completed == 3 and active == 0, "manifest precedes children"
            else:
                assert completed < 3 and active < 3, "unexpected child upload"
            active += 1
            peak = max(peak, active)
        elif row.get("method") == "PUT":
            assert active > 0 and row["status"] == 200 and row["retry"] == 0
            active -= 1
            completed += 1
    assert active == 0 and completed == 5, "incomplete publication"
    return peak


def inspect(evidence, workspace, arm, keys, requests=None):
    events = defaultdict(list)
    outcomes = {}
    phases = {"pair": PHASES, "verify": ("verify",)}
    if requests is not None:
        phases["replay"] = ("replay",)
    args = {
        "pair": keys,
        "verify": [],
        "replay": replay_args(keys[1]),
    }
    for label, expected in phases.items():
        stem = f"{workspace}-{label}"
        actor = load(evidence / f"{stem}.json")
        assert actor["command"] == [f"warm-{label}", arm, *args[label]]
        assert (
            actor["exit"] == 0
            and actor["workspace"] == workspace
            and actor["arm"] == arm
        )
        rows = [
            json.loads(line)
            for line in (evidence / actor["trace"]).read_text().splitlines()
        ]
        verify_actor_build(rows, load(evidence / "build.json"))
        seen = []
        for row in rows[1:-1]:
            if "phase" in row:
                seen.append(row["phase"])
            else:
                events[seen[-1]].append(row)
        assert tuple(seen) == expected
        outcomes[label] = rows[-1]["outcome"]
    pair, verified = outcomes["pair"], outcomes["verify"]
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
    attempts, marker_attempts, immutables, pipeline_peaks = {}, {}, {}, {}
    budget = {}
    offset = 0
    for phase in chain.from_iterable(phases.values()):
        rows = attempts[phase] = [r for r in events[phase] if "method" in r]
        dispatches = [r for r in events[phase] if "dispatch" in r]
        assert rows and Counter(r["dispatch"] for r in dispatches) == Counter(
            r["method"] for r in rows
        )
        assert all(r["method"] in {"HEAD", "GET", "PUT"} for r in rows)
        marker_attempts[phase] = marker_heads(
            events[phase], phase in PHASES or (phase == "replay" and arm == "stock")
        )
        if requests is not None:
            end = offset + len(dispatches)
            budget[phase] = request_counts(
                phase, dispatches, rows, requests[offset:end]
            )
            offset = end
        if arm == "stock" and phase in PHASES:
            pipeline_peaks[phase] = publication_pipeline(events[phase])
            features = (
                load(evidence / "build.json")
                .get("build_options", {})
                .get("features", [])
            )
            parallel = "arco-catalog/experimental-parallel-publication" in features
            assert pipeline_peaks[phase] == (3 if parallel else 1), (
                "wrong publication mode"
            )
        written = [r["object"] for r in dispatches if r["dispatch"] == "PUT"]
        if phase in {"verify", "replay"}:
            assert not written
            continue
        assert all(
            r["status"] == 200 and r["retry"] == 0 for r in rows if r["method"] == "PUT"
        )
        assert written[-1] == HEAD and len(written) == len(set(written))
        immutables[phase] = written[:-1]
        if phase != "second":
            assert families(immutables[phase]) == (
                FAMILIES if phase == "seed" or arm == "stock" else []
            )
    deferred = verified["deferred"]
    checked_paths = {
        r["object"]
        for r in events["verify"]
        if r.get("dispatch") == "HEAD" and r["object"] != HEAD
    }
    debt = canonical_debt(
        arm, immutables, [ack for _, ack in expected[1:]], deferred, checked_paths
    )
    elapsed = [m["elapsed_ns"] for m in pair["value"][1:]]
    assert requests is None or offset == len(requests)
    if requests is not None:
        check_replay(
            arm,
            outcomes["replay"],
            expected[1][1],
            verified,
            events["replay"],
            immutables,
        )
    return (
        [*elapsed, sum(elapsed)],
        attempts,
        marker_attempts,
        debt,
        budget,
        pipeline_peaks,
    )


def summarize(evidence, blocks, mode, expected_head=None):
    manifest = verify_build(evidence, expected_head)
    counts, retries, latencies = defaultdict(Counter), Counter(), defaultdict(list)
    marker_counts, debt_by_arm, pipeline_peaks = Counter(), {}, defaultdict(list)
    fixture_requests = (
        load(evidence / "fixture-requests.json") if mode == "rehearsal" else None
    )
    phase_budgets = defaultdict(list)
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
            requests = None
            if fixture_requests is not None:
                replay = load(evidence / f"{ws}-replay.json")
                assert last_end < replay["started"]
                last_end = replay["started"]
                requests = fixture_requests.pop(ws)
            matched = writer["command"][2:]
            if keys is None:
                keys = matched
                assert len(set(keys)) == 3 and all_keys.isdisjoint(keys)
                all_keys.update(keys)
            assert keys == matched
            times, attempts, marker_attempts, debt, budget, peaks = inspect(
                evidence, ws, arm, keys, requests
            )
            for phase, counters in budget.items():
                phase_budgets[f"{arm}/{phase}"].append(counters)
            for phase, peak in peaks.items():
                pipeline_peaks[f"{arm}/{phase}"].append(peak)
            assert debt_by_arm.setdefault(arm, debt) == debt, (
                "debt varies within an arm"
            )
            latencies[arm].append(times)
            for phase, rows in attempts.items():
                group = f"{arm}/{phase}"
                counts[group].update(
                    f"{r['method']} {r['status'] or 'transport-error'}" for r in rows
                )
                retries[group] += sum(r["retry"] > 0 for r in rows)
                marker_counts[group] += marker_attempts[phase]
    assert not fixture_requests, "unexpected fixture workspace"
    actor_count = (9 if mode == "rehearsal" else 6) * blocks
    assert len(list(evidence.glob("*.jsonl"))) == actor_count
    summary = {
        "mode": mode,
        "blocks": blocks,
        "head": manifest["head"],
        "actor_sha256": manifest["executable_sha256"],
        "actors": actor_count,
        "http": counts,
        "attempts": sum(c.total() for c in counts.values()),
        "retry_attempts": retries,
        "format_marker_head_attempts": marker_counts,
        "peak_in_flight_puts": pipeline_peaks,
        "canonical_puts_outstanding_at_first_second_ack": debt_by_arm,
        "median_within_block_pair_delta_ms_stock_minus_arm": {
            arm: median_pair_delta_ms(latencies["stock"], latencies[arm])
            for arm in MODES
            if arm != "stock"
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
    if phase_budgets:
        summary["fixture_request_count_ranges"] = {
            group: {
                name: [
                    min(sample[name] for sample in samples),
                    max(sample[name] for sample in samples),
                ]
                for name in sorted(set().union(*samples))
            }
            for group, samples in phase_budgets.items()
        }
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--target", type=Path)
    mode.add_argument("--rehearse", action="store_true")
    mode.add_argument(
        "--verify", action="store_true", help="recompute the saved summary offline"
    )
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--expect-head", help="require this full commit when verifying")
    parser.add_argument(
        "--blocks",
        type=int,
        help="blocks to run (default 36) or require when verifying",
    )
    args = parser.parse_args()
    require(__debug__, "qualification requires assertions")
    evidence = args.evidence.resolve()
    if args.verify:
        saved = load(evidence / "summary.json")
        require(
            args.blocks is None or args.blocks == saved["blocks"],
            "recorded block count differs from --blocks",
        )
        require(
            saved
            == summarize(evidence, saved["blocks"], saved["mode"], args.expect_head),
            "summary differs from actor evidence",
        )
        print(
            "Reconciled pinned source, actors, phases, exact results, requests, debt and timings."
        )
        return
    require(args.expect_head is None, "--expect-head requires --verify")
    blocks = 36 if args.blocks is None else args.blocks
    require(
        blocks in (6, 12, 18, 24, 30, 36) and (args.rehearse or blocks == 36),
        "expected balanced bounded blocks",
    )
    os.umask(0o077)
    require(not evidence.is_relative_to(ROOT), "use private evidence outside checkout")
    head = capture("git", "rev-parse", "HEAD")
    require(
        not capture("git", "status", "--porcelain"), "run requires committed source"
    )
    evidence.mkdir(mode=0o700)
    try:
        actor = build(evidence, bool(args.target), EXTRA)
        require(
            capture("git", "rev-parse", "HEAD") == head
            and not capture("git", "status", "--porcelain"),
            "checkout changed during build",
        )
        verify_build(evidence, head)
        provider = (
            nullcontext(Staging(args.target, evidence))
            if args.target
            else rehearsal(evidence, record_requests=True)
        )
        with provider as target:
            target.admit()
            actors(Run(target, actor, evidence), blocks)
        if args.rehearse:
            save(evidence / "fixture-requests.json", target.requests)
        summary = summarize(evidence, blocks, target.mode, head)
        save(evidence / "summary.json", summary)
        print(json.dumps(summary, indent=2))
    except Exception as exc:
        save(evidence / "failed.json", {"error": str(exc), "type": type(exc).__name__})
        raise


if __name__ == "__main__":
    main()
