#!/usr/bin/env python3
"""Measure and fault-test the opt-in two-create protocol on #579's loopback fixture."""

import argparse
import base64
import hashlib
import json
import signal
import time
import uuid
from collections import Counter
from itertools import permutations
from pathlib import Path
from statistics import median

from moraine_one_put_loopback import TENANT, Actor, Fixture, Run, report

MODES = ("stock", "inline", "canonical")
HEAD = "control/v1/domains/catalog/head/current.json"


def request(name):
    # Python versions before 3.14 have no uuid7 constructor.
    timestamp = (time.time_ns() // 1_000_000).to_bytes(6, "big")
    data = bytearray(timestamp + uuid.uuid4().bytes[6:])
    data[6] = 0x70 | (data[6] & 0x0F)
    return str(uuid.UUID(bytes=bytes(data))), name, f"description of {name}"


def intent(key):
    return "op-" + hashlib.sha256(f"create_catalog\0{key}".encode()).hexdigest()[:32]


class CrashFixture(Fixture):
    def dispatch(self, actor, row, body):
        hold_cas = (
            actor.label in {"stale-stock", "racing-successor"}
            and row["method"] == "PUT"
            and row["path"].endswith(HEAD)
        )
        hold_reader = (
            actor.label == "spanning-reader"
            and row["method"] == "GET"
            and "/transactions/" in row["path"]
        )
        if (hold_cas or hold_reader) and not actor.held.is_set():
            actor.held.set()
            assert actor.release.wait(15), actor.label
        response = super().dispatch(actor, row, body)
        if (
            actor.label == "kill-mid-spill"
            and row["applied"]
            and sum(r["applied"] for r in actor.rows) == 2
        ):
            actor.process.kill()
            return "dropped", {}, b""
        if (
            actor.label == "fault-canonical-retry"
            and row["applied"]
            and sum(r["applied"] for r in actor.rows) == 1
        ):
            return "dropped", {}, b""
        return response


def failed(run, label, root, command, args, error=None):
    with Actor(run.fixture, run.executable, label, root, command, args) as actor:
        stdout, stderr = actor.process.communicate(timeout=20)
        assert not stdout and not actor.failures, (stdout, actor.failures)
        if error:
            assert actor.process.returncode == 1 and error in stderr, stderr
        else:
            assert actor.process.returncode == -signal.SIGKILL, stderr
        run.fixture.actors[label] = {
            "pid": actor.process.pid,
            "outcome": error or "killed",
        }
        return actor.rows


def no_put(rows):
    assert all(r["method"] in {"GET", "HEAD"} for r in rows), rows


def check_exact(result, expected):
    assert (
        len(result["rows"])
        == len(result["receipts"])
        == len(result["intents"])
        == len(expected)
    )
    for req, ack in expected:
        value = ack["value"]
        (row,) = [r for r in result["rows"] if r["id"] == value["id"]]
        assert row == {
            "version": 1,
            "id": value["id"],
            "name": req[1],
            "description": req[2],
            "createdAt": value["created_at"],
            "updatedAt": value["updated_at"],
            "storageRoot": value["storage_root"],
            "properties": value["properties"],
        }
        (receipt,) = [
            r
            for r in result["receipts"]
            if r["response"] == {"kind": "catalog", "value": row}
        ]
        (outbox,) = [r for r in result["intents"] if r["id"] == intent(req[0])]
        envelope = outbox["payload"]
        audit = json.loads(bytes(envelope["payload"]))
        _, seq, manifest, _ = ack["revision"]
        assert (
            receipt["logicalSequence"]
            == envelope["sourceLogicalSequence"]
            == audit["logicalSequence"]
            == seq
        )
        assert (
            receipt["authorityManifestId"]
            == envelope["sourceAuthorityManifestId"]
            == audit["authorityManifestId"]
            == manifest
        )
        assert (
            receipt["operationFamily"] == audit["operationFamily"] == "create_catalog"
        )
        assert receipt["requestDigest"] == audit["requestDigest"]
        assert audit["operationId"] == envelope["intentId"] == outbox["id"]


def exact(run, root, label, ticket, expected):
    result, rows = run(label, root, "inline-exact", json.dumps(ticket))
    no_put(rows)
    check_exact(result, expected)
    result.pop("elapsed_us")
    return result


def stock_seed(run, label, root, seed):
    seed_ack, _ = run(label, root, "catalog-create", *seed)
    full_head = f"tenant={TENANT}/workspace={root}/{HEAD}"
    seed_pointer = json.loads(run.fixture.objects[full_head][0])
    seed_ack["revision"] = [
        seed_pointer[k]
        for k in (
            "scope",
            "logical_sequence",
            "manifest_id",
            "manifest_checksum_sha256",
        )
    ]
    return seed_ack, full_head


def measure(run, round_id, mode, requests, fault=False):
    root = f"inline-proof-{uuid.uuid4().hex[:12]}"
    prefix = f"{round_id}-{mode}-"
    stock = mode == "stock"
    seed, first, second = requests
    seed_ack, full_head = stock_seed(run, prefix + "seed", root, seed)

    def commit(which, command, req, count):
        before = run.fixture.objects[full_head][1]
        ack, rows = run(prefix + which, root, command, *req)
        puts = [r for r in rows if r["method"] == "PUT"]
        assert ack["status"] == "returned" and len(puts) == count
        assert (
            puts[-1] == rows[-1]
            and puts[-1]["path"] == full_head
            and puts[-1]["if_match"] == before
        )
        assert all(r["if_none_match"] == "*" for r in puts[:-1])
        assert all(r["applied"] and r["response"] == 200 for r in puts)
        return ack, rows

    if fault:
        before = run.fixture.objects[full_head]
        no_put(
            failed(
                run,
                prefix + "cap",
                root,
                "inline-first",
                [*first[:2], "x" * 19000],
                "HEAD byte cap",
            )
        )
        assert run.fixture.objects[full_head] == before

    a, a_rows = commit(
        "first",
        "stock-timed-create" if stock else "inline-first",
        first,
        5 if stock else 1,
    )
    if not stock:
        image, etag = run.fixture.objects[full_head]
        slot = json.loads(image)["inline"]
        immutable = {
            full_head.removesuffix(HEAD) + path: base64.b64decode(data)
            for path, data in slot.items()
        }
        assert len(immutable) == 4 and all(
            path not in run.fixture.objects for path in immutable
        )
        expected = [(seed, seed_ack), (first, a)]
        before_read = exact(run, root, prefix + "before", a["revision"], expected)

    successor = {
        "stock": "stock-timed-create",
        "inline": "inline-successor",
        "canonical": "inline-canonical",
    }[mode]
    if fault:
        for command, args in [
            ("catalog-create", second),
            ("stock-get", [first[1]]),
            ("stock-intents", []),
            ("stock-claim", []),
        ]:
            no_put(
                failed(
                    run,
                    prefix + command,
                    root,
                    command,
                    args,
                    "UnsupportedAuthorityFormat",
                )
            )
        rows = failed(run, "kill-mid-spill", root, successor, second)
        applied = [r["path"] for r in rows if r["applied"]]
        assert len(applied) == 2 and set(applied) < immutable.keys()
        assert run.fixture.objects[full_head] == (image, etag)
        assert (
            exact(run, root, prefix + "interrupted", a["revision"], expected)
            == before_read
        )

        # A different immutable at the same address must never be overwritten or adopted.
        path = applied[0]
        saved = run.fixture.objects[path]
        run.fixture.apply(path, b"wrong bytes", {})
        rows = failed(
            run, prefix + "collision", root, successor, second, "immutable collision"
        )
        assert not any(r["applied"] for r in rows) and run.fixture.objects[
            full_head
        ] == (image, etag)
        run.fixture.objects[path] = saved
        b, b_rows = run(prefix + "retry", root, successor, *second)
        (lost,) = [r for r in b_rows if r["response"] == "dropped"]
        assert lost["applied"] and lost["path"] in immutable
        assert any(
            r["path"] == lost["path"] and r["method"] == "GET" and r["response"] == 206
            for r in b_rows
        )
        rejected = [r["path"] for r in b_rows if r["response"] == 412]
        assert sorted(rejected) == sorted(applied)
        for path in applied:
            assert any(
                r["path"] == path and r["method"] == "GET" and r["response"] == 206
                for r in b_rows
            )
        assert (
            b_rows[-1]["path"] == full_head
            and b_rows[-1]["if_match"] == etag
            and b_rows[-1]["applied"]
        )
    else:
        b, b_rows = commit(
            "second", successor, second, {"stock": 5, "inline": 5, "canonical": 9}[mode]
        )
    if not stock:
        puts = [r["path"] for r in b_rows if r["method"] == "PUT"]
        assert (
            len(puts) == (5 if mode == "inline" else 9)
            and set(puts[:4]) == immutable.keys()
        )
        for group in (puts[:4], puts[4:-1]):
            if group:
                assert "/manifests/" in group[-1] and "/transactions/" in group[-2]
                assert {
                    p.split("/domains/catalog/")[1].split("/")[0] for p in group[:2]
                } == {"indexes", "segments"}
        assert all(run.fixture.objects[p][0] == data for p, data in immutable.items())
        assert len(json.loads(run.fixture.objects[full_head][0])["inline"]) == (
            4 if mode == "inline" else 0
        )
        prior = exact(run, root, prefix + "prior", a["revision"], expected)
        assert prior == before_read
        exact(run, root, prefix + "latest", b["revision"], [*expected, (second, b)])
        if fault:
            bad = [*a["revision"][:-1], "0" * 64]
            no_put(
                failed(
                    run,
                    prefix + "bad-ticket",
                    root,
                    "inline-exact",
                    [json.dumps(bad)],
                    "outside selected lineage",
                )
            )
    replay, rows = run(
        prefix + "replay", root, "catalog-create" if stock else "inline-replay", *first
    )
    assert replay["value"] == a["value"]
    no_put(rows)
    if stock:
        ids, rows = run(prefix + "outbox", root, "stock-intents")
        no_put(rows)
        assert sorted(ids["value"]) == sorted(intent(req[0]) for req in requests)
    else:
        assert replay["status"] == "replayed"
    return {
        "root": root,
        "requests": requests,
        "mode": mode,
        "commits": [
            {"ack": ack, "methods": dict(Counter(r["method"] for r in rows))}
            for ack, rows in [(a, a_rows), (b, b_rows)]
        ],
        "pair_us": a["elapsed_us"] + b["elapsed_us"],
        "pair_methods": dict(Counter(r["method"] for r in a_rows + b_rows)),
    }


def released_loser(actor, expected_error):
    actor.release.set()
    stdout, stderr = actor.process.communicate(timeout=20)
    assert not stdout and expected_error in stderr and actor.process.returncode == 1, (
        stderr
    )
    assert not actor.failures
    actor.fixture.actors[actor.label] = {
        "pid": actor.process.pid,
        "outcome": expected_error,
    }
    (cas,) = [
        r for r in actor.rows if r["method"] == "PUT" and r["path"].endswith(HEAD)
    ]
    assert cas["response"] == 412 and not cas["applied"]


def races(run):
    root = f"inline-proof-{uuid.uuid4().hex[:12]}"
    seed, first, second = [request(n) for n in ("seed", "first", "second")]
    seed_ack, head = stock_seed(run, "race-seed", root, seed)
    base_etag = run.fixture.objects[head][1]
    with Actor(
        run.fixture, run.executable, "stale-stock", root, "catalog-create", first
    ) as stock:
        assert stock.held.wait(15)
        orphans = {
            r["path"]: run.fixture.objects[r["path"]][0]
            for r in stock.rows
            if r["applied"]
        }
        assert len(orphans) == 4 and stock.rows[-1]["if_match"] == base_etag
        a, rows = run("race-activate", root, "inline-first", *first)
        assert (
            rows[-1]["if_match"] == base_etag and sum(r["applied"] for r in rows) == 1
        )
        released_loser(stock, "UnsupportedAuthorityFormat")

    slot = json.loads(run.fixture.objects[head][0])["inline"]
    displaced = {
        head.removesuffix(HEAD) + p: base64.b64decode(b) for p, b in slot.items()
    }
    assert len(displaced) == 4 and orphans.keys().isdisjoint(displaced)
    assert all(Path(p).name.startswith("inline-") for p in displaced)
    ticket = json.dumps(a["revision"])
    expected = [(seed, seed_ack), (first, a)]
    before = exact(run, root, "race-before", a["revision"], expected)
    with Actor(
        run.fixture, run.executable, "spanning-reader", root, "inline-exact", [ticket]
    ) as reader:
        assert reader.held.wait(15)
        with Actor(
            run.fixture,
            run.executable,
            "racing-successor",
            root,
            "inline-successor",
            second,
        ) as loser:
            assert loser.held.wait(15)
            b, rows = run("race-winner", root, "inline-canonical", *second)
            assert (
                rows[-1]["if_match"] == loser.rows[-1]["if_match"]
                and rows[-1]["applied"]
            )
            assert {r["path"] for r in rows if r["response"] == 412} == displaced.keys()
            released_loser(loser, "HEAD CAS lost")
        reader.release.set()
        after, rows = reader.collect()
        no_put(rows)
        assert not any(r["path"] in displaced for r in rows)
    after.pop("elapsed_us")
    assert before == after
    retained, rows = run("race-retained", root, "inline-exact", ticket)
    retained.pop("elapsed_us")
    assert retained == before and displaced.keys() <= {
        r["path"] for r in rows if r["method"] == "GET"
    }
    exact(run, root, "race-latest", b["revision"], [*expected, (second, b)])
    for req, ack in [(first, a), (second, b)]:
        replay, rows = run("race-replay-" + req[1], root, "inline-replay", *req)
        assert replay["status"] == "replayed" and replay["value"] == ack["value"]
        no_put(rows)
    assert all(
        run.fixture.objects[p][0] == b for p, b in {**orphans, **displaced}.items()
    )


def main():
    if not __debug__:
        raise SystemExit("qualification requires assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=lambda p: Path(p).resolve(strict=True))
    parser.add_argument("--samples", type=int, default=12)
    parser.add_argument(
        "--output", type=Path, required=True, help="new evidence directory"
    )
    args = parser.parse_args()
    if args.samples < 1:
        parser.error("at least one sample required")
    args.output.mkdir()
    fixture = CrashFixture()
    run = Run(fixture, args.executable)
    samples = []
    orders = list(permutations(MODES))
    try:
        races(run)
        measure(
            run,
            "fault",
            "canonical",
            [request(n) for n in ("seed", "first", "second")],
            fault=True,
        )
        for i in range(args.samples):
            requests = [request(n) for n in ("seed", "first", "second")]
            samples.append(
                [measure(run, i, mode, requests) for mode in orders[i % len(orders)]]
            )
    finally:
        for name, data in [
            ("trace", fixture.trace),
            ("actors", fixture.actors),
            ("samples", samples),
        ]:
            (args.output / f"{name}.json").write_text(json.dumps(data, indent=2) + "\n")
    summary = {
        "actor_sha256": hashlib.sha256(args.executable.read_bytes()).hexdigest(),
        "processes": len(report(fixture)),
        "attempts": len(fixture.trace),
        "samples_per_mode": args.samples,
        "modes": {},
    }
    for mode in MODES:
        arm = [
            sample for block in samples for sample in block if sample["mode"] == mode
        ]
        summary["modes"][mode] = {
            "median_first_second_pair_us": [
                median(s["commits"][j]["ack"]["elapsed_us"] for s in arm)
                for j in range(2)
            ]
            + [median(s["pair_us"] for s in arm)],
            "first_second_pair_counts": [
                {
                    method: [min(values), max(values)]
                    for method in ("HEAD", "GET", "PUT")
                    if (values := [counts.get(method, 0) for counts in phase])
                }
                for phase in (
                    [s["commits"][0]["methods"] for s in arm],
                    [s["commits"][1]["methods"] for s in arm],
                    [s["pair_methods"] for s in arm],
                )
            ],
        }
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
