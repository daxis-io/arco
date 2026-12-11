#!/usr/bin/env python3
"""Lose an accepted HEAD response, advance the head, collect an orphan and recover."""

import argparse
import hashlib
import json
import os
import subprocess
from collections import Counter
from contextlib import nullcontext
from datetime import datetime
from pathlib import Path

from catalog_inline_lost_ack import ack_from_cut, revision
from catalog_inline_successor import HEAD, check_exact, intent, request
from catalog_inline_warm_s3 import EXTRA, MARKER, load, marker_heads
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
    verify_actor_build,
)

WS = "inline-proof-retention-combined"
ORPHAN = "control/v1/domains/catalog/indexes/qualification-orphan.idx"
DELETE_KEY = f"tenant=moraine/workspace={WS}/{ORPHAN}"
OFFSET = 8 * 86400
SOURCES = [
    *EXTRA,
    Path(__file__).resolve(),
    Path(__file__).with_name("catalog_inline_lost_ack.py"),
    Path(__file__).with_name("catalog_inline_retention.py"),
    STORAGE / "examples/moraine/combined.rs",
]


def ticket(image):
    return revision(json.dumps(image if "pointer" in image else {"pointer": image}))


def stamp(snapshot):
    return int(
        datetime.fromisoformat(snapshot["objects"][HEAD]["modified"]).timestamp()
    )


def exercise(run):
    seed, first, successor = (request(n) for n in ("seed", "first", "second"))

    def call(label, command, *args, want, fault=None):
        run.target.renew()
        return run.call(
            label,
            "combined",
            WS,
            label,
            "combined-" + command,
            *args,
            want=want,
            fault=fault,
        )

    call("seed", "seed", *seed, want="returned")
    call("seed-image", "snapshot", want="snapshot")
    call("absent", "replay", *first, want="unresolved")
    call("lost", "first", *first, want=None, fault="lost")
    applied = call("applied", "snapshot", want="snapshot")
    original = json.dumps(ticket(applied["head"]))
    call("applied-cut", "exact", original, want="read")
    call("successor", "successor", *successor, want="returned")
    call("orphan", "orphan", want="created")
    before = call("before", "snapshot", want="snapshot")
    now = stamp(before)
    run.target.env["ARCO_FIXTURE_NOW_SECONDS"] = str(now)
    young = call("young", "collect", want="collected")
    require(
        young["deleted"] == [] and young["parent_protected"],
        "young orphan was collected",
    )
    run.target.env["ARCO_FIXTURE_NOW_SECONDS"] = str(now + OFFSET)
    call("gc", "collect", want="collected")
    call("orphan-absent", "orphan-absent", want="not-found")
    call("original", "exact", original, want="read")
    call("replay", "replay", *first, want="replayed")
    call("current", "exact", json.dumps(ticket(before["head"])), want="read")
    call("after", "snapshot", want="snapshot")


def reconcile(evidence, mode):
    manifest = load(evidence / "build.json")
    binary_hash = digest(evidence / "moraine_one_put_staging")
    assert binary_hash == manifest["executable_sha256"]
    assert (mode == "staging") == (evidence / "target.json").is_file()
    if mode == "staging":
        assert (
            not manifest["dirty"]
            and load(evidence / "empty-prefix.json")["key_count"] == 0
        )
        target = load(evidence / "target.json")
        policy = load(evidence / "session-policy.json")
        bucket = "arn:aws:s3:::" + target["bucket"]
        root = target["prefix"].rstrip("/") + "/"
        assert policy["Statement"] == [
            {"Action": ["s3:GetBucketLocation"], "Effect": "Allow", "Resource": bucket},
            {
                "Action": ["s3:ListBucket"],
                "Effect": "Allow",
                "Resource": bucket,
                "Condition": {"StringLike": {"s3:prefix": root + "*"}},
            },
            {
                "Action": ["s3:GetObject", "s3:PutObject"],
                "Effect": "Allow",
                "Resource": bucket + "/" + root + "*",
            },
            {
                "Action": ["s3:DeleteObject"],
                "Effect": "Allow",
                "Resource": bucket + "/" + root + DELETE_KEY,
            },
        ]
    if not manifest["dirty"]:
        for path, sha in manifest["sources"].items():
            blob = subprocess.check_output(
                ["git", "show", f"{manifest['head']}:{path}"], cwd=ROOT
            )
            assert hashlib.sha256(blob).hexdigest() == sha
    actors = [
        ("seed", "seed"),
        ("seed-image", "snapshot"),
        ("absent", "replay"),
        ("lost", "first"),
        ("applied", "snapshot"),
        ("applied-cut", "exact"),
        ("successor", "successor"),
        ("orphan", "orphan"),
        ("before", "snapshot"),
        ("young", "collect"),
        ("gc", "collect"),
        ("orphan-absent", "orphan-absent"),
        ("original", "exact"),
        ("replay", "replay"),
        ("current", "exact"),
        ("after", "snapshot"),
    ]
    assert len(list(evidence.glob("*.jsonl"))) == len(actors)
    records, outcomes, marker_signals = {}, {}, {}
    timeline, identities = [], set()
    for label, command in actors:
        rec = load(evidence / f"{WS}-{label}.json")
        records[label] = rec
        assert rec["command"][0] == "combined-" + command and rec["workspace"] == WS
        assert rec["label"] == rec["phase"] == label and rec["arm"] == "combined"
        assert rec["trace"] == f"{WS}-{label}.jsonl" and rec["pid"] not in identities
        identities.add(rec["pid"])
        if mode == "staging":
            session = load(evidence / f"session-{rec['session']}.json")
            account, role = (
                target["role_arn"].split(":")[4],
                target["role_arn"].split("/")[-1],
            )
            assert session["arn"].startswith(
                f"arn:aws:sts::{account}:assumed-role/{role}/moraine-"
            )
            assert datetime.fromisoformat(rec["started"]) < datetime.fromisoformat(
                session["expires"]
            )
        assert not timeline or timeline[-1]["started"] < rec["started"]
        rows = [
            json.loads(line)
            for line in (evidence / rec["trace"]).read_text().splitlines()
        ]
        verify_actor_build(rows, manifest)
        marker_heads(
            [
                {"dispatch": r["dispatch"], "object": MARKER}
                if r.get("object") == MARKER
                else r
                for r in rows[1:]
            ],
            command in {"seed", "first", "successor"},
        )
        dispatch = [r for r in rows if "dispatch" in r]
        http = [r for r in rows if "method" in r]
        assert http and Counter(r["dispatch"] for r in dispatch) == Counter(
            r["method"] for r in http
        )
        puts = [r for r in dispatch if r["dispatch"] == "PUT"]
        deletes = [r for r in dispatch if r["dispatch"] == "DELETE"]
        n = {"seed": 5, "lost": 1, "successor": 5, "orphan": 1}.get(label, 0)
        assert len(puts) == n and all(
            r["status"] == 200 for r in http if r["method"] == "PUT"
        )
        assert [r["object"] for r in deletes] == ([ORPHAN] if label == "gc" else [])
        if label == "lost":
            assert rec["exit"] == 86 and puts == [
                {"object": HEAD, "dispatch": "PUT", "if_match": True}
            ]
            assert rows[-2:] == [puts[0], {"method": "PUT", "retry": 0, "status": 200}]
            assert not any("outcome" in r for r in rows)
        else:
            assert rec["exit"] == 0
            outcomes[label] = rows[-1]["outcome"]
        if label == "successor":
            assert puts[-1]["object"] == HEAD and puts[-1]["if_match"]
        if label == "orphan":
            assert puts[0]["object"] == ORPHAN
        if label == "gc":
            checks = [
                (row["dispatch"], row["object"], response["status"])
                for row, response in zip(rows[-11:-1:2], rows[-10:-1:2], strict=True)
            ]
            assert checks == [
                ("GET", "LIST", 200),
                ("HEAD", ORPHAN, 200),
                ("HEAD", HEAD, 200),
                ("HEAD", ORPHAN, 200),
                ("DELETE", ORPHAN, 204),
            ]
            marker_signals["delete_204"] = http[-1].get("delete_marker", False)
        if label == "orphan-absent":
            assert len(dispatch) == len(http) == 1
            assert dispatch[0]["dispatch"] == http[0]["method"] == "HEAD"
            assert dispatch[0]["object"] == ORPHAN and http[0]["status"] == 404
            assert outcomes[label] == {"status": "not-found"}
            orphan_head_status = http[0]["status"]
            marker_signals["head_404"] = http[0].get("delete_marker", False)
        timeline.append(
            {
                "actor": label,
                "pid": rec["pid"],
                "started": rec["started"],
                "attempts": len(http),
                "puts": len(puts),
                "deletes": len(deletes),
            }
        )
    assert all(isinstance(value, bool) for value in marker_signals.values())
    if mode == "rehearsal":
        assert marker_signals == {"delete_204": True, "head_404": True}
    seed, original, successor = (
        records[l]["command"][1:] for l in ("seed", "lost", "successor")
    )
    assert (
        records["absent"]["command"][1:] == records["replay"]["command"][1:] == original
    )
    assert outcomes["absent"] == {"status": "unresolved", "boundary": "receipt-absent"}
    seed_image, applied, before, after = (
        outcomes[l] for l in ("seed-image", "applied", "before", "after")
    )
    tickets = [ticket(i["head"]) for i in (seed_image, applied, before)]
    assert [t[1] for t in tickets] == [1, 2, 3] and all(
        t[0]["workspace_id"] == WS for t in tickets
    )
    assert all(
        json.loads(records[label]["command"][1]) == tickets[index]
        for label, index in (("applied-cut", 1), ("original", 1), ("current", 2))
    )
    assert applied["head"]["format_version"] == before["head"]["format_version"] == 9002
    assert outcomes["successor"]["revision"] == tickets[2]
    assert applied["objects"].keys() == seed_image["objects"].keys()
    assert applied["objects"][HEAD]["etag"] != seed_image["objects"][HEAD]["etag"]
    assert len(applied["head"]["inline"]) == len(before["head"]["inline"]) == 4
    assert set(applied["head"]["inline"]).isdisjoint(applied["objects"])
    assert set(applied["head"]["inline"]) <= before["objects"].keys()
    assert set(before["head"]["inline"]).isdisjoint(before["objects"])
    assert before["head"] == after["head"]
    assert before["objects"].keys() - after["objects"].keys() == {ORPHAN}
    assert after["objects"] == {
        k: v for k, v in before["objects"].items() if k != ORPHAN
    }
    orphan_stamp = int(
        datetime.fromisoformat(before["objects"][ORPHAN]["modified"]).timestamp()
    )
    assert (
        stamp(before) - orphan_stamp
        <= 7 * 86400 + 3600
        < stamp(before) + OFFSET - orphan_stamp
    )
    for label, offset, deletes in (("young", 0, []), ("gc", OFFSET, [ORPHAN])):
        assert records[label]["clock"] == stamp(before) + offset
        gc = outcomes[label]
        assert gc["parent_protected"] and gc["deleted"] == deletes
        assert gc["head_modified"] == before["objects"][HEAD]["modified"]
    cut = outcomes["original"]
    assert cut == outcomes["applied-cut"]
    ack, receipt = ack_from_cut(cut, tickets[1], original)
    expected = [(seed, {**outcomes["seed"], "revision": tickets[0]}), (original, ack)]
    check_exact(cut, expected)
    assert outcomes["replay"] == {
        "status": "replayed",
        "value": ack["value"],
        "receipt": receipt,
    }
    check_exact(outcomes["current"], [*expected, (successor, outcomes["successor"])])
    return {
        "mode": mode,
        "source": manifest["head"],
        "binary_sha256": binary_hash,
        "timeline": timeline,
        "evidence_sha256": {
            p.name: digest(p)
            for p in sorted(evidence.iterdir())
            if p.suffix in {".json", ".jsonl"} and p.name != "summary.json"
        },
        "attempts": sum(r["attempts"] for r in timeline),
        "lost_head_puts": next(r["puts"] for r in timeline if r["actor"] == "lost"),
        "orphan_deletes": sum(r["deletes"] for r in timeline),
        "orphan_head_after_delete": orphan_head_status,
        "delete_marker_signals": marker_signals,
        "original_matching_intents": sum(
            r["id"] == intent(original[0]) for r in cut["intents"]
        ),
        "replay_puts": next(r["puts"] for r in timeline if r["actor"] == "replay"),
        "logical_offset_seconds": records["gc"]["clock"] - records["young"]["clock"],
        "current_sequence": tickets[2][1],
        "inventory_before_after": [len(before["objects"]), len(after["objects"])],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--verify", action="store_true")
    modes.add_argument("--rehearse", action="store_true")
    modes.add_argument("--target", type=Path)
    parser.add_argument("--evidence", required=True, type=Path)
    args = parser.parse_args()
    require(__debug__, "qualification requires assertions")
    evidence = args.evidence.resolve()
    if args.verify:
        saved = load(evidence / "summary.json")
        require(
            saved["mode"] in {"staging", "rehearsal"}
            and saved == reconcile(evidence, saved["mode"]),
            "receipt differs",
        )
        print(
            "Verified retained actors, source identity, collection and exact recovery."
        )
        return
    os.umask(0o077)
    require(
        not evidence.is_relative_to(ROOT),
        "private evidence outside the checkout required",
    )
    evidence.mkdir(mode=0o700)
    try:
        actor = build(evidence, bool(args.target), SOURCES)
        provider = (
            nullcontext(Staging(args.target, evidence, disposable_key=DELETE_KEY))
            if args.target
            else rehearsal(evidence, gc_workspace=WS)
        )
        with provider as target:
            target.admit()
            exercise(Run(target, actor, evidence))
        summary = reconcile(evidence, target.mode)
        save(evidence / "summary.json", summary)
        print(json.dumps(summary, indent=2))
    except Exception as exc:
        save(evidence / "failed.json", {"type": type(exc).__name__, "error": str(exc)})
        raise


if __name__ == "__main__":
    main()
