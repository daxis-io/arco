#!/usr/bin/env python3
"""Charge a matched stock/indexed workload through the shared S3 HTTP fixture."""

import argparse
import base64
from collections import Counter
import hashlib
import json
import platform
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts/tests"))
from moraine_one_put_loopback import Actor, Fixture  # noqa: E402

INDEXED_HEAD = "/experiments/indexed-journal-v3/head.json"
STOCK_HEAD = "/control/v1/domains/catalog/head/current.json"
MAINTENANCE = {"pack", "consolidation", "checkpoint", "stock-consolidation"}
RECOVERY = {"replay", "changed-digest"}


class FoldFixture(Fixture):
    def apply(self, key, body, row):
        etag = super().apply(key, body, row)
        if key.endswith(INDEXED_HEAD):
            head = json.loads(body)
            row["selected"] = {
                "revision": head["current"]["revision"],
                "recent_roots": len(head["recent"]),
                "inline_pages": len(head["inline"]),
                "inline_page_bytes": sum(
                    len(base64.b64decode(page, validate=True))
                    for page in head["inline"].values()
                ),
                "inline_base64_bytes": sum(map(len, head["inline"].values())),
                "packs": [pack["path"] for pack in head["packs"]],
                "archived_through": (head.get("archive") or {}).get("through"),
            }
        if key.endswith(STOCK_HEAD):
            pointer = json.loads(body)
            domain = key.removesuffix("/head/current.json")
            manifest, _ = self.objects[f"{domain}/manifests/{pointer['manifest_id']}.json"]
            assert hashlib.sha256(manifest).hexdigest() == pointer["manifest_checksum_sha256"]
            selected = json.loads(manifest)["payload"]
            assert selected["logical_sequence"] == pointer["logical_sequence"]
            row["selected"] = {
                "revision": selected["logical_sequence"],
                "layout_generation": selected["layout_generation"],
                "l0_refs": len(selected["tx_refs"]),
                "l0_transaction_bytes": sum(tx["size_bytes"] for tx in selected["tx_refs"]),
                "maintenance_intent": selected["maintenance_intent"],
            }
        return etag


def phases(fixture, executable, source, arm, command, *args):
    workspace = {"stock": "fold-stock", "inline": "fold-index"}[arm]
    with Actor(fixture, executable, f"{arm}-{command}", workspace, command, args) as actor:
        result, rows = actor.collect()
    assert result["status"] == "passed", result
    assert result["value"]["source_sha"] == source, result["value"]["source_sha"]
    samples = result["value"]["samples"]
    offset = 0
    for sample in samples:
        end = sample["attempt_end"]
        assert offset < end <= len(rows), sample
        sample["requests"] = rows[offset:end]
        offset = end
    assert offset == len(rows)
    return samples


def applied_cas(rows, suffix):
    writes = [row for row in rows if row["method"] == "PUT"]
    cas = [row for row in writes if row["path"].endswith(suffix)]
    assert len(cas) == 1 and cas[0]["if_match"] and cas[0]["applied"], writes
    return writes, cas[0]


def exercise(executable, source, order):
    fixture = FoldFixture()
    arms = {}
    for arm in order:
        run = phases(fixture, executable, source, arm, "fold-run")
        commits = [sample for sample in run if sample["phase"] == "foreground"]
        assert len(commits) == 16
        for index, sample in enumerate(commits):
            writes, head = applied_cas(sample["requests"], STOCK_HEAD if arm == "stock" else INDEXED_HEAD)
            sample["work_owed_at_ack"] = {"projection_intents_pending": index + 1}
            if arm == "inline":
                assert len(writes) == 1 and head["selected"]["revision"] == index + 1
                assert head["selected"]["inline_pages"] > 0
                sample["work_owed_at_ack"].update(head["selected"])
            else:
                assert all(row["applied"] and row["if_none_match"] == "*" for row in writes if row is not head)
                selected = head["selected"]
                assert selected["revision"] == selected["l0_refs"] == index + 2
                assert bool(selected["maintenance_intent"]) == (index >= 14)
                sample["work_owed_at_ack"].update(selected)
        maintenance = [sample for sample in run if sample["phase"] in MAINTENANCE]
        if arm == "inline":
            assert Counter(sample["phase"] for sample in maintenance) == {
                "pack": 8, "consolidation": 3, "checkpoint": 1,
            }
            selected = next(row["selected"] for row in run[0]["requests"] if "selected" in row)
            for sample in run[1:]:
                revision = selected["revision"]
                writes, head = applied_cas(sample["requests"], INDEXED_HEAD)
                previous, selected = selected, head["selected"]
                if sample["phase"] in MAINTENANCE:
                    assert len(writes) == 2 and writes[0]["if_none_match"] == "*" and writes[0]["applied"]
                    assert selected["revision"] == revision
                    delta = 1 if sample["phase"] == "pack" else -1
                    assert len(selected["packs"]) == len(previous["packs"]) + delta
                    if sample["phase"] == "pack":
                        assert selected["inline_pages"] == selected["recent_roots"] == 0
                    if sample["phase"] == "consolidation":
                        assert len(set(previous["packs"]) - set(selected["packs"])) == 2
                        assert len(set(selected["packs"]) - set(previous["packs"])) == 1
                    if sample["phase"] == "checkpoint":
                        assert selected["archived_through"] is not None
            assert selected["revision"] == 16 and selected["inline_pages"] == 0
            # Prime the successor from the first measured ACK, with no phase between them.
            assert all(row["method"] == "PUT" for row in commits[1]["requests"])
        else:
            assert [sample["phase"] for sample in maintenance] == ["stock-consolidation"]
            writes, head = applied_cas(maintenance[0]["requests"], STOCK_HEAD)
            selected = head["selected"]
            assert len(writes) > 1 and selected["revision"] == 17
            assert selected["l0_refs"] == 0 and selected["maintenance_intent"] is None
            assert selected["layout_generation"] == maintenance[0]["result"]["layout_generation"]
            assert selected["layout_generation"] > commits[-1]["work_owed_at_ack"]["layout_generation"]
        plan = [sample["result"] for sample in commits[:2]]
        verify = phases(fixture, executable, source, arm, "fold-verify", json.dumps(plan, separators=(",", ":")))
        assert [sample["phase"] for sample in verify] == [
            "exact-read", "replay", "exact-read", "replay", "changed-digest",
        ]
        assert all(row["method"] in {"GET", "HEAD"} and not row["applied"]
                   for sample in verify for row in sample["requests"])
        arms[arm] = run + verify
    stock, inline = [
        [sample["result"]["response"] for sample in arms[arm] if sample["phase"] == "foreground"]
        for arm in ("stock", "inline")
    ]
    for index, (a, b) in enumerate(zip(stock, inline)):
        for response in (a, b):
            assert response["kind"] == "schema" and response["value"]["name"] == f"n{index:02}"
            assert response["value"]["ownerPrincipalId"] == "alice"
        assert a == b, (a, b)
    return {"order": order, "arms": arms, "actors": fixture.actors}


def tally(samples):
    counts = Counter(
        requests=0, put_attempts=0, applied_puts=0, request_body_bytes=0, response_body_bytes=0,
    )
    methods, statuses = Counter(), Counter()
    for sample in samples:
        for row in sample["requests"]:
            counts.update(requests=1, put_attempts=row["method"] == "PUT", applied_puts=row["applied"],
                          request_body_bytes=row["bytes"], response_body_bytes=row["response_bytes"])
            methods[row["method"]] += 1
            statuses[f'{row["method"]} {row["response"]}'] += 1
    durations = sorted(sample["elapsed_ns"] for sample in samples)
    return dict(counts, methods=dict(methods), statuses=dict(statuses), n=len(durations),
                p50_ns=durations[(len(durations) * 50 + 99) // 100 - 1] if durations else None,
                p99_ns=durations[(len(durations) * 99 + 99) // 100 - 1] if durations else None,
                summed_operation_ns=sum(durations))


def summary(samples):
    groups = {phase: [sample for sample in samples if sample["phase"] == phase]
              for phase in ("activation", "foreground", "pack", "consolidation", "checkpoint", "stock-consolidation", "exact-read")}
    groups["recovery"] = [sample for sample in samples if sample["phase"] in RECOVERY]
    groups["charged_mutations"] = groups["foreground"] + [
        sample for sample in samples if sample["phase"] in MAINTENANCE
    ]
    groups["whole_workload"] = samples
    return {group: tally(operations) for group, operations in groups.items()}


def main():
    if not __debug__:
        raise SystemExit("qualification requires Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executable", required=True, type=lambda path: Path(path).resolve())
    args = parser.parse_args()
    digest = hashlib.sha256(args.executable.read_bytes()).hexdigest()
    source = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    pairs = [exercise(args.executable, source, order) for order in [("stock", "inline"), ("inline", "stock")]]
    assert hashlib.sha256(args.executable.read_bytes()).hexdigest() == digest
    for pair in pairs:
        pair["totals"] = {arm: summary(samples) for arm, samples in pair["arms"].items()}
    print(json.dumps({
        "status": "passed", "protocol": "fold-cost-v1", "binary_sha256": digest,
        "source_sha": source,
        "python": platform.python_version(), "platform": platform.platform(),
        "pairs": pairs,
        "pooled": {arm: summary([sample for pair in pairs for sample in pair["arms"][arm]])
                   for arm in ("stock", "inline")},
    }, separators=(",", ":")))


if __name__ == "__main__":
    main()
