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

BASE = "e4dbb343c8543aaf39edbce2a166eac5d3388191"
MARKER = "/manifests/format-capability-marker.json"
WORKSPACE_ALIASES = {"stock": "fold-stock", "inline": "fold-index"}
DRIVER_PACK_HEURISTIC = {"slot_limit": 4, "adjacent_pair_span_exclusive": 8}
INDEXED_HEAD = "/experiments/indexed-journal-v3/head.json"
STOCK_HEAD = "/control/v1/domains/catalog/head/current.json"
MAINTENANCE = {"pack", "consolidation", "checkpoint", "terminal-checkpoint", "stock-consolidation"}
RECOVERY = {"replay", "changed-digest", "changed-caller"}


class FoldFixture(Fixture):
    actor_env = {}

    def apply(self, key, body, row):
        etag = super().apply(key, body, row)
        self.record_selection(key, body, row)
        return etag

    def record_selection(self, key, body, row):
        if key.endswith(INDEXED_HEAD):
            head = json.loads(body)
            archive = head.get("archive")
            archive_root_bytes = 0
            if archive:
                prefix = key.removesuffix(INDEXED_HEAD)
                bundle, _ = self.objects[f"{prefix}/{archive['root']['path']}"]
                archive_root_bytes = len(bundle)
            row["selected"] = {
                "head_body_bytes": len(body),
                "revision": head["current"]["revision"],
                "recent_roots": len(head["recent"]),
                "inline_pages": len(head["inline"]),
                "inline_page_bytes": sum(
                    len(base64.b64decode(page, validate=True))
                    for page in head["inline"].values()
                ),
                "inline_base64_bytes": sum(map(len, head["inline"].values())),
                "packs": [pack["path"] for pack in head["packs"]],
                "active_pack_count": len(head["packs"]),
                "active_pack_bytes": sum(pack["bytes"] for pack in head["packs"]),
                "active_pack_index_bytes": sum(pack["index_bytes"] for pack in head["packs"]),
                "active_pack_roots": sum(pack["last"] - pack["first"] + 1 for pack in head["packs"]),
                "driver_adjacent_pairs_under_span": sum(
                    right["last"] - left["first"] < DRIVER_PACK_HEURISTIC["adjacent_pair_span_exclusive"]
                    for left, right in zip(head["packs"], head["packs"][1:])
                ),
                "driver_slots_below_limit": DRIVER_PACK_HEURISTIC["slot_limit"] - len(head["packs"]),
                "archived_through": (archive or {}).get("through"),
                "archive_root_object_bytes": archive_root_bytes,
            }
        if key.endswith(STOCK_HEAD):
            pointer = json.loads(body)
            domain = key.removesuffix("/head/current.json")
            manifest, _ = self.objects[f"{domain}/manifests/{pointer['manifest_id']}.json"]
            assert hashlib.sha256(manifest).hexdigest() == pointer["manifest_checksum_sha256"]
            selected = json.loads(manifest)["payload"]
            assert selected["logical_sequence"] == pointer["logical_sequence"]
            l1 = selected["base_states"] + selected["anchor_states"]
            row["selected"] = {
                "head_body_bytes": len(body),
                "selected_manifest_bytes": len(manifest),
                "l1_refs": len(l1),
                "l1_segment_and_index_bytes": sum(
                    ref["segment_size_bytes"] + ref["index_size_bytes"] for ref in l1
                ),
                "revision": selected["logical_sequence"],
                "layout_generation": selected["layout_generation"],
                "l0_refs": len(selected["tx_refs"]),
                "l0_transaction_bytes": sum(tx["size_bytes"] for tx in selected["tx_refs"]),
                "maintenance_intent": selected["maintenance_intent"],
            }


def phases(fixture, executable, source, arm, command, *args):
    workspace = WORKSPACE_ALIASES[arm]
    actor = Actor(fixture, executable, f"{arm}-{command}", workspace, command, args)
    actor.env.update(fixture.actor_env)
    with actor:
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


def exercise(executable, source, order, fixture=None):
    if fixture is None:
        fixture = FoldFixture()
    arms, terminal_layout = {}, {}
    for arm in order:
        run = phases(fixture, executable, source, arm, "fold-run")
        commits = [sample for sample in run if sample["phase"] == "foreground"]
        assert len(commits) == 16
        for index, sample in enumerate(commits):
            writes, head = applied_cas(sample["requests"], STOCK_HEAD if arm == "stock" else INDEXED_HEAD)
            sample["selected_layout_at_ack"] = head["selected"]
            marker_reads = [row["method"] for row in sample["requests"] if row["path"].endswith(MARKER)]
            assert marker_reads == (["HEAD", "GET"] if index == 0 else [])
            sample["result"]["marker_admission"] = "active-marker-load" if marker_reads else "resident-active-marker"
            if arm == "inline":
                assert len(writes) == 1 and head["selected"]["revision"] == index + 1
                assert head["selected"]["inline_pages"] > 0
                path = sample["result"]["path"]
                expected = "indexed-successor" if index % 2 else (
                    "indexed-repin" if index else "indexed-first-pin"
                )
                assert path == expected, (path, expected, sample["requests"])
                if path == "indexed-successor":
                    assert sample["requests"] == [head], sample["requests"]
                else:
                    assert sum(row["method"] == "GET" and row["path"] == head["path"]
                               for row in sample["requests"]) == 1
            else:
                assert all(row["applied"] and row["if_none_match"] == "*" for row in writes if row is not head)
                selected = head["selected"]
                assert selected["revision"] == selected["l0_refs"] == index + 2
                assert bool(selected["maintenance_intent"]) == (index >= 14)
                assert sample["result"]["path"] == ("stock-repin" if index else "stock-first-pin")
                assert any(row["method"] == "GET" and row["path"] == head["path"]
                           for row in sample["requests"])
        maintenance = [sample for sample in run if sample["phase"] in MAINTENANCE]
        if arm == "inline":
            assert Counter(sample["phase"] for sample in maintenance) == {
                "pack": 8, "consolidation": 3, "checkpoint": 1, "terminal-checkpoint": 1,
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
                    if sample["phase"] in {"checkpoint", "terminal-checkpoint"}:
                        assert selected["archived_through"] is not None
            assert selected["revision"] == 16 and selected["inline_pages"] == selected["recent_roots"] == 0
            assert selected["active_pack_count"] == 3
            assert selected["active_pack_roots"] + selected["archived_through"] + 1 == 17
            assert run[-1]["phase"] == "terminal-checkpoint"
        else:
            assert [sample["phase"] for sample in maintenance] == ["stock-consolidation"]
            writes, head = applied_cas(maintenance[0]["requests"], STOCK_HEAD)
            selected = head["selected"]
            assert len(writes) > 1 and selected["revision"] == 17
            assert selected["l0_refs"] == 0 and selected["maintenance_intent"] is None
            assert selected["layout_generation"] == maintenance[0]["result"]["layout_generation"]
            assert selected["layout_generation"] > commits[-1]["selected_layout_at_ack"]["layout_generation"]
            assert selected["l1_refs"] > 0
        terminal_layout[arm] = selected
        plan = [sample["result"] for sample in commits[:2]]
        verify = phases(fixture, executable, source, arm, "fold-verify", json.dumps(plan, separators=(",", ":")))
        assert [sample["phase"] for sample in verify] == [
            "exact-read", "replay", "exact-read", "replay", "changed-digest", "changed-caller",
        ]
        assert all(row["method"] in {"GET", "HEAD"} and not row["applied"]
                   for sample in verify for row in sample["requests"])
        arms[arm] = run + verify
    return {"order": order, "arms": arms, "actors": fixture.actors,
            "seed_generator_input_sha256": check_matched_responses(arms),
            "terminal_layout": terminal_layout}


def check_matched_responses(arms):
    seeds = {}
    for arm in ("stock", "inline"):
        seed = arms[arm][0]["result"]
        assert seed["seed_schemas"] == 100
        seeds[arm] = seed["seed_generator_input_sha256"]
    assert seeds["stock"] == seeds["inline"], seeds
    stock, inline = [
        [sample["result"]["response"] for sample in arms[arm] if sample["phase"] == "foreground"]
        for arm in ("stock", "inline")
    ]
    assert len(stock) == len(inline) == 16
    for index, (a, b) in enumerate(zip(stock, inline, strict=True)):
        for response in (a, b):
            assert response["kind"] == "schema" and response["value"]["name"] == f"n{index:02}"
            assert response["value"]["ownerPrincipalId"] == "alice"
        assert a == b, (a, b)
    return seeds["stock"]


def tally(samples):
    counts = Counter(
        requests=0, put_attempts=0, applied_puts=0, request_body_bytes=0, applied_put_bytes=0,
        response_body_bytes=0,
    )
    methods, statuses = Counter(), Counter()
    authority_bodies = {"PUT": [], "GET": []}
    for sample in samples:
        for row in sample["requests"]:
            counts.update(requests=1, put_attempts=row["method"] == "PUT", applied_puts=row["applied"],
                          request_body_bytes=row["bytes"], response_body_bytes=row["response_bytes"],
                          applied_put_bytes=row["bytes"] if row["applied"] else 0)
            methods[row["method"]] += 1
            statuses[f'{row["method"]} {row["response"]}'] += 1
            if row["path"].endswith((INDEXED_HEAD, STOCK_HEAD)) and row["method"] in authority_bodies:
                metric = "bytes" if row["method"] == "PUT" else "response_bytes"
                authority_bodies[row["method"]].append(row[metric])
    durations = sorted(sample["elapsed_ns"] for sample in samples)
    return dict(counts, methods=dict(methods), statuses=dict(statuses), n=len(durations),
                p50_ns=durations[(len(durations) * 50 + 99) // 100 - 1] if durations else None,
                p99_ns=durations[(len(durations) * 99 + 99) // 100 - 1] if durations else None,
                summed_operation_ns=sum(durations),
                max_authority_head_put_request_body_bytes=max(authority_bodies["PUT"], default=0),
                max_authority_head_get_response_body_bytes=max(authority_bodies["GET"], default=0))


def summary(samples):
    groups = {phase: [sample for sample in samples if sample["phase"] == phase]
              for phase in sorted({"activation", "foreground", "exact-read"} | MAINTENANCE)}
    groups["recovery"] = [sample for sample in samples if sample["phase"] in RECOVERY]
    groups["charged_mutations"] = groups["foreground"] + [
        sample for sample in samples if sample["phase"] in MAINTENANCE
    ]
    groups["whole_workload"] = samples
    for path in sorted({sample["result"]["path"] for sample in groups["foreground"]}):
        groups[path] = [sample for sample in groups["foreground"] if sample["result"]["path"] == path]
    return {group: tally(operations) for group, operations in groups.items()}


def git(*args):
    return subprocess.check_output(["git", *args])


def stable_work(pair):
    return {
        arm: {
            phase: tuple(row[key] for key in ("n", "requests", "put_attempts", "applied_puts"))
            for phase, row in groups.items()
        }
        for arm, groups in pair["totals"].items()
    }


def main():
    if not __debug__:
        raise SystemExit("qualification requires Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executable", required=True, type=lambda path: Path(path).resolve())
    parser.add_argument("--fixture-diff", required=True, type=Path)
    args = parser.parse_args()
    assert not git("status", "--porcelain", "--untracked-files=no"), "dirty tracked checkout"
    digest = hashlib.sha256(args.executable.read_bytes()).hexdigest()
    source = git("rev-parse", "HEAD").decode().strip()
    tree = git("rev-parse", "HEAD^{tree}").decode().strip()
    assert git("merge-base", BASE, source).decode().strip() == BASE
    diff = git("-c", "core.quotePath=true", "diff", "--binary", "--full-index",
               "--no-ext-diff", "--no-textconv", "--no-color", BASE, source)
    args.fixture_diff.write_bytes(diff)
    pairs = []
    for block in (1, 2):
        for order in (("stock", "inline"), ("inline", "stock")):
            pair = exercise(args.executable, source, order)
            pair["block"] = block
            pair["totals"] = {arm: summary(samples) for arm, samples in pair["arms"].items()}
            pairs.append(pair)
    for first, repeated in zip(pairs[:2], pairs[2:]):
        assert first["order"] == repeated["order"]
        assert stable_work(first) == stable_work(repeated), (stable_work(first), stable_work(repeated))
    assert hashlib.sha256(args.executable.read_bytes()).hexdigest() == digest
    assert not git("status", "--porcelain", "--untracked-files=no"), "tracked checkout changed"
    print(json.dumps({
        "status": "passed", "protocol": "fold-cost-v3", "binary_sha256": digest,
        "source_sha": source, "source_tree": tree, "fixture_base_sha": BASE,
        "fixture_diff_sha256": hashlib.sha256(diff).hexdigest(),
        "repeated_request_and_write_counts_match": True,
        "driver_pack_heuristic": DRIVER_PACK_HEURISTIC,
        "fixture_scope": {
            "workspace_aliases": WORKSPACE_ALIASES,
            "observed_schema_owner_principal_id": "alice",
            "policy_scope": "active-marker caller identity and caller-bound receipt admission",
            "unmeasured": ["API authorization", "production governance", "operational writer drain",
                           "projection delivery and backlog"],
        },
        "python": platform.python_version(), "platform": platform.platform(),
        "pairs": pairs,
        "pooled": {arm: summary([sample for pair in pairs for sample in pair["arms"][arm]])
                   for arm in ("stock", "inline")},
    }, separators=(",", ":")))


if __name__ == "__main__":
    main()
