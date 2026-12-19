#!/usr/bin/env python3
"""Compare the #647 format-9 bound create using retained Linux actors."""

import argparse
import base64
import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path

from moraine_one_put_loopback import BUCKET, TENANT, Actor, Fixture

PREFIX = "local/moraine-one-put-catalog-paired"
WORKSPACE = "catalog-paired-http"
ROOT = f"{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}/"
CATALOG = "control/v1/domains/catalog"
HEAD = f"{CATALOG}/head/current.json"
CASES = ("certificate-cold", "fully-resident")


class VersionedFixture(Fixture):
    def __init__(self, seed=None):
        super().__init__()
        self.versions = {}
        for path, row in (seed or {}).items():
            data = base64.b64decode(row["body"], validate=True)
            assert row["etag"] == '"' + hashlib.sha256(data).hexdigest() + '"'
            self.objects[path] = (data, row["etag"])
            self.versions[path] = row["version"]

    def apply(self, key, body, row):
        etag = super().apply(key, body, row)
        self.versions[key] = f"version-{len(self.versions):04d}-{len(self.trace):04d}"
        return etag

    def dispatch(self, actor, row, body):
        status, headers, data = super().dispatch(actor, row, body)
        if "ETag" in headers:
            headers["x-amz-version-id"] = self.versions[row["path"]]
        return status, headers, data

    def snapshot(self):
        return {
            path: {
                "body": base64.b64encode(body).decode(),
                "etag": etag,
                "version": self.versions[path],
            }
            for path, (body, etag) in sorted(self.objects.items())
        }


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def reconcile(rows, wire, phases):
    """Match each serial observer dispatch and response to the fixture attempt."""
    grouped = {}
    attempt = iter(wire)
    pending = None
    for row in rows:
        if "phase" in row:
            assert pending is None and row["phase"] not in grouped
            phase = row["phase"]
            grouped[phase] = []
        elif "dispatch" in row:
            assert pending is None, row
            pending = next(attempt)
            assert (row["dispatch"], ROOT + row["object"]) == (
                pending["method"],
                pending["path"],
            ), (row, pending)
        elif "method" in row:
            assert pending is not None, row
            assert (row["method"], row["status"], row["retry"]) == (
                pending["method"],
                pending["response"],
                0,
            ), (row, pending)
            assert row["status"] in {200, 206, 404}, row
            if row["status"] != 404:
                assert pending["response_etag"] and pending["response_version"], pending
            pending["phase"] = phase
            grouped[phase].append(pending)
            pending = None
    assert pending is None and next(attempt, None) is None
    assert tuple(grouped) == tuple(phases) and all(grouped.values()), grouped.keys()
    return grouped


def call(evidence, label, target, fixture, command, phases, *args):
    exe = evidence / "binaries" / target
    identity = (evidence / target / "build-id.txt").read_text().strip()
    actor = Actor(
        fixture,
        exe,
        label,
        WORKSPACE,
        "rehearsal",
        (command, *args),
        prefix=f"{PREFIX}/",
    )
    del actor.env["AWS_REGION"]
    actor.env.update(
        AWS_DEFAULT_REGION="us-east-1", MORAINE_BUCKET=BUCKET, MORAINE_PREFIX=PREFIX
    )
    with actor:
        raw, stderr = actor.process.communicate(timeout=30)
        (evidence / f"{label}.actor.jsonl").write_text(raw)
        (evidence / f"{label}.stderr.txt").write_text(stderr)
        try:
            assert actor.process.returncode == 0 and not actor.failures, (
                label,
                actor.process.returncode,
                actor.failures,
                raw.splitlines()[-3:],
                stderr,
            )
            rows = [json.loads(line) for line in raw.splitlines()]
            assert rows[0] == {"build_id": identity}
            grouped = reconcile(rows[1:-1], actor.rows, phases)
        finally:
            save(evidence / f"{label}.http.json", actor.rows)
    return rows[-1]["outcome"], grouped, rows


def selected(fixture, sequence):
    head_bytes, etag = fixture.objects[ROOT + HEAD]
    pointer = json.loads(head_bytes)
    assert pointer["format_version"] == 9 and pointer["logical_sequence"] == sequence
    manifest = f"{CATALOG}/manifests/{pointer['manifest_id']}.json"
    manifest_bytes, _ = fixture.objects[ROOT + manifest]
    assert (
        hashlib.sha256(manifest_bytes).hexdigest()
        == pointer["manifest_checksum_sha256"]
    )
    envelope = json.loads(manifest_bytes)
    assert envelope["format_version"] == 9
    payload = envelope["payload"]
    assert (
        payload["logical_sequence"] == sequence
        and len(payload["tx_refs"]) == sequence
        and not payload["base_states"]
    )
    ref = payload["tx_refs"][0]
    tx_path = f"{CATALOG}/transactions/{ref['tx_id']}.json"
    tx, _ = fixture.objects[ROOT + tx_path]
    segment = json.loads(tx)["payload"]["l0_segment"]
    segment_id = segment["segment_id"]
    return {
        "pointer": pointer,
        "head_etag": etag,
        "head_version": fixture.versions[ROOT + HEAD],
        "manifest": manifest,
        "directory": f"{CATALOG}/indexes/{segment_id}.idx",
        "segment": f"{CATALOG}/segments/l0/{segment_id}.arrow",
        "segment_bytes": segment["segment_size_bytes"],
    }


def counts(rows, selection):
    methods = Counter(row["method"] for row in rows)
    directory = [row for row in rows if row["path"] == ROOT + selection["directory"]]
    ranges = [row for row in rows if row["range"] is not None]
    assert all(row["method"] == "GET" and row["response"] == 206 for row in ranges)
    return {
        "directory_head": sum(row["method"] == "HEAD" for row in directory),
        "directory_get": sum(row["method"] == "GET" for row in directory),
        "directory_get_bytes": sum(row["response_bytes"] for row in directory),
        "head": methods["HEAD"],
        "get": methods["GET"],
        "range_reads": len(ranges),
        "full_seed_segment_ranges": sum(
            row["path"] == ROOT + selection["segment"]
            and row["range"] == f"bytes=0-{selection['segment_bytes']}"
            for row in ranges
        ),
        "attempts": len(rows),
        "applied_puts": sum(row["applied"] for row in rows),
        "request_body_bytes": sum(row["bytes"] for row in rows),
        "response_body_bytes": sum(row["response_bytes"] for row in rows),
    }


def family_attempts(rows, directory):
    attempts = defaultdict(Counter)
    for row in rows:
        path = row["path"].removeprefix(ROOT)
        if path == directory:
            family = "selected-directory"
        elif path.startswith(f"{CATALOG}/"):
            family = path.removeprefix(f"{CATALOG}/").split("/", 1)[0]
        else:
            family = path
        attempts[family][row["method"]] += 1
    return dict(attempts)


def family_attempt_deltas(reference, candidate):
    """Report observed changes by method, including families present on only one side."""
    changes = {}
    for family in sorted(reference.keys() | candidate.keys()):
        delta = Counter(candidate.get(family, {}))
        delta.subtract(reference.get(family, {}))
        if nonzero := {
            method: count for method, count in sorted(delta.items()) if count
        }:
            changes[family] = nonzero
    return changes


def publication(rows, selection, previous=None):
    puts = [row for row in rows if row["method"] == "PUT"]
    assert len(puts) == 5 and all(row["applied"] for row in puts)
    head = puts[-1]
    assert (
        head["path"] == ROOT + HEAD and head["written_etag"] == selection["head_etag"]
    )
    assert head["response_version"] == selection["head_version"]
    assert head["if_match"] == (previous["head_etag"] if previous else None)
    assert head["if_none_match"] == (None if previous else "*")
    assert [p["path"] for p in puts if "/manifests/" in p["path"]] == [
        ROOT + selection["manifest"]
    ]
    families = [
        row["path"].removeprefix(f"{ROOT}{CATALOG}/").split("/")[0] for row in puts
    ]
    assert sorted(families[:3]) == ["indexes", "segments", "transactions"]
    assert families[3:] == ["manifests", "head"]
    assert all(row["if_none_match"] == "*" and not row["if_match"] for row in puts[:-1])


def logical(value, name):
    assert (
        value["id"]
        and value["name"] == name
        and value["description"] == f"description of {name}"
        and 0 < value["created_at"] == value["updated_at"]
    ), value
    return {
        field: content
        for field, content in value.items()
        if field not in ("id", "created_at", "updated_at")
    }


def measure(evidence, target, case, seed, seed_value, before):
    fixture = VersionedFixture(seed)
    label = f"{target}-{case}"
    phases = ["prime-directory"]
    if case == "fully-resident":
        phases.append("prime-certificate")
    result, measured, actor = call(
        evidence, label, target, fixture, "paired-measure", [*phases, "create"], case
    )
    [cache] = [row for row in actor if "cache_before" in row]
    assert cache["seed"] == seed_value
    assert cache["cache_before"][:2] == [1, int(case == "fully-resident")]
    assert cache["cache_before"][2] > 0
    after = selected(fixture, 2)
    assert after["pointer"]["scope"] == before["pointer"]["scope"]
    assert after["directory"] == before["directory"]
    assert after["head_version"] != before["head_version"]
    publication(measured["create"], after, before)
    snapshot = fixture.snapshot()
    verification, verified, _ = call(
        evidence,
        f"{label}-verify",
        target,
        fixture,
        "paired-verify",
        ["readback", "replay"],
    )
    assert fixture.snapshot() == snapshot
    assert verification["seed"] == seed_value
    assert verification["readback"] == verification["replayed"] == result["created"]
    wire_by_phase = measured | verified
    metrics = {phase: counts(rows, before) for phase, rows in wire_by_phase.items()}
    assert all(
        metrics[phase]["applied_puts"] == 0 for phase in (*phases, "readback", "replay")
    )
    assert metrics["prime-directory"]["directory_get"] == 1
    assert metrics["prime-directory"]["full_seed_segment_ranges"] == 0
    assert metrics["create"]["directory_head"] > 0
    assert metrics["create"]["directory_get"] == 0
    assert metrics["create"]["full_seed_segment_ranges"] == int(
        case == "certificate-cold"
    )
    if case == "fully-resident":
        assert metrics["prime-certificate"]["full_seed_segment_ranges"] == 1
    return {
        "logical_result": logical(result["created"], "measured"),
        "readback_and_replay": verification,
        "selection_after": after,
        "cache_before": cache,
        "cache_after": result["cache_after"],
        "statistics_after": result["statistics"],
        "phases": metrics,
        "attempts_by_family": {
            phase: family_attempts(rows, before["directory"])
            for phase, rows in wire_by_phase.items()
        },
    }


def main():
    if not __debug__:
        raise SystemExit("run with Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=lambda path: Path(path).resolve(strict=True))
    parser.add_argument(
        "--reuse-seed", action="store_true", help="load the retained seed objects"
    )
    args = parser.parse_args()
    evidence = args.evidence
    if args.reuse_seed:
        seed = json.loads((evidence / "seed-objects.json").read_text())
        setup = json.loads((evidence / "seed-setup.json").read_text())
        assert selected(VersionedFixture(seed), 1) == setup["selection"]
        seed_value = setup["seed"]
    else:
        fixture = VersionedFixture()
        seed_value, phases, _ = call(
            evidence, "setup-seed", "reference", fixture, "paired-seed", ["seed"]
        )
        before = selected(fixture, 1)
        publication(phases["seed"], before)
        seed = fixture.snapshot()
        setup = {
            "selection": before,
            "seed": seed_value,
            "phase": counts(phases["seed"], before),
        }
        save(evidence / "seed-objects.json", seed)
        save(evidence / "seed-setup.json", setup)
    logical(seed_value, "seed")
    before = setup["selection"]
    receipt = {
        "status": "verified",
        "observation_scope": (
            "Request counts and deltas describe this pinned fixture and run. "
            "The verifier does not require a particular request delta."
        ),
        "fixture": setup,
        "pairs": {},
        "attempt_deltas_by_family": {},
    }
    for case in CASES:
        pair = {
            arm: measure(evidence, arm, case, seed, seed_value, before)
            for arm in ("reference", "candidate")
        }
        assert (
            pair["reference"]["logical_result"] == pair["candidate"]["logical_result"]
        )
        assert (
            pair["reference"]["cache_before"]["cache_before"]
            == pair["candidate"]["cache_before"]["cache_before"]
        )
        for phase in pair["reference"]["phases"]:
            assert (
                pair["reference"]["phases"][phase]["applied_puts"]
                == pair["candidate"]["phases"][phase]["applied_puts"]
            )
        receipt["pairs"][case] = pair
        receipt["attempt_deltas_by_family"][case] = {
            phase: family_attempt_deltas(
                pair["reference"]["attempts_by_family"][phase],
                pair["candidate"]["attempts_by_family"][phase],
            )
            for phase in pair["reference"]["phases"]
        }
    save(evidence / "comparison.json", receipt)


if __name__ == "__main__":
    main()
