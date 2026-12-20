#!/usr/bin/env python3
"""Local mixed-binary catalog protocol proof. Keep process and wire receipts in a private directory."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import threading
import time
from collections import Counter
from pathlib import Path

from catalog_inline_successor import HEAD, exact, no_put
from moraine_one_put_loopback import TENANT, Actor, Fixture

STOCK = "6ea0c6aafed6c18865a3dd011be42f9672956b37"
MARKER = "manifests/format-capability-marker.json"
UNSUPPORTED = "UnsupportedAuthorityFormat"
MISSING = "no selected receipt; the activation winner may still publish"
SEED, CREATE, OTHER = (
    (f"01941234-5678-7def-8abc-123456789a1{i}", name, name + " description")
    for i, name in enumerate(("seed", "sales", "other"))
)


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def ticket(pointer):
    return [
        pointer[k]
        for k in (
            "scope",
            "logical_sequence",
            "manifest_id",
            "manifest_checksum_sha256",
        )
    ]


class Wire(Fixture):
    def __init__(self):
        super().__init__()
        self.stock_started = threading.Event()
        self.upgraded_ready = threading.Event()

    def dispatch(self, actor, row, body):
        row["arrived_ns"] = time.monotonic_ns()
        if row["method"] == "GET" and row["path"].endswith(MARKER):
            if actor.label == "rolling/stale":
                self.stock_started.set()
                assert self.upgraded_ready.wait(15)
            if actor.label == "rolling/initial":
                self.upgraded_ready.set()
                actor.held.set()
                assert actor.release.wait(15)
        if row["method"] != "PUT" or not row["path"].endswith("/" + HEAD):
            return super().dispatch(actor, row, body)
        image = json.loads(body)
        row["head"] = image
        if actor.label in {
            "rolling/stale",
            "budget/stale",
            "reciprocal/activation-loser",
        }:
            assert not actor.held.is_set(), "unexpected second conditional HEAD PUT"
            actor.held.set()
            assert actor.release.wait(15)
        if image.get("inline") and actor.label == "pending/initial":
            assert self.pending is None
            self.pending = (actor, row, body)
            return "dropped", {}, b""
        response = super().dispatch(actor, row, body)
        if (image.get("inline") and actor.label == "lost/initial") or (
            not image.get("inline") and actor.label == "activation-unknown/initial"
        ):
            assert response[0] == 200 and row["applied"]
            return "dropped", {}, b""
        return response

    def apply_pending(self):
        actor, row, body = self.pending
        status, _, _ = super().dispatch(actor, row, body)
        row["completion"] = status
        assert status == 200 and row["applied"]
        self.pending = None


class Trial:
    def __init__(self, wire, binaries, name):
        self.wire, self.binaries, self.name = wire, binaries, name
        self.root = "inline-proof-rolling-" + name
        prefix = f"tenant={TENANT}/workspace={self.root}/"
        self.head, self.marker = prefix + HEAD, prefix + MARKER
        marker = {
            "version": 1,
            "markerId": "local-marker",
            "mode": {"kind": "normal"},
            "scope": {
                "tenantId": TENANT,
                "root": {"kind": "workspace", "workspaceId": self.root},
            },
            "minimum": {"reader": 1, "writer": 1},
            "publishedAtMs": 1,
            "attestation": {
                "attestedBy": "loopback",
                "drainAttestation": "synthetic marker fixture",
                "attestedAtMs": 1,
            },
        }
        # Offline setup. The actor reads the real serialized marker through the adapter.
        wire.apply(self.marker, json.dumps(marker).encode(), {})
        self.seed, _ = self.call("seed", "catalog-create", *SEED, binary="stock")
        self.seed["revision"] = ticket(json.loads(wire.objects[self.head][0]))
        self.previous = [(SEED, self.seed)]

    def actor(self, phase, command, args, binary):
        label = self.name + "/" + phase
        actor = Actor(self.wire, self.binaries[binary], label, self.root, command, args)
        if binary == "upgraded":
            actor.env["ARCO_QUALIFY_ROLLING_CREATE"] = "1"
        self.wire.actors[label] = {"binary": binary, "command": command, "args": args}
        return actor

    def collect(self, actor, error=None):
        stdout, stderr = actor.process.communicate(timeout=20)
        serial = self.wire.actors[actor.label]
        serial.update(
            pid=actor.process.pid, exit=actor.process.returncode, stderr=stderr
        )
        assert not actor.failures, actor.failures
        if error:
            assert actor.process.returncode == 1 and not stdout and error in stderr, (
                serial
            )
            if error == UNSUPPORTED:
                assert "unsupported format Some(9001), expected 9" in stderr, serial
            return None, actor.rows
        assert actor.process.returncode == 0, serial
        result = json.loads(stdout)
        serial["result"] = result.copy()
        return result, actor.rows

    def call(self, phase, command, *args, binary="upgraded", error=None):
        with self.actor(phase, command, args, binary) as actor:
            return self.collect(actor, error)

    def check_create(self, phase, rows, before, fault=None):
        puts = [r for r in rows if r["method"] == "PUT"]
        assert len(puts) == 2, ("expected activation and create HEAD PUTs", puts)
        activation, create = puts
        assert activation["path"] == create["path"] == self.head
        assert activation["head"] == {
            "format_version": 9001,
            "inline": {},
            "pointer": json.loads(before[0]),
        }
        assert (
            activation["if_match"] == before[1]
            and activation["response"] == 200
            and activation["applied"]
        )
        assert create["if_match"] == activation["written_etag"] and create is rows[-1]
        assert (
            create["head"]["format_version"] == 9001
            and len(create["head"]["inline"]) == 4
        )
        assert create["response"] == ("dropped" if fault else 200)
        assert create["applied"] == (fault != "pending")
        split = rows.index(activation) + 1
        self.wire.actors[self.name + "/" + phase]["provider_operations"] = {
            name: dict(Counter(r["method"] for r in part))
            for name, part in (
                ("through_activation_ack", rows[:split]),
                ("create_after_activation", rows[split:]),
            )
        }
        return create

    def inspect(self, phase, create, acknowledged=None):
        # The candidate's own applied bytes and exact retained reader supply an independent oracle.
        revision = ticket(create["head"]["pointer"])
        assert revision[1] == len(self.previous) + 1

        def run(label, root, command, *args):
            assert root == self.root
            return self.call(label, command, *args)

        read, rows = self.call(phase + "-read", "stock-get", CREATE[1])
        no_put(rows)
        assert read["value"]["name"] == CREATE[1]
        if acknowledged:
            assert read["value"] == acknowledged["value"]
        ack = {"value": read["value"], "revision": revision}
        verified = exact(
            run, self.root, phase + "-exact", revision, [*self.previous, (CREATE, ack)]
        )
        (receipt,) = [
            r for r in verified["receipts"] if r["authorityManifestId"] == revision[2]
        ]
        payload = {
            "type": "create_catalog",
            "name": CREATE[1],
            "description": CREATE[2],
            "properties": None,
            "storage_root": None,
        }
        assert (
            receipt["requestDigest"]
            == hashlib.sha256(
                json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()
        )
        assert receipt["response"]["value"]["id"] == ack["value"]["id"]
        return ack

    def retry(self, ack):
        before = self.wire.objects.copy()
        replay, rows = self.call("retry", "catalog-create", *CREATE)
        no_put(rows)
        assert replay == {"status": "returned", "value": ack["value"]}
        _, rows = self.call(
            "key-conflict",
            "catalog-create",
            *CREATE[:2],
            "changed",
            error="PreconditionFailed",
        )
        no_put(rows)
        assert (
            "different catalog request"
            in self.wire.actors[self.name + "/key-conflict"]["stderr"]
        )
        assert self.wire.objects == before


def rolling(t):
    before = t.wire.objects[t.head]
    seed, rows = t.call("existing-stock-receipt", "catalog-create", *SEED)
    no_put(rows)
    assert seed["value"] == t.seed["value"] and t.wire.objects[t.head] == before
    _, rows = t.call(
        "over-cap", "catalog-create", *CREATE[:2], "x" * 19000, error="HEAD byte cap"
    )
    no_put(rows)
    assert t.wire.objects[t.head] == before
    with t.actor("stale", "catalog-create", CREATE, "stock") as stale:
        assert t.wire.stock_started.wait(15)
        # Exclude process startup from the stock retry clock. Both CASes remain real and conditional.
        with t.actor("initial", "catalog-create", CREATE, "upgraded") as upgraded:
            assert stale.held.wait(15)
            puts = [r for r in stale.rows if r["method"] == "PUT"]
            assert len(puts) == 5 and all(
                r["applied"] and r["if_none_match"] == "*" for r in puts[:-1]
            )
            assert {
                r["path"].split("/domains/catalog/")[1].split("/")[0] for r in puts[:-1]
            } == {"transactions", "segments", "indexes", "manifests"}
            marker_etag = t.wire.objects[t.marker][1]
            assert [
                (r["method"], r["response"], r["etag"])
                for r in stale.rows
                if r["path"] == t.marker
            ] == [("HEAD", 200, marker_etag), ("GET", 200, marker_etag)]
            cas = puts[-1]
            assert (
                cas is stale.rows[-1]
                and cas["path"] == t.head
                and cas["if_match"] == before[1]
            )
            assert upgraded.held.wait(15)
            upgraded.release.set()
            ack, rows = t.collect(upgraded)
            create = t.check_create("initial", rows, before)
            assert all(
                r["arrived_ns"] > cas["arrived_ns"] for r in rows if r["path"] == t.head
            )
            winning = t.wire.objects[t.head]
            stale.release.set()
            t.collect(stale, UNSUPPORTED)
        assert (
            cas["response"] == 412
            and not cas["applied"]
            and winning == t.wire.objects[t.head]
        )
        retry = stale.rows[stale.rows.index(cas) + 1 :]
        no_put(retry)
        # The adapter reads back the ETag, then the epoch diagnostic and next begin both pin HEAD.
        pins = [r for r in retry if r["path"] == t.head and r.get("etag") == winning[1]]
        assert [r["method"] for r in pins] == [
            "HEAD",
            "HEAD",
            "GET",
            "HEAD",
            "HEAD",
            "GET",
            "HEAD",
        ]
        assert pins[-1]["arrived_ns"] - cas["arrived_ns"] < 1_500_000_000
    for phase, cmd, args in [
        ("stock-read", "stock-get", CREATE[1:2]),
        ("stock-retry", "catalog-create", CREATE),
    ]:
        _, rows = t.call(phase, cmd, *args, binary="stock", error=UNSUPPORTED)
        no_put(rows)
    assert t.wire.objects[t.head] == winning
    recovered = t.inspect("visible", create, ack)
    t.retry(recovered)
    # A canonical successor still owns an incompatible outer HEAD after spilling the slot.
    t.call("materialize", "inline-canonical", *OTHER)
    head = json.loads(t.wire.objects[t.head][0])
    assert head["format_version"] == 9001 and head["inline"] == {}
    _, rows = t.call(
        "materialized-stock-read",
        "stock-get",
        CREATE[1],
        binary="stock",
        error=UNSUPPORTED,
    )
    no_put(rows)


def ambiguous(t):
    before = t.wire.objects[t.head]
    _, rows = t.call(
        "initial", "catalog-create", *CREATE, error="AmbiguousAuthorityOutcome"
    )
    create = t.check_create("initial", rows, before, t.name)
    if t.name == "pending":
        active = t.wire.objects.copy()
        _, rows = t.call(
            "empty-envelope-stock-read",
            "stock-get",
            CREATE[1],
            binary="stock",
            error=UNSUPPORTED,
        )
        no_put(rows)
        _, rows = t.call(
            "pending-retry",
            "catalog-create",
            *CREATE,
            error="AmbiguousAuthorityOutcome",
        )
        assert MISSING in t.wire.actors["pending/pending-retry"]["stderr"]
        no_put(rows)
        reader, rows = t.call("pending-read", "stock-get", CREATE[1])
        no_put(rows)
        assert reader["value"] is None and active == t.wire.objects
        t.wire.apply_pending()
    assert json.loads(t.wire.objects[t.head][0]) == create["head"]
    ack = t.inspect("durable", create)
    t.retry(ack)


def expired_budget(t):
    with t.actor("stale", "catalog-create", CREATE, "stock") as stale:
        assert stale.held.wait(15)
        before = t.wire.objects[t.head]
        _, rows = t.call("initial", "catalog-create", *CREATE)
        t.check_create("initial", rows, before)
        cas = next(
            r for r in stale.rows if r["method"] == "PUT" and r["path"] == t.head
        )
        # Deterministic adverse control for the unmodified stock wall-clock budget.
        time.sleep(max(0, 1.6 - (time.monotonic_ns() - cas["arrived_ns"]) / 1e9))
        winning = t.wire.objects[t.head]
        stale.release.set()
        t.collect(stale, "CasFailed")
        assert "retry budget exhausted" in t.wire.actors["budget/stale"]["stderr"]
        assert cas["response"] == 412 and not cas["applied"]
        no_put(stale.rows[stale.rows.index(cas) + 1 :])
    _, rows = t.call(
        "stock-retry", "catalog-create", *CREATE, binary="stock", error=UNSUPPORTED
    )
    no_put(rows)
    assert t.wire.objects[t.head] == winning


def activation_unknown(t):
    before = t.wire.objects[t.head]
    _, rows = t.call(
        "initial", "catalog-create", *CREATE, error="AmbiguousAuthorityOutcome"
    )
    (activation,) = [r for r in rows if r["method"] == "PUT"]
    assert activation["applied"] and activation["response"] == "dropped"
    assert activation["if_match"] == before[1] and activation["head"]["inline"] == {}
    active = t.wire.objects.copy()
    _, rows = t.call("retry", "catalog-create", *CREATE, error=MISSING)
    no_put(rows)
    assert t.wire.objects == active


def reciprocal(t):
    with t.actor("activation-loser", "catalog-create", CREATE, "upgraded") as loser:
        assert loser.held.wait(15)
        other, _ = t.call("stock-winner", "catalog-create", *OTHER, binary="stock")
        before = t.wire.objects[t.head]
        pointer = json.loads(before[0])
        assert pointer["format_version"] == 9
        other["revision"] = ticket(pointer)
        t.previous.append((OTHER, other))
        loser.release.set()
        _, rows = t.collect(loser, "CasFailed")
        (miss,) = [r for r in rows if r["method"] == "PUT"]
        assert (
            miss["response"] == 412
            and not miss["applied"]
            and t.wire.objects[t.head] == before
        )
    ack, rows = t.call("repin", "catalog-create", *CREATE)
    create = t.check_create("repin", rows, before)
    t.inspect("both-winners", create, ack)


def default_format(t):
    ack, rows = t.call("default", "catalog-create", *CREATE, binary="upgraded-default")
    assert sum(r["method"] == "PUT" for r in rows) == 5
    assert json.loads(t.wire.objects[t.head][0])["format_version"] == 9
    read, rows = t.call("stock-read", "stock-get", CREATE[1], binary="stock")
    no_put(rows)
    assert read["value"] == ack["value"]
    del t.wire.objects[t.marker]
    before = t.wire.objects.copy()
    _, rows = t.call(
        "missing-marker", "catalog-create", *OTHER, error="requires an active marker"
    )
    no_put(rows)
    assert t.wire.objects == before


def exercise(stock, upgraded, output):
    wire = Wire()
    try:
        for name, scenario in [
            ("default", default_format),
            ("rolling", rolling),
            ("lost", ambiguous),
            ("pending", ambiguous),
            ("reciprocal", reciprocal),
            ("activation-unknown", activation_unknown),
            ("budget", expired_budget),
        ]:
            scenario(
                Trial(
                    wire,
                    {
                        "stock": stock,
                        "upgraded": upgraded,
                        "upgraded-default": upgraded,
                    },
                    name,
                )
            )
        assert len({a["pid"] for a in wire.actors.values()}) == len(wire.actors)
    finally:
        write_json(output / "actors.json", wire.actors)
        write_json(output / "trace.json", wire.trace)
    counts = {}
    for label, actor in wire.actors.items():
        rows = [r for r in wire.trace if r["phase"] == label]
        counts[label] = actor.get(
            "provider_operations", dict(Counter(r["method"] for r in rows))
        )
    write_json(output / "counts.json", counts)
    print(f"{len(wire.actors)} processes, {len(wire.trace)} loopback requests")


def build(source, output, role):
    def run(*cmd):
        return subprocess.check_output(cmd, cwd=source, text=True).strip()

    rev = run("git", "rev-parse", "HEAD")
    assert not run("git", "status", "--porcelain", "--untracked-files=all"), source
    if role == "stock":
        assert rev == STOCK
    # Shared Cargo example paths can alias across worktrees even when Cargo reports Fresh.
    target = output / f"{role}-target"
    target.mkdir()
    command = [
        "cargo",
        "shared",
        "build",
        "--target-dir",
        str(target),
        "--locked",
        "--offline",
        "-j",
        "2",
        "-p",
        "arco-storage-s3",
        "--features",
        "qualification",
        "--example",
        "moraine_one_put",
        "--message-format=json-render-diagnostics",
    ]
    log = output / f"{role}-build.jsonl"
    with log.open("x") as stdout, (output / f"{role}-build.stderr").open("x") as stderr:
        subprocess.run(
            command,
            cwd=source,
            env={**os.environ, "CARGO_INCREMENTAL": "0"},
            stdout=stdout,
            stderr=stderr,
            check=True,
        )
    (artifact,) = [
        m
        for line in log.read_text().splitlines()
        if (m := json.loads(line)).get("executable")
        and m["target"]["name"] == "moraine_one_put"
    ]
    assert (
        Path(artifact["target"]["src_path"]).resolve()
        == source / "crates/arco-storage-s3/examples/moraine_one_put.rs"
    )
    assert not artifact["fresh"] and Path(artifact["executable"]).is_relative_to(target)
    binary = output / role
    shutil.copy2(artifact["executable"], binary)
    assert run("git", "rev-parse", "HEAD") == rev and not run(
        "git", "status", "--porcelain", "--untracked-files=all"
    )
    write_json(
        output / f"{role}-provenance.json",
        {
            "commit": rev,
            "tree": run("git", "rev-parse", "HEAD^{tree}"),
            "source": str(source),
            "command": command,
            "CARGO_INCREMENTAL": "0",
            "rustc": run("rustc", "-vV"),
            "cargo": run("cargo", "-V"),
            "compiler_artifact": artifact,
            "lock_sha256": hashlib.sha256(
                (source / "Cargo.lock").read_bytes()
            ).hexdigest(),
            "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        },
    )
    return binary


def main():
    if not __debug__:
        raise SystemExit("qualification requires assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stock-source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    output = args.output.resolve()
    output.mkdir()
    stock = build(args.stock_source.resolve(strict=True), output, "stock")
    upgraded = build(Path(__file__).resolve().parents[2], output, "upgraded")
    assert stock.read_bytes() != upgraded.read_bytes()
    exercise(stock, upgraded, output)


if __name__ == "__main__":
    main()
