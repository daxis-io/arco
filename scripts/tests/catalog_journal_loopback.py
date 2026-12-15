#!/usr/bin/env python3
"""Run the stock and catalog-journal arms through the real S3 adapter loopback."""

import argparse
import hashlib
import json
import sys
import threading
import urllib.parse
import xml.etree.ElementTree as ET
from pathlib import Path

from moraine_one_put_loopback import Actor, Run, report

BUCKET = "moraine-loopback"
TENANT = "moraine"
WORKSPACE = "catalog-journal-loopback"


class GenericFixture:
    def __init__(self):
        self.lock = threading.Lock()
        self.objects = {}
        self.trace = []
        self.actors = {}

    def list_objects(self, actor, row):
        query = urllib.parse.parse_qs(row["query"])
        prefix = query.get("prefix", [""])[0]
        with self.lock:
            keys = sorted(key for key in self.objects if key.startswith(prefix))
            objects = [(key, self.objects[key]) for key in keys]
        root = ET.Element(
            "ListBucketResult", xmlns="http://s3.amazonaws.com/doc/2006-03-01/"
        )
        for name, value in (("Name", BUCKET), ("Prefix", prefix), ("KeyCount", str(len(objects))),
                            ("MaxKeys", "1000"), ("IsTruncated", "false")):
            ET.SubElement(root, name).text = value
        for key, (body, etag) in objects:
            content = ET.SubElement(root, "Contents")
            for name, value in (("Key", key), ("LastModified", "2026-12-15T00:00:00.000Z"),
                                ("ETag", etag), ("Size", str(len(body))), ("StorageClass", "STANDARD")):
                ET.SubElement(content, name).text = value
        row["returned_objects"] = len(objects)
        return 200, {"Content-Type": "application/xml"}, ET.tostring(root)

    def apply(self, key, body, row):
        etag = '"' + hashlib.sha256(body).hexdigest() + '"'
        self.objects[key] = (body, etag)
        row["applied"] = True
        row["written_etag"] = etag
        return etag

    def dispatch(self, actor, row, body):
        key, method = row["path"], row["method"]
        with self.lock:
            previous = self.objects.get(key)
        if method == "PUT":
            with self.lock:
                current = self.objects.get(key)
                if row["if_none_match"] == "*":
                    matched = current is None
                else:
                    matched = current is not None and current[1] == row["if_match"]
                if not matched:
                    return 412, {}, b"<Error><Code>PreconditionFailed</Code></Error>"
                etag = self.apply(key, body, row)
                return 200, {"ETag": etag}, b""
        assert method in {"HEAD", "GET"}, row
        if previous is None:
            return 404, {}, b"<Error><Code>NoSuchKey</Code></Error>"
        data, etag = previous
        if row["if_match"] and row["if_match"] != etag:
            return 412, {}, b"<Error><Code>PreconditionFailed</Code></Error>"
        metadata = {"ETag": etag, "Last-Modified": "Tue, 15 Dec 2026 00:00:00 GMT"}
        if row["range"]:
            start, end = row["range"].removeprefix("bytes=").split("-")
            start, end = int(start), min(int(end), len(data) - 1)
            metadata["Content-Range"] = f"bytes {start}-{end}/{len(data)}"
            return 206, metadata, data[start : end + 1]
        return 200, metadata, data


class FaultFixture(GenericFixture):
    def dispatch(self, actor, row, body):
        key, method = row["path"], row["method"]
        if method == "PUT" and key.endswith("/journal/head.json"):
            if actor.label in {"journal-race-loser", "journal-pack-race"}:
                actor.held.set()
                assert actor.release.wait(15), actor.label
            result = super().dispatch(actor, row, body)
            if actor.label == "journal-lost-ack" and result[0] == 200:
                return "dropped", {}, b""
            return result
        if (
            actor.label == "journal-pack-race"
            and method == "PUT"
            and "/journal/packs/" in key
        ):
            actor.held.set()
            assert actor.release.wait(15), actor.label
        return super().dispatch(actor, row, body)


def run_actor(fixture, executable, label, command, *args):
    return Run(fixture, executable)(label, WORKSPACE, command, *args)


def initialize_journal(fixture, executable):
    result, _ = run_actor(fixture, executable, "journal-init", "journal-init")
    assert result["status"] == "initialized"
    seed, _ = run_actor(
        fixture, executable, "journal-seed", "journal-create", "hot", "seed", "seed"
    )
    assert seed["status"] == "applied"


def exercise(fixture, executable):
    initialized, rows = run_actor(fixture, executable, "journal-init", "journal-init")
    assert initialized["status"] == "initialized"
    assert [(row["method"], row["response"]) for row in rows] == [("PUT", 200)]

    seed, rows = run_actor(
        fixture, executable, "journal-seed", "journal-create", "hot", "seed", "seed"
    )
    assert seed["status"] == "applied"
    assert any(row["method"] == "PUT" and row["applied"] for row in rows)

    created, rows = run_actor(
        fixture, executable, "journal-create", "journal-create", "hot", "orders", "orders"
    )
    assert created["status"] == "applied"
    assert created["table"]["name"] == "orders"
    assert created["revision"] == 2
    assert sum(row["method"] == "PUT" and row["applied"] for row in rows) == 1

    renamed, rows = run_actor(
        fixture,
        executable,
        "journal-rename",
        "journal-rename",
        "hot",
        "orders",
        "orders_v2",
        "orders-rename",
    )
    assert renamed["status"] == "applied"
    assert renamed["table"]["id"] == created["table"]["id"]
    assert renamed["revision"] == 3

    replay, rows = run_actor(
        fixture, executable, "journal-replay", "journal-create", "hot", "orders", "orders"
    )
    assert replay["status"] == "replayed"
    assert replay["revision"] == created["revision"]
    assert replay["witness"] == created["witness"]
    assert not any(row["method"] == "PUT" for row in rows)

    read, rows = run_actor(
        fixture,
        executable,
        "journal-read-before-pack",
        "journal-read",
        "hot",
        str(renamed["revision"]),
        renamed["witness"],
    )
    assert read["value"] == {"orders_v2": renamed["table"]["id"], "seed": seed["table"]["id"]}
    assert not any(row["method"] == "PUT" for row in rows)

    packed, rows = run_actor(fixture, executable, "journal-pack", "journal-pack", "2")
    assert packed["status"] == "packed"
    assert sum(row["method"] == "PUT" and row["applied"] for row in rows) == 2

    read_after, rows = run_actor(
        fixture,
        executable,
        "journal-read-after-pack",
        "journal-read",
        "hot",
        str(renamed["revision"]),
        renamed["witness"],
    )
    assert read_after == read
    assert not any(row["method"] == "PUT" for row in rows)

    initialized, rows = run_actor(fixture, executable, "stock-init", "stock-init")
    assert initialized["status"] == "initialized"

    stock, rows = run_actor(
        fixture,
        executable,
        "stock-seed",
        "catalog-create",
        "hot",
        "seed",
        "seed",
    )
    assert stock["status"] == "returned"
    assert stock["table"]["name"] == "seed"
    stock_create, rows = run_actor(
        fixture,
        executable,
        "stock-create",
        "catalog-create",
        "hot",
        "orders",
        "orders",
    )
    assert stock_create["status"] == "returned"
    assert stock_create["table"]["name"] == "orders"
    assert any(row["method"] == "PUT" for row in rows)
    stock_renamed, rows = run_actor(
        fixture,
        executable,
        "stock-rename",
        "catalog-rename",
        "hot",
        "orders",
        "orders_v2",
        "stock-orders-rename",
    )
    assert stock_renamed["status"] == "returned"
    assert stock_renamed["table"]["id"] == stock_create["table"]["id"]
    stock_replay, rows = run_actor(
        fixture,
        executable,
        "stock-replay",
        "catalog-create",
        "hot",
        "orders",
        "orders",
    )
    assert stock_replay["status"] == "returned"
    assert stock_replay["table"]["id"] == stock_create["table"]["id"]


def exercise_faults(executable, traces):
    lost = FaultFixture()
    traces["lost_ack"] = lost
    initialize_journal(lost, executable)
    with Actor(
        lost,
        executable,
        "journal-lost-ack",
        WORKSPACE,
        "journal-create",
        ("hot", "lost", "lost-request"),
    ) as actor:
        stdout, stderr = actor.process.communicate(timeout=20)
        assert actor.process.returncode != 0 and not actor.failures, (
            actor.process.returncode,
            stdout,
            stderr,
            actor.rows,
        )
        lost.actors[actor.label] = {
            "pid": actor.process.pid,
            "outcome": "error",
            "returncode": actor.process.returncode,
            "stdout": stdout,
            "stderr": stderr,
        }
        lost_rows = actor.rows
    assert any(row["response"] == "dropped" and row["applied"] for row in lost_rows)
    replay, replay_rows = run_actor(
        lost,
        executable,
        "journal-lost-replay",
        "journal-create",
        "hot",
        "lost",
        "lost-request",
    )
    assert replay["status"] == "replayed"
    assert not any(row["method"] == "PUT" for row in replay_rows)
    race = FaultFixture()
    traces["same_head_race"] = race
    initialize_journal(race, executable)
    with Actor(
        race,
        executable,
        "journal-race-loser",
        WORKSPACE,
        "journal-create",
        ("hot", "loser", "loser-request"),
    ) as loser:
        assert loser.held.wait(15), loser.label
        winner, winner_rows = run_actor(
            race,
            executable,
            "journal-race-winner",
            "journal-create",
            "hot",
            "winner",
            "winner-request",
        )
        assert winner["status"] == "applied"
        assert any(row["applied"] for row in winner_rows if row["method"] == "PUT")
        loser.release.set()
        stdout, stderr = loser.process.communicate(timeout=20)
        assert loser.process.returncode != 0 and not loser.failures, (
            loser.process.returncode,
            stdout,
            stderr,
            loser.rows,
        )
        race.actors[loser.label] = {
            "pid": loser.process.pid,
            "outcome": "error",
            "returncode": loser.process.returncode,
            "stdout": stdout,
            "stderr": stderr,
        }
        loser_rows = loser.rows
    assert any(
        row["method"] == "PUT" and row["response"] == 412 and not row["applied"]
        for row in loser_rows
    )
    winner_replay, replay_rows = run_actor(
        race,
        executable,
        "journal-race-winner-replay",
        "journal-create",
        "hot",
        "winner",
        "winner-request",
    )
    assert winner_replay["status"] == "replayed"
    assert not any(row["method"] == "PUT" for row in replay_rows)
    pack_race = FaultFixture()
    traces["packer_race_and_orphan"] = pack_race
    initialize_journal(pack_race, executable)
    run_actor(
        pack_race,
        executable,
        "journal-pack-seed",
        "journal-create",
        "hot",
        "orders",
        "orders-request",
    )
    with Actor(
        pack_race,
        executable,
        "journal-pack-race",
        WORKSPACE,
        "journal-pack",
        ("2",),
    ) as packer:
        assert packer.held.wait(15), packer.label
        renamed, _ = run_actor(
            pack_race,
            executable,
            "journal-pack-successor",
            "journal-rename",
            "hot",
            "orders",
            "orders_v2",
            "rename-request",
        )
        assert renamed["status"] == "applied"
        packer.release.set()
        stdout, stderr = packer.process.communicate(timeout=20)
        assert packer.process.returncode != 0 and not packer.failures, (
            packer.process.returncode,
            stdout,
            stderr,
            packer.rows,
        )
        pack_race.actors[packer.label] = {
            "pid": packer.process.pid,
            "outcome": "error",
            "returncode": packer.process.returncode,
            "stdout": stdout,
            "stderr": stderr,
        }
        pack_rows = packer.rows
    assert any(
        row["method"] == "PUT"
        and "/journal/packs/" in row["path"]
        and row["applied"]
        for row in pack_rows
    )
    assert any(
        row["method"] == "PUT"
        and row["path"].endswith("/journal/head.json")
        and row["response"] == 412
        and not row["applied"]
        for row in pack_rows
    )
    pack_keys = [key for key in pack_race.objects if "/journal/packs/" in key]
    assert pack_keys, pack_race.objects
    head_key = f"tenant={TENANT}/workspace={WORKSPACE}/journal/head.json"
    head_body = pack_race.objects[head_key][0]
    assert all(key.rsplit("/", 1)[-1].encode() not in head_body for key in pack_keys)
    read, read_rows = run_actor(
        pack_race,
        executable,
        "journal-pack-restart-read",
        "journal-read",
        "hot",
        str(renamed["revision"]),
        renamed["witness"],
    )
    assert read["value"]["orders_v2"] == renamed["table"]["id"]
    assert "seed" in read["value"]
    assert not any(row["method"] == "PUT" for row in read_rows)
    cleanup, cleanup_rows = run_actor(
        pack_race,
        executable,
        "journal-cleanup-candidates",
        "journal-cleanup-candidates",
    )
    assert cleanup["status"] == "cleanup_candidates"
    assert cleanup["selected"] == []
    assert len(cleanup["candidates"]) == len(pack_keys)
    assert not any(row["method"] in {"PUT", "DELETE"} for row in cleanup_rows)
    return traces


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=lambda path: Path(path).resolve(strict=True))
    parser.add_argument("--trace", type=Path)
    parser.add_argument("--fault-trace", type=Path)
    args = parser.parse_args()
    fixture = GenericFixture()
    faults = {}
    try:
        exercise(fixture, args.executable)
        exercise_faults(args.executable, faults)
    finally:
        if args.trace:
            with args.trace.open("x") as output:
                json.dump(fixture.trace, output, indent=2)
                output.write("\n")
        if args.fault_trace:
            with args.fault_trace.open("x") as output:
                json.dump(
                    {
                        "faults": {
                            name: fault.trace for name, fault in faults.items()
                        },
                        "actors": {
                            name: fault.actors for name, fault in faults.items()
                        },
                    },
                    output,
                    indent=2,
                )
                output.write("\n")
    print(json.dumps(report(fixture), indent=2))
    if faults:
        print(
            json.dumps(
                {"faults": {name: report(fault) for name, fault in faults.items()}},
                indent=2,
            ),
            file=sys.stderr,
        )


if __name__ == "__main__":
    main()
