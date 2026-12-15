#!/usr/bin/env python3
"""Run the stock and catalog-journal arms through the real S3 adapter loopback."""

import argparse
import hashlib
import json
import threading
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


def run_actor(fixture, executable, label, command, *args):
    return Run(fixture, executable)(label, WORKSPACE, command, *args)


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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=lambda path: Path(path).resolve(strict=True))
    parser.add_argument("--trace", type=Path)
    args = parser.parse_args()
    fixture = GenericFixture()
    try:
        exercise(fixture, args.executable)
    finally:
        if args.trace:
            with args.trace.open("x") as output:
                json.dump(fixture.trace, output, indent=2)
                output.write("\n")
    print(json.dumps(report(fixture), indent=2))


if __name__ == "__main__":
    main()
