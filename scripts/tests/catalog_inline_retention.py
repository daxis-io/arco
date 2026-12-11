#!/usr/bin/env python3
"""Exercise displaced token protection and physical collection on a disk-backed loopback root."""

import argparse
import base64
import hashlib
import json
import sqlite3
import uuid
import xml.etree.ElementTree as ET
from collections import Counter
from datetime import UTC, datetime
from email.utils import formatdate
from itertools import product
from pathlib import Path
from urllib.parse import parse_qs

from catalog_inline_successor import (
    HEAD,
    exact,
    failed,
    no_put,
    released_loser,
    request,
    stock_seed,
)
from moraine_one_put_loopback import TENANT, Actor, Fixture, Run, error

DAY = 86400
SKEW = 3600
START = 1893456000  # 2030-01-01 UTC


class DiskFixture(Fixture):
    """One SQLite transaction per applied request, shared by independent HTTP actor processes."""

    def __init__(self, path, *, delete_markers=False):
        super().__init__()
        self.path = path
        self.delete_markers = delete_markers
        self.db = self.connect()
        self.db.executescript("""
            CREATE TABLE objects (key TEXT PRIMARY KEY, body BLOB, etag TEXT, modified INTEGER, version INTEGER);
            CREATE TABLE markers (key TEXT PRIMARY KEY);
            CREATE TABLE clock (now INTEGER);
        """)
        self.db.execute("INSERT INTO clock VALUES (?)", (START,))
        self.objects = self  # The base handler uses get(key) and objects[key].
        self.fault = None

    def connect(self):
        return sqlite3.connect(self.path, isolation_level=None, check_same_thread=False)

    @property
    def now(self):
        return self.db.execute("SELECT now FROM clock").fetchone()[0]

    def advance(self, seconds):
        with self.lock:
            self.db.execute("UPDATE clock SET now = now + ?", (seconds,))

    def get(self, key):
        return self.db.execute(
            "SELECT body, etag FROM objects WHERE key=? AND key NOT IN (SELECT key FROM markers)",
            (key,),
        ).fetchone()

    def __getitem__(self, key):
        item = self.get(key)
        if item is None:
            raise KeyError(key)
        return item

    def __setitem__(self, key, value):
        self.db.execute(
            """INSERT OR REPLACE INTO objects VALUES
            (?, ?, ?, (SELECT now FROM clock), COALESCE((SELECT version FROM objects WHERE key=?), 0) + 1)""",
            (key, *value, key),
        )

    def modified(self, key):
        return self.db.execute(
            "SELECT modified FROM objects WHERE key=?", (key,)
        ).fetchone()[0]

    def list_objects(self, actor, row, run_prefix=""):
        prefix = f"{run_prefix}tenant={TENANT}/workspace={actor.workspace}/control/v1/domains/catalog/"
        query = parse_qs(row["query"])
        assert query["list-type"] == ["2"] and query["prefix"] == [prefix], query
        assert "continuation-token" not in query
        result = ET.Element("ListBucketResult")
        ET.SubElement(result, "IsTruncated").text = "false"
        with self.lock:
            for key, size, etag, stamp in self.db.execute(
                "SELECT key,length(body),etag,modified FROM objects WHERE key NOT IN (SELECT key FROM markers) ORDER BY key"
            ):
                assert key.startswith(prefix)
                if self.fault == ("omit", key):
                    continue
                if self.fault == ("etag", key):
                    etag = '"different-listing-etag"'
                obj = ET.SubElement(result, "Contents")
                for tag, value in [
                    ("Key", key),
                    ("Size", str(size)),
                    ("ETag", etag),
                    ("LastModified", datetime.fromtimestamp(stamp, UTC).isoformat()),
                ]:
                    ET.SubElement(obj, tag).text = value
        return 200, {"Content-Type": "application/xml"}, ET.tostring(result)

    def dispatch(self, actor, row, body):
        key, method = row["path"], row["method"]
        row["now"] = self.now
        if method == "DELETE":
            with self.lock:
                assert actor.argv[1] == "inline-collect" and self.get(key), row
                if self.delete_markers:
                    self.db.execute("INSERT INTO markers VALUES (?)", (key,))
                else:
                    self.db.execute("DELETE FROM objects WHERE key=?", (key,))
                row["applied"] = True
            return (
                204,
                {"x-amz-delete-marker": "true"} if self.delete_markers else {},
                b"",
            )
        hold = (
            actor.label in {"stock-loser", "successor"}
            and method == "PUT"
            and key.endswith(HEAD)
        ) or (
            actor.label == "pinned-reader"
            and method == "GET"
            and "/transactions/" in key
        )
        if hold and not actor.held.is_set():
            actor.held.set()
            assert actor.release.wait(30), actor.label
        if method == "GET" and self.fault == ("missing", key):
            return error(404, "NoSuchKey")
        if actor.label == "abandoned-render" and method == "PUT" and key.endswith(HEAD):
            actor.process.kill()
            return "dropped", {}, b""
        status, headers, data = super().dispatch(actor, row, body)
        if (
            status == 404
            and self.delete_markers
            and self.db.execute("SELECT 1 FROM markers WHERE key=?", (key,)).fetchone()
        ):
            headers["x-amz-delete-marker"] = "true"
        if "ETag" in headers:
            with self.lock:
                (version,) = self.db.execute(
                    "SELECT version FROM objects WHERE key=?", (key,)
                ).fetchone()
                if method == "HEAD" and self.fault == ("version-change", key):
                    # Replace the version without changing the fields visible to LIST.
                    self.db.execute(
                        "UPDATE objects SET version=version+1 WHERE key=?", (key,)
                    )
                    self.fault = None
                version = (
                    "null" if self.fault == ("version-null", key) else f"v-{version}"
                )
            if self.fault != ("version-missing", key):
                headers["x-amz-version-id"] = version
                row["version"] = version
        if "Last-Modified" in headers or row["applied"]:
            stamp = self.modified(key)
            row["modified"] = stamp
            if "Last-Modified" in headers:
                if self.fault == ("timestamp", key):
                    del headers["Last-Modified"]
                else:
                    headers["Last-Modified"] = formatdate(stamp, usegmt=True)
        if actor.label == "abandoned-spill" and row["applied"] and "/manifests/" in key:
            actor.process.kill()
            return "dropped", {}, b""
        return status, headers, data


def exercise(fixture, executable, layout, concurrent_gc):
    root = f"inline-proof-retention-{uuid.uuid4().hex[:10]}"
    run = Run(fixture, executable)
    seed, first, second = [request(n) for n in ("seed", "first", "second")]
    seed_ack, head = stock_seed(run, "seed", root, seed)
    prefix = head.removesuffix(HEAD)

    def collect(label, deleted, protected):
        outcome, rows = run(label, root, "inline-collect")
        removed = {r["path"] for r in rows if r["method"] == "DELETE" and r["applied"]}
        assert removed == deleted == {prefix + p for p in outcome["deleted"]}, outcome
        assert outcome["parent_protected"] is protected
        assert all(fixture.get(p) is None for p in removed)

    with Actor(
        fixture, executable, "stock-loser", root, "catalog-create", first
    ) as stock:
        assert stock.held.wait(15)
        orphans = {r["path"] for r in stock.rows if r["applied"]}
        assert len(orphans) == 4
        a, rows = run("first", root, "inline-retention-first", *first)
        assert [r["path"] for r in rows if r["method"] == "PUT"] == [head]
        released_loser(stock, "UnsupportedAuthorityFormat")

    slot = {
        prefix + p: base64.b64decode(b)
        for p, b in json.loads(fixture[head][0])["inline"].items()
    }
    assert len(slot) == 4 and orphans.isdisjoint(slot)
    prior = [(seed, seed_ack), (first, a)]
    ticket = a["revision"]
    before = exact(run, root, "prior-before", ticket, prior)
    rows = failed(run, "abandoned-spill", root, "inline-successor", second)
    assert {r["path"] for r in rows if r["applied"]} == slot.keys()
    assert not any(r["method"] == "PUT" and r["path"] == head for r in rows)
    fixture.db.close()
    fixture.db = fixture.connect()
    fixture.advance(40 * DAY)
    assert all(
        fixture[p][0] == b and fixture.modified(p) == START for p, b in slot.items()
    )
    assert all(fixture.modified(p) == START for p in orphans)
    command = "inline-canonical" if layout == "canonical" else "inline-successor"
    with Actor(
        fixture, executable, "pinned-reader", root, "inline-exact", [json.dumps(ticket)]
    ) as reader:
        assert reader.held.wait(15)
        with Actor(fixture, executable, "successor", root, command, second) as writer:
            assert writer.held.wait(15)
            assert {
                r["path"] for r in writer.rows if r["response"] == 412
            } == slot.keys()
            assert {
                r["path"]
                for r in writer.rows
                if r["method"] == "GET" and r["response"] == 206
            } >= slot.keys()
            pending = {r["path"] for r in writer.rows if r["applied"]}
            assert len(pending) == (4 if layout == "canonical" else 0)
            # Age the canonical successor's unpublished bytes while its CAS is blocked.
            fixture.advance(40 * DAY)
            if concurrent_gc:
                collect("gc-before-cas", orphans, False)
            assert all(
                fixture[p][0] == b and fixture.modified(p) == START
                for p, b in slot.items()
            )
            assert all(fixture.get(p) for p in pending)
            assert exact(run, root, "latest-before-cas", ticket, prior) == before
            # Leave a real losing render whose manifest ages past the floor at expiry.
            rows = failed(run, "abandoned-render", root, "inline-canonical", second)
            render_orphans = {r["path"] for r in rows if r["applied"]}
            assert len(render_orphans) == 4 and render_orphans.isdisjoint(
                orphans | slot.keys() | pending | {head}
            )
            writer.release.set()
            b, rows = writer.collect()
            assert rows[-1]["path"] == head and rows[-1]["applied"]
            assert len([r for r in rows if r["method"] == "PUT"]) == (
                9 if pending else 5
            )
        displacement = fixture.modified(head)
        assert displacement == START + 80 * DAY
        assert len(json.loads(fixture[head][0])["inline"]) == (0 if pending else 4)
        (manifest,) = (p for p in slot if "/manifests/" in p)
        # Fault the provider evidence without mutating the original durable fixture.
        for kind, path, commands in [
            (
                "timestamp",
                head,
                [
                    ("inline-collect", [], "missing storage timestamp"),
                    ("inline-exact", [json.dumps(ticket)], "missing storage timestamp"),
                ],
            ),
            (
                "missing",
                manifest,
                [
                    ("inline-collect", [], "NotFound"),
                    ("inline-exact", [json.dumps(ticket)], "NotFound"),
                ],
            ),
            (
                "etag",
                head,
                [("inline-collect", [], "collection HEAD changed or missing")],
            ),
            ("omit", manifest, [("inline-collect", [], "incomplete live inventory")]),
        ]:
            fixture.fault = kind, path
            for cmd, args, reason in commands:
                no_put(failed(run, f"fault-{kind}-{cmd}", root, cmd, args, reason))
        fixture.fault = None
        collect("gc-after-cas", set() if concurrent_gc else orphans, True)
        exact(run, root, "published-after-gc", b["revision"], [*prior, (second, b)])
        reader.release.set()
        after, rows = reader.collect()
        no_put(rows)
        assert not any(r["path"] in slot for r in rows)
        after.pop("elapsed_us")
        assert after == before

    fixture.advance(30 * DAY)
    assert exact(run, root, "day-30", ticket, prior) == before
    replay, rows = run("day-30-replay", root, "inline-replay", *first)
    no_put(rows)
    assert replay["status"] == "replayed" and replay["value"] == a["value"]
    fixture.advance(SKEW)
    (orphan_manifest,) = (p for p in render_orphans if "/manifests/" in p)
    collect("gc-at-skew-boundary", render_orphans - {orphan_manifest}, True)
    assert exact(run, root, "at-skew-boundary", ticket, prior) == before
    assert slot.keys() <= {
        r["path"]
        for r in fixture.trace
        if r["phase"] == "at-skew-boundary"
        and r["method"] == "GET"
        and r["response"] == 206
    }
    fixture.advance(1)
    assert fixture.get(manifest)
    no_put(
        failed(
            run,
            "expired-before-delete",
            root,
            "inline-exact",
            [json.dumps(ticket)],
            "displaced token expired",
        )
    )
    for fault, reason, observations in (
        ("version-change", "candidate changed between direct HEADs", 2),
        ("version-missing", "candidate requires a direct version ID", 1),
        ("version-null", "candidate requires a direct version ID", 1),
    ):
        fixture.fault = fault, orphan_manifest
        rows = failed(run, fault, root, "inline-collect", [], reason)
        no_put(rows)
        heads = [
            r for r in rows if r["method"] == "HEAD" and r["path"] == orphan_manifest
        ]
        assert len(heads) == observations and all(r["response"] == 200 for r in heads)
        if observations == 2:
            assert heads[0]["version"] != heads[1]["version"]
            assert all(
                heads[0][k] == heads[1][k]
                for k in ("etag", "content_length", "modified")
            )
            assert any(
                r["method"] == "HEAD" and r["path"] == head
                for r in rows[rows.index(heads[0]) + 1 : rows.index(heads[1])]
            )
        assert fixture.get(orphan_manifest) is not None
    fixture.fault = None
    collect("gc-expired", {orphan_manifest}, False)
    successor_head = json.loads(fixture[head][0])
    successor_path = f"control/v1/domains/catalog/manifests/{b['revision'][2]}.json"
    successor_bytes = (
        base64.b64decode(successor_head["inline"][successor_path])
        if successor_head["inline"]
        else fixture[prefix + successor_path][0]
    )
    link = json.loads(successor_bytes)["payload"]
    assert link["base_manifest_id"] == ticket[2]
    assert link["parent_manifest_sha256"] == ticket[3]
    assert manifest == f"{prefix}control/v1/domains/catalog/manifests/{ticket[2]}.json"
    assert hashlib.sha256(fixture[manifest][0]).hexdigest() == ticket[3]
    assert all(fixture[p][0] == data for p, data in slot.items())
    exact(run, root, "latest-after-delete", b["revision"], [*prior, (second, b)])
    collect("gc-repeat", set(), False)
    return {
        "root": root,
        "prior": ticket,
        "successor": b["revision"],
        "orphan_paths": sorted(orphans),
        "displacement": displacement,
        "linked_manifest": manifest,
        "reclaimed_render_paths": sorted(render_orphans),
        "shared": sorted(slot.keys() - {manifest}),
    }


def main():
    if not __debug__:
        raise SystemExit("qualification requires assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=lambda p: Path(p).resolve(strict=True))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir()
    summary = {"actor_sha256": hashlib.sha256(args.executable.read_bytes()).hexdigest()}
    for layout, concurrent_gc in product(("inline", "canonical"), (True, False)):
        arm = f"{layout}-{'before-and-after' if concurrent_gc else 'after-only'}"
        fixture = DiskFixture(args.output / f"{arm}.sqlite")
        try:
            summary[arm] = exercise(fixture, args.executable, layout, concurrent_gc)
            summary[arm]["requests"] = {
                label: dict(
                    Counter(
                        "LIST" if "query" in r else r["method"]
                        for r in fixture.trace
                        if r["phase"] == label
                    )
                )
                for label in fixture.actors
            }
        finally:
            fixture.db.close()
            for name, data in [("trace", fixture.trace), ("actors", fixture.actors)]:
                (args.output / f"{arm}-{name}.json").write_text(
                    json.dumps(data, indent=2) + "\n"
                )
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
