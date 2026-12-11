#!/usr/bin/env python3
"""Qualify read-only keyed recovery after the final conditional catalog HEAD PUT."""

import argparse
import base64
import hashlib
import json
import uuid
from pathlib import Path

from catalog_inline_successor import HEAD, exact, failed, no_put, request, stock_seed
from moraine_one_put_loopback import Fixture, Run, report


class EvidenceRun(Run):
    def __call__(self, label, workspace, command, *args):
        result, rows = super().__call__(label, workspace, command, *args)
        self.fixture.actors[label].update(
            command=command, args=args, result=result.copy()
        )
        return result, rows


class FinalHeadFixture(Fixture):
    def dispatch(self, actor, row, body):
        fault = actor.label.rsplit("/", 1)[-1]
        if (
            fault not in {"drop", "park"}
            or row["method"] != "PUT"
            or not row["path"].endswith("/" + HEAD)
        ):
            return super().dispatch(actor, row, body)
        assert self.pending is None and row["if_match"] and row["if_none_match"] is None
        row["body_base64"] = base64.b64encode(body).decode("ascii")
        if fault == "park":
            self.pending = actor, row, body
        else:
            assert super().dispatch(actor, row, body)[0] == 200
        return "dropped", {}, b""

    def complete_original(self):
        actor, row, body = self.pending
        # Re-evaluate the captured If-Match against the current object at application.
        status = super().dispatch(actor, row, body)[0]
        row["completion"] = status
        self.pending = None
        return status


def revision(image):
    pointer = json.loads(image)["pointer"]
    return [
        pointer[k]
        for k in (
            "scope",
            "logical_sequence",
            "manifest_id",
            "manifest_checksum_sha256",
        )
    ]


def inspect_applied(run, label, root, image, req):
    # Scan the exact ticket selected by the captured, applied bytes before any replay.
    ticket = revision(image)
    cut, rows = run(label, root, "inline-exact", json.dumps(ticket))
    no_put(rows)
    return ack_from_cut(cut, ticket, req)


def ack_from_cut(cut, ticket, req):
    (receipt,) = [r for r in cut["receipts"] if r["authorityManifestId"] == ticket[2]]
    row = receipt["response"]["value"]
    payload = {
        "type": "create_catalog",
        "name": req[1],
        "description": req[2],
        "properties": None,
        "storage_root": None,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    assert receipt["requestDigest"] == hashlib.sha256(encoded).hexdigest()
    assert receipt["logicalSequence"] == ticket[1] and receipt["version"] == 1
    assert (
        receipt["response"]["kind"] == "catalog" and uuid.UUID(row["id"]).version == 7
    )
    assert row["name"] == req[1] and row["description"] == req[2]
    ack = {
        "revision": ticket,
        "value": {
            "id": row["id"],
            "name": row["name"],
            "description": row["description"],
            "created_at": row["createdAt"],
            "updated_at": row["updatedAt"],
            "storage_root": row["storageRoot"],
            "properties": row["properties"],
            "owner_principal_id": None,
        },
    }
    return ack, receipt


def trial(run, scenario, writer, fault, successor=None, stale=False):
    fixture = run.fixture
    root = "inline-proof-" + uuid.uuid4().hex[:12]

    def phase(name):
        return f"{scenario}/{name}"

    def absent(stage, req):
        outcome, rows = run(phase(stage), root, "inline-replay", *req)
        no_put(rows)
        assert (
            outcome["status"] == "unresolved"
            and outcome["boundary"] == "receipt-absent"
        )
        assert "value" not in outcome and "receipt" not in outcome

    seed, first, second = (request(n) for n in ("seed", "first", "second"))
    seed_ack, head = stock_seed(run, phase("seed"), root, seed)
    expected = [(seed, seed_ack)]
    req = first
    if writer != "inline-first":
        first_ack, _ = run(phase("first"), root, "inline-first", *first)
        expected.append((first, first_ack))
        req = second

    before = fixture.objects[head]
    outcome, rows = run(phase(fault), root, writer, *req)
    puts = [r for r in rows if r["method"] == "PUT"]
    assert (
        len(puts)
        == {"inline-first": 1, "inline-successor": 5, "inline-canonical": 9}[writer]
    )
    final = puts[-1]
    assert all(
        r["applied"] and r["response"] == 200 and r["if_none_match"] == "*"
        for r in puts[:-1]
    )
    assert (
        final is rows[-1] and final["path"] == head and final["response"] == "dropped"
    )
    assert final["if_match"] == before[1] and final["applied"] == (fault == "drop")
    image = base64.b64decode(final["body_base64"], validate=True)
    assert len(image) == final["bytes"]
    assert outcome["status"] == "unresolved" and outcome["boundary"] == "final-head-put"
    assert "value" not in outcome and "receipt" not in outcome

    if fault == "park":
        assert fixture.objects[head] == before
        absent("while-pending", req)
        assert fixture.objects[head] == before and not final["applied"]
        if stale:
            winner = (request(req[1])[0], *req[1:])
            win, _ = run(phase("competitor"), root, writer, *winner)
            winning_head = fixture.objects[head]
            assert winning_head[1] != before[1]
            assert fixture.complete_original() == 412 and not final["applied"]
            absent("after-412", req)
            assert fixture.objects[head] == winning_head
            exact(
                run,
                root,
                phase("winning-cut"),
                win["revision"],
                [*expected, (winner, win)],
            )
            return
        assert fixture.complete_original() == 200

    assert fixture.objects[head] == (image, final["written_etag"]) and final["applied"]
    ack, receipt = inspect_applied(run, phase("applied-image"), root, image, req)
    expected.append((req, ack))

    def recover(stage, ticket):
        cut = exact(run, root, phase(stage + "-cut"), ticket, expected)
        assert cut["receipts"].count(receipt) == 1
        for command in ("inline-replay", writer):
            replay, rows = run(phase(stage + "-" + command), root, command, *req)
            no_put(rows)
            assert replay["status"] == "replayed"
            assert replay["value"] == ack["value"] and replay["receipt"] == receipt
            no_put(
                failed(
                    run,
                    phase(stage + "-changed-" + command),
                    root,
                    command,
                    [*req[:2], req[2] + "!"],
                    "different catalog request",
                )
            )

    recover("immediate", ack["revision"])
    if successor:
        next_ack, _ = run(phase("successor"), root, successor, *second)
        assert next_ack["status"] == "returned"
        current_image = fixture.objects[head][0]
        assert len(json.loads(current_image)["inline"]) == (
            4 if successor == "inline-successor" else 0
        )
        assert next_ack["revision"] == revision(current_image)
        expected.append((second, next_ack))
        recover("displaced", next_ack["revision"])


def main():
    if not __debug__:
        raise SystemExit("qualification requires assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=lambda p: Path(p).resolve(strict=True))
    parser.add_argument(
        "--output", required=True, type=Path, help="new evidence directory"
    )
    args = parser.parse_args()
    args.output.mkdir()
    fixture = FinalHeadFixture()
    run = EvidenceRun(fixture, args.executable)
    try:
        for successor in ("inline-successor", "inline-canonical"):
            trial(
                run,
                "drop-before-" + successor,
                "inline-first",
                "drop",
                successor=successor,
            )
        for writer in ("inline-first", "inline-successor", "inline-canonical"):
            trial(run, "park-" + writer, writer, "park")
        trial(run, "stale", "inline-first", "park", stale=True)
    finally:
        (args.output / "trace.json").write_text(
            json.dumps(fixture.trace, indent=2) + "\n"
        )
        (args.output / "actors.json").write_text(
            json.dumps(fixture.actors, indent=2) + "\n"
        )
    assert len({actor["pid"] for actor in fixture.actors.values()}) == len(
        fixture.actors
    )
    with args.executable.open("rb") as binary:
        digest = hashlib.file_digest(binary, "sha256").hexdigest()
    summary = {
        "actor_sha256": digest,
        "attempts": len(fixture.trace),
        "phases": report(fixture),
    }
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(
        f"{len(summary['phases'])} actor processes, {summary['attempts']} HTTP attempts, actor {digest}"
    )


if __name__ == "__main__":
    main()
