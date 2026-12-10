#!/usr/bin/env python3
"""Exercise the format-9 catalog publication boundary on loopback S3."""

import argparse
import base64
import hashlib
import json
from pathlib import Path

from moraine_one_put_loopback import Actor, Fixture, Run, report

WORKSPACE = "catalog-boundary"
SEED = ("01941234-5678-7def-8abc-123456789a11", "seed", "seed")
CREATE = ("01941234-5678-7def-8abc-123456789a12", "target", "original")


class PendingHeadFixture(Fixture):
    def dispatch(self, actor, row, body):
        if (
            actor.label == "pending-writer"
            and row["method"] == "PUT"
            and row["path"].endswith("/head/current.json")
        ):
            with self.lock:
                key = row["path"]
                assert self.pending is None and row["if_match"] == self.objects[key][1]
                self.pending = key, body, row
            return "dropped", {}, b""
        return super().dispatch(actor, row, body)


def exercise(fixture, run, red_stock_one_put):
    def actor(label, command, *args):
        return run(label, WORKSPACE, command, *args)

    def snapshot(objects):
        # Actors have exited. Each counterfactual starts at the same provider cut.
        fixture.objects = objects.copy()

    def no_write(label, command, *args):
        result, rows = actor(label, command, *args)
        assert all(r["method"] in {"HEAD", "GET"} for r in rows), rows
        return result

    def failed_actor(label, command, args, error):
        with Actor(fixture, run.executable, label, WORKSPACE, command, args) as proc:
            _, stderr = proc.process.communicate(timeout=20)
            assert proc.process.returncode == 1 and not proc.failures, (
                stderr,
                proc.rows,
            )
            assert error in stderr, stderr
            fixture.actors[label] = {"pid": proc.process.pid, "outcome": "refused"}
            return proc.rows

    def refused(label, command, args, *, error, missing=None):
        rows = failed_actor(label, command, args, error)
        assert all(r["method"] in {"HEAD", "GET"} for r in rows), rows
        if missing:
            assert any(r["path"] == missing and r["response"] == 404 for r in rows), (
                rows
            )

    seed, seed_rows = actor("seed", "catalog-create", *SEED)
    before = fixture.objects.copy()
    result, rows = actor("create", "stock-warm-create", *CREATE)
    assert result["status"] == "returned"
    puts = [r for r in rows if r["method"] == "PUT"]
    families = [r["path"].split("/domains/catalog/")[1].split("/")[0] for r in puts]
    expected = (
        ["head"]
        if red_stock_one_put
        else ["transactions", "segments", "indexes", "manifests", "head"]
    )
    assert families == expected, families
    assert len([r for r in seed_rows if r["method"] == "PUT"]) == 5
    assert all(r["response"] == 200 and r["applied"] for r in puts)
    after = fixture.objects.copy()
    head = puts[-1]["path"]
    assert (
        head.endswith("/head/current.json") and puts[-1]["if_match"] == before[head][1]
    )
    assert all(r["if_none_match"] == "*" and r["path"] not in before for r in puts[:-1])
    assert rows[-1] == puts[-1], "unexpected work between HEAD CAS and writer exit"

    def intent_id(key):
        digest = hashlib.sha256(f"create_catalog\0{key}".encode()).hexdigest()
        return "op-" + digest[:32]

    seed_intent, create_intent = intent_id(SEED[0]), intent_id(CREATE[0])

    def inspect(label, expected, intents):
        view = no_write(label + "-row", "stock-get", CREATE[1])
        assert view["value"] == expected, view
        outbox = no_write(label + "-outbox", "stock-intents")
        assert sorted(outbox["value"]) == sorted(intents), outbox

    inspect("after-exit", result["value"], [seed_intent, create_intent])
    assert no_write("fresh-replay", "catalog-create", *CREATE) == result
    assert seed["value"]["id"] != result["value"]["id"]
    if red_stock_one_put:
        return

    # Even publishing *all four* candidate immutables cannot change the selected cut.
    snapshot({**after, head: before[head]})
    inspect("before-head", None, [seed_intent])

    # Supply the complete candidate closure inline, within the actual HEAD limit.
    # Stock code either follows the selected manifest or rejects the version.
    inline = {
        r["path"]: base64.b64encode(after[r["path"]][0]).decode() for r in puts[:-1]
    }

    def head_only(original, **changes):
        pointer = json.loads(original[0])
        assert pointer["format_version"] == 9
        data = json.dumps(
            {**pointer, "inline": inline, **changes}, separators=(",", ":")
        ).encode()
        assert len(data) <= 64 * 1024
        etag = '"' + hashlib.sha256(data).hexdigest() + '"'
        snapshot({**before, head: (data, etag)})

    head_only(after[head])
    missing = puts[-2]["path"]
    refused(
        "head-only-reader", "stock-get", [CREATE[1]], error="NotFound", missing=missing
    )
    refused("head-only-outbox", "stock-outbox", [], error="NotFound", missing=missing)
    refused(
        "head-only-replay", "catalog-create", CREATE, error="NotFound", missing=missing
    )

    head_only(before[head])
    inspect("inline-on-old-head", None, [seed_intent])
    competing = ("01941234-5678-7def-8abc-123456789a13", *CREATE[1:])
    winner, _ = actor("stock-after-inline", "catalog-create", *competing)
    assert winner["value"]["id"] != result["value"]["id"]
    assert no_write("stock-winner-replay", "catalog-create", *competing) == winner
    refused("inline-key-retry", "catalog-create", CREATE, error="AlreadyExists")
    inspect("stock-winner", winner["value"], [seed_intent, intent_id(competing[0])])
    assert "inline" not in json.loads(fixture.objects[head][0])

    head_only(before[head])
    old = json.loads(fixture.objects[head][0])
    claim, rows = actor("stock-epoch-claim", "stock-claim")
    claimed = json.loads(fixture.objects[head][0])
    assert [r["path"] for r in rows if r["method"] == "PUT"] == [head]
    assert claimed["writer_epoch"] == claim["value"] == old["writer_epoch"] + 1
    assert (
        claimed["manifest_id"] == old["manifest_id"]
        and claimed["logical_sequence"] == old["logical_sequence"]
    )
    assert "inline" not in claimed
    inspect("epoch-claim-cut", None, [seed_intent])

    head_only(after[head], format_version=10)
    refused(
        "unknown-version-reader",
        "stock-get",
        [CREATE[1]],
        error="UnsupportedAuthorityFormat",
    )
    refused(
        "unknown-version-outbox", "stock-outbox", [], error="UnsupportedAuthorityFormat"
    )
    refused(
        "unknown-version-writer",
        "catalog-create",
        CREATE,
        error="UnsupportedAuthorityFormat",
    )

    # A provider may still apply the first CAS after its caller has exited.
    snapshot(before)
    rows = failed_actor(
        "pending-writer", "catalog-create", CREATE, "AmbiguousAuthorityOutcome"
    )
    sent = [r for r in rows if r["method"] == "PUT"]
    assert (
        len(sent) == 5
        and sent[-1]["path"] == head
        and sent[-1]["response"] == "dropped"
    )
    inspect("pending-visible-cut", None, [seed_intent])
    rows = failed_actor(
        "pending-replay", "catalog-create", CREATE, "PreconditionFailed"
    )
    retry_puts = [r for r in rows if r["method"] == "PUT"]
    assert len(retry_puts) == 4, retry_puts
    assert all(r["applied"] and r["response"] == 200 for r in retry_puts[:3])
    assert all(
        a["path"] != b["path"] for a, b in zip(sent[:3], retry_puts[:3], strict=True)
    )
    assert retry_puts[-1]["path"] == sent[-2]["path"]
    assert retry_puts[-1]["response"] == 412 and not retry_puts[-1]["applied"]
    fixture.release_pending()
    sent[-1]["applied_after"] = "pending-replay"
    recovered = no_write("applied-replay", "catalog-create", *CREATE)
    inspect("applied-cut", recovered["value"], [seed_intent, create_intent])


def main():
    if not __debug__:
        raise SystemExit("qualification requires assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=lambda p: Path(p).resolve(strict=True))
    parser.add_argument(
        "--red-stock-one-put",
        action="store_true",
        help="intentionally fail the stock one-PUT hypothesis (manual experiment)",
    )
    parser.add_argument(
        "--trace", type=Path, help="retain all HTTP attempts in a new file"
    )
    args = parser.parse_args()
    fixture = PendingHeadFixture()
    try:
        exercise(fixture, Run(fixture, args.executable), args.red_stock_one_put)
    finally:
        if args.trace:
            with args.trace.open("x") as output:
                json.dump(fixture.trace, output, indent=2)
                output.write("\n")
    print(json.dumps(report(fixture), indent=2))


if __name__ == "__main__":
    main()
