#!/usr/bin/env python3
"""Fault-test durable native create rejection and restart on numeric loopback."""

import argparse
import base64
import hashlib
import json
import os
import select
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.client import RemoteDisconnected
from pathlib import Path

from catalog_native_http_retry import (
    CREATE,
    HEAD,
    OTHER,
    UNKNOWN,
    Actor,
    NativeTrial,
    check_exact,
    error,
    publish_competitor,
    puts,
    write_json,
)
from catalog_native_http_retry import Wire as NativeWire


def pointer_digest(pointer):
    canonical = json.dumps(pointer, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(canonical).hexdigest()


class Wire(NativeWire):
    def dispatch(self, actor, row, body):
        fault = getattr(actor, "fault", None)
        if row["path"].endswith("/" + HEAD):
            if (
                row["method"] == "GET"
                and fault == "crash-before-witness"
                and any(r["response"] == 409 for r in puts(actor.rows))
            ):
                self.actors[actor.label]["killed_before_witness"] = True
                actor.process.kill()
                return "dropped", {}, b""
            if row["method"] == "PUT":
                image = json.loads(body)
                row["head"] = image
                retry = image.get("native_create_retry", {}).get("state")
                if retry:
                    assert image["inline"] == {}
                    assert row["if_none_match"] is None
                    if fault == "hold-" + retry:
                        actor.held.set()
                        assert actor.release.wait(15), actor.label
                    if fault == "drop-before-" + retry:
                        return "dropped", {}, b""
                    response = super().dispatch(actor, row, body)
                    if fault == "drop-after-" + retry:
                        assert response[0] == 200 and row["applied"]
                        return "dropped", {}, b""
                    return response
                if image.get("inline") and fault in {
                    "untyped-409",
                    "untyped-412",
                    "crash-before-witness",
                    "hold-ready",
                    "drop-before-ready",
                    "drop-after-ready",
                }:
                    assert self.objects[row["path"]][1] == row["if_match"]
                    if fault == "untyped-409":
                        return error(409, "MissingETag")
                    if fault == "untyped-412":
                        return error(412, "ConditionalRequestConflict")
                    return error(409, "ConditionalRequestConflict")
        return super().dispatch(actor, row, body)


class Trial(NativeTrial):
    @contextmanager
    def server(self, phase):
        with Actor(
            self.wire,
            self.native,
            self.name + "/" + phase,
            self.root,
            "serve-durable-rejection",
            [],
        ) as actor:
            assert select.select([actor.process.stdout], [], [], 15)[0], actor.label
            ready = actor.process.stdout.readline().strip()
            assert ready, actor.process.stderr.read()
            actor.port = int(ready)
            metadata = self.wire.actors[actor.label] = {"pid": actor.process.pid}
            yield actor
            assert not actor.failures, actor.failures
            if not metadata.get("killed_before_witness"):
                assert actor.process.poll() is None, actor.label

    def unresolved(self, actor, label, **kwargs):
        return self.phase(actor, label, status=503, code=UNKNOWN, **kwargs)

    def rejected(self, writer):
        writer.fault = "reject"
        _, (activation, create, witness) = self.phase(
            writer, "definite-rejection", status=409, put_count=3, code="CONFLICT"
        )
        self.check_witness(writer, activation, create, witness)
        return witness

    def check_witness(self, writer, activation, create, witness):
        version = self.activated(activation)
        assert create["if_match"] == version
        assert create["response"] == 409 and not create["applied"]
        assert any(
            r["method"] == "GET" and r["path"] == self.head and r["etag"] == version
            for r in writer.rows[
                writer.rows.index(create) + 1 : writer.rows.index(witness)
            ]
        )
        assert witness["path"] == self.head and witness["if_match"] == version
        assert witness["if_none_match"] is None
        image = witness["head"].copy()
        retry = image.pop("native_create_retry")
        assert retry["state"] == "ready"
        assert retry["pointer_sha256"] == pointer_digest(image["pointer"])
        assert image == activation["head"]

    def recovered(self, actor, witness):
        body, (spend, create) = self.phase(actor, "retry", status=201, put_count=2)
        self.check_recovered(witness, spend, create, body)
        return body

    def check_recovered(self, witness, spend, create, body):
        assert (
            spend["path"] == self.head and spend["if_match"] == witness["written_etag"]
        )
        assert spend["response"] == 200 and spend["applied"]
        assert spend["head"] == {
            **witness["head"],
            "native_create_retry": {"state": "spent"},
        }
        assert "native_create_retry" not in create["head"]
        assert create["response"] == 200
        self.committed(create, spend["written_etag"], body)


def normal(t):
    with t.server("writer") as writer:
        body, (activation, create) = t.phase(
            writer, "warm-through-ack", status=201, put_count=2
        )
        version = t.activated(activation)
        assert puts(writer.rows[writer.rows.index(activation) + 1 :]) == [create]
        assert create["response"] == 200
        t.committed(create, version, body)
    with t.server("fresh") as fresh:
        assert t.phase(fresh, "replay", status=201)[0] == body


def restart(t):
    with t.server("writer") as writer:
        witness = t.rejected(writer)
        assert witness["applied"] and witness["response"] == 200
        seed = t.selected("verify-witness", witness["head"])
        check_exact(seed, t.previous)
    with t.server("first") as first, t.server("second") as second:
        assert len({writer.process.pid, first.process.pid, second.process.pid}) == 3
        t.unresolved(first, "other-caller", caller="other-owner")
        t.unresolved(first, "other-digest", req=(*CREATE[:2], "changed"))
        t.unresolved(first, "other-key", req=(OTHER[0], *CREATE[1:]))
        first.fault = "hold-spent"
        start = len(first.rows)
        with ThreadPoolExecutor(1) as pool:
            competing = pool.submit(t.send, first)
            try:
                assert first.held.wait(5), first.rows
                body = t.recovered(second, witness)
            finally:
                first.release.set()
            response = competing.result(timeout=15)
            lost_rows = first.rows[start:]
            t.record(
                "claim-loser",
                response,
                lost_rows,
                status=503,
                put_count=1,
                code=UNKNOWN,
            )
        (lost,) = puts(lost_rows)
        assert lost["if_match"] == witness["written_etag"]
        assert lost["response"] == 412 and not lost["applied"]
        for replica in first, second:
            assert (
                t.phase(replica, replica.label.split("/")[-1] + "-replay", status=201)[
                    0
                ]
                == body
            )
        t.phase(
            first,
            "other-caller-after-commit",
            status=412,
            code="PRECONDITION_FAILED",
            caller="other-owner",
        )
        t.phase(
            first,
            "other-digest-after-commit",
            status=412,
            code="PRECONDITION_FAILED",
            req=(*CREATE[:2], "changed"),
        )


def pending(t, after_witness=False):
    if after_witness:
        with t.server("initial") as initial:
            witness = t.rejected(initial)
    with t.server("writer") as writer:
        writer.fault = "park"
        _, (before, create) = t.unresolved(writer, "unknown", put_count=2)
        if after_witness:
            assert before["if_match"] == witness["written_etag"]
            assert before["head"]["native_create_retry"] == {"state": "spent"}
            assert before["response"] == 200 and before["applied"]
            version = before["written_etag"]
        else:
            version = t.activated(before)
        assert create["if_match"] == version
        assert create["response"] == "dropped" and not create["applied"]
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "still-pending")
        assert t.wire.objects[t.head][1] == version
        check_exact(t.selected("verify-pending", before["head"]), t.previous)
        t.wire.apply_parked_create()
        body, _ = t.phase(fresh, "replay", status=201)
        t.committed(create, version, body)


def crash_before_witness(t):
    with t.server("writer") as writer:
        writer.fault = "crash-before-witness"
        try:
            t.send(writer)
        except RemoteDisconnected:
            pass
        else:
            raise AssertionError("writer survived the injected interruption")
        assert writer.process.wait(timeout=5) < 0
        activation, create = puts(writer.rows)
        assert create["response"] == 409 and not create["applied"]
        assert t.wire.objects[t.head][1] == t.activated(activation)
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "no-durable-rejection")


def untyped(t, fault):
    with t.server("writer") as writer:
        writer.fault = fault
        _, (activation, create) = t.unresolved(writer, "untyped", put_count=2)
        assert create["response"] == int(fault[-3:]) and not create["applied"]
        assert t.wire.objects[t.head][1] == t.activated(activation)
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "no-witness")


def uncertain_witness(t, applied):
    with t.server("writer") as writer:
        writer.fault = "drop-after-ready" if applied else "drop-before-ready"
        _, (activation, create, witness) = t.unresolved(
            writer, "witness-unconfirmed", put_count=3
        )
        t.check_witness(writer, activation, create, witness)
        assert witness["response"] == "dropped" and witness["applied"] == applied
    with t.server("fresh") as fresh:
        if applied:
            body = t.recovered(fresh, witness)
            assert t.phase(fresh, "replay", status=201)[0] == body
        else:
            t.unresolved(fresh, "no-witness")
            assert t.wire.objects[t.head][1] == activation["written_etag"]


def spent(t, fault):
    with t.server("writer") as writer:
        witness = t.rejected(writer)
    with t.server("claimer") as claimer:
        claimer.fault = fault
        if fault != "reject":
            _, (spend,) = t.unresolved(claimer, "claim-unconfirmed", put_count=1)
            assert spend["response"] == "dropped"
            assert spend["applied"] == (fault == "drop-after-spent")
        else:
            _, (spend, create) = t.phase(
                claimer, "retry-rejected", status=409, code="CONFLICT", put_count=2
            )
            assert create["response"] == 409 and not create["applied"]
        assert spend["if_match"] == witness["written_etag"]
        selected = spend.get("written_etag", witness["written_etag"])
        assert t.wire.objects[t.head][1] == selected
    with t.server("fresh") as fresh:
        if fault == "drop-before-spent":
            t.recovered(fresh, witness)
        else:
            t.unresolved(fresh, "spent")


def advanced(t, after_witness):
    with t.server("writer") as writer, ThreadPoolExecutor(1) as pool:
        if after_witness:
            witness = t.rejected(writer)
            expected = witness["written_etag"]
            writer.held.clear()
            writer.fault = "hold-spent"
        else:
            writer.fault = "hold-ready"
        start = len(writer.rows)
        request = pool.submit(t.send, writer)
        try:
            assert writer.held.wait(5), writer.rows
            attempts = puts(writer.rows[start:])
            if not after_witness:
                activation, rejection, _ = attempts
                expected = t.activated(activation)
                assert rejection["response"] == 409 and not rejection["applied"]
            first, winner = publish_competitor(t, "inline-first", OTHER, expected, 1)
        finally:
            writer.release.set()
        t.record(
            "stale-transition",
            request.result(timeout=15),
            writer.rows[start:],
            status=503,
            put_count=1 if after_witness else 3,
            code=UNKNOWN,
        )
        assert attempts[-1]["if_match"] == expected
        assert attempts[-1]["response"] == 412 and not attempts[-1]["applied"]
    assert "native_create_retry" not in winner["head"]
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "head-advanced")
    check_exact(
        t.selected("verify-advanced", winner["head"]), [*t.previous, (OTHER, first)]
    )
    if after_witness:
        # Control: copy the original witness onto an advanced, fully canonical cut.
        prefix = t.head.removesuffix(HEAD)
        for path, data in winner["head"]["inline"].items():
            t.wire.apply(prefix + path, base64.b64decode(data), {})
        stale = {
            **winner["head"],
            "inline": {},
            "native_create_retry": witness["head"]["native_create_retry"],
        }
        assert stale["native_create_retry"]["pointer_sha256"] != pointer_digest(
            stale["pointer"]
        )
        t.wire.apply(t.head, json.dumps(stale).encode(), {})
        with t.server("stale-copy") as fresh:
            t.unresolved(fresh, "stale-pointer-binding")


def foreign_scope(t):
    with t.server("writer") as writer:
        witness = t.rejected(writer)
    foreign = Trial(t.wire, t.binaries["stock"], t.native, "foreign", t.phases)
    # Transplant the request binding, but bind the record to the correct foreign pointer.
    pointer = json.loads(foreign.stock_head[0])
    retry = dict(
        witness["head"]["native_create_retry"], pointer_sha256=pointer_digest(pointer)
    )
    image = {**witness["head"], "pointer": pointer, "native_create_retry": retry}
    t.wire.apply(foreign.head, json.dumps(image).encode(), {})
    with foreign.server("fresh") as replica:
        foreign.unresolved(replica, "foreign-binding")
    with t.server("fresh") as fresh:
        t.recovered(fresh, witness)


def main():
    if not __debug__:
        raise SystemExit("qualification requires assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stock", type=lambda p: Path(p).resolve(strict=True))
    parser.add_argument("native", type=lambda p: Path(p).resolve(strict=True))
    parser.add_argument("output", type=Path)
    scenarios = {
        "normal": normal,
        "restart": restart,
        "pending": pending,
        "pending-after-spend": lambda t: pending(t, after_witness=True),
        "crash-before-witness": crash_before_witness,
        "untyped-409": lambda t: untyped(t, "untyped-409"),
        "untyped-412": lambda t: untyped(t, "untyped-412"),
        "witness-response-lost-applied": lambda t: uncertain_witness(t, applied=True),
        "witness-response-lost-unapplied": lambda t: uncertain_witness(
            t, applied=False
        ),
        "spend-response-lost-applied": lambda t: spent(t, "drop-after-spent"),
        "spend-response-lost-unapplied": lambda t: spent(t, "drop-before-spent"),
        "retry-rejected": lambda t: spent(t, "reject"),
        "witness-cas-loses": lambda t: advanced(t, after_witness=False),
        "stale-witness": lambda t: advanced(t, after_witness=True),
        "foreign-scope": foreign_scope,
    }
    parser.add_argument("--case", choices=scenarios)
    args = parser.parse_args()
    os.umask(0o077)
    args.output.mkdir()
    wire, phases = Wire(), {}
    try:
        for name, scenario in scenarios.items():
            if args.case in (None, name):
                scenario(Trial(wire, args.stock, args.native, name, phases))
    finally:
        write_json(args.output / "trace.json", wire.trace)
        write_json(args.output / "actors.json", wire.actors)
        write_json(args.output / "phases.json", phases)
    print(json.dumps(phases, indent=2))


if __name__ == "__main__":
    main()
