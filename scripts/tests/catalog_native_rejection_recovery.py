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
    publish_competitor,
    puts,
    rejection_reads,
    write_json,
)
from catalog_native_http_retry import Wire as NativeWire
from moraine_one_put_loopback import TENANT, Fixture

CONFLICT_CODE = b"ConditionalRequestConflict"
CONFLICT_XML = (
    b'<?xml version="1.0" encoding="UTF-8"?>\n'
    b"<Error><Code>" + CONFLICT_CODE + b"</Code>"
    b"<Message>A conflicting conditional operation is currently in progress "
    b"against this resource. Please try again.</Message>"
    b"<Key>control/v1/domains/catalog/head/current.json</Key>"
    b"<RequestId>LOOPBACKREQUEST</RequestId><HostId>local&amp;loopback</HostId></Error>"
)
UNTYPED = {
    "untyped-409": (409, b"<Error><Code>MissingETag</Code></Error>"),
    "untyped-412": (412, CONFLICT_XML),
    "xml-unrelated-root": (
        409,
        b"<Result><Code>" + CONFLICT_CODE + b"</Code></Result>",
    ),
    "xml-malformed": (409, CONFLICT_XML.removesuffix(b"</Error>")),
    "xml-malformed-utf8": (
        409,
        CONFLICT_XML.replace(b"LOOPBACKREQUEST", b"LOOPBACK\xff"),
    ),
    "xml-malformed-declaration": (
        409,
        CONFLICT_XML.replace(b'version="1.0"', b'version="1.0" version="1.0"'),
    ),
    "xml-adjacent-declaration-attributes": (
        409,
        CONFLICT_XML.replace(b'" encoding=', b'"encoding='),
    ),
    "xml-duplicate-code": (
        409,
        CONFLICT_XML.replace(
            b"</Code>", b"</Code><Code>" + CONFLICT_CODE + b"</Code>", 1
        ),
    ),
    "xml-conflicting-code": (
        409,
        CONFLICT_XML.replace(b"<Code>", b"<Code>AccessDenied</Code><Code>", 1),
    ),
    "xml-nested-code": (
        409,
        b"<Error><Message><Code>" + CONFLICT_CODE + b"</Code></Message></Error>",
    ),
    "xml-trailing-document": (409, CONFLICT_XML + b"<Error/>"),
}
REJECT_CREATE = {
    "reject",
    "crash-before-witness",
    "hold-ready",
    "drop-before-ready",
    "drop-after-ready",
    "advance-before-readback",
    "advance-before-repin",
}


def xml_response(status, body):
    return status, {"Content-Type": "application/xml"}, body


def pointer_digest(pointer):
    canonical = json.dumps(pointer, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(canonical).hexdigest()


class Wire(NativeWire):
    def __init__(self):
        super().__init__()
        self.refusals = []

    def dispatch(self, actor, row, body):
        fault = getattr(actor, "fault", None)
        if row["path"].endswith("/" + HEAD):
            if (fault, row["method"]) in {
                ("advance-before-readback", "HEAD"),
                ("advance-before-repin", "GET"),
            } and any(r["response"] == 409 for r in puts(actor.rows)):
                assert not actor.held.is_set()
                actor.held.set()
                assert actor.release.wait(15), actor.label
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
                    if retry == "spent" and response[0] == 200 and row["applied"]:
                        actor.spend_acked = True
                        if fault == "hold-after-spent":
                            # The spend is applied; its response, and so the create, waits.
                            assert not actor.held.is_set()
                            actor.held.set()
                            assert actor.release.wait(15), actor.label
                    if fault == "drop-after-" + retry:
                        assert response[0] == 200 and row["applied"]
                        return "dropped", {}, b""
                    return response
                if fault == "reject-activation" and not image.get("inline"):
                    assert self.objects[row["path"]][1] == row["if_match"]
                    return xml_response(409, CONFLICT_XML)
                if (
                    image.get("inline")
                    and fault == "exit-after-spend"
                    and getattr(actor, "spend_acked", False)
                ):
                    # Pre-provider boundary: the create is observed here and never applied.
                    assert self.objects[row["path"]][1] == row["if_match"]
                    self.actors[actor.label]["killed_at_boundary"] = True
                    actor.process.kill()
                    return "dropped", {}, b""
                if image.get("inline"):
                    if fault in UNTYPED:
                        assert self.objects[row["path"]][1] == row["if_match"]
                        row["rejection_fixture"] = fault
                        return xml_response(*UNTYPED[fault])
                    if fault in REJECT_CREATE:
                        assert self.objects[row["path"]][1] == row["if_match"]
                        row["rejection_fixture"] = "s3-error-envelope"
                        return xml_response(409, CONFLICT_XML)
        return super().dispatch(actor, row, body)

    def release_parked_create(self):
        # Completes the parked create at the fake provider; the status is the real CAS outcome.
        actor, row, body = self.pending
        self.pending = None
        status, _, _ = Fixture.dispatch(self, actor, row, body)
        row["completion"] = status
        return status

    def operator_transition(self, label, key, if_match, check, build, ack=None):
        # Test-only operator write at the fake provider, outside any API process. The selected
        # bytes and their version are read under one lock. A stale version loses the CAS with a
        # 412 PUT. A current version that fails validation is refused with no PUT at all.
        # Loopback-only: the operator may touch only the dedicated fixture workspace.
        assert key.startswith(f"tenant={TENANT}/workspace=inline-proof-rolling-native-")
        with self.lock:
            data, current = self.objects[key]
            row = {
                "phase": label,
                "actor": "operator",
                "method": "PUT",
                "path": key,
                "if_match": if_match,
                "if_none_match": None,
                "etag": current,
                "bytes": 0,
                "head": None,
                "response": None,
                "applied": False,
            }
            if current != if_match:
                row["response"] = 412
                self.trace.append(row)
                return row
            reason = validate(data, check)
            if reason is not None:
                self.refusals.append({"phase": label, "reason": reason})
                return None
            body = canonical(build(json.loads(data)))
            etag = '"' + hashlib.sha256(body).hexdigest() + '"'
            seen = {r.get(f) for r in self.trace for f in ("etag", "written_etag")}
            assert etag not in seen, "operator version token was previously observed"
            row.update(bytes=len(body), head=json.loads(body))
            self.trace.append(row)
            if ack == "before":
                row["response"] = "dropped"
            else:
                self.apply(key, body, row)
                row["response"] = "dropped" if ack == "after" else 200
        return row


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
            if not (
                metadata.get("killed_before_witness")
                or metadata.get("killed_at_boundary")
            ):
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
        assert create["rejection_fixture"] == "s3-error-envelope"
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
        assert retry["state"] == "ready" and retry["generation"] == 1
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
        bound_spend(spend, witness)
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
            bound_spend(before, witness)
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
        assert create["response"] == UNTYPED[fault][0] and not create["applied"]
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
            _, (spend, create) = t.unresolved(claimer, "retry-rejected", put_count=2)
            assert create["if_match"] == spend["written_etag"]
            assert create["response"] == 409 and not create["applied"]
            check_exact(t.selected("verify-spent", spend["head"]), t.previous)
        assert spend["if_match"] == witness["written_etag"]
        selected = spend.get("written_etag", witness["written_etag"])
        assert t.wire.objects[t.head][1] == selected
    with t.server("fresh") as fresh:
        if fault == "drop-before-spent":
            t.recovered(fresh, witness)
        else:
            t.unresolved(fresh, "spent")


def rejected_activation(t):
    with t.server("writer") as writer:
        writer.fault = "reject-activation"
        _, (activation,) = t.unresolved(writer, "activation-rejected", put_count=1)
        assert activation["response"] == 409 and not activation["applied"]
        assert activation["if_match"] == t.stock_head[1]
        assert t.wire.objects[t.head] == t.stock_head
    with t.server("fresh") as fresh:
        body, (activation, create) = t.phase(
            fresh, "activate-and-create", status=201, put_count=2
        )
        t.committed(create, t.activated(activation), body)


def advance_during_rejection(t, before_repin):
    with t.server("writer") as writer, ThreadPoolExecutor(1) as pool:
        writer.fault = (
            "advance-before-repin" if before_repin else "advance-before-readback"
        )
        pending_request = pool.submit(t.send, writer)
        try:
            assert writer.held.wait(5), writer.rows
            activation, rejected = puts(writer.rows)
            previous = t.activated(activation)
            assert rejected["response"] == 409 and not rejected["applied"]
            first, winner = publish_competitor(t, "inline-first", OTHER, previous, 1)
        finally:
            writer.release.set()
        t.record(
            "rejection-without-permit",
            pending_request.result(timeout=15),
            writer.rows,
            status=503,
            put_count=2,
            code=UNKNOWN,
        )
        current = winner["written_etag"]
        reads = (
            [("HEAD", previous), ("GET", current)]
            if before_repin
            else [("HEAD", current)]
        )
        assert rejection_reads(writer, rejected) == reads
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "head-advanced")
    assert t.wire.objects[t.head][1] == current
    check_exact(
        t.selected("verify-advanced", winner["head"]), [*t.previous, (OTHER, first)]
    )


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


D1 = "operator-decision-1"


def canonical(image):
    return json.dumps(image, sort_keys=True, separators=(",", ":")).encode()


def validate(data, check):
    # Unreadable selected bytes fail closed before any operator write is built.
    try:
        head = json.loads(data)
    except ValueError as error:
        return f"unreadable selected HEAD: {error}"
    return check(head)


def expect(head, state, generation):
    if head.get("inline") != {}:
        # Receipt-first: a committed cut is selected, so no fence or reopen may grant.
        return "selected committed receipt blocks fence and reopen"
    retry = head.get("native_create_retry")
    if not isinstance(retry, dict) or retry.get("state") != state:
        return f"selected HEAD is not {state}"
    if head.get("format_version") != 9001 or head.get("inline") != {}:
        return "selected HEAD is not an empty format-9001 envelope"
    if not isinstance(retry.get("request"), dict):
        return "selected retry record has no create binding"
    if retry.get("pointer_sha256") != pointer_digest(head["pointer"]):
        return "pinned parent pointer does not match"
    if retry.get("generation") != generation:
        return f"version lineage expected generation {generation}"
    return None


def transition(src, dst, generation, decision=None):
    # Each operator transition keeps the pinned pointer and the original create binding.
    # It advances the generation, so no earlier HEAD bytes can reappear.
    def check(head):
        reason = expect(head, src, generation)
        if reason is None and src == "fenced":
            if head["native_create_retry"].get("decision") != decision:
                reason = "explicit decision does not match the fenced HEAD"
        return reason

    def build(head):
        retry = head["native_create_retry"]
        record = {
            "state": dst,
            "pointer_sha256": retry["pointer_sha256"],
            "request": retry["request"],
            "generation": generation + 1,
        }
        if dst == "fenced":
            record["decision"] = decision
        return {**head, "native_create_retry": record}

    return check, build


def operator(t, label, if_match, src, dst, generation, decision=None, ack=None):
    check, build = transition(src, dst, generation, decision)
    row = t.wire.operator_transition(
        t.name + "/" + label, t.head, if_match, check, build, ack
    )
    if row is None:
        t.phases[t.name + "/" + label] = {
            "refused": t.wire.refusals[-1]["reason"],
            "put_count": 0,
        }
    else:
        fence_phase(t, label, row)
    return row


def bound_spend(spend, witness, generation=2, responded=True):
    # A spend keeps the witness's pinned pointer and create binding. Only its state and
    # lineage change. A bare legacy spent record is not an accepted terminal shape.
    assert spend["applied"]
    # A held spend has applied but has not yet recorded its HTTP-side response.
    assert not responded or spend["response"] == 200
    retry = witness["head"]["native_create_retry"]
    assert spend["head"]["native_create_retry"] == {
        "state": "spent",
        "pointer_sha256": retry["pointer_sha256"],
        "request": retry["request"],
        "generation": generation,
    }
    assert {**spend["head"], "native_create_retry": None} == {
        **witness["head"],
        "native_create_retry": None,
    }


def fence_phase(t, label, row):
    t.phases[t.name + "/" + label] = {
        "if_match": row["if_match"],
        "observed_current_etag": row["etag"],
        "written_etag": row.get("written_etag"),
        "response": row["response"],
        "put_count": 1,
        "bytes": row["bytes"],
    }


def spent_then_parked(t):
    # The fake provider holds one parked create, so each scenario must release its own.
    assert t.wire.pending is None
    with t.server("initial") as initial:
        witness = t.rejected(initial)
    with t.server("writer") as writer:
        writer.fault = "park"
        _, (spend, create) = t.unresolved(writer, "unknown", put_count=2)
        bound_spend(spend, witness)
        assert create["if_match"] == spend["written_etag"]
        assert create["response"] == "dropped" and not create["applied"]
        assert t.wire.objects[t.head][1] == spend["written_etag"]
    return witness, spend, create


def exit_after_spend(t):
    with t.server("initial") as initial:
        witness = t.rejected(initial)
    with t.server("writer") as writer:
        writer.fault = "exit-after-spend"
        try:
            t.send(writer)
        except (RemoteDisconnected, ConnectionError):
            pass
        else:
            raise AssertionError("writer survived the boundary exit")
        code = writer.process.wait(timeout=5)
        assert code < 0 and t.wire.actors[writer.label]["killed_at_boundary"]
        spend, create = puts(writer.rows)
        bound_spend(spend, witness)
        assert create["if_match"] == spend["written_etag"]
        assert create["response"] == "dropped" and not create["applied"]
        assert t.wire.objects[t.head][1] == spend["written_etag"]
        t.phases[t.name + "/exit-writer"] = {
            "client": "disconnected",
            "process_exit": code,
            "storage_put_responses": [200, "dropped"],
            "put_count": 2,
        }
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "after-exit")
        check_exact(t.selected("verify-exit-spent", spend["head"]), t.previous)


def fence_before_parked_create(t):
    _, spend, create = spent_then_parked(t)
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "still-pending")
        fence = operator(
            t, "operator-fence", spend["written_etag"], "spent", "fenced", 2, D1
        )
        assert fence["response"] == 200 and fence["applied"]
        assert fence["if_match"] == spend["written_etag"] == fence["etag"]
        assert fence["written_etag"] != spend["written_etag"]
        assert t.wire.objects[t.head][1] == fence["written_etag"]
        assert fence["head"]["native_create_retry"]["decision"] == D1
        assert (
            fence["head"]["native_create_retry"]["request"]
            == spend["head"]["native_create_retry"]["request"]
        )
        # The parked create still carries the original spent token S, not the fence token.
        assert create["if_match"] == spend["written_etag"] != fence["written_etag"]
        assert t.wire.release_parked_create() == 412
        assert create["completion"] == 412 and not create["applied"]
        assert t.wire.objects[t.head][1] == fence["written_etag"]
        t.phases[t.name + "/parked-release"] = {
            "if_match": create["if_match"],
            "completion": 412,
            "put_count": 1,
        }
        t.unresolved(fresh, "after-fence", put_count=0)
        check_exact(t.selected("verify-fence", fence["head"]), t.previous)


def parked_create_before_fence(t):
    _, spend, create = spent_then_parked(t)
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "still-pending")
        assert t.wire.objects[t.head][1] == spend["written_etag"]
        assert t.wire.release_parked_create() == 200
        assert create["completion"] == 200 and create["applied"]
        committed_version = create["written_etag"]
        # The competing fence carries the stale spent token and loses to the committed create.
        fence = operator(
            t, "operator-fence", spend["written_etag"], "spent", "fenced", 2, D1
        )
        assert fence["response"] == 412 and not fence["applied"]
        assert fence["if_match"] == spend["written_etag"] != committed_version
        assert t.wire.objects[t.head][1] == committed_version
        # Receipt-first: the selected committed cut carries the matching receipt, so a
        # current-version fence or reopen is refused with no PUT and no write.
        writes = len(puts(t.wire.trace))
        refused = operator(
            t, "receipt-first-fence", committed_version, "spent", "fenced", 2, D1
        )
        assert refused is None
        assert (
            "committed receipt" in t.phases[t.name + "/receipt-first-fence"]["refused"]
        )
        assert len(puts(t.wire.trace)) == writes
        result = t.selected(
            "verify-receipt-first", json.loads(t.wire.objects[t.head][0])
        )
        assert result["receipts"] and result["intents"]
        body, _ = t.phase(fresh, "replay", status=201)
        t.committed(create, spend["written_etag"], body)


def parked_then_fenced(t):
    witness, spend, create = spent_then_parked(t)
    fence = operator(
        t, "operator-fence", spend["written_etag"], "spent", "fenced", 2, D1
    )
    assert fence["response"] == 200 and fence["applied"]
    return witness, spend, create, fence


def parked_then_reopened(t):
    witness, spend, create, fence = parked_then_fenced(t)
    reopen = operator(
        t, "operator-reopen", fence["written_etag"], "fenced", "ready", 3, D1
    )
    assert reopen["response"] == 200 and reopen["applied"]
    return witness, spend, create, reopen["written_etag"]


def fenced_reopen_stale_create(t):
    witness, spend, create, current = parked_then_reopened(t)
    with t.server("fresh") as fresh:
        before = len(t.wire.trace)
        # Decisions are one-shot: replaying the same fence or reopen finds the wrong state.
        assert operator(t, "duplicate-fence", current, "spent", "fenced", 2, D1) is None
        assert (
            operator(t, "duplicate-reopen", current, "fenced", "ready", 3, D1) is None
        )
        assert len(t.wire.trace) == before and t.wire.objects[t.head][1] == current
        fresh.fault = "hold-after-spent"
        start = len(fresh.rows)
        with ThreadPoolExecutor(1) as pool:
            request = pool.submit(t.send, fresh)
            try:
                assert fresh.held.wait(5), fresh.rows
                (spend2,) = puts(fresh.rows[start:])
                bound_spend(spend2, witness, generation=5, responded=False)
                assert spend2["if_match"] == current
                # The stale parked create lands after the reopened spend and before its create.
                assert t.wire.release_parked_create() == 412
                assert create["completion"] == 412 and not create["applied"]
                assert (
                    create["if_match"]
                    == spend["written_etag"]
                    != spend2["written_etag"]
                )
            finally:
                fresh.release.set()
            response = request.result(timeout=15)
        body = t.record(
            "reopened", response, fresh.rows[start:], status=201, put_count=2
        )
        _, create2 = puts(fresh.rows[start:])
        assert create2["if_match"] == spend2["written_etag"]
        assert create2["response"] == 200 and create2["applied"]
        t.committed(create2, spend2["written_etag"], body)
    with t.server("replica") as replica:
        assert t.phase(replica, "replay", status=201)[0] == body


def fence_ack_lost(t, applied):
    with t.server("initial") as initial:
        t.rejected(initial)
    with t.server("writer") as writer:
        writer.fault = "park"
        _, (spend, create) = t.unresolved(writer, "unknown", put_count=2)
    fence = operator(
        t,
        "operator-fence",
        spend["written_etag"],
        "spent",
        "fenced",
        2,
        D1,
        ack="after" if applied else "before",
    )
    assert fence["response"] == "dropped" and fence["applied"] is applied
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "after-lost-fence")
        if applied:
            assert t.wire.objects[t.head][1] == fence["written_etag"]
            assert t.wire.release_parked_create() == 412
            assert create["completion"] == 412 and not create["applied"]
            t.unresolved(fresh, "fenced-after-stale-release")
            check_exact(t.selected("verify-fenced", fence["head"]), t.previous)
        else:
            assert t.wire.objects[t.head][1] == spend["written_etag"]
            assert t.wire.release_parked_create() == 200
            assert create["completion"] == 200 and create["applied"]
            body, _ = t.phase(fresh, "replay", status=201)
            t.committed(create, spend["written_etag"], body)


def reopen_ack_lost(t, applied):
    witness, spend, create, fence = parked_then_fenced(t)
    reopen = operator(
        t,
        "operator-reopen",
        fence["written_etag"],
        "fenced",
        "ready",
        3,
        D1,
        ack="after" if applied else "before",
    )
    assert reopen["response"] == "dropped" and reopen["applied"] is applied
    with t.server("fresh") as fresh:
        if applied:
            body, (spend2, create2) = t.phase(
                fresh, "spend-after-lost-ack", status=201, put_count=2
            )
            bound_spend(spend2, witness, generation=5)
            assert spend2["if_match"] == reopen["written_etag"]
            assert create2["if_match"] == spend2["written_etag"] and create2["applied"]
            assert t.wire.release_parked_create() == 412
            assert create["completion"] == 412 and not create["applied"]
            t.committed(create2, spend2["written_etag"], body)
        else:
            t.unresolved(fresh, "fenced-after-lost-reopen")
            assert t.wire.objects[t.head][1] == fence["written_etag"]
            assert t.wire.release_parked_create() == 412
            assert create["completion"] == 412 and not create["applied"]
            check_exact(t.selected("verify-fenced", fence["head"]), t.previous)


def reopened_two_spenders(t):
    witness, spend, create, current = parked_then_reopened(t)
    with t.server("first") as first, t.server("second") as second:
        first.fault = "hold-spent"
        start = len(first.rows)
        with ThreadPoolExecutor(1) as pool:
            competing = pool.submit(t.send, first)
            try:
                assert first.held.wait(5), first.rows
                body, (spend2, create2) = t.phase(
                    second, "winner", status=201, put_count=2
                )
            finally:
                first.release.set()
            t.record(
                "loser",
                competing.result(timeout=15),
                first.rows[start:],
                status=503,
                put_count=1,
                code=UNKNOWN,
            )
        (lost,) = puts(first.rows[start:])
        assert lost["if_match"] == current and lost["response"] == 412
        assert not lost["applied"]
        bound_spend(spend2, witness, generation=5)
        assert create2["if_match"] == spend2["written_etag"]
        t.committed(create2, spend2["written_etag"], body)
        assert t.wire.release_parked_create() == 412
        assert create["completion"] == 412 and not create["applied"]


def reopened_foreign_requests(t):
    witness, spend, create, current = parked_then_reopened(t)
    with t.server("fresh") as fresh:
        # Foreign principal and request digests/keys never spend the owner's permit.
        t.unresolved(fresh, "foreign-caller", caller="other-owner")
        t.unresolved(fresh, "foreign-digest", req=(*CREATE[:2], "changed"))
        t.unresolved(fresh, "foreign-key", req=(OTHER[0], *CREATE[1:]))
        assert t.wire.objects[t.head][1] == current
        body, (spend2, create2) = t.phase(fresh, "owner-spend", status=201, put_count=2)
        bound_spend(spend2, witness, generation=5)
        t.committed(create2, spend2["written_etag"], body)
        # The stale parked create is released only after the owner's reopened spend.
        assert t.wire.release_parked_create() == 412
        assert create["completion"] == 412 and not create["applied"]


def legacy_bare_spent(t):
    with t.server("initial") as initial:
        witness = t.rejected(initial)
    # A bare spent record without the binding fields. It must stay closed and burn no PUT.
    legacy = {**witness["head"], "native_create_retry": {"state": "spent"}}
    t.wire.apply(t.head, canonical(legacy), {})
    current = t.wire.objects[t.head][1]
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "legacy-bare-spent")
    assert t.wire.objects[t.head][1] == current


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
        "exit-after-spend": exit_after_spend,
        "fence-before-parked-create": fence_before_parked_create,
        "parked-create-before-fence": parked_create_before_fence,
        "fenced-reopen-stale-create": fenced_reopen_stale_create,
        "fence-ack-lost-applied": lambda t: fence_ack_lost(t, applied=True),
        "fence-ack-lost-unapplied": lambda t: fence_ack_lost(t, applied=False),
        "reopen-ack-lost-applied": lambda t: reopen_ack_lost(t, applied=True),
        "reopen-ack-lost-unapplied": lambda t: reopen_ack_lost(t, applied=False),
        "reopened-two-spenders": reopened_two_spenders,
        "reopened-foreign-requests": reopened_foreign_requests,
        "legacy-bare-spent": legacy_bare_spent,
        "crash-before-witness": crash_before_witness,
        **{fault: lambda t, fault=fault: untyped(t, fault) for fault in UNTYPED},
        "activation-rejected": rejected_activation,
        "readback-version-changed": lambda t: advance_during_rejection(
            t, before_repin=False
        ),
        "repin-version-changed": lambda t: advance_during_rejection(
            t, before_repin=True
        ),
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
