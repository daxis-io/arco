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
    CALLER,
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
from moraine_one_put_loopback import Fixture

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
OPERATOR_SECRET = "moraine-native-loopback-operator-approval-v1"
ACTION_TARGET = {"fence": "fenced", "reopen": "ready"}
CREATE_DIGEST = hashlib.sha256(
    json.dumps(
        {
            "type": "create_catalog",
            "name": CREATE[1],
            "description": CREATE[2],
            "properties": None,
            "storage_root": None,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
).hexdigest()


def receipt_key_bytes(idempotency_key):
    # Independent oracle for catalog_authority::receipt_key: tag 3, then each escaped
    # component (family, then the sha256 hex of the raw key), each closed by 0x00 0x00.
    out = [3]
    for component in (
        b"create_catalog",
        hashlib.sha256(idempotency_key.encode()).hexdigest().encode(),
    ):
        for byte in component:
            out.extend([0, 255] if byte == 0 else [byte])
        out.extend([0, 0])
    return out


RECEIPT_KEY = receipt_key_bytes(CREATE[0])


def audit_binding(request):
    # Pinned create binding, checked field by field against the independent oracle.
    caller = request["caller"]
    assert caller["principalId"] == CALLER, caller
    assert caller["operationFamily"] == "create_catalog", caller
    assert caller["requestDigest"] == CREATE_DIGEST, caller
    assert request["receipt_key"] == RECEIPT_KEY, request["receipt_key"]


def canonical(image):
    return json.dumps(image, sort_keys=True, separators=(",", ":")).encode()


def approval(value):
    # Fixture operator approval over every typed field, including the exact root and key.
    return hashlib.sha256(
        OPERATOR_SECRET.encode() + b"\n" + canonical(value)
    ).hexdigest()


def bound_spend(spend, witness, generation=2, decision=None, responded=True):
    assert spend["applied"]
    # A held spend has applied but has not yet recorded its HTTP-side response.
    assert not responded or spend["response"] == 200
    retry = witness["head"]["native_create_retry"]
    record = spend["head"]["native_create_retry"]
    audit_binding(retry["request"])
    assert record.get("decision") == decision
    rest = {k: v for k, v in record.items() if k != "decision"}
    assert rest == {
        "state": "spent",
        "pointer_sha256": retry["pointer_sha256"],
        "request": retry["request"],
        "generation": generation,
    }
    assert {**spend["head"], "native_create_retry": None} == {
        **witness["head"],
        "native_create_retry": None,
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


def operator(
    t,
    label,
    action,
    *,
    state,
    generation,
    decision=D1,
    if_match=None,
    ack=None,
    root=None,
    authority="catalog",
    key=RECEIPT_KEY,
    principal=CALLER,
    digest=CREATE_DIGEST,
    pointer_sha256=None,
):
    # Loopback operator: the Python bridge signs a typed request and schedules faults. The Rust
    # command pins HEAD, decides, derives the next image, and performs the version-conditional PUT.
    head = json.loads(t.wire.objects[t.head][0])
    etag = t.wire.objects[t.head][1]
    value = {
        "action": action,
        "root": t.root if root is None else root,
        "authority": authority,
        "key": HEAD,
        "if_match": etag if if_match is None else if_match,
        "pointer_sha256": (
            pointer_digest(head.get("pointer", head))
            if pointer_sha256 is None
            else pointer_sha256
        ),
        "principal": principal,
        "operation": "create_catalog",
        "request_digest": digest,
        "receipt_key": key,
        "expected_state": state,
        "expected_generation": generation,
        "decision": decision,
    }
    value["approval"] = approval(value)
    actor = t.actor(label, "inline-operator", (json.dumps(value),), "upgraded")
    if ack is not None:
        actor.fault = "drop-" + ack + "-" + ACTION_TARGET[action]
    with actor as running:
        result, rows = t.collect(running)
    writes = puts(rows)
    t.phases[t.name + "/" + label] = {
        "status": result["status"],
        "reason": result.get("reason"),
        "put_count": len(writes),
        "storage_put_responses": [r["response"] for r in writes],
    }
    if result["status"] == "refused":
        assert not writes, (label, rows)
    return result, writes


def parked_then_fenced(t):
    witness, spend, create = spent_then_parked(t)
    result, writes = operator(t, "operator-fence", "fence", state="spent", generation=2)
    assert result["status"] == "applied", result
    (fence,) = writes
    assert fence["applied"] and fence["if_match"] == spend["written_etag"]
    return witness, spend, create, fence


def parked_then_reopened(t):
    witness, spend, create, fence = parked_then_fenced(t)
    result, writes = operator(
        t, "operator-reopen", "reopen", state="fenced", generation=3
    )
    assert result["status"] == "applied", result
    (reopen,) = writes
    assert reopen["applied"] and reopen["if_match"] == fence["written_etag"]
    return witness, spend, create, reopen["written_etag"]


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
        result, writes = operator(
            t, "operator-fence", "fence", state="spent", generation=2
        )
        assert result["status"] == "applied", result
        (fence,) = writes
        assert fence["applied"] and fence["response"] == 200
        assert fence["head"]["native_create_retry"]["decision"] == D1
        assert t.wire.objects[t.head][1] == fence["written_etag"]
        # The parked create still carries the original spent token S, not the fence token.
        assert create["if_match"] == spend["written_etag"] != fence["written_etag"]
        assert t.wire.release_parked_create() == 412
        assert create["completion"] == 412 and not create["applied"]
        assert t.wire.objects[t.head][1] == fence["written_etag"]
        t.unresolved(fresh, "after-fence", put_count=0)
        check_exact(t.selected("verify-fence", fence["head"]), t.previous)


def parked_create_before_fence(t):
    _, spend, create = spent_then_parked(t)
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "still-pending")
        assert t.wire.release_parked_create() == 200
        assert create["completion"] == 200 and create["applied"]
        committed_version = create["written_etag"]
        # A stale token is refused before any write.
        stale, writes = operator(
            t,
            "operator-fence-stale",
            "fence",
            state="spent",
            generation=2,
            if_match=spend["written_etag"],
        )
        assert stale["status"] == "refused" and not writes
        # Receipt-first: the matching selected receipt replays the original result, no PUT.
        replay, writes = operator(
            t, "operator-receipt-replay", "fence", state="spent", generation=2
        )
        assert replay["status"] == "replayed" and not writes, replay
        assert replay["value"]["value"]["name"] == CREATE[1]
        # A nonmatching receipt never authorizes replay or mutation.
        for label, changed in [
            ("receipt-digest", {"digest": "0" * 64}),
            ("receipt-principal", {"principal": "other-owner"}),
        ]:
            refused, writes = operator(
                t, label, "fence", state="spent", generation=2, **changed
            )
            assert refused["status"] == "refused" and not writes, (label, refused)
        assert t.wire.objects[t.head][1] == committed_version
        body, _ = t.phase(fresh, "replay", status=201)
        t.committed(create, spend["written_etag"], body)


def fenced_reopen_stale_create(t):
    witness, spend, create, current = parked_then_reopened(t)
    with t.server("fresh") as fresh:
        # Decisions are one-shot: each replay of a consumed or wrong-state step is refused.
        for label, action, state, generation in [
            ("duplicate-fence", "fence", "spent", 2),
            ("duplicate-reopen", "reopen", "fenced", 3),
        ]:
            result, writes = operator(
                t, label, action, state=state, generation=generation
            )
            assert result["status"] == "refused" and not writes, (label, result)
        assert t.wire.objects[t.head][1] == current
        fresh.fault = "hold-after-spent"
        start = len(fresh.rows)
        with ThreadPoolExecutor(1) as pool:
            request = pool.submit(t.send, fresh)
            try:
                assert fresh.held.wait(5), fresh.rows
                (spend2,) = puts(fresh.rows[start:])
                bound_spend(spend2, witness, generation=5, decision=D1, responded=False)
                assert spend2["if_match"] == current
                # Decisive reuse after the second spend, with the true current pin: refused.
                reuse, writes = operator(
                    t, "reuse-fence", "fence", state="spent", generation=5
                )
                assert reuse["status"] == "refused" and not writes, reuse
                assert "consumed" in reuse["reason"]
                reopen, writes = operator(
                    t, "reuse-reopen", "reopen", state="fenced", generation=3
                )
                assert reopen["status"] == "refused" and not writes, reopen
                assert t.wire.objects[t.head][1] == spend2["written_etag"]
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
    ack = "after" if applied else "before"
    result, writes = operator(
        t, "operator-fence-lost", "fence", state="spent", generation=2, ack=ack
    )
    assert result["status"] == "unknown", result
    (fence,) = writes
    assert fence["response"] == "dropped" and fence["applied"] is applied
    # Fresh selected bytes decide the state; the operator never retries on its own.
    current = fence["written_etag"] if applied else spend["written_etag"]
    assert t.wire.objects[t.head][1] == current
    with t.server("fresh") as fresh:
        t.unresolved(fresh, "after-lost-fence")
        if applied:
            assert t.wire.release_parked_create() == 412
            assert create["completion"] == 412 and not create["applied"]
            t.unresolved(fresh, "fenced-after-stale-release")
            check_exact(t.selected("verify-fenced", fence["head"]), t.previous)
        else:
            assert t.wire.release_parked_create() == 200
            assert create["completion"] == 200 and create["applied"]
            body, _ = t.phase(fresh, "replay", status=201)
            t.committed(create, spend["written_etag"], body)


def reopen_ack_lost(t, applied):
    witness, spend, create, fence = parked_then_fenced(t)
    ack = "after" if applied else "before"
    result, writes = operator(
        t, "operator-reopen-lost", "reopen", state="fenced", generation=3, ack=ack
    )
    assert result["status"] == "unknown", result
    (reopen,) = writes
    assert reopen["response"] == "dropped" and reopen["applied"] is applied
    current = reopen["written_etag"] if applied else fence["written_etag"]
    assert t.wire.objects[t.head][1] == current
    with t.server("fresh") as fresh:
        if applied:
            body, (spend2, create2) = t.phase(
                fresh, "spend-after-lost-ack", status=201, put_count=2
            )
            bound_spend(spend2, witness, generation=5, decision=D1)
            assert spend2["if_match"] == current
            assert t.wire.release_parked_create() == 412
            assert create["completion"] == 412 and not create["applied"]
            t.committed(create2, spend2["written_etag"], body)
        else:
            t.unresolved(fresh, "fenced-after-lost-reopen")
            assert t.wire.release_parked_create() == 412
            assert create["completion"] == 412 and not create["applied"]
            check_exact(t.selected("verify-fenced", fence["head"]), t.previous)


def reopened_spend_lost_ack(t):
    witness, spend, create, current = parked_then_reopened(t)
    with t.server("fresh") as fresh:
        # The reopened spend applies, but its acknowledgement is lost before any create.
        fresh.fault = "drop-after-spent"
        _, (spend2,) = t.unresolved(fresh, "spend-response-lost", put_count=1)
        bound_spend(spend2, witness, generation=5, decision=D1, responded=False)
        assert spend2["applied"] and spend2["response"] == "dropped"
        assert t.wire.objects[t.head][1] == spend2["written_etag"]
        # No automatic create PUT: only the spend is on the wire, and a fresh pin is spent.
        t.unresolved(fresh, "spent-after-lost-ack", put_count=0)
        reuse, writes = operator(
            t, "reuse-after-lost-ack", "fence", state="spent", generation=5
        )
        assert reuse["status"] == "refused" and not writes, reuse
        assert t.wire.release_parked_create() == 412
        assert create["completion"] == 412 and not create["applied"]
        check_exact(t.selected("verify-lost-spend", spend2["head"]), t.previous)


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
        bound_spend(spend2, witness, generation=5, decision=D1)
        assert create2["if_match"] == spend2["written_etag"]
        t.committed(create2, spend2["written_etag"], body)
        assert t.wire.release_parked_create() == 412
        assert create["completion"] == 412 and not create["applied"]


def operator_refusals(t):
    witness, spend, create, fence = parked_then_fenced(t)
    # Each mismatched field is refused by the operator itself, with zero PUTs.
    cases = [
        ("root", {"root": "inline-proof-rolling-native-other"}, "root"),
        ("authority", {"authority": "retention"}, "authority"),
        ("token", {"if_match": '"' + "0" * 64 + '"'}, "token"),
        ("pointer", {"pointer_sha256": "0" * 64}, "pointer"),
        ("key", {"key": receipt_key_bytes("other-key")}, "create key"),
        ("principal", {"principal": "other-owner"}, "principal"),
        ("digest", {"digest": "0" * 64}, "digest"),
        ("decision", {"decision": "operator-decision-2"}, "decision"),
    ]
    for name, changed, expected in cases:
        result, writes = operator(
            t, "refuse-" + name, "reopen", state="fenced", generation=3, **changed
        )
        assert result["status"] == "refused" and not writes, (name, result)
        assert expected in result["reason"], (name, result)
    assert t.wire.objects[t.head][1] == fence["written_etag"]
    result, writes = operator(
        t, "operator-reopen", "reopen", state="fenced", generation=3
    )
    assert result["status"] == "applied", result
    (reopen,) = writes
    with t.server("fresh") as fresh:
        body, (spend2, create2) = t.phase(fresh, "owner-spend", status=201, put_count=2)
        bound_spend(spend2, witness, generation=5, decision=D1)
        t.committed(create2, spend2["written_etag"], body)
        assert t.wire.release_parked_create() == 412
        assert create["completion"] == 412 and not create["applied"]
    assert reopen["applied"]


def reopened_foreign_requests(t):
    witness, spend, create, current = parked_then_reopened(t)
    # A genuine foreign workspace cannot act on the owner's pinned authority, and the
    # owner's permit is not consumed by the attempt.
    foreign = Trial(t.wire, t.binaries["stock"], t.native, "foreign", t.phases)
    foreign_head = t.wire.objects[foreign.head][1]
    result, writes = operator(
        foreign,
        "foreign-workspace-reopen",
        "reopen",
        state="fenced",
        generation=3,
        root=t.root,
    )
    assert result["status"] == "refused" and not writes, result
    assert "root" in result["reason"]
    assert t.wire.objects[foreign.head][1] == foreign_head
    assert t.wire.objects[t.head][1] == current
    with t.server("fresh") as fresh:
        # Foreign principal and request digests/keys never spend the owner's permit.
        t.unresolved(fresh, "foreign-caller", caller="other-owner")
        t.unresolved(fresh, "foreign-digest", req=(*CREATE[:2], "changed"))
        t.unresolved(fresh, "foreign-key", req=(OTHER[0], *CREATE[1:]))
        assert t.wire.objects[t.head][1] == current
        body, (spend2, create2) = t.phase(fresh, "owner-spend", status=201, put_count=2)
        bound_spend(spend2, witness, generation=5, decision=D1)
        t.committed(create2, spend2["written_etag"], body)
        assert t.wire.release_parked_create() == 412
        assert create["completion"] == 412 and not create["applied"]


def pin_binding(t):
    # The CAS identity is the provider ETag. The adapter's wrapped version token must be refused.
    _, spend, create = spent_then_parked(t)
    etag = spend["written_etag"]
    wrapped = json.dumps({"e_tag": etag, "version": None}, separators=(",", ":"))
    result, writes = operator(
        t,
        "operator-fence-wrapped-token",
        "fence",
        state="spent",
        generation=2,
        if_match=wrapped,
    )
    assert result["status"] == "refused" and not writes, result
    assert "token" in result["reason"], result
    assert t.wire.objects[t.head][1] == etag
    result, writes = operator(
        t, "operator-fence-exact-etag", "fence", state="spent", generation=2
    )
    assert result["status"] == "applied", result
    (fence,) = writes
    assert fence["applied"] and fence["if_match"] == etag
    assert t.wire.release_parked_create() == 412
    assert create["completion"] == 412 and not create["applied"]


def forge(t, state, generation, decision=None):
    # Fixture-only forged retry record on the pinned witness. The real pointer digest and create
    # binding stay, so only the lineage under test is malformed. The write moves the ETag.
    head = json.loads(t.wire.objects[t.head][0])
    retry = head["native_create_retry"]
    record = {
        "state": state,
        "pointer_sha256": retry["pointer_sha256"],
        "request": retry["request"],
        "generation": generation,
    }
    if decision is not None:
        record["decision"] = decision
    t.wire.apply(t.head, canonical({**head, "native_create_retry": record}), {})
    return t.wire.objects[t.head][1]


def forged_lineage(t):
    with t.server("initial") as initial:
        t.rejected(initial)
    with t.server("fresh") as fresh:
        # A generation-4 Ready without its decision is malformed: 503 and no PUT.
        forge(t, "ready", 4)
        t.unresolved(fresh, "malformed-ready", put_count=0)
        # A generation-5 Spent without its decision cannot be fenced or reopened.
        forge(t, "spent", 5)
        for label, action, state, generation in [
            ("malformed-spent-fence", "fence", "spent", 5),
            ("malformed-spent-reopen", "reopen", "fenced", 3),
        ]:
            result, writes = operator(
                t, label, action, state=state, generation=generation
            )
            assert result["status"] == "refused" and not writes, (label, result)
            assert "lineage" in result["reason"], (label, result)
        # A maximum generation is refused before any arithmetic or write.
        forge(t, "ready", 2**64 - 1, decision=D1)
        t.unresolved(fresh, "max-generation-ready", put_count=0)
        result, writes = operator(
            t, "max-generation-reopen", "reopen", state="fenced", generation=3
        )
        assert result["status"] == "refused" and not writes, result
        assert "lineage" in result["reason"], result


# Wrong-generation tuples that the one-reopen protocol never produces. Each is otherwise valid: the
# pinned pointer and create binding are correct, and the approval is signed for the same state.
WRONG_LINEAGE = (
    ("ready-2-undecided", "ready", 2, None, "http"),
    ("spent-1-undecided", "spent", 1, None, "operator"),
    ("ready-5-decided", "ready", 5, D1, "http"),
    ("spent-4-decided", "spent", 4, D1, "operator"),
)


def wrong_lineage_case(t, label, state, generation, decision, route):
    # Each tuple gets its own witness, workspace, and fresh replica, so no case inherits another's
    # HEAD, parked create, or PUT trace.
    case = Trial(t.wire, t.binaries["stock"], t.native, "lineage-" + label, t.phases)
    with case.server("initial") as initial:
        case.rejected(initial)
    with case.server("fresh") as fresh:
        before = forge(case, state, generation, decision)
        if route == "http":
            # Native HTTP permit acquisition must refuse the wrong generation: 503, zero PUTs.
            case.unresolved(fresh, "wrong-generation", put_count=0)
        else:
            result, writes = operator(
                case,
                "operator-wrong-generation",
                "fence",
                state=state,
                generation=generation,
            )
            assert result["status"] == "refused" and not writes, (label, result)
            assert "lineage" in result["reason"], (label, result)
        assert case.wire.objects[case.head][1] == before, label


def wrong_generation_lineage(t):
    # Every tuple runs to completion before the scenario fails, so one hosted run reports all of them.
    failures = []
    for label, state, generation, decision, route in WRONG_LINEAGE:
        try:
            wrong_lineage_case(t, label, state, generation, decision, route)
        except AssertionError as error:
            failures.append(f"{label}: {str(error)[:300]}")
    assert not failures, failures


def empty_decision_fence(t):
    # A correctly signed fence with an empty decision ID from a valid Spent(2, undecided) must be
    # refused before any PUT. The same valid Spent then accepts the nonempty fence.
    _, spend, create = spent_then_parked(t)
    before = t.wire.objects[t.head][1]
    result, writes = operator(
        t,
        "operator-fence-empty-decision",
        "fence",
        state="spent",
        generation=2,
        decision="",
    )
    assert result["status"] == "refused" and not writes, result
    assert "lineage" in result["reason"], result
    assert t.wire.objects[t.head][1] == before
    fence_result, fence_writes = operator(
        t, "operator-fence-nonempty-decision", "fence", state="spent", generation=2
    )
    assert fence_result["status"] == "applied", fence_result
    (fence,) = fence_writes
    assert fence["applied"] and fence["response"] == 200, fence
    assert fence["head"]["native_create_retry"]["decision"] == D1
    assert t.wire.release_parked_create() == 412
    assert create["completion"] == 412 and not create["applied"]


def reopened_spend_lost_unapplied(t):
    witness, spend, create, current = parked_then_reopened(t)
    with t.server("uncertain") as uncertain:
        uncertain.fault = "drop-before-spent"
        _, (attempt,) = t.unresolved(uncertain, "spend-unapplied", put_count=1)
        assert attempt["response"] == "dropped" and not attempt["applied"]
        # The unknown attempt issued no create, and the durable permit is still selected.
        assert t.wire.objects[t.head][1] == current
    with t.server("claimant") as claimant:
        body, (spend2, create2) = t.phase(
            claimant, "claimant-spend", status=201, put_count=2
        )
        bound_spend(spend2, witness, generation=5, decision=D1)
        assert spend2["if_match"] == current
        t.committed(create2, spend2["written_etag"], body)
        assert t.wire.release_parked_create() == 412
        assert create["completion"] == 412 and not create["applied"]


def receipt_controls(t):
    with t.server("writer") as writer:
        body, (activation, create) = t.phase(
            writer, "committed", status=201, put_count=2
        )
        t.committed(create, t.activated(activation), body)
    # Matching key, binding, and receipt replay the original result without a write.
    result, writes = operator(
        t, "receipt-matching-key", "fence", state="spent", generation=2
    )
    assert result["status"] == "replayed" and not writes, result
    assert result["value"]["value"]["name"] == CREATE[1]
    # Same binding fields with another idempotency key never replays the receipt.
    for label, changed in [
        ("receipt-wrong-key", {"key": receipt_key_bytes("other-key")}),
        ("receipt-digest", {"digest": "0" * 64}),
        ("receipt-principal", {"principal": "other-owner"}),
    ]:
        refused, writes = operator(
            t, label, "fence", state="spent", generation=2, **changed
        )
        assert refused["status"] == "refused" and not writes, (label, refused)
    # An unreadable selected cut fails closed before any PUT.
    head = json.loads(t.wire.objects[t.head][0])
    head["inline"] = {next(iter(head["inline"])): "!!!"}
    t.wire.apply(t.head, canonical(head), {})
    refused, writes = operator(
        t, "receipt-unreadable-cut", "fence", state="spent", generation=2
    )
    assert refused["status"] == "refused" and not writes, refused
    assert "unreadable" in refused["reason"], refused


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
        "pin-binding": pin_binding,
        "operator-refusals": operator_refusals,
        "reopened-spend-lost-ack": reopened_spend_lost_ack,
        "forged-lineage": forged_lineage,
        "wrong-generation-lineage": wrong_generation_lineage,
        "empty-decision-fence": empty_decision_fence,
        "reopened-spend-lost-unapplied": reopened_spend_lost_unapplied,
        "receipt-controls": receipt_controls,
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
