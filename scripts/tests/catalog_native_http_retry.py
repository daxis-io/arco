#!/usr/bin/env python3
"""Exercise native catalog retry over loopback HTTP and the real S3 adapter."""

import argparse
import base64
import hashlib
import hmac
import json
import os
import select
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
from http.client import HTTPConnection, RemoteDisconnected
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from catalog_inline_successor import HEAD, check_exact, intent, no_put
from catalog_mixed_version_create import CREATE, OTHER, SEED, Trial, ticket, write_json
from moraine_one_put_loopback import TENANT, Actor, Fixture, error

PATH = "/api/v1/catalogs"
CALLER = "catalog-owner"
UNKNOWN = "CATALOG_AUTHORITY_UNKNOWN_OUTCOME"
SUCCESSOR = ("01941234-5678-7def-8abc-123456789a13", "next", "next description")


class Wire(Fixture):
    def dispatch(self, actor, row, body):
        fault = getattr(actor, "fault", None)
        if not row["path"].endswith("/" + HEAD):
            return super().dispatch(actor, row, body)
        if (
            row["method"] == "HEAD"
            and fault == "after-readback"
            and actor.rejected_create
        ):
            # First HEAD supplies the adapter's current_version. Hold the publisher's HEAD.
            actor.readbacks += 1
            if actor.readbacks == 2:
                actor.held.set()
                assert actor.release.wait(15), actor.label
        if row["method"] != "PUT":
            return super().dispatch(actor, row, body)
        image = json.loads(body)
        row["head"] = image
        if image.get("inline") and fault in {"reject", "after-readback"}:
            assert self.objects[row["path"]][1] == row["if_match"]
            assert not row["applied"] and not actor.held.is_set()
            if fault == "reject":
                actor.held.set()
            else:
                assert not actor.rejected_create
                actor.rejected_create = True
            row["error_code"] = "ConditionalRequestConflict"
            return error(409, row["error_code"])
        if image.get("inline") and fault == "park":
            assert self.pending is None and not actor.held.is_set()
            self.pending = (actor, row, body)
            actor.held.set()
            return "dropped", {}, b""
        if image.get("inline") and fault == "hold":
            assert not actor.held.is_set(), "a second retry candidate sent a PUT"
            actor.held.set()
            assert actor.release.wait(15), actor.label
        response = super().dispatch(actor, row, body)
        if fault == "drop-activation" and image.get("inline") == {}:
            assert response[0] == 200 and row["applied"]
            return "dropped", {}, b""
        return response

    def apply_parked_create(self):
        actor, row, body = self.pending
        status, _, _ = super().dispatch(actor, row, body)
        row["completion"] = status
        assert status == 200 and row["applied"]
        self.pending = None


def token(workspace, caller):
    def b64(data):
        return base64.urlsafe_b64encode(data).rstrip(b"=")

    claims = {
        "tenant": TENANT,
        "workspace": workspace,
        "sub": caller,
        "exp": int(time.time()) + 3600,
    }
    signed = (
        b64(b'{"alg":"HS256","typ":"JWT"}') + b"." + b64(json.dumps(claims).encode())
    )
    digest = hmac.digest(b"moraine-native-loopback-jwt-secret", signed, "sha256")
    return (signed + b"." + b64(digest)).decode()


def post(port, headers, body):
    connection = HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        connection.request("POST", PATH, body, headers)
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def drop_http_response(port, headers, body):
    completed = []

    class Proxy(BaseHTTPRequestHandler):
        def do_POST(self):
            assert self.path == PATH
            request = self.rfile.read(int(self.headers["Content-Length"]))
            # Drain the response from the real Axum server, then close the client socket.
            completed.append(post(port, dict(self.headers), request))
            self.close_connection = True

    with HTTPServer(("127.0.0.1", 0), Proxy) as proxy, ThreadPoolExecutor(1) as pool:
        handled = pool.submit(proxy.handle_request)
        try:
            post(proxy.server_port, headers, body)
        except RemoteDisconnected:
            pass
        else:
            raise AssertionError("client received an HTTP response")
        handled.result(timeout=15)
    (response,) = completed
    return response


def puts(rows):
    return [row for row in rows if row["method"] == "PUT"]


class NativeTrial(Trial):
    def __init__(self, wire, stock, native, name, phases):
        super().__init__(wire, {"stock": stock, "upgraded": stock}, "native-" + name)
        self.native = native
        self.phases = phases
        self.stock_head = wire.objects[self.head]

    @contextmanager
    def server(self, phase):
        with Actor(
            self.wire, self.native, self.name + "/" + phase, self.root, "serve", []
        ) as actor:
            assert select.select([actor.process.stdout], [], [], 15)[0], actor.label
            ready = actor.process.stdout.readline().strip()
            if not ready:
                raise AssertionError(actor.process.stderr.read())
            actor.port = int(ready)
            self.wire.actors[actor.label] = {"pid": actor.process.pid}
            yield actor
            assert actor.process.poll() is None and not actor.failures, actor.failures

    def send(self, server, req=CREATE, caller=CALLER, *, drop=False):
        key, name, description = req
        headers = {"Content-Type": "application/json", "Idempotency-Key": key}
        if caller is not None:
            headers["Authorization"] = "Bearer " + token(self.root, caller)
        body = json.dumps({"name": name, "description": description}).encode()
        return (drop_http_response if drop else post)(server.port, headers, body)

    def record(
        self, label, response, rows, *, status, put_count, code=None, dropped=False
    ):
        observed, body = response
        self.phases[self.name + "/" + label] = {
            "handler_status": observed,
            "client_status": "dropped" if dropped else observed,
            "put_count": len(puts(rows)),
            "storage_put_responses": [r["response"] for r in puts(rows)],
        }
        assert (observed, len(puts(rows))) == (status, put_count), (
            label,
            response,
            rows,
        )
        if not put_count:
            no_put(rows)
        if code:
            assert json.loads(body)["code"] == code, (label, body)
        return body

    def phase(
        self,
        server,
        label,
        *,
        status,
        put_count=0,
        code=None,
        req=CREATE,
        caller=CALLER,
        drop=False,
    ):
        start = len(server.rows)
        response = self.send(server, req, caller, drop=drop)
        rows = server.rows[start:]
        body = self.record(
            label,
            response,
            rows,
            status=status,
            put_count=put_count,
            code=code,
            dropped=drop,
        )
        return body, puts(rows)

    def activated(self, activation, *, ack=True):
        assert activation["path"] == self.head
        assert activation["if_match"] == self.stock_head[1]
        assert activation["if_none_match"] is None and activation["applied"]
        assert activation["response"] == (200 if ack else "dropped")
        assert activation["head"] == {
            "format_version": 9001,
            "inline": {},
            "pointer": json.loads(self.stock_head[0]),
        }
        return activation["written_etag"]

    def selected(self, label, head):
        result, rows = self.call(
            label, "inline-exact", json.dumps(ticket(head["pointer"]))
        )
        no_put(rows)
        return result

    def empty_activation(self, activation):
        data, version = self.wire.objects[self.head]
        assert json.loads(data) == activation["head"]
        assert version == activation["written_etag"]
        result = self.selected("verify-empty-activation", activation["head"])
        assert all(len(result[field]) == 1 for field in ("rows", "receipts", "intents"))
        assert result["rows"][0]["id"] == self.seed["value"]["id"]
        assert result["receipts"][0]["response"]["value"] == result["rows"][0]
        assert result["intents"][0]["id"] == intent(SEED[0])

    def committed(self, create, activation_version, body):
        assert create["path"] == self.head and create["if_match"] == activation_version
        assert create["if_none_match"] is None and create["applied"]
        head = create["head"]
        assert head["format_version"] == 9001 and len(head["inline"]) == 4
        assert json.loads(self.wire.objects[self.head][0]) == head
        _, sequence, manifest, _ = ticket(head["pointer"])
        assert sequence == 2
        result = self.selected("verify-committed", head)
        assert all(len(result[field]) == 2 for field in ("rows", "receipts", "intents"))
        response = json.loads(body)
        assert set(response) == {
            "id",
            "name",
            "description",
            "created_at",
            "updated_at",
        }
        assert (response["name"], response["description"]) == CREATE[1:]
        (row,) = [row for row in result["rows"] if row["id"] == response["id"]]
        assert (
            row["name"] == response["name"]
            and row["description"] == response["description"]
        )
        for field, api_field in [
            ("createdAt", "created_at"),
            ("updatedAt", "updated_at"),
        ]:
            assert row[field] == round(
                datetime.fromisoformat(response[api_field]).timestamp() * 1000
            )
        (receipt,) = [
            r for r in result["receipts"] if r["authorityManifestId"] == manifest
        ]
        assert receipt["version"] == 3
        assert receipt["response"] == {"kind": "catalog", "value": row}
        digest = hashlib.sha256(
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
        assert receipt["binding"] == {
            "scope": {
                "tenantId": TENANT,
                "root": {"kind": "workspace", "workspaceId": self.root},
            },
            "operationFamily": "create_catalog",
            "principalId": CALLER,
            "requestDigest": digest,
        }
        (outbox,) = [
            item for item in result["intents"] if item["id"] == intent(CREATE[0])
        ]
        envelope = outbox["payload"]
        audit = json.loads(bytes(envelope["payload"]))
        assert outbox["id"] == envelope["intentId"] == audit["operationId"]
        assert (
            receipt["operationFamily"] == audit["operationFamily"] == "create_catalog"
        )
        assert receipt["requestDigest"] == audit["requestDigest"] == digest
        assert (
            receipt["logicalSequence"]
            == envelope["sourceLogicalSequence"]
            == audit["logicalSequence"]
            == sequence
        )
        assert (
            receipt["authorityManifestId"]
            == envelope["sourceAuthorityManifestId"]
            == audit["authorityManifestId"]
            == manifest
        )
        assert audit["actor"] == CALLER
        return result


def definitive(t):
    with t.server("writer") as writer:
        writer.fault = "reject"
        _, (activation, rejected) = t.phase(
            writer, "rejected", status=409, put_count=2, code="CONFLICT"
        )
        version = t.activated(activation)
        assert rejected["if_match"] == version
        assert rejected["response"] == 409 and not rejected["applied"]
        assert len(rejected["head"]["inline"]) == 4
        readback = writer.rows[writer.rows.index(rejected) + 1 :]
        assert any(
            row["method"] == "HEAD" and row["path"] == t.head and row["etag"] == version
            for row in readback
        )
        t.empty_activation(activation)
        with t.server("replica") as replica:
            t.phase(replica, "fresh-unresolved", status=503, code=UNKNOWN)
        t.phase(writer, "unauthenticated", status=401, caller=None)
        t.phase(
            writer,
            "other-payload",
            status=503,
            code=UNKNOWN,
            req=(*CREATE[:2], "changed"),
        )
        t.phase(writer, "other-caller", status=503, code=UNKNOWN, caller="other-owner")
        t.phase(
            writer, "other-key", status=503, code=UNKNOWN, req=(OTHER[0], *CREATE[1:])
        )

        writer.fault = "hold"
        writer.held.clear()
        start = len(writer.rows)
        with ThreadPoolExecutor(1) as pool:
            winner = pool.submit(t.send, writer)
            try:
                if not writer.held.wait(5):
                    response = winner.result(timeout=15)
                    t.record(
                        "matching",
                        response,
                        writer.rows[start:],
                        status=201,
                        put_count=1,
                    )
                    raise AssertionError(
                        "matching retry did not reach the storage hold"
                    )
                t.phase(writer, "concurrent-matching", status=503, code=UNKNOWN)
                assert len(puts(writer.rows[start:])) == 1
            finally:
                writer.release.set()
            response = winner.result(timeout=15)
        body = t.record(
            "matching", response, writer.rows[start:], status=201, put_count=1
        )
        (create,) = puts(writer.rows[start:])
        assert create["response"] == 200
        assert t.phase(writer, "replay", status=201)[0] == body
        t.phase(
            writer,
            "other-caller-after-commit",
            status=412,
            code="PRECONDITION_FAILED",
            caller="other-owner",
        )
        t.phase(
            writer,
            "other-payload-after-commit",
            status=412,
            code="PRECONDITION_FAILED",
            req=(*CREATE[:2], "changed"),
        )
    t.committed(create, version, body)


def publish_competitor(t, command, request, previous_version, put_count):
    ack, rows = t.call(command, command, *request)
    attempts = puts(rows)
    assert len(attempts) == put_count
    winner = attempts[-1]
    assert winner["path"] == t.head and winner["if_match"] == previous_version
    assert winner["response"] == 200 and winner["applied"]
    assert winner["head"]["format_version"] == 9001
    assert ack["revision"] == ticket(winner["head"]["pointer"])
    return ack, winner


def verify_competitor(t, selected, expected):
    assert t.wire.objects[t.head][1] == selected["written_etag"]
    assert json.loads(t.wire.objects[t.head][0]) == selected["head"]
    check_exact(
        t.selected("verify-competitor", selected["head"]), [*t.previous, *expected]
    )


def changed_before_retry(t):
    with t.server("writer") as writer:
        writer.fault = "reject"
        _, (activation, rejected) = t.phase(
            writer, "rejected", status=409, put_count=2, code="CONFLICT"
        )
        version = t.activated(activation)
        assert rejected["response"] == 409 and not rejected["applied"]
        assert rejected["if_match"] == version
        # The adapter HEAD and a successful fresh pin admit the permit.
        assert rejection_reads(writer, rejected) == [
            ("HEAD", version),
            ("HEAD", version),
            ("GET", version),
            ("HEAD", version),
        ]
        t.empty_activation(activation)

        first, inline = publish_competitor(t, "inline-first", OTHER, version, 1)
        second, winner = publish_competitor(
            t, "inline-canonical", SUCCESSOR, inline["written_etag"], 9
        )
        # The canonical successor has an empty inline payload and a new HEAD version.
        assert winner["head"]["inline"] == {} and winner["written_etag"] != version
        writer.fault = None
        t.phase(writer, "retry-changed-version", status=503, code=UNKNOWN)
    verify_competitor(t, winner, [(OTHER, first), (SUCCESSOR, second)])


def rejection_reads(writer, rejected):
    return [
        (row["method"], row["etag"])
        for row in writer.rows[writer.rows.index(rejected) + 1 :]
        if row["path"] == rejected["path"]
    ]


def rejection_race(t, after_readback):
    with t.server("writer") as writer, ThreadPoolExecutor(1) as pool:
        writer.fault = "after-readback" if after_readback else "hold"
        writer.rejected_create = False
        writer.readbacks = 0
        original = pool.submit(t.send, writer)
        try:
            assert writer.held.wait(5), (
                "writer never reached the competing publication boundary"
            )
            activation, rejected = puts(writer.rows)
            version = t.activated(activation)
            assert rejected["if_match"] == version
            ack, winner = publish_competitor(t, "inline-first", OTHER, version, 1)
        finally:
            writer.release.set()
        t.record(
            "rejected",
            original.result(timeout=15),
            writer.rows,
            status=409,
            put_count=2,
            code="CONFLICT",
        )
        assert rejected["response"] == (409 if after_readback else 412)
        assert not rejected["applied"]
        current = winner["written_etag"]
        if after_readback:
            assert rejection_reads(writer, rejected) == [
                ("HEAD", version),
                ("HEAD", current),
                ("GET", current),
                ("HEAD", current),
            ]
        else:
            assert rejection_reads(writer, rejected) == [("HEAD", current)]
        writer.fault = None
        t.phase(writer, "retry-after-competitor", status=503, code=UNKNOWN)
    verify_competitor(t, winner, [(OTHER, ack)])


def exhausted(t):
    with t.server("writer") as writer:
        writer.fault = "reject"
        _, (activation, _) = t.phase(
            writer, "first-rejection", status=409, put_count=2, code="CONFLICT"
        )
        version = t.activated(activation)
        writer.held.clear()
        _, (second,) = t.phase(
            writer, "second-rejection", status=409, put_count=1, code="CONFLICT"
        )
        assert second["if_match"] == version
        assert second["response"] == 409 and not second["applied"]
        t.phase(writer, "spent", status=503, code=UNKNOWN)
        t.empty_activation(activation)
    with t.server("fresh") as fresh:
        t.phase(fresh, "fresh-unresolved", status=503, code=UNKNOWN)


def parked(t):
    with t.server("writer") as writer:
        writer.fault = "park"
        _, (activation, create) = t.phase(
            writer, "unknown", status=503, put_count=2, code=UNKNOWN
        )
        version = t.activated(activation)
        assert create["if_match"] == version
        assert create["response"] == "dropped" and not create["applied"]
        t.phase(writer, "still-pending", status=503, code=UNKNOWN)
        t.empty_activation(activation)
        t.wire.apply_parked_create()
        body, _ = t.phase(writer, "replay", status=201)
    t.committed(create, version, body)


def unacknowledged_activation(t):
    with t.server("writer") as writer:
        writer.fault = "drop-activation"
        _, (activation,) = t.phase(
            writer, "unknown", status=503, put_count=1, code=UNKNOWN
        )
        t.activated(activation, ack=False)
        t.phase(writer, "retry", status=503, code=UNKNOWN)
        t.empty_activation(activation)


def http_loss(t):
    with t.server("writer") as writer:
        lost, (activation, create) = t.phase(
            writer, "dropped", status=201, put_count=2, drop=True
        )
        version = t.activated(activation)
        assert create["response"] == 200
        before = t.committed(create, version, lost)
    with t.server("fresh") as fresh:
        assert fresh.process.pid != writer.process.pid
        replay, _ = t.phase(fresh, "replay", status=201)
        assert replay == lost
    after = t.selected("verify-after-replay", create["head"])
    assert {key: after[key] for key in ("rows", "receipts", "intents")} == {
        key: before[key] for key in ("rows", "receipts", "intents")
    }


def main():
    if not __debug__:
        raise SystemExit("qualification requires assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stock", type=lambda p: Path(p).resolve(strict=True))
    parser.add_argument("native", type=lambda p: Path(p).resolve(strict=True))
    parser.add_argument("output", type=Path)
    scenarios = {
        "parked": parked,
        "activation": unacknowledged_activation,
        "http": http_loss,
        "definitive": definitive,
        "exhausted": exhausted,
        "changed-before-retry": changed_before_retry,
        "stale-if-match": lambda trial: rejection_race(trial, after_readback=False),
        "changed-after-readback": lambda trial: rejection_race(
            trial, after_readback=True
        ),
    }
    parser.add_argument("--case", choices=scenarios)
    args = parser.parse_args()
    os.umask(0o077)
    args.output.mkdir()
    wire = Wire()
    phases = {}
    try:
        for name, scenario in scenarios.items():
            if args.case is None or args.case == name:
                scenario(NativeTrial(wire, args.stock, args.native, name, phases))
    finally:
        write_json(args.output / "trace.json", wire.trace)
        write_json(args.output / "actors.json", wire.actors)
        write_json(args.output / "phases.json", phases)
    print(json.dumps(phases, indent=2))


if __name__ == "__main__":
    main()
