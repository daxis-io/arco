#!/usr/bin/env python3
"""Opt-in actual-process checks for the one-PUT S3 experiment."""

import argparse
import hashlib
import json
import subprocess
import threading
from collections import Counter
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

BUCKET = "moraine-loopback"
TENANT = "moraine"
OBJECT = "experiments/moraine-one-put.json"
ORIGINAL = ("original-key", "example", "original")
SEED = ("seed-key", "seed", "seed")
EDIT = ("edit-key", "example", "changed")


def exercise(fixture, run):
    def phase(label, workspace, command, *args, status, requests):
        result, rows = run(label, workspace, command, *args)
        assert result["status"] == status, (label, result)
        assert [(r["method"], r["response"]) for r in rows] == requests, (label, rows)
        return result.get("value"), rows

    pin = [("HEAD", 200), ("GET", 206), ("HEAD", 200)]
    publish = pin + [("PUT", 200)]
    lost_reply = pin + [("PUT", "dropped")]

    def bootstrap(workspace):
        _, rows = phase(
            f"{workspace}-bootstrap",
            workspace,
            "bootstrap",
            status="applied",
            requests=[("PUT", 200)],
        )
        assert rows[0]["if_none_match"] == "*" and rows[0]["applied"]
        assert rows[0]["if_match"] is None

    def check_applied(rows):
        assert sum(r["applied"] for r in rows) == 1, rows
        assert rows[-1]["path"].endswith(f"/{OBJECT}")
        assert rows[-1]["if_match"] == rows[0]["etag"] == rows[2]["etag"], rows

    def assert_mutation(image, request, result, action="create"):
        key, name, description = request
        digest = hashlib.sha256(
            json.dumps([action, name, description], separators=(",", ":")).encode()
        ).hexdigest()
        assert image["receipts"][key] == {"digest": digest, "result": result}
        assert image["outbox"][key] == {"action": action, "catalog_id": result["id"]}
        assert result["name"] == name and result["description"] == description

    bootstrap("one")
    _, rows = phase(
        "one-seed", "one", "create", *SEED, status="applied", requests=publish
    )
    check_applied(rows)
    normal, rows = phase(
        "one-matched-create",
        "one",
        "create",
        *ORIGINAL,
        status="applied",
        requests=publish,
    )
    check_applied(rows)
    image = fixture.image("one")
    assert image["sequence"] == 2 and set(image["catalogs"]) == {"example", "seed"}
    assert_mutation(image, ORIGINAL, normal)

    bootstrap("lost")
    _, rows = phase(
        "lost-applied-attempt",
        "lost",
        "create",
        *ORIGINAL,
        status="unresolved",
        requests=lost_reply,
    )
    check_applied(rows)
    image = fixture.image("lost")
    original = image["catalogs"]["example"]
    assert image["sequence"] == 1
    assert list(image["catalogs"]) == ["example"]
    assert list(image["receipts"]) == list(image["outbox"]) == [ORIGINAL[0]]
    assert_mutation(image, ORIGINAL, original)
    replay, _ = phase(
        "lost-fresh-replay",
        "lost",
        "recover-create",
        *ORIGINAL,
        status="replayed",
        requests=pin,
    )
    assert replay == original
    phase(
        "lost-unavailable-readback",
        "lost",
        "recover-create",
        *ORIGINAL,
        status="unresolved",
        requests=[("HEAD", 200), ("GET", 503), ("GET", 403), ("HEAD", 200)],
    )

    phase(
        "lost-byte-refusal",
        "lost",
        "create",
        "too-big",
        "large",
        "x" * 4096,
        status="byte-cap",
        requests=pin,
    )
    assert fixture.image("lost") == image
    changed, rows = phase(
        "lost-later-edit", "lost", "edit", *EDIT, status="applied", requests=publish
    )
    check_applied(rows)
    assert changed == {**original, "description": "changed"}
    image = fixture.image("lost")
    assert image["sequence"] == 2 and image["catalogs"] == {"example": changed}
    assert (
        list(image["receipts"]) == list(image["outbox"]) == ["edit-key", "original-key"]
    )
    assert image["outbox"]["edit-key"] == {
        "action": "edit",
        "catalog_id": original["id"],
    }
    assert_mutation(image, ORIGINAL, original)
    phase(
        "lost-count-refusal", "lost", "create", *SEED, status="count-cap", requests=pin
    )
    assert fixture.image("lost") == image
    replay, _ = phase(
        "lost-replay-after-edit",
        "lost",
        "recover-create",
        *ORIGINAL,
        status="replayed",
        requests=pin,
    )
    assert replay == original != changed
    phase(
        "lost-different-digest",
        "lost",
        "recover-create",
        ORIGINAL[0],
        ORIGINAL[1],
        "changed",
        status="key-reuse",
        requests=pin,
    )

    bootstrap("pending")
    _, rows = phase(
        "pending-original-attempt",
        "pending",
        "create",
        *ORIGINAL,
        status="unresolved",
        requests=lost_reply,
    )
    assert (
        not any(r["applied"] for r in rows)
        and fixture.image("pending")["sequence"] == 0
    )
    phase(
        "pending-absent-receipt",
        "pending",
        "recover-create",
        *ORIGINAL,
        status="unresolved",
        requests=pin,
    )
    assert fixture.image("pending")["sequence"] == 0
    fixture.release_pending()
    check_applied(rows)
    replay, _ = phase(
        "pending-replay-after-application",
        "pending",
        "recover-create",
        *ORIGINAL,
        status="replayed",
        requests=pin,
    )
    image = fixture.image("pending")
    assert image["sequence"] == 1 and image["catalogs"] == {"example": replay}
    assert list(image["receipts"]) == list(image["outbox"]) == [ORIGINAL[0]]
    assert_mutation(image, ORIGINAL, replay)

    bootstrap("race")
    # Hold a real request across a competing successful publication.
    with run.concurrent("race-loser", "race", "create", *ORIGINAL) as loser:
        winner, rows = phase(
            "race-winner", "race", "create", *SEED, status="applied", requests=publish
        )
        check_applied(rows)
    result, rows = loser.outcome
    assert result["status"] == "conflict"
    assert [(r["method"], r["response"]) for r in rows] == pin + [
        ("PUT", 412),
        ("HEAD", 200),
    ]
    assert rows[3]["if_match"] == rows[0]["etag"] != rows[4]["etag"]
    assert not any(r["applied"] for r in rows)
    assert fixture.image("race")["catalogs"] == {"seed": winner}
    with run.concurrent(
        "race-torn-observation", "race", "recover-create", *SEED
    ) as torn:
        _, rows = phase(
            "race-observation-writer",
            "race",
            "create",
            *ORIGINAL,
            status="applied",
            requests=publish,
        )
        check_applied(rows)
    result, rows = torn.outcome
    assert result["status"] == "unresolved"
    assert [(r["method"], r["response"]) for r in rows] == pin and rows[0][
        "etag"
    ] != rows[2]["etag"]

    bootstrap("equal-size")
    # Shorten the visible description enough to offset the new receipt and intent.
    padded = (*ORIGINAL[:2], "d" * 239)
    empty_edit = (*EDIT[:2], "")
    original, rows = phase(
        "equal-size-seed",
        "equal-size",
        "create",
        *padded,
        status="applied",
        requests=publish,
    )
    check_applied(rows)
    old_bytes, old_etag = fixture.snapshot("equal-size")
    with run.concurrent(
        "equal-size-torn-create", "equal-size", "create", *SEED
    ) as torn:
        changed, rows = phase(
            "equal-size-winning-edit",
            "equal-size",
            "edit",
            *empty_edit,
            status="applied",
            requests=publish,
        )
        check_applied(rows)
        winning_bytes, winning_etag = fixture.snapshot("equal-size")

    result, rows = torn.outcome
    first, read, last = rows[:3]
    assert first["etag"] == read["etag"] == old_etag != winning_etag == last["etag"]
    assert old_bytes != winning_bytes
    assert first["content_length"] == read["response_bytes"] == last["content_length"]
    assert first["content_length"] == len(old_bytes) == len(winning_bytes)
    observed = [(r["method"], r["response"]) for r in rows]
    assert result["status"] == "unresolved" and observed == pin, (
        "equal-size torn create must stop before PUT",
        result,
        observed,
    )
    assert fixture.snapshot("equal-size") == (winning_bytes, winning_etag)
    image = json.loads(winning_bytes)
    assert changed == {**original, "description": ""}
    assert image["sequence"] == 2 and image["catalogs"] == {"example": changed}
    assert set(image["receipts"]) == set(image["outbox"]) == {padded[0], empty_edit[0]}
    assert_mutation(image, padded, original)
    assert_mutation(image, empty_edit, changed, "edit")

    seed, _ = run("stock-cold-seed", "stock", "stock-create", *SEED)
    result, rows = run("stock-matched-create", "stock", "stock-create", *ORIGINAL)
    stock = [r for r in rows if r["method"] == "PUT"]
    assert seed["status"] == result["status"] == "returned"
    assert result["value"]["name"] == normal["name"]
    assert result["value"]["description"] == normal["description"]
    assert len(stock) == 5 and all(r["applied"] and r["response"] == 200 for r in stock)
    families = {r["path"].split("/domains/catalog/")[1].split("/")[0] for r in stock}
    assert families == {"transactions", "segments", "indexes", "manifests", "head"}
    assert (
        sum(
            r["path"].endswith("/head/current.json") and bool(r["if_match"])
            for r in stock
        )
        == 1
    )
    assert all(
        r["if_none_match"] == "*"
        for r in stock
        if not r["path"].endswith("/head/current.json")
    )
    stock_replay, rows = run("stock-replay", "stock", "stock-create", *ORIGINAL)
    assert stock_replay["status"] == "returned"
    assert stock_replay["value"] == result["value"] and not any(
        r["method"] == "PUT" for r in rows
    )
    verified, _ = run("stock-verify-outbox", "stock", "stock-outbox")
    assert verified == {"status": "inspected", "value": 2}


class Fixture:
    def __init__(self):
        self.lock = threading.Lock()
        self.objects = {}
        self.pending = None
        self.trace = []
        self.actors = {}

    def snapshot(self, workspace):
        with self.lock:
            return self.objects[f"tenant={TENANT}/workspace={workspace}/{OBJECT}"]

    def image(self, workspace):
        return json.loads(self.snapshot(workspace)[0])

    def apply(self, key, body, row):
        etag = '"' + hashlib.sha256(body).hexdigest() + '"'
        self.objects[key] = (body, etag)
        row["applied"] = True
        row["written_etag"] = etag
        return etag

    def release_pending(self):
        with self.lock:
            key, body, row = self.pending
            assert self.objects[key][1] == row["if_match"]
            self.apply(key, body, row)
            row["applied_after"] = "pending-absent-receipt"
            self.pending = None

    def dispatch(self, actor, row, body):
        key, method = row["path"], row["method"]
        with self.lock:
            previous = self.objects.get(key)
            if previous:
                row["etag"] = previous[1]

        if (actor.label == "race-loser" and method == "PUT") or (
            actor.label in {"race-torn-observation", "equal-size-torn-create"}
            and method == "GET"
        ):
            actor.held.set()
            assert actor.release.wait(15), actor.label

        with self.lock:
            if method == "PUT":
                # Recheck at application, not arrival, after a racing request.
                current = self.objects.get(key)
                if row["if_none_match"] == "*" and not row["if_match"]:
                    matched = current is None
                else:
                    assert row["if_match"] and row["if_none_match"] is None, row
                    matched = current is not None and current[1] == row["if_match"]
                if not matched:
                    return error(412, "PreconditionFailed")
                if actor.label == "pending-original-attempt":
                    assert self.pending is None
                    self.pending = key, body, row
                    return "dropped", {}, b""
                etag = self.apply(key, body, row)
                if actor.label == "lost-applied-attempt":
                    return "dropped", {}, b""
                return 200, {"ETag": etag}, b""

            assert method in {"HEAD", "GET"}, row
            if actor.label == "lost-unavailable-readback" and method == "GET":
                count = sum(r["method"] == "GET" for r in actor.rows)
                return (
                    error(503, "ServiceUnavailable")
                    if count == 1
                    else error(403, "AccessDenied")
                )
            if previous is None:
                return error(404, "NoSuchKey")
            data, etag = previous
            metadata = {"ETag": etag, "Last-Modified": "Thu, 10 Sep 2026 00:00:00 GMT"}
            if row["if_match"] and row["if_match"] != etag:
                return error(412, "PreconditionFailed")
            if row["range"]:
                start, end = row["range"].removeprefix("bytes=").split("-")
                start, end = (
                    int(start),
                    min(int(end) if end else len(data) - 1, len(data) - 1),
                )
                assert 0 <= start <= end < len(data), row
                metadata["Content-Range"] = f"bytes {start}-{end}/{len(data)}"
                return 206, metadata, data[start : end + 1]
            return 200, metadata, data


def error(status, code):
    return (
        status,
        {"Content-Type": "application/xml"},
        f"<Error><Code>{code}</Code></Error>".encode(),
    )


class Actor:
    def __init__(
        self, fixture, executable, label, workspace, command, args, *, prefix=""
    ):
        self.fixture, self.label, self.workspace = fixture, label, workspace
        self.rows = []
        self.held, self.release = threading.Event(), threading.Event()
        self.failures = []
        actor = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def dispatch(self):
                try:
                    size = int(self.headers.get("Content-Length", "0"))
                    assert 0 <= size <= 8 * 1024**2
                    request = self.rfile.read(size)
                    assert len(request) == size
                    parsed = urlsplit(self.path)
                    key = unquote(parsed.path).removeprefix(f"/{BUCKET}/")
                    row = {
                        "phase": label,
                        "method": self.command,
                        "path": key,
                        "bytes": size,
                        "if_match": self.headers.get("If-Match"),
                        "if_none_match": self.headers.get("If-None-Match"),
                        "range": self.headers.get("Range"),
                        "response": None,
                        "applied": False,
                    }
                    with fixture.lock:
                        actor.rows.append(row)
                        fixture.trace.append(row)
                    if hasattr(fixture, "forward"):
                        status, headers, data = fixture.forward(
                            actor, row, request, self.path, self.headers
                        )
                    elif parsed.query and hasattr(fixture, "list_objects"):
                        assert (
                            self.command == "GET"
                            and parsed.path.rstrip("/") == f"/{BUCKET}"
                        )
                        row["query"] = parsed.query
                        status, headers, data = fixture.list_objects(actor, row)
                    else:
                        assert not parsed.query and key.startswith(
                            f"{prefix}tenant={TENANT}/workspace={workspace}/"
                        ), row
                        status, headers, data = fixture.dispatch(actor, row, request)
                    with fixture.lock:
                        row["response"] = status
                        if status != "dropped":
                            row["content_length"] = int(headers.get("Content-Length", len(data)))
                        if prefix:
                            row["response_etag"] = headers.get("ETag")
                            row["response_version"] = headers.get("x-amz-version-id")
                        row["response_bytes"] = (
                            len(data) if self.command != "HEAD" else 0
                        )
                    if status == "dropped":
                        self.close_connection = True
                        return
                    self.send_response(status)
                    if "Content-Length" not in headers:
                        self.send_header("Content-Length", str(len(data)))
                    for key, value in headers.items():
                        self.send_header(key, value)
                    self.end_headers()
                    if self.command != "HEAD":
                        self.wfile.write(data)
                except Exception as exc:
                    actor.failures.append(repr(exc))
                    raise

            do_HEAD = do_GET = do_PUT = do_DELETE = do_POST = do_PATCH = do_OPTIONS = (
                dispatch
            )

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.02}
        )
        self.argv = [str(executable), command, workspace, *args]
        self.env = {
            "AWS_ENDPOINT": f"http://127.0.0.1:{self.server.server_port}",
            "AWS_ACCESS_KEY_ID": "moraine-test",
            "AWS_SECRET_ACCESS_KEY": "moraine-test",
            "AWS_ALLOW_HTTP": "true",
            "AWS_REGION": "us-east-1",
            "AWS_EC2_METADATA_DISABLED": "true",
        }

        if hasattr(fixture, "now"):
            self.env["ARCO_FIXTURE_NOW_SECONDS"] = str(fixture.now)

    def __enter__(self):
        self.thread.start()
        try:
            self.process = subprocess.Popen(
                self.argv,
                env=self.env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
        except BaseException:
            self.server.shutdown()
            self.server.server_close()
            self.thread.join()
            raise
        return self

    def __exit__(self, *_):
        self.release.set()
        if self.process.poll() is None:
            self.process.kill()
            self.process.communicate(timeout=5)
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def collect(self):
        stdout, stderr = self.process.communicate(timeout=20)
        assert self.process.returncode == 0 and not self.failures, (
            self.label,
            self.process.returncode,
            stderr,
            self.failures,
            self.rows,
        )
        result = json.loads(stdout)
        self.fixture.actors[self.label] = {
            "pid": self.process.pid,
            "outcome": result["status"],
        }
        return result, self.rows


class Run:
    def __init__(self, fixture, executable):
        self.fixture, self.executable = fixture, executable

    def __call__(self, label, workspace, command, *args):
        with Actor(
            self.fixture, self.executable, label, workspace, command, args
        ) as actor:
            return actor.collect()

    @contextmanager
    def concurrent(self, label, workspace, command, *args):
        with Actor(
            self.fixture, self.executable, label, workspace, command, args
        ) as actor:
            assert actor.held.wait(15), label
            try:
                yield actor
            finally:
                actor.release.set()
            actor.outcome = actor.collect()


def report(fixture):
    phases = {}
    for entry in fixture.trace:
        phases.setdefault(entry["phase"], []).append(entry)
    return {
        phase: {
            **fixture.actors[phase],
            "methods": dict(Counter(r["method"] for r in rows)),
            "responses": dict(Counter(f"{r['method']} {r['response']}" for r in rows)),
            "applied_puts": sum(r["applied"] for r in rows),
            "put_paths": [r["path"] for r in rows if r["method"] == "PUT"],
        }
        for phase, rows in phases.items()
    }


def main():
    if not __debug__:
        raise SystemExit("qualification requires Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=lambda p: Path(p).resolve(strict=True))
    parser.add_argument(
        "--trace", type=Path, help="write the raw HTTP trace to a new file"
    )
    args = parser.parse_args()
    fixture = Fixture()
    try:
        exercise(fixture, Run(fixture, args.executable))
    finally:
        if args.trace:
            with args.trace.open("x") as output:
                json.dump(fixture.trace, output, indent=2)
                output.write("\n")
    print(json.dumps(report(fixture), indent=2))


if __name__ == "__main__":
    main()
