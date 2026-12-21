"""Loopback backing store for testing the staging runner, including its retry counts."""

import json
import threading
import uuid
from collections import Counter, defaultdict
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit

from moraine_one_put_loopback import BUCKET, Fixture, error


@contextmanager
def rehearsal(evidence, *, gc_workspace=None, record_requests=False):
    if gc_workspace:
        from catalog_inline_retention import DiskFixture

        fixture = DiskFixture(evidence / "fixture.sqlite", delete_markers=True)
    else:
        fixture = Fixture()
    root = "local/moraine-one-put-" + uuid.uuid4().hex
    observed = Counter()
    requests = defaultdict(list)
    failures = []
    retry_once = True

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def dispatch(self):
            nonlocal retry_once
            try:
                url = urlsplit(self.path)
                key = unquote(url.path).removeprefix(f"/{BUCKET}/")
                actor = SimpleNamespace(label="rehearsal", workspace=gc_workspace)
                if url.query:
                    assert (
                        gc_workspace
                        and self.command == "GET"
                        and url.path.rstrip("/") == f"/{BUCKET}"
                    )
                else:
                    assert key.startswith(f"{root}/tenant=moraine/workspace=")
                    if gc_workspace:
                        assert key.startswith(
                            f"{root}/tenant=moraine/workspace={gc_workspace}/"
                        )
                if self.command == "DELETE":
                    assert (
                        gc_workspace
                        and key
                        == f"{root}/tenant=moraine/workspace={gc_workspace}/control/v1/domains/catalog/indexes/qualification-orphan.idx"
                    )
                    actor.argv = ["actor", "inline-collect"]
                size = int(self.headers.get("Content-Length", 0))
                assert 0 <= size <= 8 * 1024**2
                body = self.rfile.read(size)
                row = {
                    "method": self.command,
                    "applied": False,
                    "path": key,
                    "if_match": self.headers.get("If-Match"),
                    "if_none_match": self.headers.get("If-None-Match"),
                    "range": self.headers.get("Range"),
                }
                # Keep retry injection on a present-object read when cold probes use GET.
                if (
                    retry_once
                    and self.command == "GET"
                    and (url.query or fixture.objects.get(key) is not None)
                ):
                    retry_once = False
                    status, headers, data = error(503, "ServiceUnavailable")
                elif url.query:
                    row["query"] = url.query
                    status, headers, data = fixture.list_objects(actor, row, root + "/")
                else:
                    status, headers, data = fixture.dispatch(actor, row, body)
                with fixture.lock:
                    observed[self.command, status] += 1
                    if record_requests:
                        workspace, path = key.removeprefix(
                            f"{root}/tenant=moraine/workspace="
                        ).split("/", 1)
                        requests[workspace].append(
                            {
                                "method": self.command,
                                "object": path,
                                "status": status,
                                "applied": row["applied"],
                                "if_match": row["if_match"] is not None,
                                "if_none_match": row["if_none_match"],
                                "range": row["range"],
                            }
                        )
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                for key, value in headers.items():
                    self.send_header(key, value)
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(data)
            except Exception as exc:
                failures.append(repr(exc))
                raise

        do_HEAD = do_GET = do_PUT = do_DELETE = dispatch

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield SimpleNamespace(
                mode="rehearsal",
                bucket=BUCKET,
                prefix=root,
                generation=0,
                requests=requests,
                renew=lambda: None,
                admit=lambda: None,
                env={
                    "AWS_ENDPOINT": f"http://127.0.0.1:{server.server_port}",
                    "AWS_ACCESS_KEY_ID": "moraine-test",
                    "AWS_SECRET_ACCESS_KEY": "moraine-test",
                    "AWS_ALLOW_HTTP": "true",
                    "AWS_DEFAULT_REGION": "us-east-1",
                },
            )
        finally:
            server.shutdown()
            thread.join()
    assert not failures, failures
    if gc_workspace:
        [(key,)] = fixture.db.execute("SELECT key FROM markers")
        assert fixture.get(key) is None
        assert fixture.db.execute(
            "SELECT body FROM objects WHERE key=?", (key,)
        ).fetchone() == (b"disposable qualification orphan",)
    rows = [
        json.loads(line)
        for path in evidence.glob("*.jsonl")
        for line in path.read_text().splitlines()
    ]
    assert observed == Counter(
        (r["method"], r["status"]) for r in rows if "method" in r
    )
    assert observed["GET", 503] == 1 and any(r.get("retry", 0) for r in rows)
