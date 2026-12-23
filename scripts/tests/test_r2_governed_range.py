"""Controls for the R2 emulation: each rewritten behaviour, and nothing else, differs from upstream."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import threading
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "storage-emulators"))

import r2_governed_range as r2  # noqa: E402

KEY = "tenant=t/tables/id/orders-0.parquet"
TARGET = "/bucket/tenant%3Dt/tables/id/orders-0.parquet"
RANGE = {"Range": "bytes=1-2", "Authorization": "synthetic-signature"}


class Upstream(BaseHTTPRequestHandler):
    """One object with an ETag that enforces If-Match, like MinIO on an unversioned bucket."""

    def reply(self, status, body=b""):
        self.send_response(status)
        self.send_header("ETag", self.server.etag)
        self.send_header("x-amz-version-id", "upstream-value-that-must-not-leak")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_PUT(self):
        self.server.body = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.etag = f'"{len(self.server.requests)}"'
        self.server.requests.append(("PUT", self.path))
        self.reply(200)

    def do_GET(self):
        self.server.requests.append((self.command, self.path))
        if self.headers.get("If-Match") not in (None, self.server.etag):
            self.reply(412)
        elif self.headers.get("Range"):
            self.reply(206, self.server.body[1:3])
        else:
            self.reply(200, self.server.body)

    do_HEAD = do_GET

    def log_message(self, *args):
        pass


class R2EmulationTest(unittest.TestCase):
    def setUp(self):
        self.upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        self.upstream.body, self.upstream.etag, self.upstream.requests = b"", '""', []
        threading.Thread(target=self.upstream.serve_forever, daemon=True).start()
        self.addCleanup(self.upstream.server_close)
        self.addCleanup(self.upstream.shutdown)
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.log = Path(temporary.name) / "requests.jsonl"

    def emulation(self, profile):
        emulation = r2.R2Emulation(self.upstream.server_address, r2.PROFILES[profile], self.log,
                                   ("user", "password"))

        def exchange(method, target=TARGET, headers=None, body=b""):
            headers = {**(headers or {}), "Content-Length": str(len(body))}
            status, response, data = emulation.exchange(method, target, headers, body)
            return status, {name.lower(): value for name, value in response}, data

        return exchange

    def test_put_returns_a_fresh_id_that_head_and_list_omit(self):
        for profile in r2.PROFILES:
            with self.subTest(profile=profile):
                exchange = self.emulation(profile)
                first, second = (exchange("PUT", body=b"same")[1][r2.VERSION_HEADER] for _ in range(2))
                self.assertNotEqual(first, second)
                self.assertNotIn(r2.VERSION_HEADER, exchange("HEAD")[1])
                self.assertNotIn(r2.VERSION_HEADER, exchange("GET", "/bucket?list-type=2&prefix=x")[1])

    def test_get_version_id_follows_the_profile_and_is_stable_per_upload(self):
        for profile, returned in (("get-omits-version", False), ("get-returns-version", True),
                                  ("range-ignores-if-match", False)):
            with self.subTest(profile=profile):
                exchange = self.emulation(profile)
                uploaded = exchange("PUT", body=b"abcd")[1][r2.VERSION_HEADER]
                full, ranged = exchange("GET")[1], exchange("GET", headers=RANGE)[1]
                expected = uploaded if returned else None
                self.assertEqual(full.get(r2.VERSION_HEADER), expected)
                self.assertEqual(ranged.get(r2.VERSION_HEADER), expected)

    def test_stale_if_match_is_enforced_or_ignored_for_ranges_only(self):
        for profile, status, data in (("get-omits-version", 412, b""), ("get-returns-version", 412, b""),
                                      ("range-ignores-if-match", 206, b"BC")):
            with self.subTest(profile=profile):
                exchange = self.emulation(profile)
                stale = exchange("PUT", body=b"abcd")[1]["etag"]
                exchange("PUT", body=b"ABCD")
                result = exchange("GET", headers={**RANGE, "If-Match": stale})
                self.assertEqual((result[0], result[2]), (status, data))
                self.assertNotEqual(result[1]["etag"], stale)
                self.assertEqual(exchange("GET", headers={"If-Match": stale})[0], 412)

    def test_version_addressed_requests_never_reach_upstream(self):
        exchange = self.emulation("get-returns-version")
        for query in ("versionId=x", "versions", "versioning"):
            self.assertEqual(exchange("GET", f"{TARGET}?{query}")[0], 501)
        self.assertEqual(self.upstream.requests, [])

    def test_request_log_has_decoded_keys_and_no_headers_or_query(self):
        exchange = self.emulation("get-omits-version")
        exchange("PUT", body=b"abcd")
        exchange("GET", headers={**RANGE, "If-Match": '"0"'})
        exchange("GET", "/bucket?list-type=2&prefix=tenant%3Dt%2F&X-Amz-Signature=hidden")
        text = self.log.read_text()
        self.assertNotIn("synthetic-signature", text)
        self.assertNotIn("hidden", text)
        self.assertEqual([json.loads(line) for line in text.splitlines()], [
            {"operation": "PUT", "key": KEY, "range": None, "if_match": False, "status": 200},
            {"operation": "GET", "key": KEY, "range": "bytes=1-2", "if_match": True, "status": 206},
            {"operation": "LIST", "key": "tenant=t/", "range": None, "if_match": False, "status": 200},
        ])

    def test_evidence_scan_rejects_secrets(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "nested" / "test.log"
            path.parent.mkdir()
            path.write_text("ordinary output")
            r2.reject_secrets(Path(tmp), ("synthetic-password",))
            for secret in ("synthetic-password", "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ4In0.sig", "X-Amz-Signature=1"):
                path.write_text(f"before {secret} after")
                with self.subTest(secret=secret), self.assertRaisesRegex(ValueError, "test.log") as found:
                    r2.reject_secrets(Path(tmp), ("synthetic-password",))
                self.assertNotIn(secret, str(found.exception))


if __name__ == "__main__":
    unittest.main()
