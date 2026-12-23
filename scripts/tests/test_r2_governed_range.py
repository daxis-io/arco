"""Controls for the R2 emulation: each rewritten behaviour, and nothing else, differs from upstream."""

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "storage-emulators"))

import r2_governed_range as r2  # noqa: E402

KEY = "tenant=t/tables/id/orders-0.parquet"
TARGET = "/bucket/tenant%3Dt/tables/id/orders-0.parquet"
LISTING = (b'<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>bucket</Name><Prefix>x</Prefix>'
           b"<KeyCount>1</KeyCount><IsTruncated>false</IsTruncated><Contents><Key>x/orders-0.parquet</Key>"
           b"<ETag>&quot;0&quot;</ETag><Size>4</Size></Contents></ListBucketResult>")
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
        if "list-type=2" in self.path:
            self.reply(200, LISTING)
        elif self.headers.get("If-Match") not in (None, self.server.etag):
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
        self.hold = Path(temporary.name)
        self.log = self.hold / "requests.jsonl"

    def emulation(self, profile):
        emulation = r2.R2Emulation(self.upstream.server_address, r2.PROFILES[profile], self.log,
                                   ("user", "synthetic"), self.hold)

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
                status, headers, body = exchange("GET", "/bucket?list-type=2&prefix=x")
                self.assertEqual((status, body), (200, LISTING))
                self.assertNotIn(r2.VERSION_HEADER, headers)

    def test_get_version_id_follows_the_profile_for_each_get_kind(self):
        for profile, on_full, on_range in (("get-omits-version", False, False),
                                           ("get-returns-version", True, True),
                                           ("range-ignores-if-match", False, False),
                                           ("only-full-get-returns-version", True, False),
                                           ("only-range-get-returns-version", False, True)):
            with self.subTest(profile=profile):
                exchange = self.emulation(profile)
                uploaded = exchange("PUT", body=b"abcd")[1][r2.VERSION_HEADER]
                full, ranged = exchange("GET")[1], exchange("GET", headers=RANGE)[1]
                self.assertEqual(full.get(r2.VERSION_HEADER), uploaded if on_full else None)
                self.assertEqual(ranged.get(r2.VERSION_HEADER), uploaded if on_range else None)

    def test_a_held_range_sees_a_write_that_lands_before_release(self):
        exchange = self.emulation("get-omits-version")
        etag = exchange("PUT", body=b"abcd")[1]["etag"]
        (self.hold / "armed").touch()
        results = []
        read = threading.Thread(target=lambda: results.append(
            exchange("GET", headers={**RANGE, "If-Match": etag})))
        read.start()
        while not (self.hold / "held").exists():
            self.assertTrue(read.is_alive())
        exchange("PUT", body=b"ABCD")
        self.assertEqual(results, [])
        (self.hold / "release").touch()
        read.join(timeout=5)
        self.assertEqual(results[0][0], 412)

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
            {"operation": "PUT", "key": KEY, "range": None, "if_match": None, "status": 200, "etag": '"0"'},
            {"operation": "GET", "key": KEY, "range": "bytes=1-2", "if_match": '"0"', "status": 206, "etag": '"0"'},
            {"operation": "LIST", "key": "tenant=t/", "range": None, "if_match": None, "status": 200, "etag": '"0"'},
        ])


CANARY = "neutral-canary-value"
MARKED = {
    "fixture storage credential": CANARY,
    "JSON web token": "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ4In0.sig",
    "request signature": "https://host/key?X-Amz-Signature=1",
    "private key": "-----BEGIN PRIVATE KEY-----",
}


class EvidenceTest(unittest.TestCase):
    """The published directory and the job log get scanned files only, pass or fail."""

    def run_case(self, output, *, exit_code=0, container_log="ready"):
        """Drive run_case with a stand-in executable. Return the published files and the error."""
        name = "r2_governed_range::case"
        passed = (f"running 1 test\ntest {name} ... ok\ntest result: ok. 1 passed; 0 failed; "
                  "0 ignored; 0 measured; 0 filtered out")
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        directory = root / "published"
        executable = root / "case.py"
        executable.write_text(
            f"import os, sys\nopen(os.environ['ARCO_R2_RANGE_STORAGE_LOG'], 'w').write('{{}}')\n"
            f"print({passed!r})\nprint({output!r})\nsys.exit({exit_code})\n")
        real_run = r2.subprocess.run

        @contextmanager
        def minio(_service, raw):
            self.assertNotEqual(raw, directory)
            try:
                yield {}
            finally:
                # The real fixture writes this during teardown.
                (raw / "minio.log").write_text(container_log)

        @contextmanager
        def emulate(_s3, _profile, _log, _hold):
            yield {}

        def run(command, **kwargs):
            return real_run([sys.executable, *map(str, command)], **kwargs)

        error = None
        with patch.object(r2.acceptance, "minio", minio), patch.object(r2, "emulate_r2", emulate), \
                patch.object(r2.subprocess, "run", run):
            try:
                r2.run_case(executable, root / "engine", name, "get-omits-version", directory,
                            {"environment": {"MINIO_ROOT_PASSWORD": CANARY}})
            except ValueError as raised:
                error = str(raised)
        return {path.name: path.read_text() for path in directory.iterdir()}, error

    def test_each_rule_reports_its_name_only(self):
        self.assertEqual(r2.findings(b"ordinary output", (CANARY,)), [])
        for rule, marked in MARKED.items():
            with self.subTest(rule=rule):
                self.assertEqual(r2.findings(f"before {marked} after".encode(), (CANARY,)), [rule])

    def test_passing_and_failing_cases_publish_clean_files(self):
        files, error = self.run_case("clean")
        self.assertIsNone(error)
        self.assertEqual(set(files), {"minio.log", "storage-requests.jsonl", "test.log"})
        files, error = self.run_case("assertion failed", exit_code=101)
        self.assertEqual(error, "case exited with status 101")
        self.assertIn("assertion failed", files["test.log"])
        self.assertIn("minio.log", files)

    def test_marked_files_are_withheld_when_the_case_passes_or_fails(self):
        for exit_code in (0, 101):
            for rule, marked in MARKED.items():
                with self.subTest(rule=rule, exit_code=exit_code):
                    files, error = self.run_case(marked, exit_code=exit_code)
                    self.assertEqual(error, f"withheld evidence files: test.log ({rule})")
                    self.assertEqual(set(files), {"minio.log", "storage-requests.jsonl"})

    def test_the_container_log_written_at_teardown_is_scanned(self):
        files, error = self.run_case("clean", container_log=f"started with {CANARY}")
        self.assertEqual(error, "withheld evidence files: minio.log (fixture storage credential)")
        self.assertNotIn("minio.log", files)

    def test_command_failures_are_described_without_their_arguments(self):
        error = r2.subprocess.CalledProcessError(1, ("docker", "create", CANARY))
        self.assertEqual(r2.failure(error), "CalledProcessError")


if __name__ == "__main__":
    unittest.main()
