"""Controls for the R2 emulation: each rewritten behaviour, and nothing else, differs from upstream."""

from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import subprocess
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
            entry = emulation.attempt(method, target, headers)
            status, response, data = emulation.exchange(entry, method, target, headers, body)
            return status, {name.lower(): value for name, value in response}, data

        return exchange

    def test_emulation_child_trust_bundle_preserves_default_roots(self):
        defaults = self.hold / "default-roots.pem"
        defaults.write_bytes(b"synthetic default roots\n")
        host, port = self.upstream.server_address
        storage = {"AWS_ENDPOINT": f"http://{host}:{port}", "AWS_ACCESS_KEY_ID": "test-user",
                   "AWS_SECRET_ACCESS_KEY": "synthetic"}
        with patch("ssl.get_default_verify_paths") as paths:
            paths.return_value.cafile = str(defaults)
            with r2.emulate_r2(storage, r2.PROFILES["get-omits-version"], self.log, self.hold) as child:
                bundle = Path(child["SSL_CERT_FILE"])
                cert = bundle.with_name("public.crt")
                self.assertEqual(bundle.read_bytes(), defaults.read_bytes() + b"\n" + cert.read_bytes())
                self.assertNotIn("AWS_PROXY_CA_CERTIFICATE", child)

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
        self.assertEqual([entry["version_addressed"] for entry in r2.requests(self.log)], [True] * 3)

    def arm(self, action, key=KEY):
        (self.hold / "fault.json").write_text(json.dumps({"action": action, "key": key}))

    def test_a_cut_after_the_write_loses_only_the_response(self):
        exchange = self.emulation("get-omits-version")
        self.arm("cut-after")
        with self.assertRaises(ConnectionAbortedError):
            exchange("PUT", body=b"abcd")
        self.assertEqual(self.upstream.body, b"abcd")
        self.assertEqual(r2.requests(self.log)[-1]["status"], 200)
        # Nothing reaches the bucket until the case restores storage.
        with self.assertRaises(ConnectionAbortedError):
            exchange("PUT", body=b"late")
        self.assertEqual(len(self.upstream.requests), 1)
        self.assertIsNone(r2.requests(self.log)[-1]["status"])
        (self.hold / "cut").unlink()
        self.assertEqual(exchange("GET")[2], b"abcd")

    def test_a_cut_before_the_write_loses_the_write(self):
        exchange = self.emulation("get-omits-version")
        self.arm("cut-before")
        with self.assertRaises(ConnectionAbortedError):
            exchange("PUT", body=b"abcd")
        self.assertEqual(self.upstream.requests, [])
        (self.hold / "cut").unlink()
        self.assertEqual(exchange("PUT", body=b"next")[0], 200)

    def test_a_fault_applies_once_and_only_to_a_put_of_its_key(self):
        exchange = self.emulation("get-omits-version")
        self.arm("cut-before", "another/key")
        self.assertEqual(exchange("PUT", body=b"abcd")[0], 200)
        self.arm("cut-before")
        self.assertEqual(exchange("GET")[0], 200)
        with self.assertRaises(ConnectionAbortedError):
            exchange("PUT", body=b"lost")
        (self.hold / "cut").unlink()
        self.assertEqual(exchange("PUT", body=b"kept")[0], 200)

    def test_a_parked_put_lets_another_write_land_first(self):
        exchange = self.emulation("get-omits-version")
        self.arm("park")
        writes = []
        parked = threading.Thread(target=lambda: writes.append(exchange("PUT", body=b"parked")[0]))
        parked.start()
        while not (self.hold / "fault-taken").exists():
            self.assertTrue(parked.is_alive())
        exchange("PUT", body=b"winner")
        self.assertEqual((self.upstream.body, writes), (b"winner", []))
        (self.hold / "release").touch()
        parked.join(timeout=5)
        self.assertEqual((self.upstream.body, writes), (b"parked", [200]))

    def test_a_park_that_expires_never_reaches_the_bucket_and_names_its_key(self):
        exchange = self.emulation("get-omits-version")
        self.arm("park")
        with patch.object(r2, "PARK_SECONDS", 0.05), self.assertRaises(TimeoutError):
            exchange("PUT", body=b"parked")
        self.assertEqual(self.upstream.requests, [])
        self.assertEqual((self.hold / "park-expired").read_text(), KEY)

    def test_a_request_that_gets_no_response_is_still_logged(self):
        exchange = self.emulation("get-omits-version")
        exchange("PUT", body=b"abcd")
        self.upstream.shutdown()
        self.upstream.server_close()
        with self.assertRaises(OSError):
            exchange("GET", headers=RANGE)
        last = r2.requests(self.log)[-1]
        self.assertEqual((last["operation"], last["key"], last["status"]), ("GET", KEY, None))

    def test_a_request_is_logged_before_it_is_forwarded(self):
        exchange = self.emulation("get-omits-version")
        logged = []
        with patch.object(r2.R2Emulation, "forward", lambda *_: logged.extend(r2.requests(self.log)) or (200, [], b"")):
            exchange("HEAD")
        self.assertEqual([(entry["key"], entry["status"]) for entry in logged], [(KEY, None)])
        self.assertEqual([entry["status"] for entry in r2.requests(self.log)], [200])

    def test_request_log_has_decoded_keys_and_no_headers_or_query(self):
        exchange = self.emulation("get-omits-version")
        exchange("PUT", body=b"abcd")
        exchange("GET", headers={**RANGE, "If-Match": '"0"'})
        exchange("GET", "/bucket?list-type=2&prefix=tenant%3Dt%2F&X-Amz-Signature=hidden")
        text = self.log.read_text()
        self.assertNotIn("synthetic-signature", text)
        self.assertNotIn("hidden", text)
        self.assertEqual([r2.pick(entry, r2.REQUEST_FIELDS) for entry in r2.requests(self.log)], [
            {"bucket": "bucket", "version_addressed": False, "etag": '"0"', **entry} for entry in (
                {"operation": "PUT", "key": KEY, "range": None, "if_match": None, "status": 200},
                {"operation": "GET", "key": KEY, "range": "bytes=1-2", "if_match": '"0"', "status": 206},
                {"operation": "LIST", "key": "tenant=t/", "range": None, "if_match": None, "status": 200})
        ])


PROBE = ("approved/managed/tenant=tenant1/workspace=workspace1/managed-delta/probes/"
         "018f2a6e-0000-7000-8000-000000000001")
DATA_KEY = "approved/managed/tenant=tenant1/workspace=workspace1/tables/id/orders-0.parquet"
LIFECYCLE = r2.acceptance.R2_CATALOG_LIFECYCLE


class ForbiddenRequestTest(unittest.TestCase):
    def forbidden(self, name, operation, key, bucket=r2.acceptance.BUCKETS[1], version_addressed=False):
        return bool(r2.forbidden(name, [{"operation": operation, "bucket": bucket, "key": key,
                                         "version_addressed": version_addressed}]))

    def test_lifecycle_deletes_must_match_the_exact_list(self):
        case = LIFECYCLE[0]
        self.assertFalse(self.forbidden(case, "DELETE", PROBE))
        for key in (DATA_KEY, f"{PROBE}/x", f"x/{PROBE}", PROBE[:-1], PROBE.replace("tenant1", "tenant2"),
                    PROBE.replace("probes", "placements"), "", "tenant=tenant1/workspace=workspace1/locks/a.json"):
            with self.subTest(key=key):
                self.assertTrue(self.forbidden(case, "DELETE", key))
        self.assertTrue(self.forbidden(case, "DELETE", PROBE, bucket=r2.acceptance.BUCKETS[0]))
        self.assertTrue(self.forbidden(case, "POST", ""))
        for operation in ("GET", "HEAD", "LIST", "PUT"):
            self.assertFalse(self.forbidden(case, operation, DATA_KEY))

    def test_version_addressed_requests_are_forbidden_in_every_case(self):
        for case in NAMES:
            self.assertTrue(self.forbidden(case, "GET", DATA_KEY, version_addressed=True))

    def test_range_cases_may_delete_the_objects_they_replace(self):
        self.assertFalse(self.forbidden(r2.acceptance.R2_GOVERNED_RANGE[0], "DELETE", DATA_KEY))


NAMES = (*r2.acceptance.R2_GOVERNED_RANGE, r2.acceptance.R2_ASYMMETRIC_VERSION, *LIFECYCLE)
TOTAL = sum(len(profile.cases) for profile in r2.PROFILES.values())
CANARY_ID, CANARY = "neutral-canary-id", "neutral-canary-value"
MARKED = {
    "fixture storage credential": CANARY,
    "JSON web token": "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ4In0.sig",
    "request signature": "https://host/key?X-Amz-Signature=1",
    "private key": "-----BEGIN PRIVATE KEY-----",
}
NOISE = "\n".join([CANARY_ID, *MARKED.values()])

# Every command prints the noise to both streams, as a failing tool might.
DOCKER = f"""#!{sys.executable}
import json, os, sys
from pathlib import Path
noise = {NOISE!r}
command, fail = sys.argv[1], Path(__file__).with_name("fail").read_text()
print(noise, file=sys.stderr)
if command == "compose":
    print(json.dumps({{"services": {{"minio": {{"image": "image", "command": [], "environment": {{
        "MINIO_ROOT_USER": {CANARY_ID!r}, "MINIO_ROOT_PASSWORD": {CANARY!r}}}}}}}}}))
elif command == "port":
    print("127.0.0.1:9")
elif command == "logs":
    print(noise)
sys.exit(3 if command == fail else 0)
"""
# Stands in for the Rust test binary.
BINARY = f"""#!{sys.executable}
import json, os, sys
from pathlib import Path
names, noise = {NAMES!r}, {NOISE!r}
if "--list" in sys.argv:
    print("\\n".join(f"{{name}}: test" for name in names))
    print(f"\\n{{len(names)}} tests, 0 benchmarks")
    sys.exit()
mode = Path(__file__).with_name("mode").read_text()
if mode == "expired":
    Path(os.environ["ARCO_R2_RANGE_HOLD"], "park-expired").write_text("some/key")
name = sys.argv[sys.argv.index("--exact") + 1]
raw = Path(os.environ["ARCO_R2_RANGE_EVIDENCE"])
Path(os.environ["ARCO_R2_RANGE_STORAGE_LOG"]).write_text(json.dumps(
    {{"id": 0, "operation": "DELETE" if mode == "delete" else "GET", "bucket": "b", "key": "k",
      "version_addressed": False, "range": None, "if_match": None, "status": 200, "etag": None,
      "authorization": noise}}))
print(noise)
print("running 1 test")
if mode == "fail":
    (raw / "unexplained-requests.json").write_text(json.dumps(
        {{"evidence": [{{"operation": "LIST", "key": "tenant=other/", "note": noise}}]}}))
    print(f"thread '{{name}}' (7) panicked at crates/arco-api/tests/support/r2_governed_range.rs:12:5:")
    print(noise)
    sys.exit(101)
event = {{"action": "AUTH_ALLOW", "resource": noise if mode == "marked" else "table", "note": noise}}
if mode != "no-evidence":
    change = {{"event_id": "e", "kind": "table_dropped", "note": noise}}
    (raw / "audit.json").write_text(json.dumps({{"evidence": {{"allow": [event], "deny": [], "drop": [change]}}}}))
    (raw / "lifecycle.json").write_text(json.dumps({{"evidence": {{"table_id": "t", "note": noise}}}}))
    (raw / "governed-read.json").write_text(json.dumps(
        {{"evidence": {{"log_range_requests": 1, "read": {{"rows": [1], "preparation_ids": noise,
            "input_identity": {{"tenant": "t", "note": noise}}}}}}}}))
print(f"test {{name}} ... ok")
print("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out")
"""


class PublicationTest(unittest.TestCase):
    """Drive the real command line and read its real console and output directory."""

    SCENARIOS = {
        "success": ("pass", ""),
        "test failure": ("fail", ""),
        "setup failure": ("pass", "create"),
        "teardown failure": ("pass", "rm"),
        "discovery failure": ("pass", "compose"),
        "marked receipt": ("marked", ""),
        "forbidden delete": ("delete", ""),
        "missing evidence": ("no-evidence", ""),
        "expired park": ("expired", ""),
        "existing directory": ("pass", ""),
    }

    @classmethod
    def setUpClass(cls):
        temporary = TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.outputs = {}
        with ThreadPoolExecutor(2) as pool:
            runs = pool.map(lambda name: cls.run_driver(Path(temporary.name) / name, name), cls.SCENARIOS)
            cls.runs = dict(zip(cls.SCENARIOS, runs))

    @classmethod
    def run_driver(cls, root, scenario):
        mode, fail = cls.SCENARIOS[scenario]
        root.mkdir()
        for name, text in (("docker", DOCKER), ("case", BINARY), ("mode", mode), ("fail", fail), ("engine", "")):
            (root / name).write_text(text)
            (root / name).chmod(0o700)
        (root / "build.jsonl").write_text(json.dumps({
            "reason": "compiler-artifact", "executable": str(root / "case"),
            "target": {"name": r2.acceptance.TARGET, "kind": ["test"]}}))
        output = root / "output"
        if scenario == "existing directory":
            output.mkdir()
            (output / "test.log").write_text(NOISE)
        step_output = root / "github-output"
        step_output.touch()
        environment = {name: value for name, value in os.environ.items() if name != "GITHUB_STEP_SUMMARY"}
        result = subprocess.run(
            (sys.executable, r2.__file__, root / "build.jsonl", root / "engine", output),
            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            env={**environment, "GITHUB_OUTPUT": str(step_output), "PATH": f"{root}{os.pathsep}{os.environ['PATH']}"})
        cls.outputs[scenario] = (step_output.read_text(), output.resolve())
        return result.returncode, result.stdout, {path.name: path.read_text() for path in output.iterdir()}

    def receipts(self, scenario):
        return [json.loads(text) for name, text in self.runs[scenario][2].items() if name.endswith(".json")]

    def test_no_scenario_discloses_raw_output(self):
        for scenario, (_, console, files) in self.runs.items():
            if scenario == "existing directory":
                files = {}
            for where, text in {"console": console, **files}.items():
                with self.subTest(scenario=scenario, where=where):
                    self.assertEqual(r2.findings(text, (CANARY_ID, CANARY)), [])
            with self.subTest(scenario=scenario):
                self.assertEqual([name for name in files if not name.endswith(".json")], [])

    def test_success_publishes_one_receipt_and_one_line_per_case(self):
        code, console, files = self.runs["success"]
        self.assertEqual(code, 0, console)
        self.assertEqual(len(files), TOTAL)
        for profile, settings in r2.PROFILES.items():
            for name in settings.cases:
                self.assertIn(f"PASS profile={profile} case={name} phase=complete exit=0 storage_requests=1",
                              console)
        for record in self.receipts("success"):
            self.assertEqual((record["result"], record["exit_code"]), ("PASS", 0))
            self.assertEqual(set(record["storage_requests"][0]), set(r2.REQUEST_FIELDS))
            self.assertEqual(record["audit"]["allow"], [{"action": "AUTH_ALLOW", "resource": "table"}])
            self.assertEqual(record["audit"]["drop"], [{"event_id": "e", "kind": "table_dropped"}])
            self.assertEqual(record["lifecycle"], {"table_id": "t"})
            self.assertEqual(record["governed_read"], {
                "log_range_requests": 1, "rows": [1], "input_identity": {"tenant": "t"}})

    def test_a_failing_case_reports_its_location_and_unexplained_requests(self):
        code, console, _ = self.runs["test failure"]
        self.assertEqual(code, 1)
        self.assertIn("phase=case exit=101", console)
        self.assertIn(f"failed_test={NAMES[0]} "
                      "failed_at=crates/arco-api/tests/support/r2_governed_range.rs:12:5", console)
        self.assertIn('unexplained storage request: {"operation": "LIST", "key": "tenant=other/"}', console)
        self.assertEqual({record["result"] for record in self.receipts("test failure")}, {"FAILED"})

    def test_setup_and_teardown_failures_name_their_phase(self):
        for scenario, phase in (("setup failure", "setup"), ("teardown failure", "teardown")):
            with self.subTest(scenario=scenario):
                self.assertEqual(self.runs[scenario][0], 1)
                records = self.receipts(scenario)
                self.assertEqual(len(records), TOTAL)
                self.assertEqual({(r["result"], r["phase"]) for r in records}, {("FAILED", phase)})
        code, console, files = self.runs["discovery failure"]
        self.assertEqual((code, files), (1, {}))
        self.assertEqual(console, "FAILED before the first case: CalledProcessError\n")

    def test_a_delete_outside_the_list_fails_a_lifecycle_case_that_passed(self):
        code, console, _ = self.runs["forbidden delete"]
        self.assertEqual(code, 1)
        self.assertIn('forbidden storage request: {"operation": "DELETE", "bucket": "b", "key": "k", '
                      '"version_addressed": false}', console)
        failed = {record["case"] for record in self.receipts("forbidden delete") if record["result"] == "FAILED"}
        self.assertEqual(failed, set(LIFECYCLE))

    def test_an_expired_park_fails_a_case_that_passed(self):
        code, console, _ = self.runs["expired park"]
        self.assertEqual(code, 1)
        self.assertIn("a parked PUT was not released within 25 seconds: some/key", console)
        self.assertEqual({(record["result"], record["expired_park"]) for record in self.receipts("expired park")},
                         {("FAILED", "some/key")})

    def test_a_marked_receipt_is_withheld_by_rule_name(self):
        code, console, files = self.runs["marked receipt"]
        self.assertEqual((code, files), (1, {}))
        self.assertIn(f"receipt=withheld rules={list(MARKED)}", console)

    def test_cases_that_must_leave_evidence_fail_without_it(self):
        self.assertEqual(self.runs["missing evidence"][0], 1)
        missing = {record["case"]: record["missing_evidence"] for record in self.receipts("missing evidence")
                   if record["result"] == "FAILED"}
        self.assertEqual(missing, r2.REQUIRED_EVIDENCE)

    def test_an_existing_output_directory_is_refused_and_left_alone(self):
        code, console, files = self.runs["existing directory"]
        self.assertEqual((code, console), (1, "refusing to use an existing output directory\n"))
        self.assertEqual(files, {"test.log": NOISE})

    def test_only_a_directory_this_run_created_is_offered_for_upload(self):
        for scenario, (text, directory) in self.outputs.items():
            with self.subTest(scenario=scenario):
                self.assertEqual(text, "" if scenario == "existing directory" else f"receipts={directory}\n")

    def test_the_workflow_uploads_only_json_from_that_directory(self):
        workflow = (Path(__file__).resolve().parents[2] / ".github/workflows/minio-acceptance.yml").read_text()
        job = workflow.split("\n  governed-range-r2-emulation:\n")[1]
        job = re.split(r"\n  [a-z][\w-]*:\n", job)[0]
        steps = job.split("\n      - ")
        self.assertEqual([step for step in steps if "r2_governed_range.py \\" in step and "id: proofs\n" in step],
                         [step for step in steps if "r2_governed_range.py \\" in step])
        upload, = (step for step in steps if "actions/upload-artifact@" in step)
        self.assertEqual(re.findall(r"^ +if: (.*)$", upload, re.MULTILINE),
                         ["always() && steps.proofs.outputs.receipts != ''"])
        self.assertEqual(re.findall(r"^ +path: (.*)$", upload, re.MULTILINE),
                         ["${{ steps.proofs.outputs.receipts }}/**/*.json"])

    def test_each_rule_is_reported_by_name(self):
        self.assertEqual(r2.findings("ordinary output", (CANARY_ID, CANARY)), [])
        self.assertEqual(r2.findings(CANARY_ID, (CANARY_ID, CANARY)), ["fixture storage credential"])
        for rule, marked in MARKED.items():
            with self.subTest(rule=rule):
                self.assertEqual(r2.findings(marked, (CANARY_ID, CANARY)), [rule])


if __name__ == "__main__":
    unittest.main()
