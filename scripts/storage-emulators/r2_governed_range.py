"""Run the governed range and catalog lifecycle cases against an EMULATION of the R2 S3 API.

This is not R2. It is a loopback MinIO server behind a TLS origin that answers
for a synthetic R2 account hostname, so the S3 adapter takes its R2 branch. The
origin rewrites only what MinIO does differently from R2:

* PUT returns an opaque upload ID in x-amz-version-id. HEAD omits it. A live
  R2 campaign recorded this (docs/runbooks/provider-qualification-030.md).
* Version-addressed requests are refused. R2 has no object versioning.

Cloudflare documents If-Match and Range on GetObject. It does not say whether
a full or a ranged GetObject returns x-amz-version-id, or how If-Match combines
with Range. Each profile below fixes one possible answer. If full and ranged
GETs disagree about the header, no range can be served, and the asymmetric
profiles check that Arco then denies every range.

A lifecycle case can arm one fault for one PUT: park it while another writer
commits, or cut storage off just before or just after the write lands. The
second kind stands for a process that dies there. Until the case restores
storage, no request reaches the bucket.

Each case runs in a child process whose stdout and stderr, with those of Docker
and the test binary, go to a private temporary directory that is then deleted.
The console and the published directory get only JSON receipts, built from
named fields and scanned for credentials.
"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import hmac
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import count
import json
import os
from pathlib import Path
import re
import shlex
import ssl
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time
from urllib.parse import parse_qs, unquote, urlsplit
from uuid import uuid4

import minio_acceptance as acceptance

sys.path.insert(0, str(acceptance.RETENTION_DRIVER.parent))
from hosted_delta_reader_retention_minio import HOST, loopback_trust_bundle  # noqa: E402


VERSION_HEADER = "x-amz-version-id"
# Any of these query parameters makes a request version-addressed. R2 has no object versions.
VERSION_QUERIES = {"versionId", "versions", "versioning"}
HOP_HEADERS = {"connection", "keep-alive", "proxy-connection", "transfer-encoding"}


@dataclass(frozen=True)
class Profile:
    full_get_returns_version: bool
    range_get_returns_version: bool
    range_enforces_if_match: bool

    @property
    def cases(self):
        symmetric = self.full_get_returns_version == self.range_get_returns_version
        ranges = acceptance.R2_GOVERNED_RANGE if symmetric else (acceptance.R2_ASYMMETRIC_VERSION,)
        return (*ranges, *acceptance.R2_CATALOG_LIFECYCLE)


PROFILES = {
    "get-omits-version": Profile(False, False, True),
    "get-returns-version": Profile(True, True, True),
    "range-ignores-if-match": Profile(False, False, False),
    "only-full-get-returns-version": Profile(True, False, True),
    "only-range-get-returns-version": Profile(False, True, True),
}
HOLD_SECONDS = 10
# A parked PUT waits while whole requests run. The storage client gives up on a request after 30
# seconds, so the origin must stop first: then only this expiry can end a park early, and it fails
# the case by name.
PARK_SECONDS = 25


def hold_range(directory):
    """If a case armed the hold, park this ranged GET until the case releases it."""
    try:
        (directory / "armed").rename(directory / "held")
    except FileNotFoundError:
        return
    wait_for_release(directory, HOLD_SECONDS)


def park(directory, key):
    """Hold a PUT until the case releases it. An expired park leaves its key for the receipt."""
    try:
        wait_for_release(directory, PARK_SECONDS)
    except TimeoutError:
        (directory / "park-expired").write_text(key)
        raise


def wait_for_release(directory, seconds):
    deadline = time.monotonic() + seconds
    while not (directory / "release").exists():
        if time.monotonic() > deadline:
            raise TimeoutError("the held request was never released")
        time.sleep(0.01)


FAULTS = {"park", "cut-before", "cut-after"}


def take_fault(directory, method, key):
    """Return the fault a case armed for this PUT. Each armed fault applies once."""
    armed = directory / "fault.json"
    try:
        fault = json.loads(armed.read_text())
        if method != "PUT" or key != fault["key"]:
            return None
        armed.rename(directory / "fault-taken")
    except FileNotFoundError:
        return None
    if fault["action"] not in FAULTS:
        raise ValueError("unknown fault")
    return fault["action"]


class R2Emulation:
    def __init__(self, upstream, profile, log, credentials, hold):
        self.upstream, self.profile, self.log, self.credentials = upstream, profile, log, credentials
        self.hold = hold
        self.lock, self.log_lock = threading.Lock(), threading.Lock()
        self.uploads = {}
        self.ids = count()

    def attempt(self, method, target, headers):
        """Log a request as soon as it arrives, so that a later fault cannot hide it."""
        parts = urlsplit(target)
        query = parse_qs(parts.query, keep_blank_values=True)
        lower = {name.lower(): value for name, value in headers.items()}
        listing = method == "GET" and "list-type" in query
        # Keys, ETags and outcomes only. Other headers and queries can carry signatures.
        entry = {"id": next(self.ids), "operation": "LIST" if listing else method,
                 "bucket": unquote(parts.path).split("/")[1],
                 "version_addressed": bool(query.keys() & VERSION_QUERIES),
                 "key": query.get("prefix", [""])[0] if listing else unquote(parts.path).split("/", 2)[-1],
                 "range": lower.get("range"), "if_match": lower.get("if-match"), "status": None, "etag": None}
        self.write(entry)
        return entry

    def write(self, entry):
        with self.log_lock, self.log.open("a") as stream:
            stream.write(json.dumps(entry) + "\n")

    def exchange(self, entry, method, target, headers, body):
        parts = urlsplit(target)
        query = parse_qs(parts.query, keep_blank_values=True)
        lower = {name.lower(): value for name, value in headers.items()}
        listing, key = entry["operation"] == "LIST", entry["key"]
        conditional_range = method == "GET" and "range" in lower and "if-match" in lower
        if conditional_range:
            # Before the lock, so that a write can land while the read is in flight.
            hold_range(self.hold)
        fault = take_fault(self.hold, method, key)
        if fault == "park":
            park(self.hold, key)
        # One request at a time keeps each upload ID paired with the object it names.
        cut = self.hold / "cut"
        with self.lock:
            if fault == "cut-before":
                cut.touch()
            if cut.exists():
                raise ConnectionAbortedError("storage is cut off")
            if entry["version_addressed"]:
                status, response, data = 501, [], b"<Error><Code>NotImplemented</Code></Error>"
            else:
                status, response, data = self.forward(method, target, headers, body)
                if status == 412 and conditional_range and not self.profile.range_enforces_if_match:
                    status, response, data = self.forward(
                        method, target, self.signed_range(parts.path, lower["range"]), b"")
            response = [(name, value) for name, value in response
                        if name.lower() not in HOP_HEADERS | {VERSION_HEADER}]
            if method == "PUT" and status == 200:
                self.uploads[key] = uuid4().hex
                response.append((VERSION_HEADER, self.uploads[key]))
            elif method == "GET" and not listing and (
                    status == 200 and self.profile.full_get_returns_version
                    or status == 206 and self.profile.range_get_returns_version):
                response.append((VERSION_HEADER, self.uploads[key]))
            self.write({**entry, "status": status,
                        "etag": next((value for name, value in response if name.lower() == "etag"), None)})
            if fault == "cut-after":
                cut.touch()
                raise ConnectionAbortedError("the write landed and its response is lost")
        return status, response, data

    def forward(self, method, target, headers, body):
        connection = HTTPConnection(*self.upstream, timeout=30)
        try:
            connection.putrequest(method, target, skip_host=True, skip_accept_encoding=True)
            for name, value in headers.items():
                if name.lower() not in HOP_HEADERS:
                    connection.putheader(name, value)
            connection.endheaders(body or None)
            response = connection.getresponse()
            return response.status, response.getheaders(), response.read()
        finally:
            connection.close()

    def signed_range(self, path, byte_range):
        """Sign the same range without If-Match, which the client's signature covers."""
        user, password = self.credentials
        now = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        scope = f"{now[:8]}/auto/s3/aws4_request"
        headers = {"host": HOST, "range": byte_range, "x-amz-content-sha256": "UNSIGNED-PAYLOAD",
                   "x-amz-date": now}
        names = ";".join(headers)
        canonical = "\n".join(["GET", path, "", *(f"{name}:{value}" for name, value in headers.items()),
                               "", names, "UNSIGNED-PAYLOAD"])
        key = f"AWS4{password}".encode()
        for part in scope.split("/"):
            key = hmac.digest(key, part.encode(), "sha256")
        text = "\n".join(["AWS4-HMAC-SHA256", now, scope, hashlib.sha256(canonical.encode()).hexdigest()])
        signature = hmac.new(key, text.encode(), "sha256").hexdigest()
        return {**headers, "authorization": f"AWS4-HMAC-SHA256 Credential={user}/{scope}, "
                                            f"SignedHeaders={names}, Signature={signature}"}


class Origin(BaseHTTPRequestHandler):
    """HTTP/1.1 inside the tunnel's TLS session."""

    protocol_version = "HTTP/1.1"

    def handle_request(self):
        entry = self.server.emulation.attempt(self.command, self.path, dict(self.headers.items()))
        if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
            self.close_connection = True
            self.send_error(411)
            return
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        status, headers, data = self.server.emulation.exchange(
            entry, self.command, self.path, dict(self.headers.items()), body)
        self.send_response_only(status)
        for name, value in headers:
            if name.lower() != "content-length" or self.command == "HEAD":
                self.send_header(name, value)
        if self.command != "HEAD" and status != 204:
            self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = handle_request


class Tunnel(BaseHTTPRequestHandler):
    def do_CONNECT(self):
        self.close_connection = True
        if self.path != f"{HOST}:443":
            self.send_error(403)
            return
        self.send_response_only(200)
        self.end_headers()
        try:
            with self.server.tls.wrap_socket(self.connection, server_side=True) as connection:
                Origin(connection, self.client_address, self.server)
        except (ConnectionError, ssl.SSLError) as error:
            print(f"tunnel closed: {type(error).__name__}", file=sys.stderr)


def certificate(root):
    cert, key, config = root / "public.crt", root / "private.key", root / "openssl.cnf"
    config.write_text("[req]\ndistinguished_name=dn\nx509_extensions=san\nprompt=no\n[dn]\n"
                      f"CN={HOST}\n[san]\nsubjectAltName=DNS:{HOST}\n")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-config", str(config), "-keyout", str(key), "-out", str(cert)],
                   check=True, capture_output=True)
    return cert, key


@contextmanager
def emulate_r2(s3, profile, log, hold):
    """Yield the adapter environment for the synthetic R2 hostname."""
    credentials = s3["AWS_ACCESS_KEY_ID"], s3["AWS_SECRET_ACCESS_KEY"]
    endpoint = urlsplit(s3["AWS_ENDPOINT"])
    log.touch()
    with TemporaryDirectory() as tmp, ThreadingHTTPServer(("127.0.0.1", 0), Tunnel) as server:
        cert, key = certificate(Path(tmp))
        server.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server.tls.load_cert_chain(cert, key)
        server.tls.set_alpn_protocols(["http/1.1"])
        server.emulation = R2Emulation((endpoint.hostname, endpoint.port), profile, log, credentials, hold)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            yield {**s3, "AWS_ENDPOINT": f"https://{HOST}", "AWS_REGION": "auto",
                   "AWS_PROXY_URL": f"http://127.0.0.1:{server.server_port}",
                   "SSL_CERT_FILE": str(loopback_trust_bundle(cert))}
        finally:
            server.shutdown()


def engine_wrapper(provider, directory):
    """Record the names of the variables the engine process really starts with."""
    names, wrapper = directory / "engine-env.txt", directory / "engine.sh"
    wrapper.write_text(f"#!/bin/sh\nenv | sed 's/=.*//' > {shlex.quote(str(names))}\n"
                       f'exec {shlex.quote(str(provider))} "$@"\n')
    wrapper.chmod(0o700)
    return wrapper, names


REQUEST_FIELDS = ("operation", "bucket", "key", "version_addressed", "range", "if_match", "status", "etag")
AUDIT_FIELDS = ("eventId", "timestamp", "requestId", "actor", "tenantId", "workspaceId", "action",
                "resource", "decisionReason", "policyVersion")
READ_FIELDS = ("full_name", "table_id", "delta_version", "input_identity", "renewal_count",
               "range_request_count", "log_files_read", "scan_files_read", "rows", "row_digest_sha256",
               "physical_plan")
IDENTITY_FIELDS = ("bundle_version", "byte_size", "delta_table_id", "delta_version", "format",
                   "manifest_sha256", "snapshot_id", "table_fingerprint", "table_id", "tenant", "workspace")
CATALOG_EVENT_FIELDS = ("event_id", "kind", "table_id", "source")
LIFECYCLE_FIELDS = ("table_id", "replacement_table_id", "concurrent_statuses", "refused_statuses", "recoveries",
                    "stale_commit", "evidence", "control_deletes", "data_objects_unchanged")
PROOF_FIELDS = ("log_range_requests", "parquet_range_requests", "engine_environment_names")
REQUIRED_EVIDENCE = {
    "r2_governed_range::denied_principal_is_audited_and_reads_no_table_object": "audit.json",
    "r2_governed_range::delta_rs_and_datafusion_read_the_authorized_version_through_arco_ranges":
        "governed-read.json",
    **dict.fromkeys(acceptance.R2_CATALOG_LIFECYCLE, "lifecycle.json"),
    "r2_catalog_lifecycle::audit_evidence_covers_allow_deny_create_and_drop_without_secrets": "audit.json",
}
# Every DELETE that a lifecycle case may send, as exact (bucket, key) patterns. R2 keeps no old
# versions, so a delete is permanent. No pattern may match an object below a table root.
UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
LIFECYCLE_DELETES = (
    # The managed storage probe writes one temporary object and removes it again.
    (re.escape(acceptance.BUCKETS[1]),
     rf"approved/managed/tenant=tenant1/workspace=workspace1/managed-delta/probes/{UUID}"),
)
PANIC = re.compile(r"^thread '((?:r2_governed_range|r2_catalog_lifecycle)::[a-z0-9_]+)' .*panicked at "
                   r"(crates/arco-api/tests/[a-z0-9_/]+\.rs:\d+:\d+):$", re.MULTILINE)


def pick(value, fields):
    return {field: value[field] for field in fields if field in value}


def requests(log):
    """Return one entry per request, in completion order. A request without a response keeps status null."""
    entries = []
    for line in log.read_text().splitlines():
        entry = json.loads(line)
        if entry["status"] is not None:
            entries = [other for other in entries if other["id"] != entry["id"]]
        entries.append(entry)
    return entries


def forbidden(name, entries):
    """Return the requests that no case may send, from the whole log of one case.

    The range cases replace and delete table objects on purpose, so only the
    lifecycle cases are held to the delete list.
    """
    lifecycle = name in acceptance.R2_CATALOG_LIFECYCLE

    def allowed(entry):
        if entry["version_addressed"]:
            return False
        if not lifecycle or entry["operation"] in {"GET", "HEAD", "LIST", "PUT"}:
            return True
        # A bulk delete is a POST, so it is refused here too.
        return entry["operation"] == "DELETE" and any(
            re.fullmatch(bucket, entry["bucket"]) and re.fullmatch(key, entry["key"])
            for bucket, key in LIFECYCLE_DELETES)

    return [entry for entry in entries if not allowed(entry)]


def findings(text, canaries):
    """Name the rules that match. Never return the matching text."""
    rules = {
        "fixture storage credential": "|".join(map(re.escape, canaries)),
        "JSON web token": r"eyJ[\w-]+\.eyJ",
        "request signature": r"X-Amz-Signature|AWS4-HMAC-SHA256 Credential",
        "private key": "PRIVATE KEY",
    }
    return [rule for rule, pattern in rules.items() if re.search(pattern, text)]


def child(spec_path):
    """Run one case. Everything this process prints is private to the parent."""
    spec = json.loads(spec_path.read_text())
    raw, scratch = spec_path.parent, spec_path.parent / "scratch"
    hold = scratch / "hold"
    hold.mkdir(parents=True)
    log = raw / "storage-requests.jsonl"
    wrapper, names = engine_wrapper(spec["engine"], scratch)

    def outcome(phase, exit_code=None):
        (raw / "outcome.json").write_text(json.dumps({"phase": phase, "exit_code": exit_code}))

    outcome("setup")
    with acceptance.minio(spec["service"], raw) as s3, \
            emulate_r2(s3, PROFILES[spec["profile"]], log, hold) as r2:
        outcome("case")
        with (raw / "test.log").open("w") as stream:
            code = subprocess.run(
                (spec["binary"], "--ignored", "--exact", spec["case"], "--color", "never", "--show-output"),
                stdout=stream, stderr=subprocess.STDOUT, timeout=180,
                env={"PATH": os.defpath, "RUST_BACKTRACE": "1", "AWS_EC2_METADATA_DISABLED": "true",
                     "ARCO_R2_RANGE_BUCKET": f"s3://{acceptance.BUCKETS[0]}",
                     "ARCO_R2_RANGE_ANALYTICAL_BUCKET": f"s3://{acceptance.BUCKETS[1]}",
                     "ARCO_R2_RANGE_PROFILE": spec["profile"],
                     "ARCO_R2_RANGE_STORAGE_LOG": str(log),
                     "ARCO_R2_RANGE_HOLD": str(hold),
                     "ARCO_R2_RANGE_ENGINE_ENV": str(names),
                     "ARCO_R2_RANGE_EVIDENCE": str(raw),
                     "ARCO_DATAFUSION_PROOF_PROVIDER": str(wrapper),
                     "ARCO_DATAFUSION_PROOF_PYTHON": sys.executable, **r2}).returncode
        outcome("case", code)
        if code:
            return 1
        acceptance.verify_execution(spec["case"], (raw / "test.log").read_text(errors="replace"))
        outcome("teardown", code)
    outcome("complete", code)
    return 0


def load(path):
    return json.loads(path.read_text()) if path.is_file() else None


def receipt(raw, name, profile, child_code):
    """Build the only published record of a case, from named fields."""
    outcome = load(raw / "outcome.json") or {"phase": "start", "exit_code": None}
    log = raw / "storage-requests.jsonl"
    storage_requests = [pick(entry, REQUEST_FIELDS) for entry in (requests(log) if log.is_file() else ())]
    record = {"case": name, "profile": profile, "storage": "emulated R2 on loopback MinIO, not R2",
              "phase": outcome["phase"], "exit_code": outcome["exit_code"], "storage_requests": storage_requests}
    test_log = raw / "test.log"
    if panic := test_log.is_file() and PANIC.search(test_log.read_text(errors="replace")):
        record["failed_test"], record["failed_at"] = panic[1], panic[2]
    if unexplained := load(raw / "unexplained-requests.json"):
        record["unexplained_requests"] = [pick(entry, ("operation", "key"))
                                          for entry in unexplained["evidence"]]
    if audit := load(raw / "audit.json"):
        record["audit"] = {decision: [pick(event, AUDIT_FIELDS) for event in audit["evidence"][decision]]
                           for decision in ("allow", "deny")}
        for change in ("create", "drop"):
            if change in audit["evidence"]:
                record["audit"][change] = [pick(event, CATALOG_EVENT_FIELDS) for event in audit["evidence"][change]]
    if lifecycle := load(raw / "lifecycle.json"):
        record["lifecycle"] = pick(lifecycle["evidence"], LIFECYCLE_FIELDS)
    if proof := load(raw / "governed-read.json"):
        record["governed_read"] = {**pick(proof["evidence"], PROOF_FIELDS),
                                   **pick(proof["evidence"]["read"], READ_FIELDS)}
        if identity := record["governed_read"].get("input_identity"):
            record["governed_read"]["input_identity"] = pick(identity, IDENTITY_FIELDS)
    passed = child_code == 0 and outcome["phase"] == "complete"
    required = REQUIRED_EVIDENCE.get(name)
    if passed and required and not load(raw / required):
        passed, record["missing_evidence"] = False, required
    if passed and not storage_requests:
        passed, record["missing_evidence"] = False, log.name
    expired = raw / "scratch/hold/park-expired"
    if expired.is_file():
        passed, record["expired_park"] = False, expired.read_text()
    if refused := forbidden(name, storage_requests):
        passed, record["forbidden_requests"] = False, refused
    return {"result": "PASS" if passed else "FAILED", **record}


def run_case(binary, engine, name, profile, output, service):
    """Return the result and the console lines for one case."""
    environment = service["environment"]
    canaries = (environment["MINIO_ROOT_USER"], environment["MINIO_ROOT_PASSWORD"])
    with TemporaryDirectory() as private:
        raw = Path(private)
        spec = raw / "spec.json"
        spec.write_text(json.dumps({"binary": str(binary), "engine": str(engine), "case": name,
                                    "profile": profile, "service": service}))
        with (raw / "driver.log").open("w") as stream:
            code = subprocess.run((sys.executable, __file__, "--case", str(spec)), stdin=subprocess.DEVNULL,
                                  stdout=stream, stderr=subprocess.STDOUT).returncode
        try:
            record = receipt(raw, name, profile, code)
        except (KeyError, TypeError, ValueError) as error:
            return "FAILED", [f"FAILED profile={profile} case={name} receipt={type(error).__name__}"]
    text = json.dumps(record, indent=1)
    if found := findings(text, canaries):
        return "FAILED", [f"FAILED profile={profile} case={name} receipt=withheld rules={found}"]
    with (output / f"{profile}--{name.split('::')[-1]}.json").open("x") as stream:
        stream.write(text + "\n")
    line = [record["result"], f"profile={profile}", f"case={name}", f"phase={record['phase']}",
            f"exit={record['exit_code']}", f"storage_requests={len(record['storage_requests'])}"]
    line += [f"{field}={record[field]}" for field in ("failed_test", "failed_at", "missing_evidence")
             if field in record]
    return record["result"], [" ".join(line), *(
        f"  unexplained storage request: {json.dumps(entry)}" for entry in record.get("unexplained_requests", ())), *(
        f"  forbidden storage request: {json.dumps(pick(entry, ('operation', 'bucket', 'key', 'version_addressed')))}"
        for entry in record.get("forbidden_requests", ())), *(
        [f"  a parked PUT was not released within {PARK_SECONDS} seconds: {record['expired_park']}"]
        if "expired_park" in record else ())]


def prepare(messages, engine):
    """Resolve the inputs. Docker and test binary output is not shown."""
    quiet = {"check": True, "stderr": subprocess.DEVNULL}
    binary = acceptance.executable(messages.read_text())
    listing = acceptance.run(binary, "--ignored", "--list", "--color", "never", **quiet)
    found = {name for name in acceptance.discover(listing)
             if name.startswith(("r2_governed_range::", "r2_catalog_lifecycle::"))}
    if found != {case for profile in PROFILES.values() for case in profile.cases}:
        raise ValueError("the binary's R2 emulation cases differ from the declared set")
    config = acceptance.run("docker", "compose", "config", "--format", "json", **quiet)
    return binary, engine.resolve(strict=True), json.loads(config)["services"]["minio"]


def main(messages, engine, output):
    output = output.resolve()
    try:
        output.mkdir(parents=True)
    except FileExistsError:
        print("refusing to use an existing output directory", file=sys.stderr)
        return 1
    # Only a directory that this run created is offered for upload.
    if path := os.environ.get("GITHUB_OUTPUT"):
        with Path(path).open("a") as stream:
            stream.write(f"receipts={output}\n")
    try:
        binary, engine, service = prepare(messages, engine)
    except (KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        # The message can quote a command line or raw output, so name the type only.
        print(f"FAILED before the first case: {type(error).__name__}", file=sys.stderr)
        return 1

    def run_profile(profile):
        results = []
        for name in PROFILES[profile].cases:
            result, lines = run_case(binary, engine, name, profile, output, service)
            print("\n".join(lines), flush=True)
            results.append((profile, name, result))
        return results

    # Each case owns its container and origin, so the profiles can run side by side.
    with ThreadPoolExecutor(3) as pool:
        results = [row for rows in pool.map(run_profile, PROFILES) for row in rows]
    failed = sum(result != "PASS" for *_, result in results)
    summary = "\n".join([
        "## Governed Delta range reads and catalog lifecycle on an R2 emulation", "",
        "Loopback MinIO behind a header-rewriting TLS origin. This is not R2 and qualifies no provider.",
        "", "| Profile | Case | Result |", "| --- | --- | --- |",
        *(f"| `{profile}` | `{name}` | {result} |" for profile, name, result in results),
        "", f"**Ran {len(results)}, passed {len(results) - failed}, failed {failed}**", ""])
    print(summary, flush=True)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(path).open("a") as stream:
            stream.write(summary)
    return int(failed > 0)


if __name__ == "__main__":
    if sys.argv[1] == "--case":
        sys.exit(child(Path(sys.argv[2])))
    sys.exit(main(*map(Path, sys.argv[1:])))
