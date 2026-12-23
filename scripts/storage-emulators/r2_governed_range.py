"""Run the governed Delta range cases against an EMULATION of the R2 S3 API.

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

Raw case output stays in a private directory. Files are scanned after the case
and its container have stopped, and only clean files are printed or published.
"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import hmac
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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
from hosted_delta_reader_retention_minio import HOST  # noqa: E402


VERSION_HEADER = "x-amz-version-id"
HOP_HEADERS = {"connection", "keep-alive", "proxy-connection", "transfer-encoding"}


@dataclass(frozen=True)
class Profile:
    full_get_returns_version: bool
    range_get_returns_version: bool
    range_enforces_if_match: bool

    @property
    def cases(self):
        symmetric = self.full_get_returns_version == self.range_get_returns_version
        return acceptance.R2_GOVERNED_RANGE if symmetric else (acceptance.R2_ASYMMETRIC_VERSION,)


PROFILES = {
    "get-omits-version": Profile(False, False, True),
    "get-returns-version": Profile(True, True, True),
    "range-ignores-if-match": Profile(False, False, False),
    "only-full-get-returns-version": Profile(True, False, True),
    "only-range-get-returns-version": Profile(False, True, True),
}
HOLD_SECONDS = 10


def hold_range(directory):
    """If a case armed the hold, park this ranged GET until the case releases it."""
    try:
        (directory / "armed").rename(directory / "held")
    except FileNotFoundError:
        return
    deadline = time.monotonic() + HOLD_SECONDS
    while not (directory / "release").exists():
        if time.monotonic() > deadline:
            raise TimeoutError("the held range was never released")
        time.sleep(0.01)


class R2Emulation:
    def __init__(self, upstream, profile, log, credentials, hold):
        self.upstream, self.profile, self.log, self.credentials = upstream, profile, log, credentials
        self.hold = hold
        self.lock = threading.Lock()
        self.uploads = {}

    def exchange(self, method, target, headers, body):
        parts = urlsplit(target)
        query = parse_qs(parts.query, keep_blank_values=True)
        lower = {name.lower(): value for name, value in headers.items()}
        listing = method == "GET" and "list-type" in query
        key = query.get("prefix", [""])[0] if listing else unquote(parts.path).split("/", 2)[-1]
        conditional_range = method == "GET" and "range" in lower and "if-match" in lower
        if conditional_range:
            # Before the lock, so that a write can land while the read is in flight.
            hold_range(self.hold)
        # One request at a time keeps each upload ID paired with the object it names.
        with self.lock:
            if query.keys() & {"versionId", "versions", "versioning"}:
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
            # Keys, ETags and outcomes only. Other headers and queries can carry signatures.
            entry = {"operation": "LIST" if listing else method, "key": key,
                     "range": lower.get("range"), "if_match": lower.get("if-match"), "status": status,
                     "etag": next((value for name, value in response if name.lower() == "etag"), None)}
            with self.log.open("a") as stream:
                stream.write(json.dumps(entry) + "\n")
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
        if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
            self.close_connection = True
            self.send_error(411)
            return
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        status, headers, data = self.server.emulation.exchange(
            self.command, self.path, dict(self.headers.items()), body)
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
                   "AWS_PROXY_CA_CERTIFICATE": cert.read_text()}
        finally:
            server.shutdown()


def engine_wrapper(provider, directory):
    """Record the names of the variables the engine process really starts with."""
    names, wrapper = directory / "engine-env.txt", directory / "engine.sh"
    wrapper.write_text(f"#!/bin/sh\nenv | sed 's/=.*//' > {shlex.quote(str(names))}\n"
                       f'exec {shlex.quote(str(provider))} "$@"\n')
    wrapper.chmod(0o700)
    return wrapper, names


def findings(data, canaries):
    """Name the rules that match. Never return the matching text."""
    rules = {
        "fixture storage credential": "|".join(map(re.escape, canaries)),
        "JSON web token": r"eyJ[\w-]+\.eyJ",
        "request signature": r"X-Amz-Signature|AWS4-HMAC-SHA256 Credential",
        "private key": "PRIVATE KEY",
    }
    return [rule for rule, pattern in rules.items() if re.search(pattern.encode(), data)]


def publish(raw, directory, canaries):
    """Copy only clean files, then fail if any file was withheld."""
    directory.mkdir(parents=True)
    withheld = []
    for path in sorted(path for path in raw.rglob("*") if path.is_file()):
        data = path.read_bytes()
        if found := findings(data, canaries):
            withheld.append(f"{path.name} ({', '.join(found)})")
        else:
            (directory / path.name).write_bytes(data)
    if withheld:
        raise ValueError(f"withheld evidence files: {'; '.join(withheld)}")


def execute(command, name, raw, env):
    """Run one case with its output in a private file, and print nothing."""
    log = raw / "test.log"
    with log.open("w") as stream:
        result = subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT, timeout=180, env=env)
    if result.returncode:
        raise ValueError(f"case exited with status {result.returncode}")
    acceptance.verify_execution(name, log.read_text(errors="replace"))


def run_case(binary, provider, name, profile, directory, service):
    canaries = (service["environment"]["MINIO_ROOT_PASSWORD"],)
    with TemporaryDirectory() as private, TemporaryDirectory() as tmp:
        raw, scratch = Path(private), Path(tmp)
        log = raw / "storage-requests.jsonl"
        wrapper, names = engine_wrapper(provider, scratch)
        hold = scratch / "hold"
        hold.mkdir()
        try:
            with acceptance.minio(service, raw) as s3, emulate_r2(s3, PROFILES[profile], log, hold) as r2:
                execute(
                    (binary, "--ignored", "--exact", name, "--color", "never", "--show-output"), name, raw,
                    {"PATH": os.defpath, "RUST_BACKTRACE": "1", "AWS_EC2_METADATA_DISABLED": "true",
                     "ARCO_R2_RANGE_BUCKET": f"s3://{acceptance.BUCKETS[0]}",
                     "ARCO_R2_RANGE_PROFILE": profile,
                     "ARCO_R2_RANGE_STORAGE_LOG": str(log),
                     "ARCO_R2_RANGE_HOLD": str(hold),
                     "ARCO_R2_RANGE_ENGINE_ENV": str(names),
                     "ARCO_R2_RANGE_EVIDENCE": str(raw),
                     "ARCO_DATAFUSION_PROOF_PROVIDER": str(wrapper),
                     "ARCO_DATAFUSION_PROOF_PYTHON": sys.executable, **r2})
            if not log.stat().st_size:
                raise ValueError("the case sent no request through the R2 emulation")
        finally:
            # The container has stopped, so its log is included in the scan.
            publish(raw, directory, canaries)


def failure(error):
    """Describe a failure without a command line, which can hold fixture credentials."""
    return str(error) if isinstance(error, ValueError) else type(error).__name__


def main(messages, provider, output):
    output = output.resolve()
    output.mkdir(parents=True)
    provider = provider.resolve(strict=True)
    binary = acceptance.executable(messages.read_text())
    listing = acceptance.run(binary, "--ignored", "--list", "--color", "never", check=True)
    found = {name for name in acceptance.discover(listing) if name.startswith("r2_governed_range::")}
    if found != {*acceptance.R2_GOVERNED_RANGE, acceptance.R2_ASYMMETRIC_VERSION}:
        raise ValueError(f"governed range cases differ from the declared set: {sorted(found)}")
    config = acceptance.run("docker", "compose", "config", "--format", "json", check=True)
    service = json.loads(config)["services"]["minio"]
    report = ["## Governed Delta range reads on an R2 emulation", "",
              "Loopback MinIO behind a header-rewriting TLS origin. This is not R2 and qualifies no provider.",
              "", "| Profile | Case | Result |", "| --- | --- | --- |"]

    def run_profile(profile):
        results = []
        for name in PROFILES[profile].cases:
            directory = output / profile / name.split("::")[-1]
            result = "PASS"
            try:
                run_case(binary, provider, name, profile, directory, service)
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                result = f"FAILED: {failure(error)}"
            # Only a published log has been scanned. One print keeps concurrent cases apart.
            log = directory / "test.log"
            text = log.read_text(errors="replace").rstrip() if log.is_file() else "test.log was not published"
            print(f"--- {profile} {name}: {result}\n{text}", flush=True)
            results.append((profile, name, result))
        return results

    # Each case owns its container and origin, so the profiles can run side by side.
    with ThreadPoolExecutor(3) as pool:
        results = [row for rows in pool.map(run_profile, PROFILES) for row in rows]
    report.extend(f"| `{profile}` | `{name}` | {result} |" for profile, name, result in results)
    failed = sum(result != "PASS" for *_, result in results)
    total = len(results)
    summary = "\n".join([*report, "", f"**Ran {total}, passed {total - failed}, failed {failed}**", ""])
    print(summary, flush=True)
    (output / "summary.md").write_text(summary)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(path).open("a") as stream:
            stream.write(summary)
    return int(failed > 0)


if __name__ == "__main__":
    sys.exit(main(*map(Path, sys.argv[1:])))
