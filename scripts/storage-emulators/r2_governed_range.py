"""Run the governed Delta range cases against an EMULATION of the R2 S3 API.

This is not R2. It is a loopback MinIO server behind a TLS origin that answers
for a synthetic R2 account hostname, so the S3 adapter takes its R2 branch. The
origin rewrites only what MinIO does differently from R2:

* PUT returns an opaque upload ID in x-amz-version-id. HEAD omits it. A live
  R2 campaign recorded this (docs/runbooks/provider-qualification-030.md).
* Version-addressed requests are refused. R2 has no object versioning.

Cloudflare documents If-Match and Range on GetObject. It does not say whether
GetObject returns x-amz-version-id, or how If-Match combines with Range. Each
profile below fixes one possible answer, and the cases must hold under all.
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
    get_returns_version: bool
    range_enforces_if_match: bool


PROFILES = {
    "get-omits-version": Profile(False, True),
    "get-returns-version": Profile(True, True),
    "range-ignores-if-match": Profile(False, False),
}


class R2Emulation:
    def __init__(self, upstream, profile, log, credentials):
        self.upstream, self.profile, self.log, self.credentials = upstream, profile, log, credentials
        self.lock = threading.Lock()
        self.uploads = {}

    def exchange(self, method, target, headers, body):
        parts = urlsplit(target)
        query = parse_qs(parts.query, keep_blank_values=True)
        lower = {name.lower(): value for name, value in headers.items()}
        listing = method == "GET" and "list-type" in query
        key = query.get("prefix", [""])[0] if listing else unquote(parts.path).split("/", 2)[-1]
        # One request at a time keeps each upload ID paired with the object it names.
        with self.lock:
            if query.keys() & {"versionId", "versions", "versioning"}:
                status, response, data = 501, [], b"<Error><Code>NotImplemented</Code></Error>"
            else:
                status, response, data = self.forward(method, target, headers, body)
                if (status == 412 and method == "GET" and "range" in lower and "if-match" in lower
                        and not self.profile.range_enforces_if_match):
                    status, response, data = self.forward(
                        method, target, self.signed_range(parts.path, lower["range"]), b"")
            response = [(name, value) for name, value in response
                        if name.lower() not in HOP_HEADERS | {VERSION_HEADER}]
            if method == "PUT" and status == 200:
                self.uploads[key] = uuid4().hex
                response.append((VERSION_HEADER, self.uploads[key]))
            elif method == "GET" and not listing and status in (200, 206) and self.profile.get_returns_version:
                response.append((VERSION_HEADER, self.uploads[key]))
            # Keys and outcomes only. Headers and query strings can carry signatures.
            entry = {"operation": "LIST" if listing else method, "key": key,
                     "range": lower.get("range"), "if_match": "if-match" in lower, "status": status}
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
def emulate_r2(s3, profile, log):
    """Yield the adapter environment for the synthetic R2 hostname."""
    credentials = s3["AWS_ACCESS_KEY_ID"], s3["AWS_SECRET_ACCESS_KEY"]
    endpoint = urlsplit(s3["AWS_ENDPOINT"])
    log.touch()
    with TemporaryDirectory() as tmp, ThreadingHTTPServer(("127.0.0.1", 0), Tunnel) as server:
        cert, key = certificate(Path(tmp))
        server.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server.tls.load_cert_chain(cert, key)
        server.tls.set_alpn_protocols(["http/1.1"])
        server.emulation = R2Emulation((endpoint.hostname, endpoint.port), profile, log, credentials)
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


def reject_secrets(directory, secrets):
    patterns = [*map(re.escape, secrets), r"eyJ[\w-]+\.eyJ[\w-]+\.", "X-Amz-Signature", "PRIVATE KEY"]
    for path in sorted(directory.rglob("*")):
        if path.is_file() and re.search("|".join(patterns), path.read_text(errors="replace")):
            raise ValueError(f"secret material in evidence file {path.name}")


def run_case(binary, provider, name, profile, directory, service):
    directory.mkdir(parents=True)
    log = directory / "storage-requests.jsonl"
    with acceptance.minio(service, directory) as s3, TemporaryDirectory() as tmp:
        wrapper, names = engine_wrapper(provider, Path(tmp))
        with emulate_r2(s3, PROFILES[profile], log) as r2:
            acceptance.run_test(
                (binary, "--ignored", "--exact", name, "--color", "never", "--show-output"),
                name, directory,
                {"PATH": os.defpath, "RUST_BACKTRACE": "1", "AWS_EC2_METADATA_DISABLED": "true",
                 "ARCO_R2_RANGE_BUCKET": f"s3://{acceptance.BUCKETS[0]}",
                 "ARCO_R2_RANGE_PROFILE": profile,
                 "ARCO_R2_RANGE_STORAGE_LOG": str(log),
                 "ARCO_R2_RANGE_ENGINE_ENV": str(names),
                 "ARCO_R2_RANGE_EVIDENCE": str(directory),
                 "ARCO_DATAFUSION_PROOF_PROVIDER": str(wrapper),
                 "ARCO_DATAFUSION_PROOF_PYTHON": sys.executable, **r2})
        reject_secrets(directory, (s3["AWS_SECRET_ACCESS_KEY"],))
    if not log.stat().st_size:
        raise ValueError("the case sent no request through the R2 emulation")


def main(messages, provider, output):
    output = output.resolve()
    output.mkdir(parents=True)
    provider = provider.resolve(strict=True)
    binary = acceptance.executable(messages.read_text())
    listing = acceptance.run(binary, "--ignored", "--list", "--color", "never", check=True)
    found = {name for name in acceptance.discover(listing) if name.startswith("r2_governed_range::")}
    if found != set(acceptance.R2_GOVERNED_RANGE):
        raise ValueError(f"governed range cases differ from the declared set: {sorted(found)}")
    config = acceptance.run("docker", "compose", "config", "--format", "json", check=True)
    service = json.loads(config)["services"]["minio"]
    report = ["## Governed Delta range reads on an R2 emulation", "",
              "Loopback MinIO behind a header-rewriting TLS origin. This is not R2 and qualifies no provider.",
              "", "| Profile | Case | Result |", "| --- | --- | --- |"]

    def run_profile(profile):
        results = []
        for name in acceptance.R2_GOVERNED_RANGE:
            try:
                run_case(binary, provider, name, profile, output / profile / name.split("::")[-1], service)
                results.append((profile, name, "PASS"))
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                print(f"{profile} {name}: {error}", file=sys.stderr, flush=True)
                results.append((profile, name, "FAILED"))
        return results

    # Each case owns its container and origin, so the profiles can run side by side.
    with ThreadPoolExecutor(len(PROFILES)) as pool:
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
