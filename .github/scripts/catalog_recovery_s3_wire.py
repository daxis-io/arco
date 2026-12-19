"""Relay scoped fixture requests to versioned loopback S3 and drop HEAD CAS replies."""

import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from threading import Thread
from urllib.parse import unquote, urlsplit

HOST = "127.0.0.1"
PORT = 9000
BUCKET = "arco-conformance"
WIRE_CASES = ("wire-applied", "wire-unforwarded")
HEAD = "tenant=acme/workspace=analytics/control/v1/domains/catalog/head/current.json"
MAX_BYTES = 8 * 1024 * 1024


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def run(actor, scratch):
    prefix = os.environ["ARCO_RECOVERY_S3_PREFIX"]
    require(re.fullmatch(r"recovery-[0-9]+-[0-9]+", prefix), "disposable CI prefix")
    require(os.environ["ARCO_RECOVERY_S3_BUCKET"] == BUCKET
            and os.environ["ARCO_RECOVERY_S3_HOST"] == HOST
            and os.environ["AWS_REGION"] == "us-east-1"
            and os.environ["AWS_ENDPOINT"] == f"http://{HOST}:{PORT}", "loopback S3 target")
    # Pass only the emulator's S3 settings and bypass system proxies for loopback.
    aws = {
        "AWS_ENDPOINT", "AWS_ALLOW_HTTP", "AWS_REGION", "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY", "AWS_EC2_METADATA_DISABLED",
    }
    env = {k: v for k, v in os.environ.items()
           if (not k.upper().startswith("AWS_") or k in aws)
           and k.upper() not in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"}}
    env.update(NO_PROXY=HOST, no_proxy=HOST)
    roots = {f"/{BUCKET}/{prefix}/{case}/": case for case in WIRE_CASES}
    counts = dict.fromkeys(WIRE_CASES, 0)

    class Relay(BaseHTTPRequestHandler):
        def setup(self):
            self.request.settimeout(10)
            super().setup()

        def log_message(self, *_):
            pass

        def dispatch(self):
            self.close_connection = True
            url = urlsplit(self.path)
            path = unquote(url.path)
            require(not (url.scheme or url.netloc or url.query or url.fragment)
                    and not any(part in ("", ".", "..") for part in path[1:].split("/")),
                    "origin-form object path")
            [(root, case)] = [(root, case) for root, case in roots.items() if path.startswith(root)]
            size = int(self.headers.get("Content-Length", "0"))
            require(0 <= size <= MAX_BYTES and not self.headers.get("Transfer-Encoding"),
                    "bounded request body")
            data = self.rfile.read(size)
            require(len(data) == size, "complete request body")
            cas = self.command == "PUT" and path == root + HEAD
            if cas:
                counts[case] += 1
                row = {
                    "case": case,
                    "wire_attempt": counts[case],
                    "if_match": self.headers["If-Match"],
                    "if_none_match_present": "If-None-Match" in self.headers,
                    "request_sha256": hashlib.sha256(data).hexdigest(),
                    "forwarded": case == "wire-applied" and counts[case] == 1,
                    "upstream_status": None,
                    "upstream_etag": None,
                    "upstream_version_id": None,
                    "downstream_response_bytes": 0,
                }
                if row["forwarded"]:
                    require(row["if_match"] and not row["if_none_match_present"],
                            "authority PUT must carry If-Match")
                    status, headers, _ = self.upstream(data)
                    row.update(upstream_status=status, upstream_etag=headers.get("etag"),
                               upstream_version_id=headers.get("x-amz-version-id"))
                with (scratch / "wire.jsonl").open("a") as journal:
                    journal.write(json.dumps(row) + "\n")
                # Close the socket without writing a status line, headers or body.
                return

            status, headers, response = self.upstream(data)
            self.send_response_only(status)
            for name, value in headers.items():
                if name not in ("connection", "transfer-encoding", "content-length"):
                    self.send_header(name, value)
            self.send_header("Content-Length", headers.get("content-length", "0")
                             if self.command == "HEAD" else str(len(response)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(response)

        def upstream(self, data):
            upstream = HTTPConnection(HOST, PORT, timeout=10)
            try:
                # Preserve the original path encoding, signed Host, conditional headers and body.
                upstream.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
                for name, value in self.headers.items():
                    upstream.putheader(name, value)
                upstream.endheaders(data)
                response = upstream.getresponse()
                body = response.read(MAX_BYTES + 1)
                require(len(body) <= MAX_BYTES, "bounded emulator response")
                return response.status, {k.lower(): v for k, v in response.getheaders()}, body
            finally:
                upstream.close()

        do_GET = do_HEAD = do_PUT = dispatch

    failures = []

    class Server(HTTPServer):
        def handle_error(self, _request, _address):
            # Exceptions or request logs could contain signed connection details.
            failures.append("loopback relay failed")

    with Server((HOST, 0), Relay) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            env["ARCO_RECOVERY_WIRE_ENDPOINT"] = f"http://{HOST}:{server.server_port}"
            result = subprocess.run([actor, "recovery_across_os_processes", "--nocapture"],
                                    env=env, timeout=180, check=False)
        finally:
            server.shutdown()
            thread.join()
    require(not failures, "loopback relay failed")
    return result.returncode


if __name__ == "__main__":
    sys.exit(run(Path(sys.argv[1]).resolve(), Path(os.environ["ARCO_RECOVERY_PROCESS_TRACE_DIR"])))
