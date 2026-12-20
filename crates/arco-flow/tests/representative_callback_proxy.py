"""Loopback transport fault for the packaged SDK process harness."""

import json
import socket
from dataclasses import dataclass
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Lock, Thread
from urllib.parse import urlsplit

HOP_HEADERS = {
    "connection",
    "content-length",
    "host",
    "transfer-encoding",
    "accept-encoding",
}
BARRIER_TIMEOUT = 20


def exchange(port, method, path, headers=None, body=None):
    """Send to the local API directly, with no redirects or environment proxies."""
    connection = HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        connection.request(method, path, body=body, headers=headers or {})
        response = connection.getresponse()
        return response.status, dict(response.getheaders()), response.read()
    finally:
        connection.close()


@dataclass(frozen=True, repr=False)
class Claim:
    path: str
    headers: dict
    body: bytes


class CallbackProxy:
    """Hold one SDK claim before forwarding, or drop its committed response."""

    def __init__(self, api_port, fault):
        self.api_port = api_port
        self.fault = fault
        self.target_prefix = None
        self.first = None
        self.replay = None
        self.first_status = None
        self.first_response = None
        self.replay_status = None
        self.replay_response = None
        self.replay_count = 0
        self.drop_count = 0
        self.arrived = Event()
        self.release = Event()
        self.dropped = Event()
        self.replayed = Event()
        self.inputs = {}
        self.lock = Lock()
        self.server = None

    def __enter__(self):
        proxy = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def forward(self):
                proxy.handle(self)

            do_GET = do_POST = do_PUT = forward

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_args):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server.server_port}"

    def fault_counts(self):
        with self.lock:
            return self.drop_count, self.replay_count

    def handle(self, request):
        path = urlsplit(request.path)
        if path.netloc or path.scheme or not path.path.startswith("/api/v1/tasks/"):
            request.send_error(404)
            return
        headers = {
            name: value
            for name, value in request.headers.items()
            if name.lower() not in HOP_HEADERS
        }
        body = (
            request.rfile.read(int(request.headers["Content-Length"]))
            if "Content-Length" in request.headers
            else None
        )
        first = replay = False
        if (
            request.command == "POST"
            and path.path.endswith("/completed")
            and self.target_prefix
        ):
            payload = json.loads(body)
            publication = (payload.get("output") or {}).get("publication", {})
            if payload["attempt"] == 1 and publication.get("objectPath", "").startswith(
                self.target_prefix
            ):
                claim = Claim(request.path, headers, body)
                with self.lock:
                    first = self.first is None
                    if first:
                        self.first = claim
                    else:
                        self.replay_count += 1
                        self.replay = claim
                        replay = True
        if first and self.fault == "crash":
            self.disconnect(request)
            return

        status, response_headers, data = exchange(
            self.api_port, request.command, request.path, headers, body
        )
        if first and self.fault == "drop":
            self.first_status, self.first_response = status, json.loads(data)
            if status == 200 and self.first_response.get("acknowledged") is True:
                self.disconnect(request)
                return
            self.arrived.set()
        if request.command == "GET" and status == 200 and "/inputs/" in path.path:
            with self.lock:
                self.inputs.setdefault(path.path, []).append(data)

        request.send_response(status)
        for name, value in response_headers.items():
            if name.lower() not in HOP_HEADERS:
                request.send_header(name, value)
        request.send_header("Content-Length", str(len(data)))
        request.end_headers()
        request.wfile.write(data)
        if replay:
            self.replay_status, self.replay_response = status, json.loads(data)
            self.replayed.set()

    def disconnect(self, request):
        self.arrived.set()
        if not self.release.wait(BARRIER_TIMEOUT):
            request.send_error(504, "proof did not release the fault barrier")
            return
        # The worker sees a transport failure with zero HTTP response bytes.
        request.close_connection = True
        request.connection.shutdown(socket.SHUT_RDWR)
        with self.lock:
            self.drop_count += 1
        self.dropped.set()
