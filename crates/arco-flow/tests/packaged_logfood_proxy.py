"""Loopback Usage owner fault injection for the packaged Logfood process proof."""

from __future__ import annotations

import socket
from contextlib import suppress
from hashlib import sha256
from http import HTTPStatus
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Lock, Thread
from urllib.parse import urlsplit

from representative_callback_proxy import HOP_HEADERS, exchange

USAGE = "/api/v1/usage/hourly"
RECEIPT = f"{USAGE}/receipt"
PINS = "/api/v1/event-streams/query-activity/pins"
ROUTES = {("POST", USAGE), ("GET", USAGE), ("GET", RECEIPT), ("POST", PINS)}
HOP_BY_HOP = HOP_HEADERS | {
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "upgrade",
}


def _forward_headers(headers: list[tuple[str, str]]) -> dict[str, str]:
    connection_headers = {
        token.strip().lower()
        for name, value in headers
        if name.lower() == "connection"
        for token in value.split(",")
    }
    return {
        name: value
        for name, value in headers
        if name.lower() not in HOP_BY_HOP and name.lower() not in connection_headers
    }


class UsageProxy:
    """Forward owner requests and disconnect after the first successful Usage POST."""

    def __init__(self, api_port: int, *, drop_once: bool = True) -> None:
        self._api_port = api_port
        self._drop_pending = drop_once
        self._lock = Lock()
        self._evidence: list[dict[str, object]] = []
        self.dropped = Event()

    def __enter__(self) -> UsageProxy:
        proxy = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args: object) -> None:
                pass

            def forward(self) -> None:
                proxy._handle(self)

            do_GET = do_POST = forward  # noqa: N815

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *_args: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()

    @property
    def url(self) -> str:
        """Return the loopback base URL to configure as the reconciler's owner."""
        return f"http://127.0.0.1:{self._server.server_port}"

    def evidence(self) -> list[dict[str, object]]:
        """Snapshot request and response digests, owner statuses, and fault outcomes."""
        with self._lock:
            return [entry.copy() for entry in self._evidence]

    def _handle(self, request: BaseHTTPRequestHandler) -> None:
        try:
            path = urlsplit(request.path)
            route = (request.command, path.path)
            if path.netloc or path.scheme or path.fragment or route not in ROUTES:
                request.send_error(HTTPStatus.NOT_FOUND)
                return
            length = int(request.headers.get("Content-Length", "0"))
            body = request.rfile.read(length) if length > 0 else None
            status, headers, data = exchange(  # type: ignore[no-untyped-call]
                self._api_port,
                request.command,
                request.path,
                _forward_headers(list(request.headers.items())),
                body,
            )
        except (OSError, HTTPException, ValueError):
            request.send_error(HTTPStatus.BAD_GATEWAY)
            return

        with self._lock:
            drop = (
                route == ("POST", USAGE)
                and HTTPStatus.OK <= status < HTTPStatus.MULTIPLE_CHOICES
                and self._drop_pending
            )
            if drop:
                self._drop_pending = False
            self._evidence.append(
                {
                    "method": route[0],
                    "path": route[1],
                    "status": status,
                    "requestTargetSha256": sha256(request.path.encode()).hexdigest(),
                    "requestBodySha256": sha256(body or b"").hexdigest(),
                    "dropped": drop,
                    "responseSha256": sha256(data).hexdigest(),
                }
            )

        if drop:
            # The owner returned its full response after committing. Send zero response bytes.
            request.close_connection = True
            with suppress(OSError):
                request.connection.shutdown(socket.SHUT_RDWR)
            self.dropped.set()
            return

        with suppress(OSError):
            request.send_response(status)
            for name, value in _forward_headers(list(headers.items())).items():
                request.send_header(name, value)
            request.send_header("Content-Length", str(len(data)))
            request.end_headers()
            request.wfile.write(data)
