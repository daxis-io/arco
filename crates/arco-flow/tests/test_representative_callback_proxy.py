"""Exercise the fault transport through real loopback connections."""

import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.client import RemoteDisconnected
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from representative_callback_proxy import CallbackProxy, exchange

PATH = "/api/v1/tasks/opaque/completed"
PREFIX = "outputs/run/g0.src_a/attempt-1-"
BODY = json.dumps(
    {"attempt": 1, "output": {"publication": {"objectPath": PREFIX + "id/file"}}}
).encode()
HEADERS = {"Authorization": "Bearer public-fixture", "Content-Type": "application/json"}


class ProxyTest(unittest.TestCase):
    def start_upstream(self):
        received = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                received.append(
                    (
                        self.path,
                        self.headers["Authorization"],
                        self.rfile.read(int(self.headers["Content-Length"])),
                    )
                )
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"acknowledged":true}')

            def log_message(self, *_args):
                pass

        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = Thread(target=upstream.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(upstream.server_close)
        self.addCleanup(upstream.shutdown)
        return upstream.server_port, received

    def test_first_claim_is_held_without_forwarding(self):
        port, received = self.start_upstream()
        with ThreadPoolExecutor() as executor, CallbackProxy(port, "crash") as proxy:
            proxy.target_prefix = PREFIX
            forwarded = executor.submit(
                exchange, proxy.server.server_port, "POST", PATH, HEADERS, BODY
            )
            self.assertTrue(proxy.arrived.wait(5))
            self.assertEqual(proxy.first.body, BODY)
            self.assertEqual(received, [])
            proxy.release.set()
            with self.assertRaises(RemoteDisconnected):
                forwarded.result(5)
            self.assertEqual(received, [])

    def test_drop_is_a_disconnect_after_commit_then_identical_replay_is_forwarded(self):
        port, received = self.start_upstream()
        with ThreadPoolExecutor() as executor, CallbackProxy(port, "drop") as proxy:
            proxy.target_prefix = PREFIX
            forwarded = executor.submit(
                exchange, proxy.server.server_port, "POST", PATH, HEADERS, BODY
            )
            self.assertTrue(proxy.arrived.wait(5))
            self.assertEqual(proxy.first_status, 200)
            self.assertEqual(received, [(PATH, HEADERS["Authorization"], BODY)])
            self.assertFalse(forwarded.done())
            proxy.release.set()
            with self.assertRaises(RemoteDisconnected):
                forwarded.result(5)
            self.assertTrue(proxy.dropped.wait(5))
            status, _, body = exchange(
                proxy.server.server_port, "POST", PATH, HEADERS, BODY
            )
            self.assertEqual((status, json.loads(body)), (200, {"acknowledged": True}))
            self.assertTrue(proxy.replayed.wait(5))
            self.assertEqual(received, [(PATH, HEADERS["Authorization"], BODY)] * 2)
            self.assertEqual(proxy.first.body, proxy.replay.body)
            self.assertEqual(proxy.fault_counts(), (1, 1))
            exchange(proxy.server.server_port, "POST", PATH, HEADERS, BODY)
            self.assertEqual(proxy.fault_counts(), (1, 2))


if __name__ == "__main__":
    unittest.main()
