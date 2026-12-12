"""Focused loopback tests for the packaged Logfood worker and owner proxy."""

from __future__ import annotations

import json
import os
from contextlib import ExitStack, closing, contextmanager
from functools import partial
from hashlib import sha256
from http.client import HTTPConnection, RemoteDisconnected
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from select import select
from tempfile import TemporaryDirectory
from threading import Thread
from unittest import TestCase
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
from packaged_logfood_proxy import PINS, RECEIPT, USAGE, UsageProxy
from packaged_logfood_worker import ACTIVITY_EVENTS, ASSET, HOUR_MS, run_dispatch
from representative_callback_proxy import exchange

PIN = "a" * 64
HOUR = 1_800_000_000_000
ATTEMPT_TOKEN = "test-attempt-token"  # noqa: S105
SOURCE_TOKEN = "test-source-token"  # noqa: S105
PUBLISHER_TOKEN = "test-publisher-token"  # noqa: S105
READER_TOKEN = "test-reader-token"  # noqa: S105
CALLBACK = "/api/v1/tasks/task%2Fkey"


@contextmanager
def serve(respond, *, location=None):
    """Give the helper a real socket with a deterministic downstream."""

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def respond_to_request(self):
            length = int(self.headers.get("Content-Length", "0"))
            payload = json.loads(self.rfile.read(length)) if length else None
            status, data = respond(self.command, self.path, self.headers, payload)
            body = json.dumps(data).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            if location is not None:
                self.send_header("Location", location)
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_POST = respond_to_request  # noqa: N815

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join()


def dispatch(port):
    return {
        "runId": "run-1",
        "workspaceId": "workspace-a",
        "taskId": "task/key",
        "taskKey": ASSET,
        "attempt": 2,
        "attemptId": "attempt-2",
        "dispatchId": "dispatch-2",
        "callbackBaseUrl": f"http://127.0.0.1:{port}",
        "taskToken": ATTEMPT_TOKEN,
        "payload": {
            "asset": {
                "execution": {
                    "payload": {
                        "streamPinId": PIN,
                        "hourStartMs": HOUR,
                        "transformSha256": "b" * 64,
                    }
                }
            }
        },
    }


def activity(version, stage, outcome, operation, *, time=HOUR, release=None):
    return {
        "workspaceId": "workspace-a",
        "commitVersion": version,
        "event": {
            "occurredAtMs": time,
            "fields": {
                "surface_id": "revenue",
                "release_id": release,
                "stage": stage,
                "outcome": outcome,
                "operation_id": operation,
            },
        },
    }


class WorkerTest(TestCase):
    def test_reads_pinned_pages_stages_parquet_then_completes_the_actual_attempt(self):
        calls = []
        stored: dict[str, bytes] = {}

        def respond(method, path, headers, body):
            calls.append((method, path, headers["Authorization"], body))
            if path == f"{CALLBACK}/started":
                return 200, {"acknowledged": True}
            if path == f"{CALLBACK}/completed":
                if not stored:
                    return 409, {}
                return 200, {"acknowledged": True, "finalState": "SUCCEEDED"}

            if "beforeVersion" not in parse_qs(urlsplit(path).query):
                return 200, {
                    "publishedVersion": 3,
                    "nextBeforeVersion": 3,
                    "events": [
                        activity(3, "execution", "succeeded", "same"),
                        activity(3, "execution", "failed", "outside", time=HOUR + HOUR_MS),
                        activity(3, "delivery", "denied", "same", release="rel-a"),
                    ],
                }
            return 200, {
                "publishedVersion": 3,
                "nextBeforeVersion": None,
                "events": [
                    activity(2, "execution", "succeeded", "same"),
                    activity(2, "admission", "admitted", "same"),
                    activity(1, "execution", "succeeded", "other"),
                ],
            }

        def stage(path, data):
            stored[path] = data
            read_back = stored[path]
            return {
                "readBackSha256": sha256(read_back).hexdigest(),
                "readBackByteSize": len(read_back),
                "objectVersion": "owner-storage-version",
            }

        with serve(respond) as port, TemporaryDirectory() as directory:
            token_file = Path(directory, "source-token")
            token_file.write_text(SOURCE_TOKEN + "\n")
            evidence = run_dispatch(
                dispatch(port),
                api_port=port,
                source_token_file=token_file,
                stage_output=stage,
                page_limit=2,
            )

        self.assertEqual(
            [call[:3] for call in calls],
            [
                ("POST", f"{CALLBACK}/started", f"Bearer {ATTEMPT_TOKEN}"),
                ("GET", f"{ACTIVITY_EVENTS}?pinId={PIN}&limit=2", f"Bearer {SOURCE_TOKEN}"),
                (
                    "GET",
                    f"{ACTIVITY_EVENTS}?pinId={PIN}&limit=2&beforeVersion=3",
                    f"Bearer {SOURCE_TOKEN}",
                ),
                ("POST", f"{CALLBACK}/completed", f"Bearer {ATTEMPT_TOKEN}"),
            ],
        )
        identity = {"attempt": 2, "attemptId": "attempt-2", "workerId": "packaged-logfood-worker"}
        self.assertEqual(calls[0][3], identity)
        artifact = stored["outputs/usage/run-1.parquet"]
        digest = sha256(artifact).hexdigest()
        descriptor = {
            "version": 1,
            "manifestId": f"sha256:{digest}",
            "objectPath": "outputs/usage/run-1.parquet",
            "objectVersion": "owner-storage-version",
            "checksumSha256": digest,
            "byteSize": len(artifact),
            "format": "parquet",
            "schemaRef": f"sha256:{digest}#parquet-schema",
        }
        self.assertEqual(
            calls[3][3],
            {
                **identity,
                "outcome": "SUCCEEDED",
                "output": {"rowCount": 2, "byteSize": len(artifact), "publication": descriptor},
            },
        )
        table = pq.read_table(pa.BufferReader(artifact))
        self.assertEqual(
            [(f.name, str(f.type), f.nullable) for f in table.schema],
            [
                ("workspace_id", "string", False),
                ("hour_start_ms", "int64", False),
                ("surface_id", "string", False),
                ("release_id", "string", True),
                ("source_delta_version", "int64", False),
                ("admitted", "int64", False),
                ("admission_denied", "int64", False),
                ("executed", "int64", False),
                ("execution_failed", "int64", False),
                ("delivery_authorized", "int64", False),
                ("delivery_denied", "int64", False),
            ],
        )
        expected = {
            "workspace_id": "workspace-a",
            "hour_start_ms": HOUR,
            "surface_id": "revenue",
            "release_id": None,
            "source_delta_version": 3,
            "admitted": 1,
            "admission_denied": 0,
            "executed": 2,
            "execution_failed": 0,
            "delivery_authorized": 0,
            "delivery_denied": 0,
        }
        self.assertEqual(
            table.to_pylist(),
            [
                expected,
                {
                    **expected,
                    "release_id": "rel-a",
                    "admitted": 0,
                    "executed": 0,
                    "delivery_denied": 1,
                },
            ],
        )
        self.assertEqual(evidence["pageCount"], 2)
        self.assertEqual(evidence["sourceDeltaVersion"], 3)
        self.assertEqual(evidence["configuredTransformSha256"], "b" * 64)
        self.assertEqual(evidence["publication"], descriptor)
        self.assertNotIn(SOURCE_TOKEN, json.dumps(evidence))
        self.assertNotIn(ATTEMPT_TOKEN, json.dumps(evidence))

    def test_changed_pinned_version_never_stages_or_completes(self):
        calls = []

        def respond(method, path, _headers, _body):
            calls.append((method, path))
            if method == "POST":
                return 200, {"acknowledged": True}
            if "beforeVersion" in path:
                return 200, {"publishedVersion": 4, "nextBeforeVersion": None, "events": []}
            return 200, {"publishedVersion": 3, "nextBeforeVersion": 2, "events": []}

        def stage(_path, _data):
            self.fail("inconsistent pinned input must prevent fixture staging")

        with serve(respond) as port, TemporaryDirectory() as directory:
            token_file = Path(directory, "source-token")
            token_file.write_text(SOURCE_TOKEN)
            with self.assertRaisesRegex(ValueError, "disagree on the pinned version"):
                run_dispatch(
                    dispatch(port),
                    api_port=port,
                    source_token_file=token_file,
                    stage_output=stage,
                )
        self.assertEqual([method for method, _ in calls], ["POST", "GET", "GET"])

    def test_missing_storage_version_never_sends_completion(self):
        calls = []

        def respond(_method, path, _headers, _body):
            calls.append(path)
            if path == f"{CALLBACK}/started":
                return 200, {"acknowledged": True}
            return 200, {"publishedVersion": 0, "nextBeforeVersion": None, "events": []}

        with serve(respond) as port, TemporaryDirectory() as directory:
            token_file = Path(directory, "source-token")
            token_file.write_text(SOURCE_TOKEN)
            with self.assertRaisesRegex(RuntimeError, "no storage object version"):
                run_dispatch(
                    dispatch(port),
                    api_port=port,
                    source_token_file=token_file,
                    stage_output=lambda _path, _data: json.loads("{}"),
                )
        self.assertEqual(calls, [f"{CALLBACK}/started", f"{ACTIVITY_EVENTS}?pinId={PIN}&limit=8"])

    def test_staged_byte_drift_and_wrong_length_never_send_completion(self):
        calls = []

        def respond(_method, path, _headers, _body):
            calls.append(path)
            if path == f"{CALLBACK}/started":
                return 200, {"acknowledged": True}
            return 200, {"publishedVersion": 0, "nextBeforeVersion": None, "events": []}

        def stage(_path, data, *, drift):
            read_back = bytes([data[0] ^ 1]) + data[1:] if drift == "bytes" else data
            return {
                "readBackSha256": sha256(read_back).hexdigest(),
                "readBackByteSize": len(read_back) + (drift == "length"),
                "objectVersion": "owner-storage-version",
            }

        with serve(respond) as port, TemporaryDirectory() as directory:
            token_file = Path(directory, "source-token")
            token_file.write_text(SOURCE_TOKEN)
            for drift in ("bytes", "length"):
                with self.subTest(drift=drift):
                    calls.clear()
                    with self.assertRaisesRegex(RuntimeError, "read-back does not match"):
                        run_dispatch(
                            dispatch(port),
                            api_port=port,
                            source_token_file=token_file,
                            stage_output=partial(stage, drift=drift),
                        )
                    self.assertEqual(
                        calls,
                        [f"{CALLBACK}/started", f"{ACTIVITY_EVENTS}?pinId={PIN}&limit=8"],
                    )


class ProxyTest(TestCase):
    def test_drops_one_committed_post_and_preserves_authorized_receipt_and_replay(self):
        committed: list[dict[str, object]] = []
        receipt_path = f"{RECEIPT}?hour_start_ms={HOUR}&source_delta_version=3"
        publish_headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {PUBLISHER_TOKEN}",
        }
        read_headers = {"Authorization": f"Bearer {READER_TOKEN}"}
        source_headers = {"Authorization": f"Bearer {SOURCE_TOKEN}"}
        publish_body = json.dumps({"run_id": "run-1", "attempt_id": "attempt-2"}).encode()
        receipt = {"run_id": "run-1", "attempt_id": "attempt-2", "source_delta_version": 3}

        def respond(method, path, headers, body):
            if (method, path) == ("POST", PINS):
                self.assertEqual(headers["Authorization"], f"Bearer {SOURCE_TOKEN}")
                self.assertEqual(body, {"publishedVersion": 3})
                return 200, {"pinId": PIN, "publishedVersion": 3}
            if (method, path) == ("GET", receipt_path):
                if headers["Authorization"] != f"Bearer {READER_TOKEN}":
                    return 403, {}
                return (200, committed[0]) if committed else (404, {})
            self.assertEqual((method, path), ("POST", USAGE))
            if headers["Authorization"] != f"Bearer {PUBLISHER_TOKEN}":
                return 403, {}
            if body != json.loads(publish_body):
                return 409, {}
            if not committed:
                committed.append(receipt)
            return 200, receipt

        with serve(respond) as port, UsageProxy(port) as proxy:
            proxy_port = urlsplit(proxy.url).port
            self.assertEqual(exchange(proxy_port, "GET", receipt_path, read_headers)[0], 404)
            self.assertEqual(
                exchange(proxy_port, "POST", USAGE, read_headers, publish_body)[0], 403
            )
            pin_body = json.dumps({"publishedVersion": 3}).encode()
            self.assertEqual(exchange(proxy_port, "POST", PINS, source_headers, pin_body)[0], 200)
            self.assertFalse(proxy.dropped.is_set())
            with self.assertRaises(RemoteDisconnected):
                exchange(proxy_port, "POST", USAGE, publish_headers, publish_body)
            self.assertTrue(proxy.dropped.wait(1))
            self.assertEqual(committed, [receipt])
            self.assertEqual(exchange(proxy_port, "GET", receipt_path, publish_headers)[0], 403)
            status, _, read_body = exchange(proxy_port, "GET", receipt_path, read_headers)
            self.assertEqual((status, json.loads(read_body)), (200, receipt))
            status, _, replay_body = exchange(
                proxy_port, "POST", USAGE, publish_headers, publish_body
            )
            self.assertEqual((status, replay_body), (200, read_body))
            evidence = proxy.evidence()
        self.assertEqual(
            [(item["method"], item["path"], item["status"], item["dropped"]) for item in evidence],
            [
                ("GET", RECEIPT, 404, False),
                ("POST", USAGE, 403, False),
                ("POST", PINS, 200, False),
                ("POST", USAGE, 200, True),
                ("GET", RECEIPT, 403, False),
                ("GET", RECEIPT, 200, False),
                ("POST", USAGE, 200, False),
            ],
        )
        self.assertEqual(evidence[3]["requestBodySha256"], sha256(publish_body).hexdigest())
        self.assertEqual(
            evidence[5]["requestTargetSha256"], sha256(receipt_path.encode()).hexdigest()
        )
        self.assertEqual(evidence[3]["responseSha256"], sha256(read_body).hexdigest())
        for token in (PUBLISHER_TOKEN, READER_TOKEN, SOURCE_TOKEN):
            self.assertNotIn(token, json.dumps(evidence))

    def test_pass_through_control_keeps_the_first_successful_response(self):
        with (
            serve(lambda *_args: (200, {"committed": True})) as port,
            UsageProxy(port, drop_once=False) as proxy,
        ):
            proxy_port = urlsplit(proxy.url).port
            with closing(HTTPConnection("127.0.0.1", proxy_port, timeout=30)) as connection:
                connection.request("POST", USAGE, body=b"{}")
                with connection.getresponse() as response:
                    body = response.read()
                    self.assertEqual(
                        (response.status, json.loads(body)), (200, {"committed": True})
                    )
                    self.assertEqual(response.headers.get_all("Content-Length"), [str(len(body))])
            self.assertFalse(proxy.dropped.is_set())
            self.assertIs(proxy.evidence()[0]["dropped"], False)

    def test_one_successful_receipt_is_held_before_any_bytes_until_release(self):
        receipt_path = f"{RECEIPT}?hour_start_ms={HOUR}&source_delta_version=3"
        receipt = {"run_id": "run-1", "attempt_id": "attempt-2", "source_delta_version": 3}
        receipt_bytes = json.dumps(receipt).encode()
        read_headers = {"Authorization": f"Bearer {READER_TOKEN}"}

        def respond(_method, _path, headers, _body):
            return (
                (200, receipt)
                if headers["Authorization"] == read_headers["Authorization"]
                else (
                    403,
                    {},
                )
            )

        with serve(respond) as port, UsageProxy(port) as proxy:
            proxy_port = urlsplit(proxy.url).port
            self.assertEqual(
                exchange(proxy_port, "GET", receipt_path, read_headers)[2], receipt_bytes
            )
            self.assertFalse(proxy.receipt_held.is_set())

            proxy.arm_receipt_hold()
            self.assertEqual(exchange(proxy_port, "GET", receipt_path)[0], 403)
            self.assertFalse(proxy.receipt_held.is_set())

            with closing(HTTPConnection("127.0.0.1", proxy_port, timeout=2)) as client:
                client.request("GET", receipt_path, headers=read_headers)
                self.assertTrue(proxy.receipt_held.wait(2))
                self.assertEqual(
                    proxy.evidence()[-1],
                    {
                        "method": "GET",
                        "path": RECEIPT,
                        "status": 200,
                        "dropped": False,
                        "requestTargetSha256": sha256(receipt_path.encode()).hexdigest(),
                        "requestBodySha256": sha256(b"").hexdigest(),
                        "responseSha256": sha256(receipt_bytes).hexdigest(),
                        "receiptHeld": True,
                        "responseByteSize": len(receipt_bytes),
                    },
                )
                assert client.sock is not None
                self.assertFalse(select([client.sock], [], [], 0.1)[0])
                self.assertEqual(
                    exchange(proxy_port, "GET", receipt_path, read_headers)[2], receipt_bytes
                )

                proxy.release_receipt()
                with client.getresponse() as response:
                    self.assertEqual(
                        (response.status, response.getheader("Content-Type"), response.read()),
                        (200, "application/json", receipt_bytes),
                    )

            evidence = proxy.evidence()
            self.assertEqual(sum(item.get("receiptHeld") is True for item in evidence), 1)
            self.assertNotIn(READER_TOKEN, json.dumps(evidence))
            self.assertNotIn(sha256(READER_TOKEN.encode()).hexdigest(), json.dumps(evidence))

    def test_teardown_unblocks_held_receipt_without_sending_success(self):
        with serve(lambda *_args: (200, {})) as port, ExitStack() as cleanup:
            with UsageProxy(port) as proxy:
                proxy.arm_receipt_hold()
                proxy_port = urlsplit(proxy.url).port
                client = cleanup.enter_context(
                    closing(HTTPConnection("127.0.0.1", proxy_port, timeout=2))
                )
                client.request("GET", RECEIPT)
                self.assertTrue(proxy.receipt_held.wait(2))
            with self.assertRaises(RemoteDisconnected):
                client.getresponse()

    def test_unreleased_receipt_times_out(self):
        with (
            patch("packaged_logfood_proxy.BARRIER_TIMEOUT", 0.05),
            serve(lambda *_args: (200, {})) as port,
            UsageProxy(port) as proxy,
        ):
            proxy.arm_receipt_hold()
            self.assertEqual(exchange(urlsplit(proxy.url).port, "GET", RECEIPT)[0], 504)
            self.assertTrue(proxy.receipt_held.is_set())

    def test_worker_and_proxy_keep_credentials_at_configured_loopback_owner(self):
        trap_calls = []
        owner_calls = []

        def trap(_method, path, _headers, _body):
            trap_calls.append(path)
            return 200, {}

        def redirect(_method, path, headers, _body):
            owner_calls.append((path, headers["Authorization"], headers["Host"]))
            if path == f"{CALLBACK}/started":
                return 200, {"acknowledged": True}
            return 307, {}

        with serve(trap) as trap_port, TemporaryDirectory() as directory:
            trap_url = f"http://127.0.0.1:{trap_port}"
            location = trap_url + "/redirect-target"
            proxies = dict.fromkeys(
                (
                    "HTTP_PROXY",
                    "http_proxy",
                    "HTTPS_PROXY",
                    "https_proxy",
                    "ALL_PROXY",
                    "all_proxy",
                ),
                trap_url,
            )
            proxies.update(NO_PROXY="", no_proxy="")
            with (
                patch.dict(os.environ, proxies),
                serve(redirect, location=location) as port,
                UsageProxy(port) as proxy,
            ):
                token_file = Path(directory, "source-token")
                token_file.write_text(SOURCE_TOKEN)
                worker_args = {
                    "api_port": port,
                    "source_token_file": token_file,
                    "stage_output": lambda *_args: self.fail("unexpected storage write"),
                }
                with self.assertRaisesRegex(ValueError, "configured loopback API"):
                    run_dispatch({**dispatch(port), "callbackBaseUrl": trap_url}, **worker_args)
                with self.assertRaisesRegex(RuntimeError, "Activity page returned HTTP 307"):
                    run_dispatch(dispatch(port), **worker_args)

                proxy_port = urlsplit(proxy.url).port
                auth = {
                    "Authorization": f"Bearer {READER_TOKEN}",
                    "Host": f"127.0.0.1:{trap_port}",
                }
                self.assertEqual(exchange(proxy_port, "GET", trap_url + RECEIPT, auth)[0], 404)
                status, headers, _ = exchange(proxy_port, "GET", RECEIPT, auth)
                self.assertEqual((status, headers["Location"]), (307, location))

        owner_host = f"127.0.0.1:{port}"
        self.assertEqual(
            owner_calls,
            [
                (f"{CALLBACK}/started", f"Bearer {ATTEMPT_TOKEN}", owner_host),
                (f"{ACTIVITY_EVENTS}?pinId={PIN}&limit=8", f"Bearer {SOURCE_TOKEN}", owner_host),
                (RECEIPT, f"Bearer {READER_TOKEN}", owner_host),
            ],
        )
        self.assertEqual(trap_calls, [])
