"""Unit and contract tests for the external DataFusion governed Delta reader.

These tests verify client-side pin verification, bounded range reassembly,
at-most-once preparation renewal, identity-change rejection, revocation handling,
ambient S3 credential refusal, and parity with crates/arco-api/tests/fixtures/
read_native_delta_snapshot.py.

Authoritative authorization and storage-governance enforcement are tested separately
against the real Arco server in crates/arco-api/tests/support/datafusion_delta_read.rs
and crates/arco-api/tests/support/delta_object_range.rs.
"""

from __future__ import annotations

import base64
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from urllib.parse import parse_qs, urlparse
from uuid import uuid4

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import governed_delta_datafusion_read as reader  # noqa: E402


def _load_existing_delta_verifier():
    path = REPO_ROOT / "crates/arco-api/tests/fixtures/read_native_delta_snapshot.py"
    source = path.read_text(encoding="utf-8")
    # Import only the pure verification constants/helpers without requiring deltalake.
    return source


def _make_snapshot_fixture(
    *,
    table_id: str,
    delta_version: int = 0,
    table_fingerprint: str = "1" * 64,
    delta_table_id: str = "d97c39b0-72c5-49b8-9f49-28fe5c9e5cee",
    log_bytes: bytes | None = None,
    data_bytes: bytes | None = None,
):
    log_path = f"_delta_log/{delta_version:020}.json"
    data_path = f"orders-{delta_version}.parquet"
    if log_bytes is None:
        log_bytes = (
            b'{"commitInfo":{"operation":"WRITE"}}\n'
            b'{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}\n'
        )
    if data_bytes is None:
        data_bytes = b"PAR1" + (b"x" * 600) + b"PAR1"

    objects_data = {
        log_path: log_bytes,
        data_path: data_bytes,
    }
    manifest = [
        {
            "path": path,
            "byte_size": len(raw),
            "sha256": hashlib.sha256(raw).hexdigest(),
        }
        for path, raw in objects_data.items()
    ]
    identity_body = {
        "format": "delta",
        "bundle_version": 1,
        "tenant": "tenant1",
        "workspace": "workspace1",
        "table_id": table_id,
        "table_fingerprint": table_fingerprint,
        "delta_table_id": delta_table_id,
        "delta_version": delta_version,
        "byte_size": sum(len(raw) for raw in objects_data.values()),
        "manifest_sha256": reader.canonical_digest(manifest),
    }
    identity = {
        **identity_body,
        "snapshot_id": reader.canonical_digest(identity_body),
    }
    versions = {
        path: hashlib.sha256(f"etag-{path}-v1".encode()).hexdigest()
        for path in objects_data
    }
    return identity, manifest, objects_data, versions


class _LoopbackContractStub:
    """Minimal loopback HTTP endpoint exercising client wire/error handling."""

    def __init__(self, table_id: str, token: str = "test-bearer-token") -> None:
        self.table_id = table_id
        self.token = token
        self.identity, self.manifest, self.objects_data, self.versions = (
            _make_snapshot_fixture(table_id=table_id)
        )
        self.active_prep_id: str | None = None
        self.prepare_calls = 0
        self.range_calls = 0
        self.expire_on_range_calls: set[int] = set()
        self.change_identity_on_prepare_call: int | None = None
        self.revoke_on_range_call: int | None = None
        self.revoke_on_prepare_call: int | None = None
        self.object_conflict_on_range_call: int | None = None
        self.drift_version_on_range_call: int | None = None
        self.omit_no_store_on_range = False
        self.server: ThreadingHTTPServer | None = None
        self.thread: threading.Thread | None = None

    def __enter__(self) -> _LoopbackContractStub:
        stub = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args: object) -> None:
                pass

            def _send_json(
                self, status: int, body: dict, *, no_store: bool = True
            ) -> None:
                raw = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                if no_store and status == 200:
                    self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(raw)

            def _check_auth(self) -> bool:
                if self.headers.get("Authorization") != f"Bearer {stub.token}":
                    self._send_json(
                        401,
                        {"error": {"error_code": "UNAUTHENTICATED", "message": "bad_jwt"}},
                    )
                    return False
                return True

            def do_GET(self) -> None:
                if not self._check_auth():
                    return
                parsed = urlparse(self.path)
                if parsed.path != "/api/2.1/unity-catalog/extensions/tables":
                    self._send_json(404, {"error": {"error_code": "NOT_FOUND", "message": "not_found"}})
                    return
                qs = parse_qs(parsed.query)
                if qs == {"catalog_name": ["default"], "schema_name": ["analytics"]}:
                    self._send_json(
                        200,
                        {
                            "tables": [
                                {
                                    "table_id": stub.table_id,
                                    "name": "orders",
                                    "format": "delta",
                                }
                            ]
                        },
                    )
                else:
                    self._send_json(200, {"tables": []})

            def do_POST(self) -> None:
                if not self._check_auth():
                    return
                length = int(self.headers.get("Content-Length", "0"))
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                prepare_path = f"/api/2.1/unity-catalog/extensions/delta-preview/{stub.table_id}/prepare"
                objects_path = f"/api/2.1/unity-catalog/extensions/delta-preview/{stub.table_id}/objects"

                if self.path == prepare_path:
                    stub.prepare_calls += 1
                    if stub.revoke_on_prepare_call == stub.prepare_calls:
                        self._send_json(
                            403,
                            {
                                "error": {
                                    "error_code": "FORBIDDEN",
                                    "message": "credential_scope_denied:authz_absence_of_allow",
                                }
                            },
                        )
                        return
                    if stub.change_identity_on_prepare_call == stub.prepare_calls:
                        changed, _, _, _ = _make_snapshot_fixture(
                            table_id=stub.table_id,
                            table_fingerprint="2" * 64,
                        )
                        stub.active_prep_id = str(uuid4())
                        self._send_json(
                            200,
                            {
                                "preparation_id": stub.active_prep_id,
                                "expires_in_seconds": 60,
                                "input_identity": changed,
                            },
                        )
                        return
                    stub.active_prep_id = str(uuid4())
                    self._send_json(
                        200,
                        {
                            "preparation_id": stub.active_prep_id,
                            "expires_in_seconds": 60,
                            "input_identity": stub.identity,
                        },
                    )
                    return

                if self.path == objects_path:
                    if payload.get("preparation_id") != stub.active_prep_id:
                        self._send_json(
                            409,
                            {
                                "error": {
                                    "error_code": "CONFLICT",
                                    "message": reader.PREPARATION_EXPIRED_MESSAGE,
                                }
                            },
                        )
                        return
                    action = payload["request"]
                    if action["action"] == "list":
                        self._send_json(
                            200,
                            {
                                "input_identity": stub.identity,
                                "objects": stub.manifest,
                            },
                        )
                        return
                    if action["action"] == "range":
                        stub.range_calls += 1
                        if stub.revoke_on_range_call == stub.range_calls:
                            self._send_json(
                                403,
                                {
                                    "error": {
                                        "error_code": "FORBIDDEN",
                                        "message": "credential_scope_denied:authz_absence_of_allow",
                                    }
                                },
                            )
                            return
                        if stub.range_calls in stub.expire_on_range_calls:
                            stub.active_prep_id = None
                            self._send_json(
                                409,
                                {
                                    "error": {
                                        "error_code": "CONFLICT",
                                        "message": reader.PREPARATION_EXPIRED_MESSAGE,
                                    }
                                },
                            )
                            return
                        if stub.object_conflict_on_range_call == stub.range_calls:
                            self._send_json(
                                409,
                                {
                                    "error": {
                                        "error_code": "CONFLICT",
                                        "message": "delta_read_object_identity_mismatch",
                                    }
                                },
                            )
                            return
                        path = action["path"]
                        start, end = action["start"], action["end"]
                        raw = stub.objects_data[path]
                        member = next(m for m in stub.manifest if m["path"] == path)
                        ver = stub.versions[path]
                        if stub.drift_version_on_range_call == stub.range_calls:
                            ver = "f" * 64
                        self._send_json(
                            200,
                            {
                                "input_identity": stub.identity,
                                "object": member,
                                "object_version_sha256": ver,
                                "range": {"start": start, "end": end},
                                "data_base64": base64.b64encode(raw[start:end]).decode("ascii"),
                            },
                            no_store=not stub.omit_no_store_on_range,
                        )
                        return

                self._send_json(404, {"error": {"error_code": "NOT_FOUND", "message": "unknown"}})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return self

    @property
    def base_url(self) -> str:
        assert self.server is not None
        host, port = self.server.server_address
        return f"http://{host}:{port}"

    def __exit__(self, *_exc: object) -> None:
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()


class GovernedDeltaDataFusionReaderTests(unittest.TestCase):
    def test_parity_with_existing_native_delta_verifier(self) -> None:
        source = _load_existing_delta_verifier()
        self.assertIn("MAX_OBJECT_BYTES = 8 * 1024 * 1024", source)
        self.assertEqual(reader.MAX_OBJECT_BYTES, 8 * 1024 * 1024)
        self.assertIn(r'DATA_PATH = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\.parquet")', source)
        self.assertEqual(reader.DATA_PATH.pattern, r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\.parquet")

    def test_refuses_ambient_storage_and_proxy_credentials(self) -> None:
        reader.ensure_no_ambient_storage_credentials({"PATH": "/usr/bin"})
        for key in (
            "AWS_ACCESS_KEY_ID",
            "aws_secret_access_key",
            "AWS_ENDPOINT_URL",
            "S3_ENDPOINT",
            "GOOGLE_APPLICATION_CREDENTIALS",
            "AZURE_STORAGE_KEY",
            "HTTP_PROXY",
            "https_proxy",
        ):
            with self.assertRaises(reader.AmbientCredentialError):
                reader.ensure_no_ambient_storage_credentials({"PATH": "/usr/bin", key: "value"})

    def test_sql_and_table_name_validation(self) -> None:
        self.assertEqual(
            reader.parse_full_table_name("default.analytics.orders"),
            ("default", "analytics", "orders"),
        )
        for bad in ("orders", "analytics.orders", "a.b.c.d", "default..orders", "default.a/../b"):
            with self.assertRaises(reader.ProofError):
                reader.parse_full_table_name(bad)
        self.assertEqual(reader.validate_sql_query("  SELECT 1; "), "SELECT 1")
        for bad_sql in ("DELETE FROM orders", "SELECT 1; DROP TABLE orders", ""):
            with self.assertRaises(reader.ProofError):
                reader.validate_sql_query(bad_sql)

    def test_manifest_rejects_traversal_and_digest_tampering(self) -> None:
        table_id = str(uuid4())
        identity, manifest, _, _ = _make_snapshot_fixture(table_id=table_id)
        verified, logs = reader.verify_manifest(manifest, identity, 0)
        self.assertEqual(verified, manifest)
        self.assertEqual(logs, {"_delta_log/00000000000000000000.json"})

        bad_path = [manifest[0], {**manifest[1], "path": "../escape.parquet"}]
        with self.assertRaises(reader.IntegrityVerificationError):
            reader.verify_manifest(bad_path, identity, 0)

        tampered_identity = {**identity, "manifest_sha256": "0" * 64}
        with self.assertRaises(reader.IntegrityVerificationError):
            reader.verify_manifest(manifest, tampered_identity, 0)

    def test_chunked_assembly_and_single_same_pin_renewal(self) -> None:
        table_id = str(uuid4())
        executor_calls = []

        def fake_executor(files, logs, identity, version, alias, sql):
            executor_calls.append((sorted(files.keys()), logs, version, alias, sql))
            return {
                "delta_table_id": identity["delta_table_id"],
                "delta_version": version,
                "active_files": sorted(set(files.keys()) - logs),
                "rows": [{"order_count": 2, "total_cents": 800}],
                "row_count": 1,
                "row_digest_sha256": reader.canonical_digest([{"order_count": 2, "total_cents": 800}]),
                "dependencies": {"deltalake": "stub", "datafusion": "stub", "pyarrow": "stub"},
            }

        with _LoopbackContractStub(table_id) as stub:
            # Force expiration on the 2nd range call (mid-transfer).
            stub.expire_on_range_calls = {2}
            result = reader.run_governed_delta_datafusion_read(
                base_url=stub.base_url,
                full_name="default.analytics.orders",
                delta_version=0,
                token=stub.token,
                sql="SELECT COUNT(*) AS order_count, SUM(amount_cents) AS total_cents FROM orders",
                chunk_bytes=200,
                env={"PATH": "/usr/bin"},
                query_executor=fake_executor,
            )
            self.assertEqual(stub.prepare_calls, 2)
            self.assertEqual(result["renewal_count"], 1)
            self.assertEqual(len(result["preparation_ids"]), 2)
            self.assertNotEqual(result["preparation_ids"][0], result["preparation_ids"][1])
            self.assertEqual(result["table_id"], table_id)
            self.assertEqual(result["rows"], [{"order_count": 2, "total_cents": 800}])
            self.assertEqual(len(executor_calls), 1)

    def test_second_expiration_exceeds_single_renewal_limit(self) -> None:
        table_id = str(uuid4())
        with _LoopbackContractStub(table_id) as stub:
            stub.expire_on_range_calls = {2, 4}
            with self.assertRaises(reader.RenewalLimitExceededError):
                reader.run_governed_delta_datafusion_read(
                    base_url=stub.base_url,
                    full_name="default.analytics.orders",
                    delta_version=0,
                    token=stub.token,
                    sql="SELECT 1",
                    chunk_bytes=200,
                    env={"PATH": "/usr/bin"},
                    query_executor=lambda *_a: self.fail("must not execute after renewal limit"),
                )
            self.assertEqual(stub.prepare_calls, 2)

    def test_renewal_rejects_input_identity_change(self) -> None:
        table_id = str(uuid4())
        with _LoopbackContractStub(table_id) as stub:
            stub.expire_on_range_calls = {2}
            stub.change_identity_on_prepare_call = 2
            with self.assertRaises(reader.IdentityChangedOnRenewalError):
                reader.run_governed_delta_datafusion_read(
                    base_url=stub.base_url,
                    full_name="default.analytics.orders",
                    delta_version=0,
                    token=stub.token,
                    sql="SELECT 1",
                    chunk_bytes=200,
                    env={"PATH": "/usr/bin"},
                    query_executor=lambda *_a: self.fail("must not execute after identity change"),
                )
            self.assertEqual(stub.prepare_calls, 2)

    def test_denial_before_remaining_disclosure_never_renews(self) -> None:
        table_id = str(uuid4())
        with _LoopbackContractStub(table_id) as stub:
            stub.revoke_on_range_call = 2
            with self.assertRaises(reader.AuthorizationDeniedError) as caught:
                reader.run_governed_delta_datafusion_read(
                    base_url=stub.base_url,
                    full_name="default.analytics.orders",
                    delta_version=0,
                    token=stub.token,
                    sql="SELECT 1",
                    chunk_bytes=200,
                    env={"PATH": "/usr/bin"},
                    query_executor=lambda *_a: self.fail("must not execute after 403"),
                )
            self.assertEqual(caught.exception.http_status, 403)
            self.assertEqual(stub.prepare_calls, 1)

    def test_denial_before_renewal_fails_closed(self) -> None:
        table_id = str(uuid4())
        with _LoopbackContractStub(table_id) as stub:
            stub.expire_on_range_calls = {2}
            stub.revoke_on_prepare_call = 2
            with self.assertRaises(reader.AuthorizationDeniedError) as caught:
                reader.run_governed_delta_datafusion_read(
                    base_url=stub.base_url,
                    full_name="default.analytics.orders",
                    delta_version=0,
                    token=stub.token,
                    sql="SELECT 1",
                    chunk_bytes=200,
                    env={"PATH": "/usr/bin"},
                    query_executor=lambda *_a: self.fail("must not execute after renewal denial"),
                )
            self.assertEqual(caught.exception.http_status, 403)
            self.assertEqual(stub.prepare_calls, 2)

    def test_non_expiry_conflict_and_version_drift_and_missing_no_store_fail_closed(self) -> None:
        table_id = str(uuid4())
        with _LoopbackContractStub(table_id) as stub:
            stub.object_conflict_on_range_call = 2
            with self.assertRaises(reader.PinConflictError):
                reader.run_governed_delta_datafusion_read(
                    base_url=stub.base_url,
                    full_name="default.analytics.orders",
                    delta_version=0,
                    token=stub.token,
                    sql="SELECT 1",
                    chunk_bytes=200,
                    env={"PATH": "/usr/bin"},
                )
            self.assertEqual(stub.prepare_calls, 1)

        with _LoopbackContractStub(table_id) as stub:
            stub.drift_version_on_range_call = 3
            with self.assertRaises(reader.IntegrityVerificationError):
                reader.run_governed_delta_datafusion_read(
                    base_url=stub.base_url,
                    full_name="default.analytics.orders",
                    delta_version=0,
                    token=stub.token,
                    sql="SELECT 1",
                    chunk_bytes=200,
                    env={"PATH": "/usr/bin"},
                )

        with _LoopbackContractStub(table_id) as stub:
            stub.omit_no_store_on_range = True
            with self.assertRaises(reader.IntegrityVerificationError):
                reader.run_governed_delta_datafusion_read(
                    base_url=stub.base_url,
                    full_name="default.analytics.orders",
                    delta_version=0,
                    token=stub.token,
                    sql="SELECT 1",
                    chunk_bytes=200,
                    env={"PATH": "/usr/bin"},
                )

    def test_materialize_verified_delta_dir_blocks_escape(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            reader.materialize_verified_delta_dir(
                root,
                {
                    "_delta_log/00000000000000000000.json": b"{}\n",
                    "orders-0.parquet": b"PAR1",
                },
            )
            self.assertEqual((root / "orders-0.parquet").read_bytes(), b"PAR1")

        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(reader.IntegrityVerificationError):
                reader.materialize_verified_delta_dir(
                    Path(tmp),
                    {"../outside.parquet": b"PAR1"},
                )


if __name__ == "__main__":
    unittest.main()
