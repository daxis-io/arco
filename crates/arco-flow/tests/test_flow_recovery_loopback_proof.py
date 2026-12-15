"""Hermetic unit tests for the versioned loopback-only Flow #542 recovery proof."""

from __future__ import annotations

import base64
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

sys.dont_write_bytecode = True

TESTS_DIR = Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

import flow_recovery_loopback_proof as proof  # noqa: E402


def valid_s3_env() -> dict[str, str]:
    return {
        "PATH": os.defpath,
        "AWS_ACCESS_KEY_ID": proof.MINIO_USER,
        "AWS_SECRET_ACCESS_KEY": proof.MINIO_PASSWORD,
        "AWS_ENDPOINT": "http://127.0.0.1:19000",
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        "AWS_CONFIG_FILE": os.devnull,
    }


class FlowRecoveryLoopbackGuardsTests(unittest.TestCase):
    def test_clean_environment_is_accepted(self) -> None:
        proof.reject_ambient_provider_env({"PATH": "/usr/bin:/bin", "HOME": "/tmp/clean"})

    def test_rejects_ambient_provider_and_proxy_variables_without_leaking_values(self) -> None:
        sentinel = "super-secret-ambient-value-do-not-echo"
        for key in (
            "AWS_PROFILE",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_ENDPOINT",
            "AWS_ENDPOINT_URL",
            "AWS_ENDPOINT_URL_S3",
            "AWS_CONFIG_FILE",
            "AWS_SHARED_CREDENTIALS_FILE",
            "GOOGLE_APPLICATION_CREDENTIALS",
            "GCP_PROJECT",
            "CLOUDSDK_CORE_PROJECT",
            "AZURE_STORAGE_ACCOUNT_NAME",
            "ARCO_TEST_R2_BUCKET",
            "ARCO_PULL_TEST_MODE",
            "ARCO_STORAGE_BUCKET",
            "ARCO_ORCH_COMPACTOR_URL",
            "ARCO_FLOW_COMPACTOR_URL",
            "ARCO_FLOW_WORKER_PULL_PILOT_PATH",
            "http_proxy",
            "HTTPS_PROXY",
            "ALL_PROXY",
        ):
            with self.subTest(key=key):
                with self.assertRaises(RuntimeError) as ctx:
                    proof.reject_ambient_provider_env({"PATH": "/usr/bin", key: sentinel})
                message = str(ctx.exception)
                self.assertIn(key, message)
                self.assertNotIn(sentinel, message)

    def test_loopback_url_guard(self) -> None:
        proof.assert_loopback_url("http://127.0.0.1:5187/health")
        proof.assert_loopback_url("http://127.0.0.1:9000")
        for bad in (
            "https://127.0.0.1:9000",
            "http://localhost:9000",
            "http://0.0.0.0:9000",
            "http://127.0.0.1/no-port",
            "http://user:pass@127.0.0.1:9000/",
            "https://s3.us-east-2.amazonaws.com/bucket",
            "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
        ):
            with self.subTest(url=bad):
                with self.assertRaises(ValueError):
                    proof.assert_loopback_url(bad)

    def test_loopback_s3_env_guard(self) -> None:
        proof.assert_loopback_s3_env(valid_s3_env())
        for label, mutation in (
            ("non-loopback endpoint", {"AWS_ENDPOINT": "https://s3.amazonaws.com"}),
            ("session token", {"AWS_SESSION_TOKEN": "ambient-session"}),
            ("profile", {"AWS_PROFILE": "prod"}),
            ("endpoint url override", {"AWS_ENDPOINT_URL": "http://127.0.0.1:9000"}),
            ("wrong access key", {"AWS_ACCESS_KEY_ID": "AKIAIOSFODNN7EXAMPLE"}),
            ("ambient config file", {"AWS_CONFIG_FILE": "/tmp/aws-config"}),
            ("metadata enabled", {"AWS_EC2_METADATA_DISABLED": "false"}),
        ):
            with self.subTest(case=label):
                env = {**valid_s3_env(), **mutation}
                with self.assertRaises(ValueError):
                    proof.assert_loopback_s3_env(env)

    def test_missing_pointer_conflict_validator(self) -> None:
        snapshots = [
            "state/orchestration/manifests/00000000000000000001.json",
            "state/orchestration/manifests/00000000000000000002.json",
        ]
        msg = proof.expected_missing_pointer_message(list(reversed(snapshots)))
        self.assertEqual(
            msg,
            "orchestration manifest pointer is missing; bootstrap refused "
            '(observed canonical snapshots: ["state/orchestration/manifests/00000000000000000001.json", '
            '"state/orchestration/manifests/00000000000000000002.json"])',
        )
        observed = proof.assert_missing_pointer_conflict(
            "apiGetRun", 409, {"code": "CONFLICT", "message": msg}, snapshots
        )
        self.assertEqual(observed["httpStatus"], 409)
        self.assertEqual(observed["code"], "CONFLICT")
        for status, body in (
            (500, {"code": "CONFLICT", "message": msg}),
            (409, {"code": "INTERNAL", "message": msg}),
            (409, {"code": "CONFLICT", "message": "different message"}),
        ):
            with self.assertRaises(AssertionError):
                proof.assert_missing_pointer_conflict("bad", status, body, snapshots)

    def test_authority_unchanged_detects_reservation_or_snapshot_mutation(self) -> None:
        base = {
            "reservationVersions": [["v-res-1", '"etag-res"', True]],
            "reservationDeleteMarkers": [],
            "pointerVersions": [["v-ptr-1", '"etag-1"', False]],
            "pointerDeleteMarkers": [["v-del-1", True]],
            "snapshots": {
                "tenant=proof/workspace=flow-push/state/orchestration/manifests/00000000000000000001.json": [
                    ["v-snap-1", '"etag-s1"', True]
                ]
            },
            "snapshotDeleteMarkers": [],
        }
        proof.assert_authority_unchanged(base, json.loads(json.dumps(base)))
        mutated_res = {**base, "reservationVersions": [["v-res-2", '"etag-res-2"', True]]}
        with self.assertRaises(AssertionError):
            proof.assert_authority_unchanged(base, mutated_res)
        mutated_snap = {
            **base,
            "snapshots": {
                **base["snapshots"],
                "tenant=proof/workspace=flow-push/state/orchestration/manifests/00000000000000000002.json": [
                    ["v-snap-2", '"etag-s2"', True]
                ],
            },
        }
        with self.assertRaises(AssertionError):
            proof.assert_authority_unchanged(base, mutated_snap)

    def test_worker_pull_cut_probe_encodes_pointer_and_manifest(self) -> None:
        pointer = b'{"manifest_id":"00000000000000000003"}'
        manifest_path = "state/orchestration/manifests/00000000000000000003.json"
        manifest = b'{"manifest_id":"00000000000000000003","worker_pull":{}}'
        encoded = proof.build_worker_pull_cut_probe("flow-pull", pointer, manifest_path, manifest)
        doc = json.loads(encoded)
        self.assertEqual(doc["format_version"], 1)
        self.assertEqual(doc["profile"], "push")
        self.assertEqual(doc["tenant_id"], proof.TENANT)
        self.assertEqual(doc["workspace_id"], "flow-pull")
        self.assertEqual(base64.b64decode(doc["pointer"]), pointer)
        self.assertEqual(base64.b64decode(doc["objects"][manifest_path]), manifest)

    def test_cli_validate_guards_and_rejects_hosted_flags(self) -> None:
        script = str(TESTS_DIR / "flow_recovery_loopback_proof.py")
        clean = {"PATH": os.environ.get("PATH", os.defpath)}
        ok = subprocess.run(
            [sys.executable, "-B", script, "--validate-guards"],
            env=clean,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(ok.returncode, 0, ok.stderr)

        ambient = subprocess.run(
            [sys.executable, "-B", script, "--validate-guards"],
            env={**clean, "AWS_PROFILE": "ambient-prod"},
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(ambient.returncode, 0)
        self.assertIn("AWS_PROFILE", ambient.stderr)
        self.assertNotIn("ambient-prod", ambient.stderr)

        for forbidden_flag in ("--r2", "--hosted"):
            rejected = subprocess.run(
                [sys.executable, "-B", script, forbidden_flag],
                env=clean,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(rejected.returncode, 0)


if __name__ == "__main__":
    unittest.main()
