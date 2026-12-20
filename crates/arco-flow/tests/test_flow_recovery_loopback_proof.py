"""Hermetic unit tests for the versioned loopback-only Flow #542 recovery proof."""

from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import unittest
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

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
        "NO_PROXY": "127.0.0.1",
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
            ("endpoint with path", {"AWS_ENDPOINT": "http://127.0.0.1:19000/path"}),
            ("session token", {"AWS_SESSION_TOKEN": "ambient-session"}),
            ("profile", {"AWS_PROFILE": "prod"}),
            ("endpoint url override", {"AWS_ENDPOINT_URL": "http://127.0.0.1:9000"}),
            ("wrong access key", {"AWS_ACCESS_KEY_ID": "AKIAIOSFODNN7EXAMPLE"}),
            ("ambient config file", {"AWS_CONFIG_FILE": "/tmp/aws-config"}),
            ("metadata enabled", {"AWS_EC2_METADATA_DISABLED": "false"}),
            ("proxy", {"HTTPS_PROXY": "http://proxy.invalid"}),
            ("Arco endpoint", {"ARCO_FLOW_COMPACTOR_URL": "https://compactor.invalid"}),
            ("unlisted provider variable", {"R2_ENDPOINT": "https://r2.invalid"}),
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
        reservation = {"Key": "reservation", "VersionId": "v-res", "IsLatest": True}
        snapshot = {"Key": "manifest/1", "VersionId": "v-snap", "IsLatest": True}
        base = {"versions": [reservation, snapshot], "deleteMarkers": []}
        proof.assert_authority_unchanged(base, json.loads(json.dumps(base)))
        for mutation in (
            {"versions": [{**reservation, "VersionId": "v-replacement"}, snapshot]},
            {"versions": [reservation, snapshot, {**snapshot, "Key": "manifest/2"}]},
        ):
            with self.subTest(mutation=mutation), self.assertRaises(AssertionError):
                proof.assert_authority_unchanged(base, {**base, **mutation})

    def test_pointer_head_requires_s3_not_found(self) -> None:
        absent = "An error occurred (404) when calling the HeadObject operation: Not Found"
        with patch.object(proof.subprocess, "run") as run:
            run.return_value = subprocess.CompletedProcess([], 254, "", absent + "\n")
            evidence = proof.assert_pointer_absent("aws", valid_s3_env(), "bucket", "pointer")
            self.assertEqual(evidence["diagnostic"], absent)
            for code, stderr in (
                (0, ""),
                (255, "Could not connect to the endpoint URL"),
                (254, "An error occurred (403) when calling the HeadObject operation: Forbidden"),
                (254, "An error occurred (404) when calling the GetObject operation: Not Found"),
                (2, absent),
            ):
                with self.subTest(code=code, stderr=stderr), self.assertRaises(AssertionError):
                    run.return_value = subprocess.CompletedProcess([], code, "", stderr)
                    proof.assert_pointer_absent("aws", valid_s3_env(), "bucket", "pointer")

    def test_provision_refusal_requires_normal_exit_and_exact_diagnostic(self) -> None:
        diagnostic = proof.missing_pointer_cli_diagnostic(["manifest/1"])
        accepted = subprocess.CompletedProcess([], 1, "", diagnostic + "\n")
        self.assertEqual(proof.assert_provision_refusal(accepted, diagnostic)["exitCode"], 1)
        for code, stderr in ((101, diagnostic), (-15, diagnostic), (1, diagnostic + "\nthread panicked")):
            with self.subTest(code=code, stderr=stderr), self.assertRaises(AssertionError):
                proof.assert_provision_refusal(subprocess.CompletedProcess([], code, "", stderr), diagnostic)

    def test_cut_binding_detects_pointer_and_predecessor_mismatch(self) -> None:
        first = f"{proof.MANIFESTS_PREFIX}{1:020d}.json"
        second = f"{proof.MANIFESTS_PREFIX}{2:020d}.json"
        manifests = {first: b"first", second: b"second"}
        cut = {
            "format_version": 1,
            "profile": "push",
            "tenant_id": proof.TENANT,
            "workspace_id": proof.PUSH_WS,
            "pointer": base64.b64encode(b"pointer"),
            "projection_sha256": "sha256:" + "f" * 64,
            "objects": {path: base64.b64encode(raw) for path, raw in manifests.items()},
        }
        proof.assert_exported_pointer_and_manifests(cut, b"pointer", manifests)
        with self.assertRaises(AssertionError):
            proof.assert_exported_pointer_and_manifests(cut, b"other pointer", manifests)
        with self.assertRaises(AssertionError):
            proof.assert_exported_pointer_and_manifests(cut, b"pointer", {**manifests, first: b"other predecessor"})

        with self.assertRaises(AssertionError):
            extra = {**cut["objects"], proof.MANIFESTS_PREFIX + "extra.json": base64.b64encode(b"extra")}
            proof.assert_exported_pointer_and_manifests({**cut, "objects": extra}, b"pointer", manifests)
        with self.assertRaises(AssertionError):
            proof.assert_exported_pointer_and_manifests(
                {**cut, "projection_sha256": "sha256:invalid"}, b"pointer", manifests
            )

    def test_cut_binding_covers_only_manifest_objects(self) -> None:
        manifest = f"{proof.MANIFESTS_PREFIX}{1:020d}.json"
        cut = {
            "format_version": 1,
            "profile": "push",
            "tenant_id": proof.TENANT,
            "workspace_id": proof.PUSH_WS,
            "pointer": base64.b64encode(b"pointer"),
            "projection_sha256": "sha256:" + "f" * 64,
            "objects": {
                manifest: base64.b64encode(b"manifest"),
                "ledger/orchestration/2026-12-15/event.json": base64.b64encode(b"event"),
                "state/orchestration/l0/revision/runs.digest.parquet": base64.b64encode(b"parquet"),
            },
        }
        proof.assert_exported_pointer_and_manifests(cut, b"pointer", {manifest: b"manifest"})

    def test_lock_pair_rejects_changes_to_other_bucket_keys_or_lock_history(self) -> None:
        lock = {"Key": proof.LOCK_KEY, "VersionId": "prior", "IsLatest": True}
        acquire = {**lock, "VersionId": "acquire", "IsLatest": False}
        release = {**lock, "VersionId": "release"}
        ledger = {"Key": "ledger/orchestration/event", "VersionId": "ledger", "IsLatest": True}
        intent = {"Key": "intents/run", "VersionId": "intent", "IsLatest": True}
        prior_history = {**lock, "VersionId": "old", "IsLatest": False}
        before = {"versions": [intent, ledger, prior_history, lock], "deleteMarkers": []}
        after = {
            **before,
            "versions": [intent, ledger, acquire, prior_history, {**lock, "IsLatest": False}, release],
        }
        self.assertEqual(proof.assert_lock_inventory_transition(before, after), (lock, acquire, release))
        for lost in (ledger, intent, prior_history, release):
            with self.subTest(lost=lost), self.assertRaises(AssertionError):
                mutated = {**after, "versions": [entry for entry in after["versions"] if entry != lost]}
                proof.assert_lock_inventory_transition(before, mutated)
        marker = {"Key": proof.LOCK_KEY, "VersionId": "marker", "IsLatest": False}
        with self.assertRaises(AssertionError):
            proof.assert_lock_inventory_transition(before, {**after, "deleteMarkers": [marker]})

    def test_lock_release_requires_a_single_sequence_increment_and_same_holder(self) -> None:
        start = datetime.fromisoformat("2026-12-15T12:00:00+00:00")
        finish = datetime.fromisoformat("2026-12-15T12:00:02+00:00")
        prior = {"holderId": "old", "sequenceNumber": 3, "expiresAt": "2026-12-15T11:59:59Z"}
        acquired = {
            "holderId": "new",
            "sequenceNumber": 4,
            "acquiredAt": "2026-12-15T12:00:01Z",
            "expiresAt": "2026-12-15T12:00:31Z",
        }
        released = {**acquired, "expiresAt": "2026-12-15T12:00:00.100Z"}
        proof.assert_lock_records(prior, acquired, released, start, finish)
        for mutation in (
            {"holderId": "other"},
            {"sequenceNumber": 6},
            {"expiresAt": "2026-12-15T12:00:31Z"},
        ):
            with self.subTest(mutation=mutation), self.assertRaises(AssertionError):
                proof.assert_lock_records(prior, acquired, {**released, **mutation}, start, finish)
        with self.assertRaises(AssertionError):
            proof.assert_lock_records(
                prior, {**acquired, "sequenceNumber": 5}, {**released, "sequenceNumber": 5}, start, finish
            )

    def test_restore_preserves_every_prior_version_and_marker(self) -> None:
        def entry(key, version, *, latest=False):
            return {"Key": key, "VersionId": version, "IsLatest": latest}

        key = "pointer"
        pending = entry(key, "pending")
        older_marker = entry(key, "deleted-older")
        loss = entry(key, "loss", latest=True)
        manifest = entry("manifest", "first", latest=True)
        previous = entry(key, "previous")
        restored = entry(key, "restored", latest=True)
        before = {"versions": [manifest, pending, previous], "deleteMarkers": [older_marker, loss]}
        after = {
            "versions": [manifest, pending, previous, restored],
            "deleteMarkers": [older_marker, {**loss, "IsLatest": False}],
        }
        proof.assert_pointer_transition(before, after, key, "deleteMarkers", "loss", "versions", "restored")
        for kind, lost in (("versions", pending), ("versions", manifest), ("deleteMarkers", older_marker)):
            with self.subTest(lost=lost), self.assertRaises(AssertionError):
                mutated = {**after, kind: [item for item in after[kind] if item != lost]}
                proof.assert_pointer_transition(before, mutated, key, "deleteMarkers", "loss", "versions", "restored")

    def test_stack_closes_logs_and_stops_compactor_when_api_spawn_fails(self) -> None:
        child = Mock()
        with (
            TemporaryDirectory() as tmp,
            patch.object(proof.subprocess, "Popen", side_effect=[child, OSError("spawn failed")]) as spawn,
            patch.object(proof.pilot, "ready"),
            patch.object(proof.pilot, "stop") as stop,
        ):
            with self.assertRaisesRegex(OSError, "spawn failed"):
                with proof.running_stack(
                    Path(tmp), Path("api"), Path("compactor"), valid_s3_env(), "bucket", proof.PUSH_WS
                ):
                    self.fail("stack unexpectedly started")
            stop.assert_called_once_with(child)
            self.assertEqual(spawn.call_count, 2)
            for call in spawn.call_args_list:
                self.assertTrue(call.kwargs["stdout"].closed)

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
