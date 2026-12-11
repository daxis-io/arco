"""Check both hosted preflights with fake S3 inventory and reads, without network or binaries."""

import io
import json
import subprocess
import sys
import time
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.dont_write_bytecode = True
import worker_pull_native_delta_recovery_proof as native
from qualify_hosted_s3 import BUCKET, OWNER, Inventory, evidence_root, run

RUN = "20261210t180000z-12345678"
ROOT = evidence_root(RUN)
MARKERS = {
    "bootstrap-reservation.v1": b"v1",
    "manifest.pointer.json": b'{"bootstrap":"pending-v1"}',
}
TAG = '"fixture-etag"'
SESSION = {
    "AccessKeyId": "ASIA0000000000000000",
    "SecretAccessKey": "dummy-secret",
    "SessionToken": "dummy-token",
    "Expiration": (datetime.now(UTC) + timedelta(minutes=10)).isoformat(),
}
ENV = native.pilot.session_environment(SESSION, datetime.now(UTC))


class Provider:
    def __init__(self, prefix):
        self.prefix = prefix + "/"
        self.objects = {
            self.prefix
            + "tenant=proof/workspace=wake/state/orchestration/"
            + name: body
            for name, body in MARKERS.items()
        }
        self.listing = {
            "Name": BUCKET,
            "Prefix": self.prefix,
            "IsTruncated": False,
            "KeyCount": 2,
            "Contents": [
                {"Key": key, "Size": len(body), "ETag": TAG}
                for key, body in self.objects.items()
            ],
        }
        self.events = []
        self.body = None
        self.metadata = {}
        self.failure = None

    def __call__(self, command, **options):
        def value(flag):
            return command[command.index(flag) + 1]

        assert value("--bucket") == BUCKET and value("--expected-bucket-owner") == OWNER
        assert value("--region") == "us-east-2"
        assert options["env"] == ENV and 0 < options["timeout"] <= 12
        assert "--endpoint-url" not in command
        operation = command[command.index("s3api") + 1]
        self.events.append(operation)
        if operation == self.failure:
            return subprocess.CompletedProcess(command, 1, "", "fixture read failed")
        if operation == "list-objects-v2":
            assert value("--prefix") == self.prefix
            assert value("--max-keys") == "2" and "--no-paginate" in command
            result = self.listing
        else:
            assert operation == "get-object" and value("--if-match") == TAG
            assert "--version-id" not in command
            body = self.objects[value("--key")]
            assert value("--range") == f"bytes=0-{len(body)}"
            size = len(body)
            Path(command[-1]).write_bytes(body if self.body is None else self.body)
            result = {
                "ContentLength": size,
                "ContentRange": f"bytes 0-{size - 1}/{size}",
                "ETag": TAG,
                "VersionId": "fixture-version",
                **self.metadata,
            }
        return subprocess.CompletedProcess(command, 0, json.dumps(result), "")


class HostedProvisioningTests(unittest.TestCase):
    def test_rejects_ambiguous_or_off_scope_inventory_before_reads(self):
        def change_key(state, old, new):
            state["Contents"][0]["Key"] = state["Contents"][0]["Key"].replace(old, new)

        for name, change in {
            "missing": lambda state: state["Contents"].pop(),
            "extra": lambda state: state["Contents"].append({"Key": ROOT + "/lock"}),
            "duplicate": lambda state: state["Contents"].__setitem__(
                1, state["Contents"][0]
            ),
            "truncated": lambda state: state.update(IsTruncated=True),
            "missing flag": lambda state: state.pop("IsTruncated"),
            "continuation": lambda state: state.update(NextContinuationToken="more"),
            "pagination": lambda state: state.update(NextToken="more"),
            "grouped": lambda state: state.update(
                CommonPrefixes=[{"Prefix": ROOT + "/nested"}]
            ),
            "wrong count": lambda state: state.update(KeyCount=1),
            "malformed count": lambda state: state.update(KeyCount=2.0),
            "wrong scope": lambda state: change_key(
                state, "workspace=wake", "workspace=other"
            ),
            "sibling": lambda state: change_key(state, "/race/", "/reply-loss/"),
            "wrong prefix": lambda state: state.update(Prefix=ROOT + "/"),
            "wrong bucket": lambda state: state.update(Name="wrong-bucket"),
            "malformed entry": lambda state: state["Contents"].__setitem__(0, "bad"),
            "oversized listing entry": lambda state: state["Contents"][0].update(
                Size=1024
            ),
        }.items():
            with self.subTest(name=name), TemporaryDirectory() as directory:
                provider = Provider(ROOT + "/race")
                change(provider.listing)
                with (
                    patch("qualify_hosted_s3.subprocess.run", side_effect=provider),
                    self.assertRaises(RuntimeError),
                ):
                    self.inventory().verify_provisioned(ROOT + "/race", Path(directory))
                self.assertEqual(provider.events, ["list-objects-v2"])

    def test_rejects_invalid_marker_reads(self):
        for name, body, metadata, failure in (
            ("malformed body", b"xx", {}, None),
            ("oversized body", b"v1x", {}, None),
            ("truncated body", b"v", {}, None),
            ("oversized range total", None, {"ContentRange": "bytes 0-1/500"}, None),
            ("length mismatch", None, {"ContentLength": 3}, None),
            ("changed etag", None, {"ETag": '"different-etag"'}, None),
            ("failed read", None, {}, "get-object"),
            ("failed inventory", None, {}, "list-objects-v2"),
        ):
            with self.subTest(name=name), TemporaryDirectory() as directory:
                provider = Provider(ROOT)
                provider.body, provider.metadata, provider.failure = (
                    body,
                    metadata,
                    failure,
                )
                with (
                    patch("qualify_hosted_s3.subprocess.run", side_effect=provider),
                    self.assertRaises(RuntimeError),
                ):
                    self.inventory().verify_provisioned(ROOT, Path(directory))

    def test_marker_reads_have_a_separate_fixed_budget(self):
        inventory = self.inventory()
        with TemporaryDirectory() as directory:
            for name in ("race", "reply-loss"):
                prefix = ROOT + "/" + name
                provider = Provider(prefix)
                with patch("qualify_hosted_s3.subprocess.run", side_effect=provider):
                    inventory.verify_provisioned(prefix, Path(directory))
            with patch("qualify_hosted_s3.subprocess.run") as provider:
                with self.assertRaisesRegex(RuntimeError, "provisioning read limit"):
                    inventory.verify_provisioned(
                        ROOT + "/rivers-retry", Path(directory)
                    )
                provider.assert_not_called()
        self.assertEqual((inventory.calls, inventory.provisioning_reads), (2, 4))

    def test_hosted_case_verifies_before_seeding(self):
        for reject in (False, True):
            with self.subTest(reject=reject), TemporaryDirectory() as directory:
                binary = Path(__file__)
                args = SimpleNamespace(
                    run=RUN,
                    output=Path(directory) / "case",
                    binary=binary,
                    expected_binary_sha256=native.pilot.sha256(binary),
                    validate_only=False,
                    case=["race"],
                )
                provider = Provider(ROOT + "/race")
                self.replace_pointer(provider, reject)

                def seed(case, provider=provider):
                    self.assertEqual(case.prefix, ROOT + "/race")
                    self.assertEqual(
                        provider.events, ["list-objects-v2", "get-object", "get-object"]
                    )
                    return {}

                def verify(inventory, _case):
                    self.assertEqual(inventory.calls, 1)
                    self.assertEqual(inventory.provisioning_reads, 2)
                    return {}

                scenario = Mock(side_effect=seed)
                with (
                    patch("qualify_hosted_s3.shutil.which", return_value=str(binary)),
                    patch("qualify_hosted_s3.subprocess.run", side_effect=provider),
                    patch("qualify_hosted_s3.SCENARIOS", {"race": scenario}),
                    patch.object(
                        Inventory, "verify", autospec=True, side_effect=verify
                    ) as final,
                ):
                    self.assertEqual(run(args, ENV), int(reject))
                self.assertEqual(scenario.call_count, int(not reject))
                self.assertEqual(final.call_count, int(not reject))
                self.assertEqual(
                    provider.events, ["list-objects-v2", "get-object", "get-object"]
                )
                receipt = json.loads((args.output / "receipt.json").read_text())
                self.assertEqual(
                    (receipt["inventoryCalls"], receipt["provisioningReads"]), (1, 2)
                )

    def test_native_hosted_run_verifies_before_catalog_provision_or_seed(self):
        for catalog in (False, True):
            for reject in (False, True):
                with (
                    self.subTest(catalog=catalog, reject=reject),
                    TemporaryDirectory() as directory,
                ):
                    binary = Path(__file__).resolve()
                    sha = native.pilot.sha256(binary)
                    output = Path(directory) / "proof"
                    argv = [
                        str(binary),
                        str(binary),
                        str(binary),
                        str(output),
                        "--api-sha256",
                        sha,
                        "--seeder-sha256",
                        sha,
                        "--hosted-run",
                        RUN,
                        "--placed",
                    ]
                    if catalog:
                        argv += [
                            "--native-provision",
                            "--worker",
                            str(binary),
                            "--worker-sha256",
                            sha,
                        ]
                    provider = Provider(ROOT)
                    self.replace_pointer(provider, reject)

                    def exercise(
                        _root,
                        _api,
                        _seeder,
                        _aws,
                        _env,
                        bucket,
                        placed,
                        prefix,
                        *,
                        catalog=catalog,
                        provider=provider,
                        **options,
                    ):
                        self.assertEqual((bucket, placed, prefix), (BUCKET, True, ROOT))
                        self.assertEqual(options["native_provision"], catalog)
                        self.assertEqual(
                            provider.events,
                            ["list-objects-v2", "get-object", "get-object"],
                        )
                        return {}

                    writer = Mock(side_effect=exercise)
                    with (
                        patch.object(sys, "argv", argv),
                        patch.object(
                            sys,
                            "stdin",
                            SimpleNamespace(
                                buffer=io.BytesIO(json.dumps(SESSION).encode())
                            ),
                        ),
                        patch("qualify_hosted_s3.subprocess.run", side_effect=provider),
                        patch.object(native.shutil, "which", return_value=str(binary)),
                        patch.object(native, "exercise", writer),
                    ):
                        if reject:
                            with self.assertRaises(RuntimeError):
                                native.main()
                        else:
                            native.main()
                    self.assertEqual(writer.call_count, int(not reject))
                    self.assertEqual(
                        provider.events, ["list-objects-v2", "get-object", "get-object"]
                    )

    @staticmethod
    def inventory():
        return Inventory("/fixture/aws", ENV, time.monotonic() + 5)

    @staticmethod
    def replace_pointer(provider, reject):
        if reject:
            key = next(
                key
                for key in provider.objects
                if key.endswith("/manifest.pointer.json")
            )
            # Same size as pending, so selected/malformed state must fail at the wire check.
            provider.objects[key] = b'{"manifest_id":"selected"}'
            assert len(provider.objects[key]) == len(MARKERS["manifest.pointer.json"])


if __name__ == "__main__":
    unittest.main()
