"""Exercise the AWS launcher with only a synthetic operator and actor."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from test_catalog_shared_selector_s3 import journal, race, restart

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / ".github/scripts"))
import catalog_shared_selector_aws as aws
from catalog_shared_selector_s3 import verify_http

PREFIX = "approved/catalog-shared-selector-" + "1" * 32
SCOPE = dict(owner="123456789012", region="us-west-2", bucket="synthetic-staging",
             endpoint="https://s3.us-west-2.amazonaws.com", namespace="approved/",
             actor_principal="synthetic-actor", inventory_principal="synthetic-inventory")
EMPTY = dict(Prefix=PREFIX + "/", IsTruncated=False, Versions=[], DeleteMarkers=[])


def admission():
    return dict(scope=SCOPE, prefix=PREFIX, actor_principal=SCOPE["actor_principal"],
                inventory_principal=SCOPE["inventory_principal"], inventory=EMPTY,
                tls=dict(endpoint=SCOPE["endpoint"], version="TLSv1.3"), admission=aws.PROOF,
                expires=int(time.time()) + 600, session={key: "synthetic-secret" for key in aws.CREDENTIALS})


def synthetic_result():
    direct, first = race(True)
    attached, second = race()
    recovery, process = restart()

    def physical(line):
        return (line.replace("tenant=synthetic/workspace=direct-first", "tenant=synthetic-tenant/workspace=direct-wins")
                .replace("tenant=synthetic/workspace=attachment-first", "tenant=synthetic-tenant/workspace=attachment-wins")
                .replace("tenant=synthetic/workspace=process-gap", "tenant=synthetic-tenant/workspace=process-gap"))

    log, latest, versions = [], {}, []
    for line in map(physical, journal(first + second + process)):
        if line.startswith("selector-s3-put "):
            put = json.loads(line.removeprefix("selector-s3-put "))
            row = dict(pid=put["pid"], method="PUT")
            log += ["selector-s3-http-send " + json.dumps(row | {"key": put["key"]}),
                    "selector-s3-http-response " + json.dumps(row | {"retry": 0, "status": put["status"]})]
            if put["status"] == 200:
                key = PREFIX + "/" + put["key"]
                if key in latest:
                    latest[key]["IsLatest"] = False
                version = put["observed"]
                latest[key] = dict(Key=key, ETag=version["e_tag"], VersionId=version["version"], IsLatest=True)
                versions.append(latest[key])
        log.append(line)
    for method in ("HEAD", "GET"):
        row = dict(pid=42, method=method)
        log += ["selector-s3-http-send " + json.dumps(row | {"key": physical(direct["selector_key"])}),
                "selector-s3-http-response " + json.dumps(row | {"retry": 0, "status": 200})]
    log += [physical("catalog-shared-selector " + json.dumps(row)) for row in (direct, attached)]
    log += [physical("selector-s3-recovery " + json.dumps(recovery)),
            'catalog-shared-selector-stock-refusals {"stale_resume_additional_puts":0,"next_requests":2,"next_request_puts":0}']
    return log, EMPTY | {"Versions": versions}


class StagingSelectorTests(unittest.TestCase):
    def test_missing_and_unsafe_admission(self):
        valid = admission()
        aws.admit(SCOPE, valid)
        for field, value in [
            ("prefix", PREFIX + "/nested"), ("inventory_principal", SCOPE["actor_principal"]),
            ("expires", 1), ("tls", {"endpoint": "https://example.invalid", "version": "TLSv1.3"}),
            ("admission", aws.PROOF | {"versioning_enabled": False}),
        ]:
            with self.subTest(field=field), self.assertRaises(SystemExit):
                aws.admit(SCOPE, valid | {field: value})
        for field in ("Versions", "DeleteMarkers", "IsTruncated"):
            with self.subTest(field=field), self.assertRaises(KeyError):
                missing = dict(EMPTY)
                del missing[field]
                aws.admit(SCOPE, valid | {"inventory": missing})
        for changed in ({"IsTruncated": True}, {"DeleteMarkers": [{}]}, {"NextKeyMarker": "next"},
                        {"Versions": [{"Key": "other/key", "IsLatest": True}]},
                        {"Versions": [{"Key": PREFIX + "/occupied", "IsLatest": True}]}):
            with self.subTest(changed=changed), self.assertRaises(SystemExit):
                aws.admit(SCOPE, valid | {"inventory": EMPTY | changed})

    def test_http_rejects_missing_receipts_unexpected_retry_and_unplanned_put(self):
        row = dict(pid=42, method="PUT")
        send = "selector-s3-http-send " + json.dumps(row | {"key": "tenant=synthetic-tenant/workspace=direct-wins/head"})
        reply = "selector-s3-http-response " + json.dumps(row | {"retry": 0, "status": 200})
        retry = "selector-s3-http-response " + json.dumps(row | {"retry": 1, "status": 200})
        wrong = send.replace("synthetic-tenant", "outside")
        for log in ([send], [reply], [send, retry], [wrong, reply], [send, reply]):
            with self.subTest(log=log), self.assertRaises(SystemExit):
                verify_http(log, [], {42})

    def test_verified_inputs_flow_through_real_offline_subprocesses(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            log, inventory = synthetic_result()
            after = dict(scope=SCOPE, inventory_principal=SCOPE["inventory_principal"],
                         separate_inventory_identity=True, inventory_read_only=True, inventory=inventory)
            helper = root / "input.pyz"
            with ZipFile(helper, "w") as archive:
                archive.writestr("__main__.py", f"""
import json, os, sys
assert "AWS_SESSION_TOKEN" not in os.environ
request = json.load(sys.stdin)
if sys.argv[1] == "admit":
    assert request == {SCOPE!r}
    print(json.dumps({admission()!r}))
else:
    assert sys.argv[1] == "inventory"
    assert request == {SCOPE | {"prefix": PREFIX + "/"}!r}
    from pathlib import Path
    flag = Path("inventory-called")
    if flag.exists():
        print(json.dumps({after!r}))
    else:
        flag.touch()
        print(json.dumps({after | {"inventory": EMPTY}!r}))
""")
            actor = root / "input-actor"
            actor.write_text(f"""#!{sys.executable}
import os, re, sys
assert sys.argv[1:] == {["--ignored", "--exact", aws.TEST, "--nocapture"]!r}
assert os.environ["AWS_SESSION_TOKEN"] == "synthetic-secret"
assert os.environ["AWS_ENDPOINT"] == {SCOPE["endpoint"]!r}
assert "PYTHONPATH" not in os.environ
for line in {log!r}:
    print(re.sub(r'("pid": )(4[2-7])', lambda match: match[1] + str(os.getpid() + int(match[2]) - 42), line))
""")
            args = SimpleNamespace(private_helper=helper, actor=actor)
            policy = SCOPE | dict(source_sha="a" * 40, source_tree="b" * 40,
                                  helper_sha256=aws.sha256(helper), binary_sha256=aws.sha256(actor))
            evidence = root / "private"
            evidence.mkdir(mode=0o700)
            with patch.object(aws, "checkout") as checkout:
                aws.run(args, evidence, policy)
            self.assertEqual(checkout.call_count, 3)
            result = aws.load(evidence / "qualification.json")
            self.assertEqual(result["wire_attempts_by_method"], {"PUT": 47, "HEAD": 1, "GET": 1})
            self.assertEqual(result["inventory_versions"], 45)
            self.assertEqual(result["process_gap"]["operator_exit"], 73)
            for path in evidence.glob("*.json"):
                self.assertNotIn("synthetic-secret", path.read_text())
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_identity_checks_precede_operator_and_actor(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            helper, actor = root / "input.pyz", root / "input-actor"
            with ZipFile(helper, "w") as archive:
                archive.writestr("__main__.py", "raise AssertionError('helper executed')")
            actor.write_bytes(b"synthetic executable")
            args = SimpleNamespace(private_helper=helper, actor=actor)
            policy = SCOPE | dict(source_sha="a" * 40, source_tree="b" * 40,
                                  helper_sha256=aws.sha256(helper), binary_sha256="0" * 64)
            evidence = root / "private"
            evidence.mkdir()
            with patch.object(aws, "checkout"), patch.object(aws, "operator") as operator:
                with self.assertRaisesRegex(SystemExit, "input digest"):
                    aws.run(args, evidence, policy)
            operator.assert_not_called()

    def test_inventory_is_rechecked_before_starting_actor(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            helper, actor = root / "input.pyz", root / "input-actor"
            with ZipFile(helper, "w") as archive:
                archive.writestr("__main__.py", "raise AssertionError('helper executed')")
            actor.write_bytes(b"synthetic executable")
            args = SimpleNamespace(private_helper=helper, actor=actor)
            policy = SCOPE | dict(source_sha="a" * 40, source_tree="b" * 40,
                                  helper_sha256=aws.sha256(helper), binary_sha256=aws.sha256(actor))
            _, occupied = synthetic_result()
            receipt = dict(scope=SCOPE, inventory_principal=SCOPE["inventory_principal"],
                           separate_inventory_identity=True, inventory_read_only=True, inventory=occupied)
            evidence = root / "private"
            evidence.mkdir()
            with (patch.object(aws, "checkout"),
                  patch.object(aws, "operator", side_effect=[admission(), receipt]) as operator,
                  patch.object(aws, "actor_status") as actor_status):
                with self.assertRaisesRegex(SystemExit, "occupied before launch"):
                    aws.run(args, evidence, policy)
            self.assertEqual([call.args[1] for call in operator.call_args_list], ["admit", "inventory"])
            self.assertEqual(aws.load(evidence / "before-launch.json"), receipt)
            actor_status.assert_not_called()
