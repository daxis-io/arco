"""Exercise the AWS launcher with only a synthetic operator and actor."""

from contextlib import chdir
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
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
from catalog_shared_selector_s3 import verify_http, wire_journal

PREFIX = "approved/catalog-shared-selector-" + "1" * 32
SCOPE = dict(owner="123456789012", region="us-west-2", bucket="synthetic-staging",
             endpoint="https://s3.us-west-2.amazonaws.com", namespace="approved/",
             actor_principal="000000000000:AROASYNTHETICACTOR",
             inventory_principal="000000000000:AROASYNTHETICINVENTORY")
EMPTY = dict(Prefix=PREFIX + "/", IsTruncated=False, Versions=[], DeleteMarkers=[])


def admission():
    return dict(scope=SCOPE, prefix=PREFIX, actor_principal=SCOPE["actor_principal"],
                inventory_principal=SCOPE["inventory_principal"], inventory=EMPTY,
                tls=dict(endpoint=SCOPE["endpoint"], version="TLSv1.3"), admission=aws.PROOF, actor_probes=aws.PROBES,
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
            expected = put["expected"]
            wire = {"key": put["key"], "if_none_match_star": put["create_only"],
                    "if_match_sha256": sha256(expected["e_tag"].encode()).hexdigest() if expected else None}
            log += ["selector-s3-http-send " + json.dumps(row | wire),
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
        log += ["selector-s3-http-send " + json.dumps(row | {"key": physical(direct["selector_key"]),
                                                       "if_match_sha256": None, "if_none_match_star": False}),
                "selector-s3-http-response " + json.dumps(row | {"retry": 0, "status": 200})]
    log += [physical("catalog-shared-selector " + json.dumps(row)) for row in (direct, attached)]
    log += [physical("selector-s3-recovery " + json.dumps(recovery)),
            'catalog-shared-selector-stock-refusals {"stale_resume_additional_puts":0,"next_requests":2,"next_request_puts":0}']
    return log, EMPTY | {"Versions": versions}


def fixture_build_hashes():
    return {key: aws.sha256(Path(path)) for key, path in aws.BUILD_FILES.items()}


def git_fixture(repo):
    repo.mkdir()
    with chdir(repo):
        subprocess.run(["git", "init", "--quiet", "--template="], check=True)
        for path in aws.BUILD_FILES.values():
            Path(path).write_text(f"synthetic {path}\n")
        subprocess.run(["git", "add", *aws.BUILD_FILES.values()], check=True)
        subprocess.run(["git", "-c", "user.name=Synthetic", "-c", "user.email=synthetic@example.invalid",
                        "-c", "commit.gpgsign=false", "commit", "--quiet", "-m", "fixture"], check=True)
        head, tree = aws.git("rev-parse", "HEAD", "HEAD^{tree}").splitlines()
        return dict(source_sha=head, source_tree=tree) | fixture_build_hashes()


class StagingSelectorTests(unittest.TestCase):
    def test_missing_and_unsafe_admission(self):
        valid = admission()
        aws.admit(SCOPE, valid)
        for field, value in [
            ("prefix", PREFIX + "/nested"), ("inventory_principal", SCOPE["actor_principal"]),
            ("expires", 1), ("expires", int(time.time()) + 3600), ("actor_probes", {}), ("tls", {"endpoint": "https://example.invalid", "version": "TLSv1.3"}),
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
        send = "selector-s3-http-send " + json.dumps(row | {"key": "tenant=synthetic-tenant/workspace=direct-wins/head",
                                                               "if_match_sha256": None, "if_none_match_star": True})
        reply = "selector-s3-http-response " + json.dumps(row | {"retry": 0, "status": 200})
        retry = "selector-s3-http-response " + json.dumps(row | {"retry": 1, "status": 200})
        wrong = send.replace("synthetic-tenant", "outside")
        for log in ([send], [reply], [send, retry], [wrong, reply], [send, reply]):
            with self.subTest(log=log), self.assertRaises(SystemExit):
                verify_http(log, [], {42})

    def test_verified_inputs_flow_through_real_offline_subprocesses(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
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
        state = json.loads(Path("actor-status.json").read_text())
        assert state["group_quiescent"]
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
import signal
assert not signal.pthread_sigmask(signal.SIG_BLOCK, set())
for line in {log!r}:
    print(re.sub(r'("pid": )(4[2-7])', lambda match: match[1] + str(os.getpid() + int(match[2]) - 42), line))
""")
            args = SimpleNamespace(private_helper=helper, actor=actor)
            repo = root / "repo"
            policy = SCOPE | git_fixture(repo) | dict(helper_sha256=aws.sha256(helper), binary_sha256=aws.sha256(actor))
            evidence = root / "private"
            evidence.mkdir(mode=0o700)
            trusted = root / "policy.json"
            aws.save(trusted, policy)
            with chdir(repo), patch.object(aws, "BASE", policy["source_sha"]):
                aws.run(args, evidence, aws.trusted_policy(trusted, owner=os.getuid(), anchor=root))
            for key in aws.IDENTITY:
                self.assertEqual(aws.load(evidence / "build.json")[key], policy[key])
            result = aws.load(evidence / "qualification.json")
            self.assertEqual(result["wire_attempts_by_method"], {"PUT": 47, "HEAD": 1, "GET": 1})
            self.assertEqual(result["inventory_versions"], 45)
            self.assertEqual(result["process_gap"]["operator_exit"], 73)
            for path in evidence.glob("*.json"):
                self.assertNotIn("synthetic-secret", path.read_text())
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_identity_checks_precede_operator_and_actor(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            helper, actor = root / "input.pyz", root / "input-actor"
            with ZipFile(helper, "w") as archive:
                archive.writestr("__main__.py", "raise AssertionError('helper executed')")
            actor.write_bytes(b"synthetic executable")
            args = SimpleNamespace(private_helper=helper, actor=actor)
            policy = SCOPE | fixture_build_hashes() | dict(source_sha="a" * 40, source_tree="b" * 40,
                                  helper_sha256=aws.sha256(helper), binary_sha256="0" * 64)
            evidence = root / "private"
            evidence.mkdir()
            with patch.object(aws, "checkout"), patch.object(aws, "operator") as operator:
                with self.assertRaisesRegex(SystemExit, "input digest"):
                    aws.run(args, evidence, policy)
            operator.assert_not_called()

    def test_inventory_is_rechecked_before_starting_actor(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            helper, actor = root / "input.pyz", root / "input-actor"
            with ZipFile(helper, "w") as archive:
                archive.writestr("__main__.py", "raise AssertionError('helper executed')")
            actor.write_bytes(b"synthetic executable")
            args = SimpleNamespace(private_helper=helper, actor=actor)
            policy = SCOPE | fixture_build_hashes() | dict(source_sha="a" * 40, source_tree="b" * 40,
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

    def test_final_inventory_requires_quiescence_receipt(self):
        for gone in (False, True):
            with self.subTest(group_quiescent=gone), TemporaryDirectory() as tmp:
                root = Path(tmp).resolve()
                helper, actor = root / "input.pyz", root / "input-actor"
                with ZipFile(helper, "w") as archive:
                    archive.writestr("__main__.py", "raise AssertionError('helper executed')")
                actor.write_bytes(b"synthetic executable")
                args = SimpleNamespace(private_helper=helper, actor=actor)
                policy = SCOPE | fixture_build_hashes() | dict(
                    source_sha="a" * 40, source_tree="b" * 40,
                    helper_sha256=aws.sha256(helper), binary_sha256=aws.sha256(actor))
                receipt = dict(scope=SCOPE, inventory_principal=SCOPE["inventory_principal"],
                               separate_inventory_identity=True, inventory_read_only=True, inventory=EMPTY)

                def interrupted(_actor, _env, _log, evidence):
                    aws.save(evidence / "actor-status.json", {"group_quiescent": gone})
                    raise KeyboardInterrupt

                with (patch.object(aws, "checkout"),
                      patch.object(aws, "operator", side_effect=[admission(), receipt, receipt]) as operator,
                      patch.object(aws, "actor_status", side_effect=interrupted)):
                    with self.assertRaises(KeyboardInterrupt):
                        aws.run(args, root, policy)
                self.assertEqual(operator.call_count, 3 if gone else 2)
                self.assertEqual((root / "after.json").exists(), gone)

    def test_checkout_policy_and_helper_digest_fail_closed(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            repo = root / "repo"
            identity = git_fixture(repo)
            helper, actor = root / "input.pyz", root / "input-actor"
            with ZipFile(helper, "w") as archive:
                archive.writestr("__main__.py", "raise AssertionError('helper executed')")
            actor.write_bytes(b"synthetic executable")
            args = SimpleNamespace(private_helper=helper, actor=actor)
            policy = SCOPE | identity | dict(helper_sha256=aws.sha256(helper), binary_sha256=aws.sha256(actor))
            policy_path = root / "policy.json"
            aws.save(policy_path, policy)
            evidence = root / "private"
            evidence.mkdir()
            with chdir(repo), patch.object(aws, "BASE", identity["source_sha"]), patch.object(aws, "operator") as op:
                self.assertEqual(aws.trusted_policy(policy_path, owner=os.getuid(), anchor=root), policy)
                policy_path.chmod(0o622)
                with self.assertRaisesRegex(SystemExit, "writable trust path"):
                    aws.trusted_policy(policy_path, owner=os.getuid(), anchor=root)
                policy_path.chmod(0o600)
                with self.assertRaisesRegex(SystemExit, "writable trust path"):
                    aws.trusted_policy(policy_path, owner=os.getuid() + 1, anchor=root)
                aws.checkout(policy)
                for key in ("source_sha", "source_tree", *aws.BUILD_FILES):
                    with self.subTest(key=key), self.assertRaises(SystemExit):
                        aws.run(args, evidence, policy | {key: "0" * len(policy[key])})
                Path("Cargo.lock").write_text("changed lock")
                with self.assertRaisesRegex(SystemExit, "dirty"):
                    aws.checkout(policy)
                Path("Cargo.lock").write_text("synthetic Cargo.lock\n")
                subprocess.run(["git", "update-index", "--assume-unchanged", "rust-toolchain.toml"], check=True)
                with self.assertRaisesRegex(SystemExit, "masks tracked"):
                    aws.checkout(policy)
                subprocess.run(["git", "update-index", "--no-assume-unchanged", "rust-toolchain.toml"], check=True)
                with self.assertRaisesRegex(SystemExit, "input digest"):
                    aws.run(args, evidence, policy | {"helper_sha256": "0" * 64})
            op.assert_not_called()

    def test_role_sessions_and_probe_receipts_are_independent(self):
        aws.admitted_scope(SCOPE)
        for principal in (SCOPE["actor_principal"], SCOPE["actor_principal"] + ":different-session",
                          "arn:aws:sts::000000000000:assumed-role/role/example"):
            with self.subTest(principal=principal), self.assertRaises(SystemExit):
                aws.admitted_scope(SCOPE | {"inventory_principal": principal})
        response = admission()
        for name, observed in aws.PROBES.items():
            with self.subTest(probe=name), self.assertRaisesRegex(SystemExit, "probe status"):
                probes = aws.PROBES | {name: observed | {"status": 200}}
                aws.admit(SCOPE, response | {"actor_probes": probes})

    def test_exact_wire_if_match_rejects_wrong_etag_at_same_412(self):
        log, _ = synthetic_result()
        puts, _ = wire_journal(log)
        pids = set(range(42, 48))
        verify_http(log, puts, pids)
        for index, line in enumerate(log[:-1]):
            if line.startswith("selector-s3-http-send ") and '"status": 412' in log[index + 1]:
                row = json.loads(line.removeprefix("selector-s3-http-send "))
                row["if_match_sha256"] = sha256(b'"different-tag"').hexdigest()
                log[index] = "selector-s3-http-send " + json.dumps(row)
                break
        else:
            self.fail("synthetic trace lacks its 412 case")
        with self.assertRaisesRegex(SystemExit, "exact wire If-Match"):
            verify_http(log, puts, pids)

    def test_process_group_retirement_with_real_descendants(self):
        for case, signum in (("orphan", None), ("timeout", None), ("interrupt", signal.SIGINT),
                             ("interrupt", signal.SIGTERM), ("interrupt", signal.SIGHUP)):
            with self.subTest(case=case, signum=signum), TemporaryDirectory() as tmp:
                root = Path(tmp).resolve()
                ready = root / "descendant-ready"
                actor = root / "actor"
                actor.write_text(f"""#!{sys.executable}
import os, signal, time
from pathlib import Path
assert not signal.pthread_sigmask(signal.SIG_BLOCK, set())
assert os.getpgrp() == os.getpid()
ready = Path({str(ready)!r})
if os.fork() == 0:
    assert os.getpgrp() != os.getpid()
    ready.write_text(str(os.getpid()))
    while True:
        signal.pause()
while not ready.exists():
    time.sleep(0.01)
if {case!r} != "orphan":
    while True:
        signal.pause()
""")
                actor.chmod(0o500)
                driver = f"""
import json, os, sys
from pathlib import Path
sys.path.insert(0, {str(Path(aws.__file__).parent)!r})
import catalog_shared_selector_aws as aws
root = Path({str(root)!r})
try:
    with (root / "actor.log").open("xb") as log:
        aws.actor_status(root / "actor", {{}}, log, root, timeout={2 if case == "timeout" else 8})
except BaseException as error:
    result = json.loads((root / "actor-status.json").read_text())
    assert result["group_quiescent"] and not aws.group_exists(result["pid"]), result
    print(type(error).__name__, result["survivors"])
else:
    raise AssertionError("unretired actor accepted")
"""
                with subprocess.Popen([sys.executable, "-I", "-S", "-B", "-c", driver],
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as launcher:
                    try:
                        if signum is not None:
                            deadline = time.monotonic() + 5
                            while not ready.exists() and launcher.poll() is None and time.monotonic() < deadline:
                                time.sleep(0.02)
                            self.assertTrue(ready.exists())
                            launcher.send_signal(signum)
                        out, err = launcher.communicate(timeout=10)
                        self.assertEqual(launcher.returncode, 0, err)
                    finally:
                        if launcher.poll() is None:
                            launcher.kill()
                            launcher.wait()
                        session = root / "actor-session.json"
                        if session.exists() and aws.group_exists(aws.load(session)["pgid"]):
                            os.killpg(aws.load(session)["pgid"], signal.SIGKILL)
                expected = {"orphan": "SystemExit True", "timeout": "TimeoutExpired False",
                            "interrupt": "KeyboardInterrupt False"}
                self.assertEqual(out.strip(), expected[case])
                self.assertTrue(ready.exists())
                self.assertTrue(aws.load(root / "actor-status.json")["group_quiescent"])
