"""Exercise the AWS launcher with only a synthetic operator and actor."""

from contextlib import chdir
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import shlex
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
from catalog_shared_selector_s3 import HEAD, verify_http, wire_journal

PREFIX = "approved/catalog-shared-selector-" + "1" * 32
SCOPE = dict(owner="123456789012", region="us-west-2", bucket="synthetic-staging",
             endpoint="https://s3.us-west-2.amazonaws.com", namespace="approved/",
             actor_principal="000000000000:AROASYNTHETICACTOR",
             inventory_principal="000000000000:AROASYNTHETICINVENTORY")
EMPTY = dict(Prefix=PREFIX + "/", IsTruncated=False, Versions=[], DeleteMarkers=[])
EVIDENCE_DIGESTS = {name: "e" * 64 for name in aws.ATTESTATION_EVIDENCE}


def admission():
    return dict(scope=SCOPE, prefix=PREFIX, actor_principal=SCOPE["actor_principal"],
                inventory_principal=SCOPE["inventory_principal"], inventory=EMPTY,
                tls=dict(endpoint=SCOPE["endpoint"], version="TLSv1.3"), attestations=aws.ATTESTATIONS, attestation_evidence=EVIDENCE_DIGESTS,
                actor_probes=aws.PROBES, bucket_versioning="Enabled",
                session_policy_sha256="d" * 64, packed_policy_size=10,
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
    return {key: aws.sha256(Path(path)) for key, path in aws.BUILD_FILES.items()} | {
        "sandbox_sha256": "1" * 64, "sandbox_profile_sha256": "2" * 64, "operator_config_sha256": "3" * 64,
    }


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


def seatbelt_fixture(root):
    home, vault = root / "operator-home", root / "vault"
    home.mkdir(mode=0o700)
    vault.mkdir(mode=0o700)
    settings = home / ".config/arco"
    settings.mkdir(mode=0o700, parents=True)
    config = settings / "catalog-shared-selector-operator.json"
    default_config = home / ".aws/config"
    default_config.parent.mkdir(mode=0o700)
    aws_config = vault / "config"
    credentials = vault / "credentials"
    sso = vault / "sso/cache/sentinel"
    sso.parent.mkdir(mode=0o700, parents=True)
    for file in (default_config, aws_config, credentials, sso):
        file.write_text("synthetic credential sentinel\n")
        file.chmod(0o600)
    evidence = {}
    for name in (*sorted(aws.ATTESTATION_EVIDENCE), "runtime"):
        path = vault / name
        path.write_text("synthetic protected approval")
        path.chmod(0o600)
        evidence[name] = {"path": str(path), "sha256": aws.sha256(path)}
    runtime = evidence.pop("runtime")
    aws.save(config, {"auth_home": str(vault), "aws_config": str(aws_config), "aws_credentials": str(credentials),
                      "runtime_manifest": runtime, "attestation_evidence": evidence})
    alias = root / "config-alias"
    alias.symlink_to(aws_config)
    pins = {"sandbox_sha256": aws.sha256(aws.SANDBOX),
            "sandbox_profile_sha256": sha256(aws.SANDBOX_PROFILE.encode()).hexdigest(),
            "operator_config_sha256": aws.sha256(config)}
    return home, pins, (config, default_config, aws_config, credentials, sso, alias)


class StagingSelectorTests(unittest.TestCase):
    def test_missing_and_unsafe_admission(self):
        valid = admission()
        aws.admit(SCOPE, valid)
        for field, value in [
            ("prefix", PREFIX + "/nested"), ("inventory_principal", SCOPE["actor_principal"]),
            ("expires", 1), ("expires", int(time.time()) + 3600), ("actor_probes", {}), ("tls", {"endpoint": "https://example.invalid", "version": "TLSv1.3"}),
            ("bucket_versioning", "Suspended"), ("attestation_evidence", {}),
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

    def test_selector_read_before_initial_create_is_rejected(self):
        log, _ = synthetic_result()
        puts, _ = wire_journal(log)
        early = {"pid": 42, "method": "GET", "key": "tenant=synthetic-tenant/workspace=direct-wins" + HEAD,
                 "if_match_sha256": None, "if_none_match_star": False}
        with self.assertRaisesRegex(SystemExit, "read preceded its create-only setup"):
            verify_http(["selector-s3-http-send " + json.dumps(early), *log], puts, set(range(42, 48)))

    @unittest.skipUnless(sys.platform == "darwin", "real actor sandbox requires Darwin")
    def test_verified_inputs_flow_through_real_offline_subprocesses(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            log, inventory = synthetic_result()
            after = dict(scope=SCOPE, inventory_principal=SCOPE["inventory_principal"],
                         attestations={"inventory_role_read_only": True}, attestation_evidence=EVIDENCE_DIGESTS,
                           bucket_versioning="Enabled", inventory=inventory)
            home, pins, protected = seatbelt_fixture(root)
            binding = {"operator_config_sha256": pins["operator_config_sha256"]}
            approved = admission()
            expires = approved["expires"]
            outside = root / "operator-runtime"
            outside.write_text("synthetic runtime")
            outside_alias = root / "operator-runtime-alias"
            outside_alias.symlink_to(outside)
            helper = root / "input.pyz"
            with ZipFile(helper, "w") as archive:
                archive.writestr("__main__.py", f"""
import json, os, sys
assert "AWS_SESSION_TOKEN" not in os.environ
request = json.load(sys.stdin)
if sys.argv[1] == "admit":
    assert request == {SCOPE | binding!r}
    print(json.dumps({approved!r}))
else:
    assert request == {SCOPE | binding | {"prefix": PREFIX + "/"}!r}
    from pathlib import Path
    if sys.argv[1] == "final-inventory":
        state = json.loads(Path("actor-status.json").read_text())
        assert state["group_quiescent"] and not Path("launcher-status.json").exists()
        print(json.dumps({after | {"inventory_stage": "final-inventory", "expires": expires,
                                   "observed_at": expires + aws.EXPIRY_MARGIN}!r}))
    else:
        assert sys.argv[1] == "inventory"
        assert not Path("actor-status.json").exists()
        print(json.dumps({after | {"inventory": EMPTY, "inventory_stage": "inventory"}!r}))
""")
            actor = root / "input-actor"
            denied_paths = shlex.join([str(path) for path in protected])
            denied = 'for path do if ( : < "$path" ) 2>/dev/null; then exit 11; fi; done'
            deny_writes = 'for path do if ( : > "$path" ) 2>/dev/null; then exit 12; fi; done'
            outside_paths = shlex.join([str(outside), str(outside_alias)])
            template = "\n".join(line.replace('"pid": 4', '"pid": PLACE-4') for line in log)
            pid_substitutions = " ".join(f"-e s/PLACE-{42+i}/$(( $$ + {i} ))/g" for i in range(6))
            actor.write_text(f'''#!/bin/sh
set -eu
if [ "$*" = "--list --format terse" ]; then
    echo "{aws.TEST}: test"
    exit 0
fi
[ "$*" = "--ignored --exact {aws.TEST} --nocapture" ]
[ "$AWS_SESSION_TOKEN" = synthetic-secret ]
[ "$AWS_ENDPOINT" = {shlex.quote(SCOPE["endpoint"])} ]
[ -z "${{PYTHONPATH-}}" ]
set -- {denied_paths}
{denied}
/bin/sh -c {shlex.quote(denied)} route-child {denied_paths}
set -- {outside_paths}
{deny_writes}
/bin/sh -c {shlex.quote(deny_writes)} route-child {outside_paths}
printf '%s\n' checked > "$ARCO_SELECTOR_ACTOR_DIRECTORY/descendant-checked"
printf '%s\n' {shlex.quote(template)} | /usr/bin/sed {pid_substitutions}
''')
            args = SimpleNamespace(private_helper=helper, actor=actor)
            repo = root / "repo"
            policy = SCOPE | git_fixture(repo) | pins | dict(helper_sha256=aws.sha256(helper), binary_sha256=aws.sha256(actor))
            evidence = root / "private"
            evidence.mkdir(mode=0o700)
            trusted = root / "policy.json"
            aws.save(trusted, policy)
            with (chdir(repo), patch.object(aws, "BASE", policy["source_sha"]),
                  patch.object(aws, "operator_home", return_value=home),
                  patch.object(aws.time, "time", side_effect=[expires - 1, expires + aws.EXPIRY_MARGIN]),
                  patch.object(aws.time, "sleep", wraps=time.sleep) as sleeps):
                aws.run(args, evidence, aws.trusted_policy(trusted, owner=os.getuid(), anchor=root))
            self.assertIn(unittest.mock.call(1), sleeps.call_args_list)
            self.assertEqual(outside.read_text(), "synthetic runtime")
            self.assertEqual((evidence / "actors/descendant-checked").read_text(), "checked\n")
            self.assertTrue(aws.load(evidence / "actor-status.json")["group_quiescent"])
            self.assertTrue(aws.load(evidence / "isolation/filesystem/actor-status.json")["group_quiescent"])
            for key in aws.IDENTITY:
                self.assertEqual(aws.load(evidence / "build.json")[key], policy[key])
            result = aws.load(evidence / "qualification.json")
            self.assertEqual(result["wire_attempts_by_method"], {"PUT": 47, "HEAD": 1, "GET": 1})
            self.assertEqual(result["inventory_versions"], 45)
            self.assertEqual(result["process_gap"]["operator_exit"], 73)
            for path in evidence.glob("*.json"):
                self.assertNotIn("synthetic-secret", path.read_text())
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    @unittest.skipUnless(sys.platform == "darwin", "real actor sandbox requires Darwin")
    def test_isolation_refuses_unbound_or_incompatible_actor_before_admission(self):
        for fault in ("missing-profile", "invalid-profile", "invalid-executable", "changed-config",
                      "vault-hardlink", "actor-entry"):
            with self.subTest(fault=fault), TemporaryDirectory() as tmp:
                root = Path(tmp).resolve()
                home, pins, paths = seatbelt_fixture(root)
                actor = root / "input-actor"
                actor.write_text("#!/bin/sh\nprintf 'wrong entry\\n'\n")
                helper = root / "input.pyz"
                with ZipFile(helper, "w") as archive:
                    archive.writestr("__main__.py", "raise AssertionError('operator executed')")
                evidence = root / "evidence"
                evidence.mkdir(mode=0o700)
                if fault == "missing-profile":
                    del pins["sandbox_profile_sha256"]
                elif fault == "invalid-profile":
                    pins["sandbox_profile_sha256"] = "0" * 64
                elif fault == "invalid-executable":
                    pins["sandbox_sha256"] = "0" * 64
                elif fault == "changed-config":
                    with paths[0].open("a") as stream:
                        stream.write(" ")
                elif fault == "vault-hardlink":
                    os.link(paths[3], root / "escaped-credentials")
                policy = SCOPE | fixture_build_hashes() | pins | dict(
                    source_sha="a" * 40, source_tree="b" * 40,
                    helper_sha256=aws.sha256(helper), binary_sha256=aws.sha256(actor))
                if fault == "missing-profile":
                    del policy["sandbox_profile_sha256"]
                expected = {"vault-hardlink": "unaliased", "changed-config": "configuration differs",
                            "actor-entry": "exact actor entry", "missing-profile": "missing actor isolation approval"}
                expected = expected.get(fault, "Seatbelt executable or profile")
                with (patch.object(aws, "checkout"), patch.object(aws, "operator_home", return_value=home),
                      patch.object(aws, "operator") as operator):
                    with self.assertRaises((SystemExit, KeyError)) as refusal:
                        aws.run(SimpleNamespace(actor=actor, private_helper=helper), evidence, policy)
                self.assertIn(expected, str(refusal.exception))
                operator.assert_not_called()

    def test_unsupported_host_cannot_bind_actor_sandbox(self):
        with patch.object(aws.sys, "platform", "unsupported"):
            with self.assertRaisesRegex(SystemExit, "requires Darwin Seatbelt"):
                aws.sandbox_command({}, None, None, None, None)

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
                           attestations={"inventory_role_read_only": True}, attestation_evidence=EVIDENCE_DIGESTS,
                           bucket_versioning="Enabled", inventory=occupied, inventory_stage="inventory")
            evidence = root / "private"
            evidence.mkdir()
            with (patch.object(aws, "checkout"), patch.object(aws, "sandbox_command", return_value=[]),
                  patch.object(aws, "sandbox_preflight"),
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
                               attestations={"inventory_role_read_only": True}, attestation_evidence=EVIDENCE_DIGESTS,
                           bucket_versioning="Enabled", inventory=EMPTY, inventory_stage="inventory")
                approved = admission()
                expiry = approved["expires"]
                final = receipt | {"inventory_stage": "final-inventory", "expires": expiry,
                                   "observed_at": expiry + aws.EXPIRY_MARGIN}

                def interrupted(_command, _env, _log, evidence):
                    aws.save(evidence / "actor-status.json", {"group_quiescent": gone})
                    raise KeyboardInterrupt

                with (patch.object(aws, "checkout"), patch.object(aws, "sandbox_command", return_value=[]),
                      patch.object(aws, "sandbox_preflight"),
                      patch.object(aws, "operator", side_effect=[approved, receipt, final]) as operator,
                      patch.object(aws.time, "time", return_value=expiry + aws.EXPIRY_MARGIN),
                      patch.object(aws, "actor_status", side_effect=interrupted)):
                    with self.assertRaises(KeyboardInterrupt):
                        aws.run(args, root, policy)
                self.assertEqual(operator.call_count, 3 if gone else 2)
                self.assertEqual((root / "after.json").exists(), gone)

    def test_pre_expiry_receipt_and_interrupted_wait_never_count_as_final(self):
        receipt = dict(scope=SCOPE, inventory_principal=SCOPE["inventory_principal"],
                       attestations={"inventory_role_read_only": True}, attestation_evidence=EVIDENCE_DIGESTS,
                       bucket_versioning="Enabled", inventory=EMPTY, inventory_stage="final-inventory",
                       expires=1000, observed_at=1000 + aws.EXPIRY_MARGIN - 1)
        with TemporaryDirectory() as tmp:
            evidence = Path(tmp) / "after.json"
            with (patch.object(aws, "sha256", return_value="digest"), patch.object(aws, "operator", return_value=receipt) as op,
                  patch.object(aws.time, "time", return_value=1000),
                  patch.object(aws.time, "sleep", side_effect=KeyboardInterrupt)):
                with self.assertRaises(KeyboardInterrupt):
                    aws.inventory_receipt(None, {"helper_sha256": "digest"}, SCOPE, PREFIX + "/", evidence, expires=1000)
            op.assert_not_called()
            with (patch.object(aws, "sha256", return_value="digest"), patch.object(aws, "operator", return_value=receipt),
                  patch.object(aws.time, "time", return_value=1000 + aws.EXPIRY_MARGIN)):
                with self.assertRaisesRegex(SystemExit, "preceded credential quiescence"):
                    aws.inventory_receipt(None, {"helper_sha256": "digest"}, SCOPE, PREFIX + "/", evidence, expires=1000)
            self.assertFalse(evidence.exists())

    def test_escaped_grandchild_outlives_group_but_final_waits_for_expiry(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            actor = root / "actor"
            ready = root / "ready"
            actor.write_text(f"""#!{sys.executable}
import os, signal, time
from pathlib import Path
if os.fork() == 0:
    if os.fork() == 0:
        os.setsid()
        Path({str(ready)!r}).write_text(str(os.getpid()))
        signal.pause()
        os._exit(0)
    os._exit(0)
os.wait()
while not Path({str(ready)!r}).exists():
    time.sleep(0.01)
""")
            actor.chmod(0o500)
            try:
                with (root / "actor.log").open("xb") as log:
                    status, parent = aws.actor_status([str(actor)], {}, log, root, timeout=5)
                escaped = int(ready.read_text())
                self.assertEqual(status, 0)
                self.assertFalse(aws.group_exists(parent))
                os.kill(escaped, 0)
                expires = 1000
                ready_time = expires + aws.EXPIRY_MARGIN
                trace = []
                receipt = dict(scope=SCOPE, inventory_principal=SCOPE["inventory_principal"],
                               attestations={"inventory_role_read_only": True}, attestation_evidence=EVIDENCE_DIGESTS,
                               bucket_versioning="Enabled", inventory=EMPTY, inventory_stage="final-inventory",
                               expires=expires, observed_at=ready_time)
                with (patch.object(aws, "sha256", return_value="digest"),
                      patch.object(aws, "operator", side_effect=lambda *_: trace.append("inventory") or receipt),
                      patch.object(aws.time, "time", side_effect=[expires - 1, ready_time - 1, ready_time]),
                      patch.object(aws.time, "sleep", side_effect=lambda _: trace.append("wait"))):
                    aws.inventory_receipt(None, {"helper_sha256": "digest"}, SCOPE, PREFIX + "/", root / "after.json",
                                          expires=expires)
                self.assertEqual(trace, ["wait", "wait", "inventory"])
            finally:
                if ready.exists():
                    try:
                        os.kill(int(ready.read_text()), signal.SIGTERM)
                    except ProcessLookupError:
                        pass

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
            with self.subTest(probe=name), self.assertRaisesRegex(SystemExit, "list probe observation"):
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

    def test_group_probe_permission_denial_is_not_retirement(self):
        with patch.object(aws.os, "killpg", side_effect=PermissionError):
            self.assertTrue(aws.group_exists(42))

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
        aws.actor_status([str(root / "actor")], {{}}, log, root, timeout={2 if case == "timeout" else 8})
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
