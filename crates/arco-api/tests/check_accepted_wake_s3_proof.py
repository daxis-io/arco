"""Check the hosted accepted wake runner offline: inputs, isolation, deadline and redaction."""

from datetime import datetime, timedelta, timezone
import io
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

sys.dont_write_bytecode = True
import worker_pull_accepted_wake_s3_proof as proof

RUN = "20261222t180000z-12345678"
PREFIX = proof.evidence_root(RUN)
NOW = datetime.now(timezone.utc)
REHEARSAL = "http://127.0.0.1:9000"


def sts(name, seconds=900, key=None):
    return {"Credentials": {
        "AccessKeyId": key or "ASIA" + name[0].upper() * 16, "SecretAccessKey": f"{name}-secret",
        "SessionToken": f"{name}-token", "Expiration": (NOW + timedelta(seconds=seconds)).isoformat(),
    }}


def pair(**changes):
    return {"runner": sts("runner"), "observer": sts("observer"), **changes}


def write_bundle(root, **changes):
    binaries = {}
    for name in proof.BINARIES:
        path = root / name
        path.write_bytes(b"\x7fELF" + name.encode())
        path.chmod(0o500)
        binaries[name] = proof.pilot.sha256(path)
    (root / "build.json").write_text(json.dumps(
        {"sourceRevision": proof.SOURCE_REVISION, "binaries": binaries, **changes}))
    return proof.pilot.sha256(root / "build.json")


class SessionTests(unittest.TestCase):
    def test_roles_get_separate_environments(self):
        runner, observer = proof.sessions(pair(), NOW)
        self.assertFalse({runner[field] for field in proof.SESSION_FIELDS}
                         & {observer[field] for field in proof.SESSION_FIELDS})
        for env in (runner, observer):
            self.assertFalse({"AWS_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_ALLOW_HTTP"} & env.keys())
            self.assertEqual(env["AWS_CONFIG_FILE"], os.devnull)

    def test_rejects_shared_missing_or_extra_sessions(self):
        shared_token = sts("observer")
        shared_token["Credentials"]["SessionToken"] = "runner-token"
        for name, document in {
            "same session": pair(observer=sts("runner")),
            "shared token": pair(observer=shared_token),
            "no observer": {"runner": sts("runner")},
            "operator included": pair(operator=sts("operator")),
            "bare session": sts("runner"),
            "long-lived key": pair(runner=sts("runner", key="AKIA" + "0" * 16)),
            "too short": pair(runner=sts("runner", proof.MIN_SESSION_SECONDS - 1)),
            "too long": pair(observer=sts("observer", proof.MAX_SESSION_SECONDS + 1)),
        }.items():
            with self.subTest(name=name), self.assertRaises(ValueError):
                proof.sessions(document, NOW)

    def test_rehearsal_changes_only_the_endpoint_and_the_key_format(self):
        document = pair(runner=sts("runner", key="R" * 20), observer=sts("observer", key="B" * 20))
        with self.assertRaises(ValueError):
            proof.sessions(document, NOW)
        runner, observer = proof.sessions(document, NOW, REHEARSAL)
        hosted_runner, hosted_observer = proof.sessions(pair(), NOW)
        self.assertEqual({**hosted_runner, "AWS_ACCESS_KEY_ID": "R" * 20,
                          "AWS_ENDPOINT": REHEARSAL, "AWS_ENDPOINT_URL": REHEARSAL,
                          "AWS_ALLOW_HTTP": "true"}, runner)
        self.assertEqual({**hosted_observer, "AWS_ACCESS_KEY_ID": "B" * 20,
                          "AWS_ENDPOINT_URL": REHEARSAL}, observer)
        with self.assertRaises(ValueError):
            proof.sessions({**document, "runner": sts("runner", 60, "R" * 20)}, NOW, REHEARSAL)

    def test_preflight_probes_each_role_and_a_rehearsal_stays_on_loopback(self):
        rehearsed = pair(runner=sts("runner", key="R" * 20), observer=sts("observer", key="B" * 20))
        shared = [("observer", "put-object"), ("runner", "get-bucket-versioning")]
        scoped = [("runner", "list-objects-v2"), ("observer", "list-objects-v2"), ("runner", "head-object")]
        for document, endpoint, expected in (
            (rehearsed, REHEARSAL, [*shared, *scoped, ("runner", "put-object")]),
            (pair(), None, [*shared, ("runner", "list-object-versions"), *scoped]),
        ):
            with self.subTest(endpoint=endpoint):
                self.assertEqual(self.probes(document, endpoint), expected)

    def probes(self, document, endpoint):
        runner, observer = proof.sessions(document, NOW, endpoint)
        calls = []

        def refuse(command, **options):
            self.assertEqual(options["env"].get("AWS_ENDPOINT_URL"), endpoint)
            role = "runner" if options["env"] is runner else "observer"
            calls.append((role, command[command.index("s3api") + 1]))
            code = "404" if "head-object" in command else "AccessDenied"
            return subprocess.CompletedProcess(command, 254, "", f"An error occurred ({code})")

        with (patch.object(proof.Inventory, "verify_provisioned"), patch("builtins.print"),
              patch.object(proof.subprocess, "run", side_effect=refuse)):
            proof.preflight("aws", runner, observer, PREFIX, Path("."), endpoint)
        return calls

    def test_policies_stay_under_the_prefix_and_the_observer_cannot_write(self):
        policies = proof.session_policies(PREFIX)
        for role, policy in policies.items():
            for statement in policy["Statement"]:
                actions = set(statement["Action"])
                self.assertFalse(any("*" in action for action in actions))
                if "/" in statement["Resource"]:
                    self.assertTrue(statement["Resource"].endswith(f"/{PREFIX}/*"))
                elif actions != {"s3:GetBucketVersioning"}:
                    self.assertEqual(statement["Condition"],
                                     {"StringLike": {"s3:prefix": [f"{PREFIX}/*"]}})
                if role == "observer":
                    self.assertFalse(any("Put" in action or "Delete" in action for action in actions))
                self.assertNotIn("s3:DeleteObject", actions)


class BundleTests(unittest.TestCase):
    def test_bundle_is_bound_to_the_pinned_source(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            digest = write_bundle(root)
            proof.verify_bundle(root, digest)
            with self.assertRaisesRegex(ValueError, "manifest hash"):
                proof.verify_bundle(root, "0" * 64)
            with self.assertRaisesRegex(ValueError, "not built from"):
                proof.verify_bundle(root, write_other_source(root))

    def test_rejects_a_replaced_or_foreign_executable(self):
        for content, message in ((b"\xcf\xfa\xed\xfe", "not a Linux"), (b"\x7fELFother", "does not match")):
            with self.subTest(message=message), TemporaryDirectory() as directory:
                root = Path(directory)
                digest = write_bundle(root)
                (root / "arco-api").chmod(0o700)
                (root / "arco-api").write_bytes(content)
                with self.assertRaisesRegex(ValueError, message):
                    proof.verify_bundle(root, digest)


def write_other_source(root):
    build = json.loads((root / "build.json").read_text())
    (root / "build.json").write_text(json.dumps({**build, "sourceRevision": "0" * 40}))
    return proof.pilot.sha256(root / "build.json")


class ScopeTests(unittest.TestCase):
    def test_only_single_provisioning_versions_are_accepted(self):
        workspace = f"{PREFIX}/tenant=proof/workspace=wake/"
        fresh = [("Versions", f"{workspace}state/orchestration/{name}", f"v-{name}", True, "etag")
                 for name in proof.FLOW_MARKERS]
        check = proof.HostedStore.assert_only_provisioned
        check(fresh, workspace)
        pointer = fresh[-1][1]
        for name, inventory in {
            "empty": [],
            "missing": fresh[:1],
            "old version": [*fresh, ("Versions", pointer, "older", False, "etag")],
            "deleted object": [*fresh, ("DeleteMarkers", PREFIX + "/gone", "marker", True, None)],
            "other object": [*fresh, ("Versions", PREFIX + "/locks/x", "v", True, "etag")],
        }.items():
            with self.subTest(name=name), self.assertRaises(AssertionError):
                check(inventory, workspace)

    def test_a_probe_that_succeeds_or_fails_differently_is_an_error(self):
        env, _ = proof.sessions(pair(), NOW)
        for code, stderr, refused in (
            (254, "An error occurred (AccessDenied) when calling PutObject", True),
            (254, "An error occurred (PreconditionFailed) when calling PutObject", False),
            (0, "", False),
        ):
            reply = subprocess.CompletedProcess([], code, "", stderr)
            with self.subTest(stderr=stderr), patch.object(proof.subprocess, "run", return_value=reply):
                if refused:
                    proof.assert_refused("aws", env, "AccessDenied", "put-object")
                else:
                    with self.assertRaises(AssertionError):
                        proof.assert_refused("aws", env, "AccessDenied", "put-object")


class SupervisorTests(unittest.TestCase):
    def supervise(self, script, seconds=10.0):
        return proof.supervise([sys.executable, "-B", "-c", script], b"input", seconds, stop_seconds=1)

    def test_child_gets_only_the_path(self):
        with patch.dict(os.environ, {"AWS_ACCESS_KEY_ID": "operator", "OPERATOR_TOKEN": "operator"}):
            output, code, timed_out, leftovers = self.supervise(
                "import os, sys; assert sys.stdin.read() == 'input'; print('operator' in str(os.environ))")
        self.assertEqual((output.strip(), code, timed_out, leftovers), (b"False", 0, False, False))

    def test_deadline_kills_a_group_that_ignores_sigterm(self):
        child = "import signal, time; signal.signal(15, signal.SIG_IGN); print('up', flush=True); time.sleep(60)"
        script = (f"import signal, subprocess, sys, time; signal.signal(15, signal.SIG_IGN); "
                  f"c = subprocess.Popen([sys.executable, '-c', {child!r}]); print(c.pid, flush=True); "
                  "time.sleep(60)")
        started = time.monotonic()
        output, code, timed_out, leftovers = self.supervise(script, 2)
        self.assertLess(time.monotonic() - started, 20)
        self.assertEqual((code, timed_out, leftovers), (-signal.SIGKILL, True, True))
        with self.assertRaises(ProcessLookupError):
            os.kill(int(output.split()[0]), 0)

    def test_a_process_left_by_a_successful_leader_is_reported(self):
        _, code, timed_out, leftovers = self.supervise(
            "import subprocess; subprocess.Popen(['sleep', '60'], stdout=-3, stderr=-3)")
        self.assertEqual((code, timed_out, leftovers), (0, False, True))


class EvidenceTests(unittest.TestCase):
    def test_seal_redacts_logs_and_reports_other_files(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "pilot.json").write_text(json.dumps(
                {"host": {"controlToken": "control-bearer", "sessions": {"left": "left-bearer"}}}))
            (root / "api.log").write_text("runner-token control-bearer kept")
            (root / "copied.json").write_text('"left-bearer"')
            (root / "clean.json").write_text("{}")
            self.assertEqual(proof.seal(root, {"runner-token"}), ["copied.json"])
            self.assertEqual((root / "api.log").read_text(), "[redacted] [redacted] kept")
            self.assertFalse((root / "pilot.json").exists())

    def execute(self, root, result, ambient=None):
        bundle = root / "bundle"
        bundle.mkdir()
        args = SimpleNamespace(run=RUN, rehearsal_endpoint=None, bundle=bundle,
                               build_sha256=write_bundle(bundle), output=root / "proof")
        stdin = SimpleNamespace(buffer=io.BytesIO(json.dumps(pair()).encode()))
        with (patch.object(proof.sys, "stdin", stdin), patch.object(proof.sys, "platform", "linux"),
              patch.dict(os.environ, ambient or {}), patch("builtins.print"),
              patch.object(proof, "supervise", return_value=result) as supervised):
            for name in [name for name in os.environ if name.startswith("AWS_")]:
                if name not in (ambient or {}):
                    del os.environ[name]
            return proof.run(args), args.output, supervised

    def test_receipt_passes_only_for_a_clean_finished_proof(self):
        passed = (proof.PASSED + " (runner-token)\n").encode()
        for name, result, expected in (
            ("passed", (passed, 0, False, False), 0),
            ("no verdict", (b"done\n", 0, False, False), 1),
            ("failed", (passed, 1, False, False), 1),
            ("timed out", (passed, 0, True, False), 1),
            ("leftover process", (passed, 0, False, True), 1),
        ):
            with self.subTest(name=name), TemporaryDirectory() as directory:
                code, output, supervised = self.execute(Path(directory).resolve(), result)
                self.assertEqual(code, expected)
                record = json.loads((output / "receipt.json").read_text())
                self.assertEqual((record["passed"], record["mode"]), (not expected, "hosted"))
                self.assertNotIn("-token", " ".join(map(str, supervised.call_args.args[0])))
                for path in output.iterdir():
                    self.assertNotIn("runner-token", path.read_text())

    def test_ambient_aws_settings_are_refused_before_any_output(self):
        with TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            with self.assertRaisesRegex(ValueError, "AWS_PROFILE"):
                self.execute(root, None, {"AWS_PROFILE": "operator"})
            self.assertFalse((root / "proof").exists())


if __name__ == "__main__":
    unittest.main()
