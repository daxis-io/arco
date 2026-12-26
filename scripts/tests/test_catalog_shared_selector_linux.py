"""Offline launcher tests with kernel Unix credentials and synthetic evidence."""

from contextlib import chdir
from hashlib import sha256
import json
import multiprocessing
import os
from pathlib import Path
import socket
import stat
import sys
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from test_catalog_shared_selector_aws import (
    EMPTY, EVIDENCE_DIGESTS, PREFIX, SCOPE, admission, aws, git_fixture, synthetic_result,
)

linux = aws.linux


def serve(listener, config, request, log, fault):
    with listener, listener.accept()[0] as client:
        client.settimeout(5)
        client.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        greeting = {"version": 2, "profile_sha256": config["profile_sha256"]}
        if fault == "profile":
            greeting["profile_sha256"] = "0" * 64
        try:
            client.send(json.dumps(greeting).encode())
        except BrokenPipeError:
            assert fault == "peer"
            return
        try:
            raw, credentials, flags, _ = client.recvmsg(32768, socket.CMSG_SPACE(linux.CREDS.size))
        except ConnectionResetError:
            assert fault == "peer"
            return
        if fault in ("profile", "peer"):
            assert not raw, "session sent to an unapproved endpoint"
            return
        assert json.loads(raw) == request
        peer = client.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, linux.CREDS.size)
        assert credentials == [(socket.SOL_SOCKET, socket.SCM_CREDENTIALS, peer)] and not flags
        if fault == "disconnect":
            return
        if fault == "stall":
            assert not client.recv(1), "lease still open after adapter deadline"
            return
        pid, uid, gid = linux.CREDS.unpack(peer)
        actor = dict(host_pid=1_000_000, namespace_pid=42, namespace_init_host_pid=1_000_001,
                     uid=config["actor_uid"], session_keyring_id=904)
        status = dict(version=2, profile_sha256=config["profile_sha256"], build=request["build"],
                      operator=dict(pid=pid, uid=uid, gid=gid), actor=actor, returncode=0, outcome="exited",
                      failure_stage=None, interrupt_signal=None, resource_limited=False, log_complete=True,
                      log_sha256=sha256(log).hexdigest(), cgroup="synthetic",
                      cgroup_quiescent=True, cgroup_events="populated 0\nfrozen 0\n")
        if fault == "failed-exit":
            status["returncode"] = 13
        if fault == "incomplete-log":
            status.update(log_complete=False, log_sha256=None)
        if fault == "wrong-log-pid":
            actor["namespace_pid"] = 43
        if fault == "missing-pid":
            del actor["namespace_init_host_pid"]
        if fault == "operator-pid":
            status["operator"]["pid"] += 1
        if fault == "populated":
            status["cgroup_events"] = "populated 1\nfrozen 0\n"
        run = "selector-run-fixture1"
        directory = Path(config["handoff_root"]) / run
        directory.mkdir()
        directory.chmod(0o750)
        if fault != "missing-status":
            disk = status | ({"returncode": 12} if fault == "forged-status" else {})
            recorded = directory / "actor-status.json"
            recorded.write_text(json.dumps(disk))
            recorded.chmod(0o640)
        if status["log_complete"]:
            recorded = directory / "actor.log"
            recorded.write_bytes(log + (b"altered" if fault == "log-digest" else b""))
            recorded.chmod(0o640 if fault != "public-log" else 0o644)
        remote = str(Path(config["supervisor_evidence_root"]) / run)
        packet = json.dumps(status | {"evidence_directory": remote}).encode()
        if fault == "duplicate":
            packet = b'{"version":2,' + packet[1:]
        if fault == "truncated":
            packet += b" " * linux.CONTROL_LIMIT
        if fault == "changed-sender":
            other = os.fork()
            if other == 0:
                try:
                    client.send(packet)
                finally:
                    os._exit(0)
            os.waitpid(other, 0)
        else:
            client.send(packet)
        assert not client.recv(1), "launcher sent unexpected lease data"


@unittest.skipUnless(sys.platform == "linux" and os.getuid() and os.getgid(),
                     "Linux seqpacket authentication with an unprivileged test runner")
class LinuxLauncherTests(unittest.TestCase):
    def run_fixture(self, fault=None, final=False, qualify=False):
        # Keep the address short for Unix sockaddr limits. Only the synthetic
        # trust identities and ancestors outside the fixture are substituted.
        with TemporaryDirectory(dir="/tmp", prefix="selector-") as tmp:
            root = Path(tmp)
            evidence, handoff, home = (root / name for name in ("private", "handoff", "home"))
            for path, mode in ((evidence, 0o700), (handoff, 0o750), (home, 0o700)):
                path.mkdir()
                path.chmod(mode)
            config_file = home / ".config/arco/catalog-shared-selector-operator.json"
            config_file.parent.mkdir(parents=True)
            aws.save(config_file, {"synthetic": True})
            uid, gid = os.getuid(), os.getgid()
            config = dict(socket=str(root / "supervisor.sock"), access_gid=gid, profile_sha256="b" * 64,
                          operator_uid=uid, actor_uid=uid + 1, handoff_root=str(handoff),
                          supervisor_evidence_root=str(root / "root-private"))
            helper, actor = root / "input.pyz", root / "input-actor"
            actor.write_bytes(b"synthetic build input")
            approved = admission()
            expiry = approved["expires"]
            lines, inventory = synthetic_result()
            receipts = dict(scope=SCOPE, inventory_principal=SCOPE["inventory_principal"],
                            attestations={"inventory_role_read_only": True}, attestation_evidence=EVIDENCE_DIGESTS,
                            bucket_versioning="Enabled")
            config_digest = aws.sha256(config_file)
            with ZipFile(helper, "w") as archive:
                archive.writestr("__main__.py", f"""
import json, os, sys
assert not any(key in os.environ for key in {aws.CREDENTIALS!r})
assert len(sys.argv) == 2
operation = sys.argv[1]
request = json.load(sys.stdin)
assert request == {SCOPE | {"operator_config_sha256": config_digest}!r} | (
    {{}} if operation == 'admit' else {{"prefix": {PREFIX + "/"!r}}})
with open("helper-calls", "a") as trace:
    trace.write(operation + "\\n")
if operation == 'admit':
    response = {approved!r}
elif operation == 'inventory':
    response = {receipts | {"inventory": EMPTY, "inventory_stage": "inventory"}!r}
else:
    assert operation == 'final-inventory'
    response = {receipts | {"inventory": inventory, "inventory_stage": "final-inventory",
                            "expires": expiry, "observed_at": expiry + aws.EXPIRY_MARGIN}!r}
print(json.dumps(response))
""")
            repo = root / "source"
            policy = SCOPE | git_fixture(repo) | dict(
                helper_sha256=aws.sha256(helper), binary_sha256=aws.sha256(actor),
                operator_config_sha256=config_digest, linux=config,
            )
            build = {key: policy[key] for key in linux.BUILD_KEYS}
            launch = SCOPE | dict(prefix=PREFIX, expires=expiry, binary_sha256=policy["binary_sha256"])
            request = dict(build=build, admission=launch, session=approved["session"],
                           timeout_seconds=aws.ACTOR_TIMEOUT)
            lstat = Path.lstat

            def fixture_stat(path):
                info = lstat(path)
                if path in root.parents:
                    return SimpleNamespace(st_mode=info.st_mode & ~0o022, st_uid=uid)
                return info

            with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener:
                listener.bind(config["socket"])
                Path(config["socket"]).chmod(0o666 if fault == "public-socket" else 0o660)
                listener.listen()
                worker = None
                if fault != "public-socket":
                    worker = multiprocessing.get_context("fork").Process(
                        target=serve, args=(listener, config, request, "\n".join(lines).encode(), fault))
                    worker.start()
                try:
                    with (chdir(repo), patch.object(aws, "BASE", policy["source_sha"]),
                          patch.object(aws, "operator_home", return_value=home),
                          patch.object(Path, "lstat", fixture_stat),
                          patch.object(linux, "ROOT_UID", uid),
                          patch.object(linux, "ROOT_GID", gid + (fault == "peer")),
                          patch.object(linux, "CLEANUP_BUDGET", 0.2 - aws.ACTOR_TIMEOUT if fault == "stall" else 25),
                          patch.object(aws.time, "time", side_effect=[expiry + 29, expiry + 30]),
                          patch.object(aws.time, "sleep", wraps=time.sleep) as sleeps):
                        args = SimpleNamespace(private_helper=helper, actor=actor)
                        if qualify:
                            aws.run(args, evidence, policy)
                        else:
                            with self.assertRaises((SystemExit, OSError)):
                                aws.run(args, evidence, policy)
                        self.assertEqual(unittest.mock.call(1) in sleeps.call_args_list, final)
                finally:
                    if worker is not None:
                        worker.join(6)
                        if worker.is_alive():
                            worker.terminate()
                            worker.join(5)
                        self.assertEqual(worker.exitcode, 0)
            calls = evidence / "helper-calls"
            expected = [] if fault == "public-socket" else ["admit", "inventory"]
            self.assertEqual(calls.read_text().splitlines() if calls.exists() else [],
                             expected + (["final-inventory"] if final else []))
            self.assertEqual((evidence / "after.json").exists(), final)
            self.assertEqual((evidence / "qualification.json").exists(), qualify)
            if qualify:
                result = aws.load(evidence / "qualification.json")
                self.assertEqual(result["inventory_versions"], 45)
                self.assertEqual(result["wire_attempts_by_method"], {"PUT": 47, "HEAD": 1, "GET": 1})
                for record in evidence.glob("*.json"):
                    self.assertEqual(stat.S_IMODE(record.stat().st_mode), 0o600)
                    self.assertNotIn("synthetic-secret", record.read_text())

    def test_full_offline_launcher(self):
        self.run_fixture(final=True, qualify=True)

    def test_failed_actor_still_waits_for_expiry_when_cleanup_is_proven(self):
        for fault in ("failed-exit", "incomplete-log", "log-digest", "public-log", "wrong-log-pid"):
            with self.subTest(fault=fault):
                self.run_fixture(fault, final=True)

    def test_untrusted_or_missing_cleanup_never_starts_final_inventory(self):
        for fault in ("profile", "peer", "public-socket", "disconnect", "stall", "changed-sender", "missing-status",
                      "forged-status", "missing-pid", "operator-pid", "populated", "duplicate", "truncated"):
            with self.subTest(fault=fault):
                self.run_fixture(fault)
