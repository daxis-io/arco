"""Exercise the real launcher against a pinned, network-free operator and actor."""

from argparse import Namespace
from contextlib import chdir
import json
import os
import signal
import threading
import time
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / ".github" / "scripts"))
import catalog_recovery_s3_staging as staging
from catalog_recovery_s3_evidence import TRANSPORT_CUTS

SCOPE = {"owner": "000000000000", "bucket": "offline-fixture", "region": "us-east-1", "namespace": "fixture/"}
PREFIX = SCOPE["namespace"] + "moraine-one-put-recovery-" + "0" * 32

FIXTURE = f"HEAD = {staging.HEAD!r}\nPREFIX = {PREFIX!r}\nCUTS = {TRANSPORT_CUTS!r}\n" + '''
import hashlib
import json

CLAIM = "tenant=acme/workspace=analytics/test-recovery/approvals/offline.json"
ATTEMPT = "tenant=acme/workspace=analytics/decision-audit/v1/attempts/offline.json"
SEED = [HEAD, "tenant=acme/workspace=analytics/fixture"]
def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()
def version(role, etag=None):
    return {"e_tag": etag or role, "version": role}
def selected(case):
    return version("after") if case == "transport-applied" else version("seed")
def inventory():
    rows = []
    for case in CUTS:
        applied = case == "transport-applied"
        for key, token, latest in [(HEAD, version("seed"), not applied), (SEED[1], version("fixture"), True),
                                   (CLAIM, version("claim"), True), (ATTEMPT, version("attempt"), True)] + (
                                       [(HEAD, selected(case), True)] if applied else []):
            rows.append({"Key": f"{PREFIX}/{case}/{key}", "ETag": token["e_tag"], "VersionId": token["version"],
                         "IsLatest": latest, "Size": 12})
    return {"Prefix": PREFIX + "/", "IsTruncated": False, "Versions": rows}
'''

OPERATOR = f"PROOF = {staging.PROOF!r}\n" + '''
from fixture import PREFIX, inventory
from datetime import datetime, UTC
import json, sys
request = json.load(sys.stdin)
mode = MODE
if sys.argv[1] == "admit":
    if mode == "target":
        request["bucket"] = "outside-approval"
    if mode == "sibling":
        PROOF["actor_probe_codes"].pop("head-object-sibling")
    response = {"scope": request, "prefix": PREFIX, "admission": PROOF,
                "inventory": {"Prefix": PREFIX + "/", "IsTruncated": mode == "truncated-before"},
                "tls": {"host": "s3.us-east-1.amazonaws.com", "version": "TLSv1.3"},
                "expires": int(datetime.now(UTC).timestamp()) + 900,
                "session": {"AWS_ACCESS_KEY_ID": "synthetic-key", "AWS_SECRET_ACCESS_KEY": "synthetic-secret",
                            "AWS_SESSION_TOKEN": "synthetic-token"}}
else:
    assert request.pop("prefix") == PREFIX + "/"
    versions = inventory()
    if mode == "truncated-after":
        versions["IsTruncated"] = True
    if mode == "inventory-mismatch":
        versions["Versions"][0]["ETag"] = "other"
    response = {"scope": request, "separate_inventory_identity": mode != "same-inventory-identity",
                "inventory": versions}
print(json.dumps(response))
'''

ACTOR = '''
from pathlib import Path
import os
import stat
import subprocess
import sys
import time
assert stat.S_IMODE(Path(sys.argv[0]).stat().st_mode) == 0o500
assert Path(sys.argv[0]).parent.name == "scratch"
assert os.environ["AWS_SESSION_TOKEN"] == "synthetic-token"
assert os.environ["AWS_ENDPOINT"] == "https://s3.us-east-1.amazonaws.com"
assert "AWS_PROFILE" not in os.environ
assert json.loads(Path(os.environ["ARCO_RECOVERY_TRANSPORT_ADMISSION"]).read_text())["prefix"] == PREFIX
root = Path(os.environ["ARCO_RECOVERY_PROCESS_TRACE_DIR"]) / "run"
root.mkdir()
if MODE in ("timeout", "interrupt"):
    descendant = subprocess.Popen([sys.executable, "-I", "-S", "-c", "import time; time.sleep(90)"])
    ready = root / "cleanup.tmp"
    ready.write_text(json.dumps([os.getpid(), descendant.pid]))
    ready.rename(root / "cleanup.json")
    time.sleep(90)

def save(path, value):
    path.write_text(json.dumps(value))
def lines(path, events):
    path.write_text("".join(json.dumps(event) + "\\n" for event in events))
def exchange(method, key, status, match=False, create=False):
    return [{"send": method, "object": key, "if_match": match, "if_none_match_star": create},
            {"method": method, "retry": 0, "status": status}]

first_pid = None
for case, cut in CUTS.items():
    applied = case == "transport-applied"
    path = root / case
    path.mkdir()
    save(path / "approval.json", {"expectedVersion": json.dumps(version("seed"))})
    (path / "proposed-head").write_text("new")
    save(path / "seed.keys.json", SEED)
    if MODE != "missing-seed":
        lines(path / "seed.http.jsonl", [row for key in SEED for row in exchange("PUT", case + "/" + key, 200, create=True)])
    save(path / "transport.receipt.json", {
        "cut": cut, "injected": True, "sdk_authorization_present": True, "if_none_match_present": False,
        "precondition_etag_sha256": digest("seed"), "request_sha256": digest("new"), "forwarded": applied,
        "upstream_status": (412 if MODE == "wrong-status" else 200) if applied else None,
        "upstream_etag_sha256": digest("after") if applied else None,
        "upstream_version_id_sha256": digest("after") if applied else None,
    })
    image = digest("new" if applied else "original")
    for phase in (case, "reconcile", "reconcile-replay"):
        process = subprocess.Popen([sys.executable, "-I", "-S", "-c", "pass"])
        pid, status = process.pid, process.wait()
        first_pid = first_pid or pid
        if MODE == "duplicate-exit":
            pid = first_pid
        if MODE != "missing-exit" or phase != "reconcile-replay":
            save(path / f"{phase}.exit.json", {"pid": pid, "parent_pid": os.getpid(), "phase": phase,
                                               "os_exit": 71 if MODE == "wrong-exit" else status})
        events = [{"pid": pid, "phase": phase}]
        http = exchange("GET", HEAD, 206)
        if phase == case:
            events.append({"adapter_storage_error": True})
            http += exchange("PUT", CLAIM, 200, create=True) + exchange("PUT", ATTEMPT, 200, create=True)
            http += exchange("PUT", HEAD, None, match=True)
            if MODE == "duplicate-head":
                http += exchange("PUT", HEAD, None, match=True)
        if MODE == "replay-write" and phase == "reconcile-replay":
            http += exchange("PUT", HEAD, 200, match=True)
        if MODE in ("post", "delete") and phase == "reconcile":
            http += exchange(MODE.upper(), HEAD, 200)
        if MODE != "missing-http" or phase != "reconcile":
            lines(path / f"{phase}.http.jsonl", [] if MODE == "empty-http" and phase == "reconcile" else http)
        events.append({"status": 503, "reply": {"disposition": "unresolved"}})
        lines(path / f"{phase}.jsonl", events)
        save(path / f"{phase}.verified.json", {"head_sha256": image, "head_before_sha256": image,
             "head_version": json.dumps(selected(case)), "head_before_version": json.dumps(selected(case)),
             "original_head_sha256": digest("original"), "proposed_head_sha256": digest("new"),
             "claim_version": json.dumps(version("claim")), "attempt_version": json.dumps(version("attempt")),
             "outcome_version": None, "witness_version": None, "claim_key": CLAIM, "attempt_key": ATTEMPT})
'''


class StagingDriverTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name).resolve()
        self.repo = self.base / "repo"
        self.repo.mkdir()
        (self.repo / "fixture").write_text("synthetic source tree")
        self.git("init", "-q")
        self.git("add", "fixture")
        self.git("-c", "user.name=Offline", "-c", "user.email=offline@example.invalid", "commit", "-qm", "fixture")
        self.source, self.tree = self.git("rev-parse", "HEAD", "HEAD^{tree}").splitlines()

    def git(self, *words):
        return subprocess.check_output(["git", *words], cwd=self.repo, env=staging.SYSTEM_ENV, text=True)

    def supply(self, mode):
        area = self.base / mode
        area.mkdir()
        helper, binary, policy = (area / name for name in ("operator.pyz", "actor", "trust.json"))
        with ZipFile(helper, "x") as zipapp:
            zipapp.writestr("__main__.py", f"MODE = {mode!r}\n" + OPERATOR)
            zipapp.writestr("fixture.py", FIXTURE)
        binary.write_text(f"#!{sys.executable}\nMODE = {mode!r}\n" + FIXTURE + ACTOR)
        pins = SCOPE | {"source_sha": self.source, "source_tree": self.tree,
                        "binary_sha256": staging.sha256(binary), "helper_sha256": staging.sha256(helper)}
        staging.save(policy, pins)
        args = Namespace(private_helper=helper, actor=binary)
        evidence = area / "evidence"
        evidence.mkdir(mode=0o700)
        return args, evidence, policy

    def launch(self, args, evidence, policy, timeout=15):
        with chdir(self.repo):
            staging.run(args, evidence, staging.trusted_policy(policy, os.getuid(), self.base),
                        provider="synthetic", timeout=timeout)

    def test_complete_synthetic_driver(self):
        args, evidence, policy = self.supply("valid")
        self.launch(args, evidence, policy)
        summary = staging.load(evidence / "transport-summary.json")
        self.assertEqual(summary["provider"], "synthetic")
        self.assertEqual(summary["actors_retired"], 6)
        self.assertEqual(set(summary["cases"]), set(TRANSPORT_CUTS))
        self.assertTrue(summary["cases"]["transport-applied"]["transport_receipt"]["forwarded"])
        self.assertFalse(summary["cases"]["transport-unforwarded"]["transport_receipt"]["forwarded"])
        self.assertNotIn("session", (evidence / "admission/transport-launch.json").read_text())
        for file in evidence.rglob("*.json"):
            self.assertNotIn("synthetic-secret", file.read_text())

    def test_rejects_incomplete_or_wrong_evidence(self):
        for mode in ("missing-exit", "duplicate-exit", "wrong-exit", "missing-http", "empty-http", "missing-seed",
                     "duplicate-head", "replay-write", "wrong-status", "post", "delete", "inventory-mismatch",
                     "truncated-after", "same-inventory-identity"):
            with self.subTest(mode=mode):
                args, evidence, policy = self.supply(mode)
                with self.assertRaises((SystemExit, FileNotFoundError)):
                    self.launch(args, evidence, policy)
                self.assertFalse((evidence / "transport-summary.json").exists())

    def test_refuses_untrusted_inputs_before_actor_spawn(self):
        for mode in ("target", "sibling", "truncated-before", "tree", "source", "dirty", "binary", "helper", "trust"):
            with self.subTest(mode=mode):
                args, evidence, policy = self.supply(mode)
                if mode in ("tree", "source"):
                    pins = staging.load(policy)
                    pins["source_tree" if mode == "tree" else "source_sha"] = "0" * 40
                    policy.write_text(json.dumps(pins))
                if mode == "dirty":
                    (self.repo / "dirty").touch()
                if mode == "binary":
                    args.actor.write_text("unexpected executable")
                if mode == "helper":
                    with ZipFile(args.private_helper, "a") as app:
                        app.writestr("unexpected_dependency.py", "raise RuntimeError()")
                if mode == "trust":
                    policy.chmod(0o666)
                try:
                    with self.assertRaises(SystemExit):
                        self.launch(args, evidence, policy)
                finally:
                    if mode == "dirty":
                        (self.repo / "dirty").unlink()
                self.assertFalse((evidence / "actor-traces").exists())

    def test_timeout_does_not_publish_success(self):
        args, evidence, policy = self.supply("timeout")
        with self.assertRaises(subprocess.TimeoutExpired):
            self.launch(args, evidence, policy, timeout=1)
        self.assertEqual(staging.load(evidence / "actor-status.json"), {"status": "interrupted"})
        self.assertFalse((evidence / "transport-summary.json").exists())
        self.assert_group_reaped(evidence)

    def assert_group_reaped(self, evidence):
        parent, child = staging.load(evidence / "actor-traces/run/cleanup.json")
        with self.assertRaises(ChildProcessError):
            os.waitpid(parent, os.WNOHANG)
        # An orphaned child may briefly report as a zombie while init reaps it.
        status = subprocess.run(["ps", "-o", "stat=", "-p", str(child)], capture_output=True, text=True)
        self.assertTrue(not status.stdout.strip() or status.stdout.strip().startswith("Z"))

    def test_interrupt_kills_only_actor_group(self):
        args, evidence, policy = self.supply("interrupt")
        ready = evidence / "actor-traces/run/cleanup.json"

        def interrupt():
            for _ in range(300):
                if ready.exists():
                    os.kill(os.getpid(), signal.SIGINT)
                    return
                time.sleep(0.01)

        sender = threading.Thread(target=interrupt)
        sender.start()
        try:
            with self.assertRaises(KeyboardInterrupt):
                self.launch(args, evidence, policy, timeout=5)
        finally:
            sender.join()
        self.assert_group_reaped(evidence)
        self.assertFalse((evidence / "transport-summary.json").exists())
