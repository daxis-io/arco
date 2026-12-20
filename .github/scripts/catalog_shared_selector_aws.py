"""Opt-in runner for the #724 shared-selector proof on AWS S3.

The admission and process controls come from #710 at 4335107a. A separately
reviewed private operator zipapp packages the #689 read-only preflight and
inventory, with scope-specific STS issuance. It receives JSON on stdin under
isolated Python. No provider operation is wired into CI. See --help and the
selector staging operator contract accompanying this script.
"""

import argparse
from datetime import UTC, datetime
from hashlib import file_digest
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import signal
import stat
import subprocess
import sys
import time
from zipfile import ZipFile

# Isolated Python omits the script directory. Load the verifier from this checkout.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from catalog_shared_selector_s3 import load, require, verify

BASE = "af312fff757db2853c73443558121afc3665aa8e"
TEST = "s3::aws_staging_shared_selector"
TRUST = Path("/etc/arco/catalog-shared-selector.json")
CREDENTIALS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
SCOPE = ("owner", "region", "bucket", "endpoint", "namespace", "actor_principal", "inventory_principal")
IDENTITY = ("source_sha", "source_tree", "binary_sha256", "helper_sha256", "lockfile_sha256", "toolchain_sha256")
BUILD_FILES = {"lockfile_sha256": "Cargo.lock", "toolchain_sha256": "rust-toolchain.toml"}
PROOF = {"versioning_enabled": True, "separate_inventory_identity": True,
         "inventory_read_only": True, "actor_policy_confined": True}
PROBES = {
    "head-object": {"status": 404},
    "get-object": {"status": 404, "code": "NoSuchKey"},
    "list-objects-v2-sibling": {"status": 403, "code": "AccessDenied"},
    "head-object-sibling": {"status": 403},
    "list-object-versions": {"status": 403, "code": "AccessDenied"},
}
ACTOR_TIMEOUT = 240
SESSION_MAX = 900
WATCHED = {signal.SIGINT, signal.SIGTERM, signal.SIGHUP}
SYSTEM_ENV = {"PATH": os.defpath}


def sha256(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def save(path, data):
    with path.open("x") as out:
        os.fchmod(out.fileno(), 0o600)
        json.dump(data, out)
        out.flush()
        os.fsync(out.fileno())


def trusted_policy(path, owner=0, anchor=Path("/")):
    path = path.resolve(strict=True)
    require(path.is_relative_to(anchor), "policy outside trusted root")
    for item in (path, *path.parents):
        mode = item.stat()
        require(mode.st_uid == owner and not mode.st_mode & 0o022, "writable trust path")
        if item == anchor:
            break
    require(path.is_file(), "missing independent trust policy")
    policy = load(path)
    for key in IDENTITY:
        length = 40 if key in ("source_sha", "source_tree") else 64
        require(re.fullmatch(rf"[0-9a-f]{{{length}}}", policy[key]), "malformed independent identity")
    require(re.fullmatch(r"[0-9]{12}", policy["owner"])
            and re.fullmatch(r"[a-z]{2}(?:-[a-z]+)+-[0-9]+", policy["region"])
            and re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", policy["bucket"])
            and re.fullmatch(r"(?:[a-z0-9-]+/)+", policy["namespace"]), "invalid approved scope")
    admitted_scope(policy)
    return policy


def git(*args):
    return subprocess.check_output(["git", "--no-optional-locks", "-c", "core.fsmonitor=false", *args],
                                   env=SYSTEM_ENV, text=True, stderr=subprocess.DEVNULL).strip()


def checkout(policy):
    git("merge-base", "--is-ancestor", BASE, "HEAD")
    require(git("rev-parse", "HEAD", "HEAD^{tree}").splitlines() == [policy["source_sha"], policy["source_tree"]],
            "checkout differs from independently reviewed source and tree")
    require(not git("status", "--porcelain", "--untracked-files=all", "--ignore-submodules=none")
            and all(row.startswith("H ") for row in git("ls-files", "-v").splitlines()),
            "checkout is dirty or masks tracked files")
    for key, path in BUILD_FILES.items():
        require(sha256(Path(path)) == policy[key], "checkout lockfile or toolchain differs from approval")


def verified_copy(source, dest, expected, mode):
    with source.open("rb") as src, dest.open("xb") as out:
        require(stat.S_ISREG(os.fstat(src.fileno()).st_mode), "qualification input must be a regular file")
        os.fchmod(out.fileno(), 0o600)
        shutil.copyfileobj(src, out)
    require(sha256(dest) == expected, "qualification input digest differs from independent pin")
    dest.chmod(mode)


def operator(helper, operation, request):
    # The reviewed zipapp contains its transitive local code. Isolated Python
    # ignores PYTHONPATH, site hooks and the caller's checkout/import paths.
    result = subprocess.run([sys.executable, "-I", "-S", helper, operation], cwd=helper.parent,
                            env=SYSTEM_ENV | {"HOME": pwd.getpwuid(os.getuid()).pw_dir},
                            input=json.dumps(request), text=True, capture_output=True, timeout=360)
    require(result.returncode == 0, "private operator did not complete")
    return json.loads(result.stdout)


def group_exists(pid):
    try:
        os.killpg(pid, 0)
    except ProcessLookupError:
        return False
    return True


def wait_actor(pid, deadline, interrupted=lambda: False):
    while True:
        if interrupted():
            raise KeyboardInterrupt
        reaped, status = os.waitpid(pid, os.WNOHANG)
        if reaped:
            return os.waitstatus_to_exitcode(status)
        if time.monotonic() >= deadline:
            raise subprocess.TimeoutExpired(TEST, ACTOR_TIMEOUT)
        time.sleep(0.02)


def actor_status(actor, env, log, evidence, timeout=ACTOR_TIMEOUT):
    # Block cancellation across spawn and receipt publication. POSIX spawn
    # restores default child dispositions and explicitly clears its signal mask.
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, WATCHED)
    pid = status = None
    survivors = quiescent = interrupted = False
    handlers = {}

    def cancel(_signum, _frame):
        nonlocal interrupted
        interrupted = True

    try:
        for signum in WATCHED:
            handlers[signum] = signal.signal(signum, cancel)
        pid = os.posix_spawn(actor, [str(actor), "--ignored", "--exact", TEST, "--nocapture"], env,
                             setsid=True, setsigmask=(), setsigdef=WATCHED,
                             file_actions=[(os.POSIX_SPAWN_OPEN, 0, os.devnull, os.O_RDONLY, 0),
                                           (os.POSIX_SPAWN_DUP2, log.fileno(), 1),
                                           (os.POSIX_SPAWN_DUP2, log.fileno(), 2)])
        save(evidence / "actor-session.json", {"pid": pid, "pgid": pid, "launcher_pid": os.getpid()})
        signal.pthread_sigmask(signal.SIG_SETMASK, mask - WATCHED)
        status = wait_actor(pid, time.monotonic() + timeout, lambda: interrupted)
    finally:
        signal.pthread_sigmask(signal.SIG_BLOCK, WATCHED)
        try:
            if pid is not None:
                present = group_exists(pid)
                survivors = status is not None and present
                if present:
                    try:
                        os.killpg(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                deadline = time.monotonic() + 5
                if status is None:
                    try:
                        wait_actor(pid, deadline)
                    except ChildProcessError:
                        # Cancellation can land just after waitpid reaps the leader.
                        pass
                while group_exists(pid) and time.monotonic() < deadline:
                    time.sleep(0.02)
                quiescent = not group_exists(pid)
        finally:
            try:
                save(evidence / "actor-status.json", {"status": status, "pid": pid, "survivors": survivors,
                                                      "group_quiescent": quiescent})
            finally:
                for signum, handler in handlers.items():
                    signal.signal(signum, handler)
                signal.pthread_sigmask(signal.SIG_SETMASK, mask)
    if interrupted:
        raise KeyboardInterrupt
    require(quiescent, "actor group did not become quiescent")
    require(not survivors, "actor exited leaving surviving group members")
    return status, pid


def inventory_at(inventory, prefix):
    require(inventory["Prefix"] == prefix and inventory["IsTruncated"] is False
            and not any(inventory.get(key) for key in
                        ("KeyMarker", "VersionIdMarker", "NextKeyMarker", "NextVersionIdMarker", "Delimiter"))
            and not inventory.get("CommonPrefixes")
            and isinstance(inventory["Versions"], list) and inventory["DeleteMarkers"] == [],
            "complete unfiltered version and delete-marker receipt")
    require(all(row["Key"].startswith(prefix) and type(row["IsLatest"]) is bool
                for row in inventory["Versions"]), "inventory confined to approved prefix")


def admitted_scope(policy):
    scope = {key: policy[key] for key in SCOPE}
    require(scope["endpoint"] == f"https://s3.{scope['region']}.amazonaws.com"
            and all(isinstance(scope[key], str) and scope[key] for key in SCOPE)
            and all(re.fullmatch(r"[0-9]{12}:AROA[A-Z0-9]+", scope[key])
                    for key in ("actor_principal", "inventory_principal"))
            and scope["actor_principal"] != scope["inventory_principal"],
            "approved AWS regional endpoint and distinct identities")
    return scope


def admit(scope, response):
    require(response["scope"] == scope and response["inventory_principal"] == scope["inventory_principal"]
            and response["actor_principal"] == scope["actor_principal"], "admission identities and scope")
    prefix = response["prefix"]
    require(re.fullmatch(re.escape(scope["namespace"]) + r"catalog-shared-selector-[0-9a-f]{32}", prefix),
            "fresh run prefix confined to approved namespace")
    require(response["actor_probes"] == PROBES, "missing or unexpected observed AWS probe status")
    require(response["admission"] == PROOF and response["tls"]["endpoint"] == scope["endpoint"]
            and response["tls"]["version"] in ("TLSv1.2", "TLSv1.3"), "admission and regional TLS")
    inventory_at(response["inventory"], prefix + "/")
    require(response["inventory"]["Versions"] == [], "occupied version history")
    expiry, session = response["expires"], response["session"]
    require(type(expiry) is int and 300 < expiry - datetime.now(UTC).timestamp() <= SESSION_MAX,
            "scoped session lifetime outside approved bounds")
    require(set(session) == set(CREDENTIALS)
            and all(isinstance(value, str) and value and "\0" not in value for value in session.values()),
            "invalid scoped STS session")
    return prefix, expiry, session


def inventory_receipt(helper, policy, scope, prefix, evidence):
    require(sha256(helper) == policy["helper_sha256"], "reviewed operator changed before inventory")
    receipt = operator(helper, "inventory", scope | {"prefix": prefix})
    require(receipt["scope"] == scope and receipt["inventory_principal"] == scope["inventory_principal"]
            and receipt["separate_inventory_identity"] is True and receipt["inventory_read_only"] is True,
            "inventory requires the approved separate read-only principal")
    save(evidence, {key: receipt[key] for key in
                    ("scope", "inventory_principal", "separate_inventory_identity", "inventory_read_only", "inventory")})
    inventory_at(receipt["inventory"], prefix)
    return receipt["inventory"]


def run(args, evidence, policy):
    checkout(policy)
    scope = admitted_scope(policy)
    scratch = evidence / "actors"
    scratch.mkdir(mode=0o700)
    helper, actor = evidence / "operator.pyz", evidence / "selector-actor"
    verified_copy(args.private_helper, helper, policy["helper_sha256"], 0o400)
    with ZipFile(helper) as bundle:
        require(bundle.namelist().count("__main__.py") == 1, "reviewed helper must be a single Python zipapp")
    verified_copy(args.actor, actor, policy["binary_sha256"], 0o500)
    save(evidence / "build.json", {"base": BASE, **{key: policy[key] for key in IDENTITY}})
    checkout(policy)
    require(sha256(helper) == policy["helper_sha256"] and sha256(actor) == policy["binary_sha256"],
            "qualification inputs changed before admission")
    response = operator(helper, "admit", scope)
    prefix, expiry, session = admit(scope, response)
    launch = scope | {"prefix": prefix, "expires": expiry, "binary_sha256": policy["binary_sha256"]}
    launch_file = evidence / "launch.json"
    save(launch_file, launch)
    save(evidence / "admission.json", {key: response[key] for key in
                                      ("scope", "tls", "inventory_principal", "actor_principal", "admission", "actor_probes")})
    save(evidence / "before.json", response["inventory"])
    env = session | {"AWS_ENDPOINT": scope["endpoint"], "AWS_REGION": scope["region"],
                     "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false", "AWS_EC2_METADATA_DISABLED": "true",
                     "ARCO_SELECTOR_ACTOR_DIRECTORY": str(scratch),
                     "ARCO_SELECTOR_AWS_ADMISSION": str(launch_file)}
    scoped_prefix = prefix + "/"
    before = inventory_receipt(helper, policy, scope, scoped_prefix, evidence / "before-launch.json")
    require(before["Versions"] == [], "prefix became occupied before launch")
    checkout(policy)
    require(sha256(actor) == policy["binary_sha256"], "actor changed before spawn")
    require(expiry - datetime.now(UTC).timestamp() > 270, "session lifetime too short after inventory")
    finished = evidence / "actor-status.json"
    try:
        with (evidence / "actor.log").open("xb") as log:
            status, parent = actor_status(actor, env, log, evidence)
    finally:
        if finished.is_file() and load(finished)["group_quiescent"] is True:
            after = inventory_receipt(helper, policy, scope, scoped_prefix, evidence / "after.json")
    require(status == 0 and parent is not None and sha256(actor) == policy["binary_sha256"],
            "staged actor failed or changed")
    result = verify((evidence / "actor.log").read_text().splitlines(), after, scoped_prefix, parent)
    save(evidence / "qualification.json", {"transport": "AWS regional S3 over HTTPS", **result})


def main():
    require(sys.flags.isolated and sys.flags.no_site and sys.flags.dont_write_bytecode,
            "invoke the staging launcher with python3 -I -S -B")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", required=True, action="store_true")
    for option in ("private-helper", "actor", "evidence"):
        parser.add_argument(f"--{option}", required=True, type=lambda value: Path(value).resolve())
    args = parser.parse_args()
    os.umask(0o077)

    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGHUP, interrupt)
    try:
        git_dir = Path(git("rev-parse", "--path-format=absolute", "--git-common-dir"))
        require(not any(args.evidence.is_relative_to(root) for root in
                        (git_dir.parent, Path(git("rev-parse", "--show-toplevel")))),
                "evidence directory must be outside the repository")
        args.evidence.mkdir(mode=0o700)
    except (OSError, subprocess.SubprocessError, SystemExit):
        raise SystemExit("Could not create a fresh private evidence directory outside the repository") from None
    try:
        run(args, args.evidence, trusted_policy(TRUST))
    except (Exception, SystemExit, KeyboardInterrupt) as error:
        save(args.evidence / "launcher-status.json", {"error_type": type(error).__name__})
        raise SystemExit("Staging stopped. First-run evidence retained privately.") from None
    print("Shared selector staging proof verified. Evidence retained privately.")


if __name__ == "__main__":
    main()
