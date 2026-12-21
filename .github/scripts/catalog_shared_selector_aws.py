"""Opt-in runner for the #724 shared-selector proof on AWS S3.

The admission and process controls come from #710 at 4335107a. A separately
reviewed private operator zipapp packages the #689 read-only preflight and
inventory, with scope-specific STS issuance. It receives JSON on stdin under
isolated Python. No provider operation is wired into CI. See --help and the
selector staging operator contract accompanying this script.
"""

import argparse
from datetime import UTC, datetime
import errno
from hashlib import file_digest, sha256 as digest_bytes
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
import tempfile
import time
from zipfile import ZipFile

# Isolated Python omits the script directory. Load the verifier from this checkout.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from catalog_shared_selector_s3 import load, require, verify
import catalog_shared_selector_linux as linux

BASE = "af312fff757db2853c73443558121afc3665aa8e"
TEST = "s3::aws_staging_shared_selector"
TRUST = Path("/etc/arco/catalog-shared-selector.json")
CREDENTIALS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
SCOPE = ("owner", "region", "bucket", "endpoint", "namespace", "actor_principal", "inventory_principal")
COMMON_IDENTITY = (*linux.BUILD_KEYS, "helper_sha256", "operator_config_sha256")
DARWIN_IDENTITY = ("sandbox_sha256", "sandbox_profile_sha256")
IDENTITY = COMMON_IDENTITY + DARWIN_IDENTITY
BUILD_FILES = {"lockfile_sha256": "Cargo.lock", "toolchain_sha256": "rust-toolchain.toml"}
ATTESTATIONS = {"inventory_role_read_only": True, "actor_role_least_privilege": True,
                "no_out_of_scope_role_session_grants": True}
ATTESTATION_EVIDENCE = {"inventory_identity_policy", "actor_identity_policy", "bucket_resource_policy"}
PROBES = {
    "list-objects-v2-scoped": {"key_count": 0, "is_truncated": False},
    "list-objects-v2-sibling": {"code": "AccessDenied"},
    "list-object-versions": {"code": "AccessDenied"},
}
ACTOR_TIMEOUT = 240
SESSION_MAX = 900
EXPIRY_MARGIN = 30
WATCHED = {signal.SIGINT, signal.SIGTERM, signal.SIGHUP}
SYSTEM_ENV = {"PATH": os.defpath}
SANDBOX = Path("/usr/bin/sandbox-exec")
SANDBOX_PROFILE = """(version 1)
(allow default)
(deny file-read*
  (require-all (require-any (subpath (param "HOME_ROOT")) (subpath (param "EVIDENCE")))
    (require-not (require-any (literal (param "ACTOR")) (literal (param "LAUNCH")) (subpath (param "STATE"))))))
(deny file-write*
  (require-not (require-any (subpath (param "STATE")) (literal "/dev/null"))))
(deny file-read* file-write* (subpath (param "VAULT")) (literal (param "APPROVAL")))
"""


def sha256(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as stream:
        require(stat.S_ISREG(os.fstat(stream.fileno()).st_mode), "digest input is not a regular file")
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
    policy = linux.object_from_bytes(path.read_bytes())
    for key in COMMON_IDENTITY if "linux" in policy else IDENTITY:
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
    with os.fdopen(os.open(source, os.O_RDONLY | os.O_NONBLOCK), "rb") as src, dest.open("xb") as out:
        require(stat.S_ISREG(os.fstat(src.fileno()).st_mode), "qualification input must be a regular file")
        os.fchmod(out.fileno(), 0o600)
        shutil.copyfileobj(src, out)
    require(sha256(dest) == expected, "qualification input digest differs from independent pin")
    dest.chmod(mode)


def operator_home():
    return Path(pwd.getpwuid(os.getuid()).pw_dir).resolve(strict=True)


def operator(helper, operation, request, policy):
    # The reviewed zipapp contains its transitive local code. Isolated Python
    # ignores PYTHONPATH, site hooks and the caller's checkout/import paths.
    result = subprocess.run([sys.executable, "-I", "-S", helper, operation], cwd=helper.parent,
                            env=SYSTEM_ENV | {"HOME": str(operator_home())},
                            input=json.dumps(request | {"operator_config_sha256": policy["operator_config_sha256"]}),
                            text=True, capture_output=True, timeout=360)
    require(result.returncode == 0, "private operator did not complete")
    return json.loads(result.stdout)


def group_exists(pid):
    try:
        os.killpg(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # Darwin can report EPERM while a signaled group is retiring.
        return True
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


def actor_file_actions(log):
    actions = [(os.POSIX_SPAWN_OPEN, 0, os.devnull, os.O_RDONLY, 0),
               (os.POSIX_SPAWN_DUP2, log.fileno(), 1),
               (os.POSIX_SPAWN_DUP2, log.fileno(), 2)]
    for name in os.listdir("/dev/fd"):
        fd = int(name)
        if fd < 3:
            continue
        try:
            if os.get_inheritable(fd):
                actions.append((os.POSIX_SPAWN_CLOSE, fd))
        except OSError as error:
            # The directory enumeration can include its own now-closed fd.
            if error.errno != errno.EBADF:
                raise
    return actions


def actor_status(command, env, log, evidence, timeout=ACTOR_TIMEOUT):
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
        pid = os.posix_spawn(command[0], command, env,
                             setsid=True, setsigmask=(), setsigdef=WATCHED,
                             file_actions=actor_file_actions(log))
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
                    except (ProcessLookupError, PermissionError):
                        # Only a subsequent ESRCH establishes retirement.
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


def private_file(path):
    mode = path.lstat()
    require(stat.S_ISREG(mode.st_mode) and mode.st_uid == os.getuid()
            and not mode.st_mode & 0o077 and mode.st_nlink == 1,
            "operator input is not a private, unaliased file")


def operator_config(policy):
    config_path = operator_home() / ".config/arco/catalog-shared-selector-operator.json"
    require(config_path.resolve(strict=True) == config_path, "operator configuration uses an alias")
    private_file(config_path)
    require(sha256(config_path) == policy.get("operator_config_sha256"),
            "operator configuration differs from approval")
    return config_path


def sandbox_command(policy, evidence, actor, scratch, launch_file):
    require(sys.platform == "darwin", "AWS actor isolation requires Darwin Seatbelt")
    require(SANDBOX.resolve(strict=True) == SANDBOX and SANDBOX.is_file()
            and all(path.stat().st_uid == 0 and not path.stat().st_mode & 0o022
                    for path in (SANDBOX, *SANDBOX.parents)), "untrusted Seatbelt executable")
    require(sha256(SANDBOX) == policy.get("sandbox_sha256")
            and digest_bytes(SANDBOX_PROFILE.encode()).hexdigest() == policy.get("sandbox_profile_sha256"),
            "Seatbelt executable or profile differs from approval")

    home = operator_home()
    config_path = operator_config(policy)
    config = load(config_path)
    vault = Path(config["auth_home"])
    require(vault.is_absolute() and vault.resolve(strict=True) == vault
            and vault.is_dir() and vault.stat().st_uid == os.getuid()
            and not vault.stat().st_mode & 0o077, "invalid operator vault")
    for key in ("aws_config", "aws_credentials"):
        path = Path(config[key])
        require(path.resolve(strict=True) == path and path.is_relative_to(vault),
                "operator credential file is outside its vault")
        private_file(path)
    support = [config["runtime_manifest"], *config["attestation_evidence"].values()]
    for entry in support:
        path = Path(entry["path"])
        require(path.resolve(strict=True) == path and (path.is_relative_to(home) or path.is_relative_to(vault)),
                "private operator runtime or policy evidence is unprotected")
        private_file(path)
    for root in (vault, home / ".aws"):
        if root.exists() or root.is_symlink():
            require(root.resolve(strict=True) == root and root.is_dir(), "operator vault uses an alias")
            for path in root.rglob("*"):
                if path.is_dir() and not path.is_symlink():
                    continue
                private_file(path)
    require(all(path.resolve() == path and path.is_relative_to(evidence)
                and not path.is_relative_to(vault) and not path.is_relative_to(home / ".aws")
                for path in (actor, scratch, launch_file))
            and all(not path.is_relative_to(scratch)
                    for path in (home / ".aws", config_path, vault, *(Path(entry["path"]) for entry in support))),
            "actor filesystem overlaps operator credentials")
    require(sha256(actor) == policy["binary_sha256"], "actor changed before sandbox binding")
    binds = {"HOME_ROOT": home, "EVIDENCE": evidence, "ACTOR": actor, "LAUNCH": launch_file,
             "STATE": scratch, "VAULT": vault, "APPROVAL": TRUST.resolve()}
    return [str(SANDBOX), "-p", SANDBOX_PROFILE,
            *(arg for name, path in binds.items() for arg in ("-D", f"{name}={path}"))]


def sandbox_preflight(command, actor, evidence, scratch):
    probe = evidence / "isolation"
    probe.mkdir(mode=0o700)
    secret = probe / "sentinel"
    secret.write_text("synthetic sentinel\n")
    alias = scratch / "sentinel-alias"
    alias.symlink_to(secret)
    outside = Path(tempfile.mkdtemp(dir="/private/tmp", prefix="arco-selector-write-probe-")).resolve()
    trust_input = outside / "synthetic-cli-runtime"
    trust_input.write_text("synthetic trust input\n")
    trust_alias = scratch / "runtime-alias"
    trust_alias.symlink_to(trust_input)
    save(probe / "outside-write-sentinel.json", {"path": str(trust_input)})
    check = """
set -eu
if ( : < "$1" ) 2>/dev/null || /bin/cat "$2" >/dev/null 2>&1; then exit 1; fi
if /bin/ln "$1" "$3/link" 2>/dev/null || /bin/mv "$1" "$3/moved" 2>/dev/null; then exit 1; fi
if ( : > "$4" ) 2>/dev/null || ( : > "$5" ) 2>/dev/null; then exit 1; fi
if /bin/ln "$4" "$3/runtime-link" 2>/dev/null || /bin/mv "$4" "$3/runtime-moved" 2>/dev/null; then exit 1; fi
/bin/sh -c 'if ( : > "$1" ) 2>/dev/null || ( : > "$2" ) 2>/dev/null; then exit 1; fi' child "$4" "$5"
printf 'writable\n' > "$3/sandbox-smoke"
"""
    cases = {
        "filesystem": ["/bin/sh", "-c", check, "selector-smoke", str(secret), str(alias), str(scratch),
                       str(trust_input), str(trust_alias)],
        "entry": [str(actor), "--list", "--format", "terse"],
    }
    for name, args in cases.items():
        case = probe / name
        case.mkdir(mode=0o700)
        logfile = case / "actor.log"
        with logfile.open("xb") as log:
            status, _ = actor_status(command + args, {}, log, case, timeout=15)
        require(status == 0, "actor sandbox failed its credential-free preflight")
        if name == "entry":
            require(f"{TEST}: test" in logfile.read_text().splitlines(),
                    "approved sandbox could not list the exact actor entry")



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


def check_attestation_evidence(receipt):
    digests = receipt["attestation_evidence"]
    require(set(digests) == ATTESTATION_EVIDENCE and
            all(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) for value in digests.values()),
            "missing owner policy evidence digests")


def admit(scope, response):
    require(response["scope"] == scope and response["inventory_principal"] == scope["inventory_principal"]
            and response["actor_principal"] == scope["actor_principal"], "admission identities and scope")
    prefix = response["prefix"]
    require(re.fullmatch(re.escape(scope["namespace"]) + r"catalog-shared-selector-[0-9a-f]{32}", prefix),
            "fresh run prefix confined to approved namespace")
    require(response["actor_probes"] == PROBES, "missing or unexpected AWS list probe observation")
    check_attestation_evidence(response)
    require(response["attestations"] == ATTESTATIONS and response["bucket_versioning"] == "Enabled"
            and re.fullmatch(r"[0-9a-f]{64}", response["session_policy_sha256"])
            and type(response["packed_policy_size"]) is int and 0 < response["packed_policy_size"] <= 100
            and response["tls"]["endpoint"] == scope["endpoint"]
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


def wait_credential_quiescence(expires):
    while (remaining := expires + EXPIRY_MARGIN - time.time()) > 0:
        time.sleep(min(remaining, 1))


def inventory_receipt(helper, policy, scope, prefix, evidence, *, expires=None):
    if expires is not None:
        wait_credential_quiescence(expires)
    require(sha256(helper) == policy["helper_sha256"], "reviewed operator changed before inventory")
    operation = "inventory" if expires is None else "final-inventory"
    receipt = operator(helper, operation, scope | {"prefix": prefix}, policy)
    require(receipt["scope"] == scope and receipt["inventory_principal"] == scope["inventory_principal"]
            and receipt["attestations"] == {"inventory_role_read_only": True}
            and receipt["bucket_versioning"] == "Enabled" and receipt["inventory_stage"] == operation,
            "inventory requires the approved separate read-only principal and stage")
    if expires is not None:
        require(receipt["expires"] == expires
                and type(receipt["observed_at"]) is int and expires + EXPIRY_MARGIN <= receipt["observed_at"],
                "final inventory preceded credential quiescence")
    check_attestation_evidence(receipt)
    fields = ("scope", "inventory_principal", "attestations", "attestation_evidence", "bucket_versioning",
              "inventory", "inventory_stage")
    if expires is not None:
        fields += ("expires", "observed_at")
    save(evidence, {key: receipt[key] for key in fields})
    inventory_at(receipt["inventory"], prefix)
    return receipt["inventory"]


def run(args, evidence, policy, approval=None):
    def check_approval():
        if approval is not None:
            path, expected = approval
            require(TRUST.resolve(strict=True) == path and sha256(path) == expected,
                    "launcher approval changed")

    check_approval()
    checkout(policy)
    use_linux = "linux" in policy
    if use_linux:
        require(approval is None or approval[0] == TRUST, "Linux approval must use the canonical trust path")
    identity = COMMON_IDENTITY if use_linux else IDENTITY
    scope = admitted_scope(policy)
    helper, actor = evidence / "operator.pyz", evidence / "selector-actor"
    verified_copy(args.private_helper, helper, policy["helper_sha256"], 0o400)
    with ZipFile(helper) as bundle:
        require(bundle.namelist().count("__main__.py") == 1, "reviewed helper must be a single Python zipapp")
    launch_file = evidence / "launch.json"
    if use_linux:
        # The supervisor verifies its own provisioned executable and runtime.
        actor = args.actor
        config = policy["linux"]
        linux.approved_launch(config, evidence)
        operator_config(policy)
        build = {key: policy[key] for key in linux.BUILD_KEYS}
    else:
        require(all(isinstance(policy.get(key), str) and re.fullmatch(r"[0-9a-f]{64}", policy[key])
                    for key in (*DARWIN_IDENTITY, "operator_config_sha256")), "missing actor isolation approval")
        scratch = evidence / "actors"
        scratch.mkdir(mode=0o700)
        verified_copy(args.actor, actor, policy["binary_sha256"], 0o500)
    save(evidence / "build.json", {"base": BASE, **{key: policy[key] for key in identity},
                                   **({"profile_sha256": config["profile_sha256"]} if use_linux else {})})
    if not use_linux:
        command = sandbox_command(policy, evidence, actor, scratch, launch_file)
        sandbox_preflight(command, actor, evidence, scratch)
    checkout(policy)
    check_approval()
    if not use_linux:
        require(command == sandbox_command(policy, evidence, actor, scratch, launch_file),
                "sandbox binding changed before admission")
    require(sha256(helper) == policy["helper_sha256"] and sha256(actor) == policy["binary_sha256"],
            "qualification inputs changed before admission")
    response = operator(helper, "admit", scope, policy)
    prefix, expiry, session = admit(scope, response)
    launch = scope | {"prefix": prefix, "expires": expiry, "binary_sha256": policy["binary_sha256"]}
    save(launch_file, launch)
    save(evidence / "admission.json", {key: response[key] for key in
                                      ("scope", "tls", "inventory_principal", "actor_principal", "attestations",
                                       "attestation_evidence", "bucket_versioning", "actor_probes", "session_policy_sha256", "packed_policy_size")})
    save(evidence / "before.json", response["inventory"])
    scoped_prefix = prefix + "/"
    before = inventory_receipt(helper, policy, scope, scoped_prefix, evidence / "before-launch.json")
    require(before["Versions"] == [], "prefix became occupied before launch")
    checkout(policy)
    check_approval()
    require(expiry - datetime.now(UTC).timestamp() > 270, "session lifetime too short after inventory")
    if use_linux:
        linux.approved_launch(config, evidence)
        operator_config(policy)
        require(sha256(actor) == policy["binary_sha256"], "approved Linux actor input changed")
        status, directory = linux.launch(config, build, launch, session, ACTOR_TIMEOUT)
        try:
            save(evidence / "actor-status.json", status)
            raw_log = linux.actor_log(config, status, directory)
            with (evidence / "actor.log").open("xb") as log:
                os.fchmod(log.fileno(), 0o600)
                log.write(raw_log)
        finally:
            # Only a matched, authenticated quiescence receipt reaches this point.
            after = inventory_receipt(helper, policy, scope, scoped_prefix, evidence / "after.json", expires=expiry)
        require(status["outcome"] == "exited" and status["returncode"] == 0 and not status["resource_limited"],
                "Linux actor failed or exceeded resource limits")
        result = verify(raw_log.decode("utf-8").splitlines(), after, scoped_prefix, status["actor"]["namespace_pid"])
        save(evidence / "qualification.json", {"transport": "AWS regional S3 over HTTPS", **result})
        return
    env = session | {"AWS_ENDPOINT": scope["endpoint"], "AWS_REGION": scope["region"],
                     "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false", "AWS_EC2_METADATA_DISABLED": "true",
                     "ARCO_SELECTOR_ACTOR_DIRECTORY": str(scratch),
                     "ARCO_SELECTOR_AWS_ADMISSION": str(launch_file)}
    require(command == sandbox_command(policy, evidence, actor, scratch, launch_file),
            "sandbox binding changed before spawn")
    finished = evidence / "actor-status.json"
    try:
        with (evidence / "actor.log").open("xb") as log:
            status, parent = actor_status(command + [str(actor), "--ignored", "--exact", TEST, "--nocapture"],
                                          env, log, evidence)
    finally:
        if finished.is_file() and load(finished)["group_quiescent"] is True:
            after = inventory_receipt(helper, policy, scope, scoped_prefix, evidence / "after.json", expires=expiry)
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
        if sys.platform == "linux":
            linux.rooted_path(args.evidence.parent, stat.S_ISDIR, owner=os.getuid())
        args.evidence.mkdir(mode=0o700)
    except (OSError, subprocess.SubprocessError, SystemExit):
        raise SystemExit("Could not create a fresh private evidence directory outside the repository") from None
    try:
        path = TRUST.resolve(strict=True)
        expected = sha256(path)
        run(args, args.evidence, trusted_policy(path), (path, expected))
    except (Exception, SystemExit, KeyboardInterrupt) as error:
        try:
            save(args.evidence / "launcher-status.json", {"error_type": type(error).__name__})
        except OSError:
            raise SystemExit("Staging stopped. Could not write the private launcher status.") from None
        raise SystemExit("Staging stopped. First-run evidence retained privately.") from None
    print("Shared selector staging proof verified. Evidence retained privately.")


if __name__ == "__main__":
    main()
