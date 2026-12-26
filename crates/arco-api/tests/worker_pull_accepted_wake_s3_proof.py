"""Run the accepted wake delivery proof on the operator-provisioned S3 fixture.

The scenario and its assertions are the --accepted-wake-delivery case of
worker_pull_terminal_restart_proof.py. This runner adds what a hosted bucket needs: a scope
that the operator provisioned, one session for the API and another for inventory, an
executable bundle built from one pinned commit, a deadline, and redacted evidence.

`policies --run RUN` prints the two session policies. `run` reads both STS documents from
stdin as {"runner": ..., "observer": ...}. It never provisions the scope and refuses to start
with AWS settings in its environment. With --rehearsal-endpoint the same path runs against
loopback MinIO. See docs/handoffs/2026-11-25-flow-worker-pull.md.
"""

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time

sys.dont_write_bytecode = True
import worker_pull_terminal_restart_proof as terminal
from qualify_hosted_s3 import BUCKET, CLI_LIMIT, FLOW_MARKERS, Inventory, evidence_root, session_environment

pilot = terminal.pilot
# The merge that added accepted wake delivery (#832).
SOURCE_REVISION = "dc519e646c71fee527c509042c2ec35d120d6ecf"
BINARIES = {"arco-api", "arco_flow_compactor"}
RUN_ID = r"[0-9]{8}t[0-9]{6}z-[a-f0-9]{8}"
# Below the 600 s lifetime of the proof's user token.
SECONDS = 540
STOP_SECONDS = 15
MIN_SESSION_SECONDS = SECONDS + 60
MAX_SESSION_SECONDS = 3600
SESSION_FIELDS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
PASSED = "accepted_wake_delivery_survives_packaged_api_restart passed"


def session_policies(prefix):
    """The runner writes current objects under the prefix. The observer only reads versions."""
    bucket = f"arn:aws:s3:::{BUCKET}"
    listed = {"StringLike": {"s3:prefix": [f"{prefix}/*"]}}

    def policy(*statements):
        return {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": actions, "Resource": resource, **extra}
            for actions, resource, extra in statements]}

    return {
        "runner": policy(
            (["s3:ListBucket"], bucket, {"Condition": listed}),
            (["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"], f"{bucket}/{prefix}/*", {}),
        ),
        "observer": policy(
            (["s3:GetBucketVersioning"], bucket, {}),
            (["s3:ListBucket", "s3:ListBucketVersions"], bucket, {"Condition": listed}),
            (["s3:GetObject", "s3:GetObjectVersion"], f"{bucket}/{prefix}/*", {}),
        ),
    }


def session(document, now, rehearsal):
    if not isinstance(document, dict):
        raise ValueError("expected a scoped STS credentials document")
    credentials = document.get("Credentials", document)
    if rehearsal:
        # MinIO STS keys lack the AWS temporary-key prefix. Every other check applies to them.
        key = credentials.get("AccessKeyId") if isinstance(credentials, dict) else None
        if not isinstance(key, str) or not re.fullmatch(r"[A-Z0-9]{20}", key):
            raise ValueError("expected a temporary MinIO access key")
        credentials = {**credentials, "AccessKeyId": "ASIA" + "0" * 16}
    env = session_environment(credentials, now)
    if rehearsal:
        env["AWS_ACCESS_KEY_ID"] = key
    remaining = (datetime.fromisoformat(credentials["Expiration"]) - now).total_seconds()
    if not MIN_SESSION_SECONDS <= remaining <= MAX_SESSION_SECONDS:
        raise ValueError(f"each session must have {MIN_SESSION_SECONDS} to {MAX_SESSION_SECONDS} "
                         "seconds left")
    return env


def sessions(document, now, rehearsal=None):
    """Return separate runner and observer environments, with no shared credential."""
    if not isinstance(document, dict) or set(document) != {"runner", "observer"}:
        raise ValueError("expected exactly one runner and one observer session")
    runner, observer = (session(document[role], now, rehearsal) for role in ("runner", "observer"))
    if any(runner[field] == observer[field] for field in SESSION_FIELDS):
        raise ValueError("the runner and the observer must use different sessions")
    # The observer only reads, so the CLI may retry it.
    observer["AWS_MAX_ATTEMPTS"] = "3"
    if rehearsal:
        # Arco reads AWS_ENDPOINT. The CLI reads only AWS_ENDPOINT_URL and otherwise calls AWS.
        runner.update(AWS_ENDPOINT=rehearsal, AWS_ALLOW_HTTP="true")
        for env in (runner, observer):
            env["AWS_ENDPOINT_URL"] = rehearsal
    return runner, observer


def verify_bundle(bundle, digest):
    """Bind both executables to the pinned source through the recorded manifest digest."""
    manifest = bundle / "build.json"
    if pilot.sha256(manifest) != digest:
        raise ValueError("build manifest hash mismatch")
    build = pilot.read(manifest)
    if build["sourceRevision"] != SOURCE_REVISION or set(build["binaries"]) != BINARIES:
        raise ValueError(f"the bundle was not built from {SOURCE_REVISION}")
    for name, expected in build["binaries"].items():
        path = bundle / name
        with path.open("rb") as stream:
            if stream.read(4) != b"\x7fELF":
                raise ValueError(f"{name} is not a Linux executable")
        if pilot.sha256(path) != expected or not os.access(path, os.X_OK):
            raise ValueError(f"{name} does not match the build manifest or is not executable")
    return build


@dataclass(frozen=True)
class HostedStore:
    """What the shared scenario needs to run on the provisioned bucket."""
    bucket: str
    runner_env: dict
    observer_env: dict
    provisioner: dict

    @property
    def observer_secrets(self):
        return {self.observer_env[field] for field in SESSION_FIELDS}

    @staticmethod
    def assert_only_provisioned(inventory, workspace):
        """Unlike the current-object preflight, this also covers old versions and deletes."""
        expected = {("Versions", f"{workspace}state/orchestration/{name}", True) for name in FLOW_MARKERS}
        observed = [(kind, key, latest) for kind, key, _, latest, _ in inventory]
        assert len(observed) == len(expected) and set(observed) == expected, observed


def assert_refused(aws, env, code, operation, *options):
    result = subprocess.run(
        [aws, "--region", env["AWS_REGION"], "--no-cli-pager", "s3api", operation,
         "--bucket", BUCKET, "--expected-bucket-owner", pilot.OWNER, *options],
        env=env, capture_output=True, text=True, timeout=CLI_LIMIT, check=False,
    )
    detail = pilot.redact(result.stderr, env).strip()
    assert result.returncode and f"({code})" in detail, (
        f"{operation} {' '.join(options)} was not refused with {code}: {detail or 'it succeeded'}")


def preflight(aws, runner, observer, prefix, root, rehearsal):
    """Check the scope and both sessions. Only the rehearsal attempts a write that could land."""
    Inventory(aws, observer, time.monotonic() + 3 * CLI_LIMIT).verify_provisioned(prefix, root)
    # The reservation exists, so If-None-Match keeps this harmless even for a writable session.
    reservation = f"{prefix}/tenant=proof/workspace=wake/state/orchestration/bootstrap-reservation.v1"
    assert_refused(aws, observer, "AccessDenied", "put-object", "--key", reservation, "--if-none-match", "*")
    # Only the observer policy grants this read, so it also catches an observer used as runner.
    assert_refused(aws, runner, "AccessDenied", "get-bucket-versioning")
    if not rehearsal:
        # MinIO lets s3:ListBucket list versions too. S3 needs s3:ListBucketVersions for that.
        assert_refused(aws, runner, "AccessDenied", "list-object-versions", "--no-paginate",
                       "--prefix", prefix + "/", "--max-keys", "1")
    for env in (runner, observer):
        assert_refused(aws, env, "AccessDenied", "list-objects-v2", "--no-paginate",
                       "--prefix", str(Path(prefix).parent) + "/", "--max-keys", "1")
    # Flow must be able to tell a missing object from a forbidden one.
    assert_refused(aws, runner, "404", "head-object", "--key", prefix + "/preflight-missing-object")
    if rehearsal:
        assert_refused(aws, runner, "AccessDenied", "put-object", "--key", prefix + "-sibling/object")
    terminal.receipt("hosted-preflight", scope=prefix + "/", observerWriteDenied=True,
                     runnerVersioningReadDenied=True, parentListingDenied=True,
                     runnerVersionListing="not checked on MinIO" if rehearsal else "denied",
                     runnerMissingObjectStatus=404)


def case(args):
    """Run in the supervised process group. Its output still needs redaction."""
    def expire(signum, _frame):
        raise SystemExit(f"stopped by {signal.Signals(signum).name}")

    signal.signal(signal.SIGTERM, expire)
    # A second bound, in case the supervisor itself is killed.
    signal.signal(signal.SIGALRM, expire)
    signal.alarm(SECONDS + STOP_SECONDS)
    runner, observer = sessions(json.load(sys.stdin), datetime.now(timezone.utc), args.rehearsal_endpoint)
    build = verify_bundle(args.bundle, args.build_sha256)
    prefix = evidence_root(args.run)
    aws = shutil.which("aws")
    assert aws, "AWS CLI is required"
    preflight(aws, runner, observer, prefix, args.output, args.rehearsal_endpoint)
    provisioner = {"kind": "external-operator", "command": "arco_flow_compactor provision-workspace",
                   "expectedSha256": build["binaries"]["arco_flow_compactor"]}
    terminal.keyed_terminal_replay_survives_packaged_api_restart(
        args.bundle / "arco-api", build["binaries"]["arco-api"], None, args.output, prefix,
        accepted_wake=True, deliver_wake=True,
        hosted=HostedStore(BUCKET, runner, observer, provisioner))


def group_alive(group):
    try:
        os.killpg(group, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # macOS reports an exiting group this way.
        return True
    return True


def supervise(command, document, seconds, stop_seconds=STOP_SECONDS):
    """Run a command in its own process group and leave none of that group running."""
    process = subprocess.Popen(
        command, env={"PATH": os.environ["PATH"]}, start_new_session=True,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    output, timed_out = b"", False
    try:
        try:
            output, _ = process.communicate(document, timeout=seconds)
        except subprocess.TimeoutExpired:
            timed_out = True
            process.terminate()
            try:
                output, _ = process.communicate(timeout=stop_seconds)
            except subprocess.TimeoutExpired as expired:
                output = expired.output or b""
    finally:
        # The leader unwinds its own children. Anything still in the group is a leftover.
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=stop_seconds)
            except subprocess.TimeoutExpired:
                pass
        leftovers = group_alive(process.pid)
        if leftovers:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
        process.wait()
        limit = time.monotonic() + 5
        while group_alive(process.pid) and time.monotonic() < limit:
            time.sleep(0.05)
        assert not group_alive(process.pid), "a proof process survived SIGKILL"
        process.stdout.close()
    return output, process.returncode, timed_out, leftovers


def seal(root, secrets):
    """Drop the generated bearers, redact logs, and name any other file that holds a secret."""
    config = root / "pilot.json"
    if config.is_file():
        host = pilot.read(config)["host"]
        secrets = {*secrets, host["controlToken"], *host["sessions"].values()}
        config.unlink()
    leaks = []
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        content = path.read_bytes()
        clean = scrub(content, secrets)
        if clean == content:
            continue
        if path.suffix == ".log":
            path.write_bytes(clean)
        else:
            leaks.append(str(path.relative_to(root)))
    return leaks


def scrub(content, secrets):
    for secret in secrets:
        content = content.replace(secret.encode(), b"[redacted]")
    return content


def run(args):
    if not sys.platform.startswith("linux"):
        raise ValueError("the packaged proof requires Linux")
    ambient = sorted(name for name in os.environ if name.upper().startswith("AWS_"))
    if ambient:
        raise ValueError(f"unset the ambient AWS settings first: {', '.join(ambient)}")
    if not re.fullmatch(RUN_ID, args.run):
        raise ValueError("run ID must have the form YYYYMMDDtHHMMSSz-1234abcd")
    if args.rehearsal_endpoint and not re.fullmatch(r"http://127\.0\.0\.1:[0-9]+", args.rehearsal_endpoint):
        raise ValueError("a rehearsal runs only on loopback")
    data = sys.stdin.buffer.read(65_537)
    if len(data) > 65_536:
        raise ValueError("the session document exceeds its size limit")
    try:
        document = json.loads(data)
    except ValueError:
        raise ValueError("invalid session document") from None
    environments = sessions(document, datetime.now(timezone.utc), args.rehearsal_endpoint)
    secrets = {env[field] for env in environments for field in SESSION_FIELDS}
    bundle = args.bundle.resolve(strict=True)
    build = verify_bundle(bundle, args.build_sha256)
    root = args.output.resolve()
    root.mkdir(mode=0o700)
    record = {
        "passed": False, "mode": "rehearsal" if args.rehearsal_endpoint else "hosted",
        "run": args.run, "scope": evidence_root(args.run) + "/", "build": build,
        "buildSha256": args.build_sha256, "startedAt": pilot.utc(), "secondsLimit": SECONDS,
        "sessionExpirations": {role: document[role].get("Credentials", document[role])["Expiration"]
                               for role in ("runner", "observer")},
        "harnessSha256": {Path(module).name: pilot.sha256(Path(module)) for module in (
            __file__, terminal.__file__, pilot.__file__, sys.modules["qualify_hosted_s3"].__file__,
            terminal.DRIVER)},
    }
    command = [sys.executable, "-B", str(Path(__file__).resolve()), "case", str(bundle), str(root),
               "--run", args.run, "--build-sha256", args.build_sha256]
    if args.rehearsal_endpoint:
        command += ["--rehearsal-endpoint", args.rehearsal_endpoint]
    try:
        output, code, timed_out, leftovers = supervise(command, data, SECONDS)
        text = scrub(output, secrets).decode(errors="replace")
        (root / "proof.log").write_text(text)
        record.update(exit=code, timedOut=timed_out, leftoverProcesses=leftovers)
        record["passed"] = (code == 0 and not timed_out and not leftovers
                            and any(line.startswith(PASSED) for line in text.splitlines()))
    finally:
        record["leaks"] = seal(root, secrets)
        record["passed"] = record["passed"] and not record["leaks"]
        record["finishedAt"] = pilot.utc()
        pilot.save(root / "receipt.json", record)
    print(root / "receipt.json")
    return 0 if record["passed"] else 1


def main():
    if sys.flags.optimize:
        raise SystemExit("the proof requires assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    actions = parser.add_subparsers(dest="action", required=True)
    policies = actions.add_parser("policies", help="print the runner and observer session policies")
    policies.add_argument("--run", required=True)
    for name in ("run", "case"):
        action = actions.add_parser(name, help="run the proof" if name == "run" else "internal")
        action.add_argument("bundle", type=Path, help="directory with build.json and both executables")
        action.add_argument("output", type=Path, help="new evidence directory")
        action.add_argument("--run", required=True, help="operator-allocated run ID")
        action.add_argument("--build-sha256", required=True, help="recorded digest of build.json")
        action.add_argument("--rehearsal-endpoint", help="loopback MinIO origin")
    args = parser.parse_args()
    if args.action == "case":
        # Failures keep their traceback for proof.log.
        case(args)
        return 0

    def interrupted(signum, _frame):
        raise SystemExit(f"stopped by {signal.Signals(signum).name}")

    try:
        if args.action == "policies":
            if not re.fullmatch(RUN_ID, args.run):
                raise ValueError("run ID must have the form YYYYMMDDtHHMMSSz-1234abcd")
            print(json.dumps({"bucket": BUCKET, "prefix": evidence_root(args.run),
                              **session_policies(evidence_root(args.run))}, indent=2))
            return 0
        for signum in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(signum, interrupted)
        return run(args)
    except (KeyError, TypeError, ValueError, OSError) as error:
        raise SystemExit(f"refused: {error}") from None


if __name__ == "__main__":
    raise SystemExit(main())
