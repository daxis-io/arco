"""Separately admitted S3 transport qualification through a pinned private helper.

The root-owned policy binds the reviewed source and tree, test actor digest,
operator zipapp digest, and owner/region/bucket/namespace. The independently
reviewed zipapp must package every local code dependency and run the approved
private #689 preflight using its read-only operator/CLI contract. The launcher
passes a scope JSON document on stdin. The `admit` operation returns that scope,
a fresh prefix, TLS and admission records, empty owner version inventory, the
short-lived expiry, and the actor session. The `inventory` operation takes the
scope and exact prefix and returns the scope, separate-owner assertion, and
complete version history. The operator never executes the actor.
"""

import argparse
from datetime import UTC, datetime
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
from zipfile import ZipFile

from catalog_recovery_s3_evidence import (
    HEAD, TRANSPORT_CASES, fault_observations, load, require, sanitize, sha256,
    trace, verify_fault_cases,
)

TEST = "routes::control_store::recovery_operator_tests::http::tests::process_restart::recovery_transport_staging"
TRUST = Path("/etc/arco/catalog-recovery-transport.json")
CREDENTIALS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
PROOF = {"passed": True, "version_history_empty": True, "versioning_enabled": True,
         "separate_inventory_identity": True, "actor_probe_codes": {
             "head-object": "404", "get-object": "NoSuchKey", "list-objects-v2-sibling": "AccessDenied",
             "head-object-sibling": "403", "list-object-versions": "AccessDenied",
         }}
SYSTEM_ENV = {"PATH": os.defpath}


def save(path, data):
    with path.open("x") as out:
        os.fchmod(out.fileno(), 0o600)
        json.dump(data, out)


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
    for key, length in (("source_sha", 40), ("source_tree", 40), ("binary_sha256", 64), ("helper_sha256", 64)):
        require(re.fullmatch(rf"[0-9a-f]{{{length}}}", policy[key]), "malformed independent identity")
    require(re.fullmatch(r"[0-9]{12}", policy["owner"])
            and re.fullmatch(r"[a-z]{2}(?:-[a-z]+)+-[0-9]+", policy["region"])
            and re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", policy["bucket"])
            and re.fullmatch(r"(?:[a-z0-9-]+/)+", policy["namespace"]), "invalid approved scope")
    return policy


def checkout(policy):
    def git(*args):
        return subprocess.check_output(["git", "--no-optional-locks", "-c", "core.fsmonitor=false", *args],
                                       env=SYSTEM_ENV, text=True, stderr=subprocess.DEVNULL).strip()
    require(git("rev-parse", "HEAD", "HEAD^{tree}").splitlines() == [policy["source_sha"], policy["source_tree"]],
            "checkout differs from independently reviewed source and tree")
    require(not git("status", "--porcelain", "--untracked-files=all", "--ignore-submodules=none")
            and all(row.startswith("H ") for row in git("ls-files", "-v").splitlines()),
            "checkout is dirty or masks tracked files")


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


def inventory_at(inventory, prefix):
    require(inventory["Prefix"] == prefix and inventory["IsTruncated"] is False
            and not inventory.get("NextKeyMarker") and not inventory.get("NextVersionIdMarker"),
            "incomplete or mismatched inventory")
    versions = inventory.get("Versions", [])
    require(isinstance(versions, list) and inventory.get("DeleteMarkers", []) == []
            and all(row["Key"].startswith(prefix) for row in versions), "inventory outside admitted version history")
    return versions


def admit(policy, response):
    scope = {key: policy[key] for key in ("owner", "bucket", "region", "namespace")}
    require(response["scope"] == scope, "operator target differs from independent policy")
    prefix = response["prefix"]
    require(re.fullmatch(re.escape(scope["namespace"]) + r"moraine-one-put-recovery-[0-9a-f]{32}", prefix),
            "run prefix outside approved namespace")
    host = f"s3.{scope['region']}.amazonaws.com"
    require(response["admission"] == PROOF and response["tls"]["host"] == host
            and response["tls"]["version"] in ("TLSv1.2", "TLSv1.3"), "staging admission prerequisites failed")
    require(not inventory_at(response["inventory"], prefix + "/"), "occupied version history")
    expiry = response["expires"]
    require(type(expiry) is int and expiry - datetime.now(UTC).timestamp() > 420, "scoped session lifetime too short")
    session = response["session"]
    require(set(session) == set(CREDENTIALS) and all(isinstance(value, str) and value and "\0" not in value
                                                      for value in session.values()), "invalid scoped STS session")
    return scope | {"prefix": prefix, "expires": expiry}, host, session


def actor_status(actor, env, timeout=360):
    watched = {signal.SIGINT, signal.SIGTERM, signal.SIGHUP}
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, watched)
    child = None
    try:
        child = subprocess.Popen([actor, "--ignored", "--exact", TEST], env=env, start_new_session=True,
                                 stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)
        return child.wait(timeout=timeout), child.pid
    except BaseException:
        if child is not None:
            signal.pthread_sigmask(signal.SIG_BLOCK, watched)
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            finally:
                child.wait()
        raise
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)


def sdk_pairs(path):
    rows = trace(path)
    require(rows and len(rows) % 2 == 0, "missing or incomplete SDK exchange")
    pairs = list(zip(rows[::2], rows[1::2], strict=True))
    for request, response in pairs:
        require(set(request) == {"send", "object", "if_match", "if_none_match_star"}
                and set(response) == {"method", "retry", "status"}
                and request["send"] == response["method"] and request["send"] in ("GET", "HEAD", "PUT")
                and isinstance(request["object"], str) and request["object"]
                and type(request["if_match"]) is bool and type(request["if_none_match_star"]) is bool
                and (response["status"] is None or type(response["status"]) is int and 100 <= response["status"] <= 599)
                and type(response["retry"]) is int and response["retry"] == 0,
                "unexpected SDK method or retry")
    return pairs


def verify_staged(root, evidence, prefix, versions, parent_pid):
    parents = set()
    for case in TRANSPORT_CASES:
        directory = root / case
        scoped = f"{prefix}/{case}/"
        rows = [row for row in versions if row["Key"].startswith(scoped)]
        save(evidence / f"{case}.versions.json", {"Prefix": scoped, "IsTruncated": False, "Versions": rows})
        seed_keys = load(directory / "seed.keys.json")
        seed = sdk_pairs(directory / "seed.http.jsonl")
        require(isinstance(seed_keys, list) and len(seed_keys) == len(set(seed_keys)) <= 64
                and HEAD in seed_keys and len(seed) == len(seed_keys), "incomplete seed budget")
        require({request["object"] for request, _ in seed} == {f"{case}/{key}" for key in seed_keys}
                and all(request["send"] == "PUT" and request["if_match"] is False
                        and request["if_none_match_star"] is True and response["status"] == 200
                        for request, response in seed), "seed must have one accepted create per planned key")
        initial = load(directory / f"{case}.verified.json")
        require(sha256(directory / "proposed-head") == initial["proposed_head_sha256"],
                "proposed bytes differ from the selected transport request")
        expected_keys = set(seed_keys) | {initial["claim_key"], initial["attempt_key"]}
        require(len(expected_keys) == len(seed_keys) + 2 and {row["Key"][len(scoped):] for row in rows} == expected_keys
                and len(rows) == len(expected_keys) + (case == "transport-applied"), "inventory differs from bounded write plan")
        for phase in (case, "reconcile", "reconcile-replay"):
            pairs = sdk_pairs(directory / f"{phase}.http.jsonl")
            receipt = load(directory / f"{phase}.exit.json")
            events = trace(directory / f"{phase}.jsonl")
            require(set(receipt) == {"pid", "parent_pid", "phase", "os_exit"}
                    and all(type(receipt[key]) is int and receipt[key] > 0 for key in ("pid", "parent_pid"))
                    and type(receipt["os_exit"]) is int and receipt["os_exit"] == 0
                    and receipt["phase"] == phase and events
                    and events[0] == {"pid": receipt["pid"], "phase": phase}, "invalid actor exit or trace identity")
            parents.add(receipt["parent_pid"])
            puts = [(request, response) for request, response in pairs if request["send"] == "PUT"]
            expected = [(initial["claim_key"], False, True, 200), (initial["attempt_key"], False, True, 200),
                        (HEAD, True, False, None)] if phase == case else []
            require([(request["object"], request["if_match"], request["if_none_match_star"], response["status"])
                     for request, response in puts] == expected, "staged phase PUT budget differs")
            readback = load(directory / f"{phase}.verified.json")
            require(readback["outcome_version"] is None and readback["witness_version"] is None,
                    "witness or outcome present")
        load(directory / "transport.receipt.json")
    require(parents == {parent_pid}, "actor exits must share the launched parent")
    observations = fault_observations(root, evidence, prefix, TRANSPORT_CASES)
    pids = set()
    verify_fault_cases(observations, pids)
    require(len(pids) == 6 and not parents & pids, "all six independent staged children must retire")
    return {case: sanitize(value) for case, value in observations.items()}


def run(args, evidence, policy, *, provider="AWS S3", timeout=360):
    checkout(policy)
    scratch = evidence / "scratch"
    scratch.mkdir(mode=0o700)
    helper, actor = scratch / "operator.pyz", scratch / "recovery-actor"
    verified_copy(args.private_helper, helper, policy["helper_sha256"], 0o400)
    with ZipFile(helper) as bundle:
        require(bundle.namelist().count("__main__.py") == 1, "reviewed helper must be a single Python zipapp")
    verified_copy(args.actor, actor, policy["binary_sha256"], 0o500)
    scope = {key: policy[key] for key in ("owner", "bucket", "region", "namespace")}
    checkout(policy)
    require(sha256(helper) == policy["helper_sha256"], "verified operator changed before admission")
    response = operator(helper, "admit", scope)
    launch, host, session = admit(policy, response)
    directory, traces = evidence / "admission", evidence / "actor-traces"
    directory.mkdir(mode=0o700)
    traces.mkdir(mode=0o700)
    launch_file = directory / "transport-launch.json"
    save(launch_file, launch | {"trace": str(traces)})
    save(directory / "admission.json", PROOF)
    save(directory / "regional-tls.json", {key: response["tls"][key] for key in ("host", "version")})
    scoped_prefix = launch["prefix"] + "/"
    save(directory / "versions-before-launch.json", {"Prefix": scoped_prefix, "IsTruncated": False})
    env = session | {"AWS_ENDPOINT": f"https://{host}", "AWS_REGION": launch["region"],
                     "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false", "AWS_EC2_METADATA_DISABLED": "true",
                     "ARCO_RECOVERY_S3_HOST": host, "ARCO_RECOVERY_S3_BUCKET": launch["bucket"],
                     "ARCO_RECOVERY_S3_PREFIX": launch["prefix"], "ARCO_RECOVERY_PROCESS_TRACE_DIR": str(traces),
                     "ARCO_RECOVERY_TRANSPORT_ADMISSION": str(launch_file)}
    checkout(policy)
    require(sha256(actor) == policy["binary_sha256"], "verified actor changed before spawn")
    try:
        status, parent_pid = actor_status(actor, env, timeout)
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        save(evidence / "actor-status.json", {"status": "interrupted"})
        raise
    save(evidence / "actor-status.json", {"status": status})
    require(sha256(helper) == policy["helper_sha256"], "verified operator changed before inventory")
    after = operator(helper, "inventory", scope | {"prefix": scoped_prefix})
    require(after["scope"] == scope and after["separate_inventory_identity"] is True,
            "inventory requires the approved separate owner identity")
    versions = inventory_at(after["inventory"], scoped_prefix)
    require(status == 0 and sha256(actor) == policy["binary_sha256"], "staged actor failed or changed")
    require(all(any(row["Key"].startswith(f"{scoped_prefix}{case}/") for case in TRANSPORT_CASES)
                for row in versions), "inventory outside the two staged controls")
    (root,) = traces.iterdir()
    require({case.name for case in root.iterdir()} == set(TRANSPORT_CASES), "unexpected staged cases")
    summary = verify_staged(root, evidence, launch["prefix"], versions, parent_pid)
    identity = {key: policy[key] for key in ("source_sha", "source_tree", "binary_sha256", "helper_sha256")}
    save(evidence / "transport-summary.json", {"provider": provider, "transport": "https", **identity,
                                               "actors_retired": 6, "cases": summary})


def main():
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
        args.evidence.mkdir(mode=0o700)
    except OSError:
        raise SystemExit("Could not create a fresh private evidence directory") from None
    try:
        run(args, args.evidence, trusted_policy(TRUST))
    except (Exception, SystemExit, KeyboardInterrupt) as error:
        save(args.evidence / "launcher-status.json", {"error_type": type(error).__name__})
        raise SystemExit("Staging stopped. First-run evidence retained privately.") from None
    print("Two staged transport controls verified. Evidence retained privately.")


if __name__ == "__main__":
    main()
