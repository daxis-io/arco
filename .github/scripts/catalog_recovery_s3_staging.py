"""Run only the transport controls via the existing private staging supply."""

import argparse
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import runpy
import signal
import subprocess
import sys

from catalog_recovery_s3_evidence import (
    TRANSPORT_CASES, fault_observations, require, sanitize, sha256, verify_fault_cases,
)

TEST = "routes::control_store::recovery_operator_tests::http::tests::process_restart::recovery_transport_staging"
CREDENTIALS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")


def run(args, evidence):
    # Load the independently reviewed private #689 verifier and Admission without
    # duplicating authority, IAM policy, inventory, or AWS CLI logic here.
    sys.path.insert(0, str(args.private_runner.parent))
    private = runpy.run_path(str(args.private_runner))
    verify_build = private["verify_build"]
    admission = private["Admission"]
    source, tree = subprocess.check_output(["git", "rev-parse", "HEAD", "HEAD^{tree}"], text=True).splitlines()
    require(source == args.reviewed_head, "checkout differs from independently reviewed head")
    original = admission.__init__.__globals__
    original["ROOT"] = args.private_runner.parent.parent
    original["HISTORY"] = (original["ROOT"].parents[1] / original["HISTORY"]).resolve()
    verify_build.__globals__.update(ROOT=args.artifact.parent.parent, HEAD=source, TREE=tree, TEST=TEST)
    actor, manifest = verify_build(args.artifact)

    admitted = admission(evidence / "admission")
    admitted.admit()
    save = private["save"]
    save(evidence / "build-receipt.json", manifest)
    traces = evidence / "actor-traces"
    traces.mkdir(mode=0o700)
    launch = admitted.directory / "transport-launch.json"
    session = {key: admitted.actor_env[key] for key in CREDENTIALS}
    require((admitted.expiry - datetime.now(UTC)).total_seconds() > 420, "scoped STS lifetime too short")
    scoped_prefix = admitted.prefix + "/"
    inventory = admitted.inventory(scoped_prefix, "versions-before-launch.json", limit=1)
    require(not inventory.get("Versions") and not inventory.get("DeleteMarkers"), "occupied version history")
    save(launch, {"owner": admitted.account, "region": admitted.region, "bucket": admitted.bucket,
                  "namespace": admitted.outputs["ProbePrefix"], "prefix": admitted.prefix,
                  "trace": str(traces), "expires": int(admitted.expiry.timestamp()),
                  "session_sha256": hashlib.sha256("\0".join(session.values()).encode()).hexdigest()})
    env = {**session, "AWS_ENDPOINT": admitted.endpoint, "AWS_REGION": admitted.region,
           "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false", "AWS_EC2_METADATA_DISABLED": "true",
           "ARCO_RECOVERY_S3_HOST": admitted.host, "ARCO_RECOVERY_S3_BUCKET": admitted.bucket,
           "ARCO_RECOVERY_S3_PREFIX": admitted.prefix, "ARCO_RECOVERY_PROCESS_TRACE_DIR": str(traces),
           "ARCO_RECOVERY_TRANSPORT_ADMISSION": str(launch)}
    with (evidence / "actor.log").open("xb") as log:
        with subprocess.Popen([actor, "--ignored", "--exact", TEST], env=env, stdout=log,
                              stderr=subprocess.STDOUT, start_new_session=True) as child:
            try:
                status = child.wait(timeout=360)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                child.wait()
                status = "timeout"
    save(evidence / "actor-status.json", {"status": status})
    inventory = admitted.inventory(scoped_prefix, "versions-after.json")
    require(sha256(actor) == manifest["binary_sha256"], "actor changed during staging")
    require(status == 0, "staged actor failed")
    (root,) = traces.iterdir()
    require({case.name for case in root.iterdir()} == set(TRANSPORT_CASES), "unexpected staged cases")
    versions = inventory["Versions"]
    require(not inventory.get("DeleteMarkers") and all(
        any(row["Key"].startswith(f"{scoped_prefix}{case}/") for case in TRANSPORT_CASES)
        for row in versions
    ), "inventory outside the two staged controls")
    for case in TRANSPORT_CASES:
        prefix = f"{scoped_prefix}{case}/"
        save(evidence / f"{case}.versions.json", {"Prefix": prefix, "IsTruncated": False,
             "Versions": [row for row in versions if row["Key"].startswith(prefix)]})
    observations = fault_observations(root, evidence, admitted.prefix, TRANSPORT_CASES)
    pids = set()
    verify_fault_cases(observations, pids)
    require(len(pids) == 6, "all staged children must retire")
    save(evidence / "transport-summary.json", {"provider": "AWS S3", "transport": "https",
         "source_sha": source, "source_tree": tree, "binary_sha256": manifest["binary_sha256"],
         "cases": {case: sanitize(value) for case, value in observations.items()}})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", required=True, action="store_true")
    parser.add_argument("--reviewed-head", required=True)
    for option in ("private-runner", "artifact", "evidence"):
        parser.add_argument(f"--{option}", required=True, type=lambda value: Path(value).resolve())
    args = parser.parse_args()
    os.umask(0o077)
    try:
        args.evidence.mkdir(mode=0o700)
    except OSError:
        raise SystemExit("Could not create a fresh private evidence directory") from None
    with (args.evidence / "launcher.log").open("x") as log:
        try:
            with redirect_stdout(log), redirect_stderr(log):
                run(args, args.evidence)
        except (Exception, SystemExit) as error:
            # Per-phase raw evidence stays private. Never emit exception payloads.
            log.write(json.dumps({"error_type": type(error).__name__}) + "\n")
            raise SystemExit("Staging stopped. First-run evidence retained privately.") from None
    print("Two staged transport controls verified. Evidence retained privately.")


if __name__ == "__main__":
    main()
