#!/usr/bin/env python3
"""Run three matched Arco rename arms on an explicit, isolated staging S3 prefix."""

import argparse
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from time import monotonic
import json
import os
from pathlib import Path
import re
import subprocess
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts/tests"))
from moraine_one_put_staging import ROOT, Staging, capture, digest, save  # noqa: E402

ARMS = ("stock", "repin", "continuation")
PREFIX = r"conformance/s3/moraine-one-put-arco-indexed-renames-[a-z0-9-]{1,64}"
RUN_TIMEOUT = 180
VERIFY_TIMEOUT = 720
INDEXED_HEAD = "/experiments/indexed-journal-v3/head.json"
STOCK_HEAD = "/control/v1/domains/catalog/head/current.json"
MARKER = "/manifests/format-capability-marker.json"
MINIMUM_CAPS = {
    "campaign_attempts": 26_793,
    "campaign_submitted_bytes": 9_600_456,
    "process_attempts": 5_562,
    "process_submitted_bytes": 1_107_754,
}
ACTOR_ERRORS = {
    "request_outside_scope", "rename_setup_failed", "rename_fixture_failed",
    "attempt_limit", "submitted_payload_limit", "incomplete_http_observations",
    "release_actor_required", "unexpected_delete_marker",
}


class QualificationFailure(ValueError):
    """A failure with a static, safe-to-record diagnostic."""


def require(condition, reason):
    if not condition:
        raise QualificationFailure(reason)


def validate_caps(caps):
    for name, minimum in MINIMUM_CAPS.items():
        require(minimum <= caps[name] < 2**64, f"{name} must be {minimum} through {2**64 - 1}")


def diagnostic(error):
    if type(error) in (QualificationFailure, ValueError, RuntimeError):
        return str(error)
    return type(error).__name__


@dataclass
class Budget:
    attempts: int
    submitted_bytes: int
    process_attempts: int
    process_submitted_bytes: int

    def limits(self, verify):
        attempts = min(self.attempts, self.process_attempts)
        submitted = 0 if verify else min(self.submitted_bytes, self.process_submitted_bytes)
        require(attempts > 0 and (verify or submitted > 0), "campaign budget exhausted")
        return attempts, submitted

    def charge(self, measurement, *, limits):
        attempts = measurement["attempt_end"]
        submitted = measurement["object_bytes_submitted"]
        require(0 <= attempts <= limits[0] and 0 <= submitted <= limits[1],
                "child reported work outside its reserved budget")
        self.attempts -= attempts
        self.submitted_bytes -= submitted



def make_target(base_target, evidence, prefix):
    source = json.loads(base_target.read_text())
    target = {key: source[key] for key in ("profile", "region", "role_arn", "bucket")}
    if "client_env" in source:
        target["client_env"] = source["client_env"]
    inputs = evidence / "target-input"
    inputs.mkdir()
    target.update(prefix=prefix, session_policy="session-policy.json")
    save(inputs / "target.json", target)
    bucket = f"arn:aws:s3:::{target['bucket']}"
    scope = prefix + "/*"
    save(inputs / "session-policy.json", {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetBucketLocation"], "Resource": bucket},
            {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": bucket,
             "Condition": {"StringLike": {"s3:prefix": scope}}},
            {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"],
             "Resource": f"{bucket}/{scope}"},
        ],
    })
    return Staging(inputs / "target.json", evidence)


def invoke(target, actor, sha, trial, mode, arm, count, budget, *args):
    verify = mode == "rename-verify"
    timeout = VERIFY_TIMEOUT if verify else RUN_TIMEOUT
    attempts, submitted = budget.limits(verify)
    remaining = target.expires - datetime.now(UTC).timestamp()
    target.renew(force=verify or remaining < timeout + 90)
    require(target.expires - datetime.now(UTC).timestamp() >= timeout + 60,
            "scoped AWS session expires too close to the actor deadline")
    region = target.target["region"]
    env = {
        **target.env, "AWS_REGION": region, "AWS_ENDPOINT": f"https://s3.{region}.amazonaws.com",
        "ARCO_Q_BUCKET": target.bucket, "ARCO_Q_PREFIX": f"{target.prefix}/{trial.name}",
        "ARCO_Q_MAX_ATTEMPTS": str(attempts), "ARCO_Q_MAX_SUBMITTED_BYTES": str(submitted),
    }
    path = trial / f"{mode}.json"
    started = monotonic()
    observation = {"trial": trial.name, "mode": mode, "session": target.generation,
                   "timeout_s": timeout, "attempt_limit": attempts, "submitted_limit": submitted}
    try:
        with path.open("x") as output:
            observed = subprocess.run(
                [str(actor), mode, arm, str(count), *args], cwd=trial, env=env,
                stdout=output, stderr=subprocess.PIPE, check=False, timeout=timeout,
            )
        observation.update(exit_status=observed.returncode, stderr_bytes=len(observed.stderr))
        result = json.loads(path.read_text())
        require(result["source_sha"] == sha and result["mode"] == mode, "stage actor identity drift")
        wire = result["wire"]
        measurement = wire["measurement"]
        budget.charge(measurement, limits=(attempts, submitted))
        observation.update(observed=measurement, retries=wire["retries"])
        error = wire.get("error")
        if isinstance(error, str) and error in ACTOR_ERRORS:
            observation["actor_status"] = error
        if wire["requests"]:
            last = wire["requests"][-1]
            observation["last_dispatched_request"] = {"method": last["method"], "path": last["path"]}
        require(observed.returncode == 0 and wire["complete"], "incomplete staging HTTP trace")
        require(verify or wire["retries"] == 0, "retry in timed actor")
        return wire
    except subprocess.TimeoutExpired:
        observation.update(status="timeout", work="unknown")
        raise QualificationFailure("actor deadline exceeded") from None
    finally:
        observation["elapsed_s"] = monotonic() - started
        handling_error = sys.exc_info()[0] is not None
        try:
            save(trial / f"{mode}-process.json", observation)
        except OSError:
            if not handling_error:
                raise


def phases(wire, arm, count):
    grouped = {}
    previous = {key: 0 for key in ("attempt_end", "object_bytes_submitted", "object_bytes_read")}
    rows = wire["requests"]
    marker_bytes = None
    for sample in wire["result"]["samples"]:
        phase = sample["phase"]
        end = sample["attempt_end"]
        require(previous["attempt_end"] <= end <= len(rows), "invalid HTTP trace boundary")
        requests = rows[previous["attempt_end"]:end]
        methods = dict(Counter(row["method"] for row in requests))
        writes = [row for row in requests if row["method"] == "PUT"]
        if phase == "foreground":
            head = STOCK_HEAD if arm == "stock" else INDEXED_HEAD
            require(len(writes) == (5 if arm == "stock" else 1)
                    and writes[-1]["if_match"] and writes[-1]["path"].endswith(head),
                    "foreground publication shape changed")
        if phase in ("pack", "checkpoint"):
            objects = "packs" if phase == "pack" else "checkpoints"
            require(len(writes) == 2 and writes[0]["if_none_match"] and writes[1]["if_match"]
                    and f"/experiments/indexed-journal-v3/{objects}/" in writes[0]["path"]
                    and writes[1]["path"].endswith(INDEXED_HEAD), "maintenance publication shape changed")
        delta = {key: sample[key] - previous[key] for key in previous}
        require(min(delta.values()) >= 0, "counter regressed")
        if phase == "warm-up":
            require(marker_bytes is None and len(requests) == 1
                    and requests[0]["method"] == "GET" and requests[0]["path"].endswith(MARKER)
                    and delta["object_bytes_read"] > 0 and delta["object_bytes_submitted"] == 0,
                    "invalid untimed marker read")
            marker_bytes = delta["object_bytes_read"]
        if phase == "foreground" and arm != "stock":
            work = sample["work"]["storage"]
            pins = sum(row["method"] == "GET" and row["path"].endswith(INDEXED_HEAD) for row in requests)
            marker_reads = sum(row["method"] == "GET" and row["path"].endswith(MARKER) for row in requests)
            require(work["put_attempts"] == 1 and pins == work["head_reads"],
                    "indexed engine and transport counters disagree")
            require(marker_bytes is not None, "missing untimed read warm-up")
            require(delta["object_bytes_submitted"] == work["put_bytes"], "indexed PUT byte mismatch")
            require(delta["object_bytes_read"] == work["bytes_read"] + marker_reads * marker_bytes,
                    "indexed read byte mismatch")
        if phase in ("pack", "checkpoint"):
            work = sample["work"]
            require(delta["object_bytes_submitted"] == work["put_bytes"]
                    and delta["object_bytes_read"] == work["bytes_read"],
                    "indexed maintenance byte mismatch")
        grouped.setdefault(phase, []).append({
            **sample, "http": methods,
            "payload_bytes_submitted": delta["object_bytes_submitted"],
            "payload_bytes_read": delta["object_bytes_read"],
        })
        previous = {key: sample[key] for key in previous}
    tail = rows[previous["attempt_end"]:]
    require(all(row["method"] in ("GET", "HEAD") for row in tail),
            "write outside timed publication phases")
    require(marker_bytes is not None, "missing untimed read warm-up")
    foreground = grouped.get("foreground", [])
    require(len(foreground) == count, "missing foreground acknowledgments")
    if arm != "stock":
        expected_pins = [1] * count if arm == "repin" else [1] + [0] * (count - 1)
        require([sample["work"]["storage"]["head_reads"] for sample in foreground] == expected_pins,
                "indexed continuation behavior changed")
        require(arm != "continuation" or all(sample["work"]["offered_successor"]
                                              for sample in foreground[1:]),
                "missing indexed successor")
        require(len(grouped.get("pack", [])) == count // 3
                and len(grouped.get("checkpoint", [])) == 1,
                "indexed maintenance schedule changed")
    final = wire["measurement"]
    trailing = {key: final[key] - previous[key] for key in previous}
    require(trailing["attempt_end"] == len(tail) and trailing["object_bytes_submitted"] == 0
            and trailing["object_bytes_read"] >= 0, "invalid trailing counters")
    return grouped, {"http": dict(Counter(row["method"] for row in tail)),
                     "attempts": trailing["attempt_end"],
                     "payload_bytes_read": trailing["object_bytes_read"],
                     "payload_bytes_submitted": trailing["object_bytes_submitted"]}


def run_trial(target, actor, sha, evidence, count, repeat, arm, budget, reference=None):
    trial = evidence / f"n{count:02}-r{repeat + 1}-{arm}"
    trial.mkdir()
    mode = "rename-run"
    try:
        measured = invoke(target, actor, sha, trial, mode, arm, count, budget)
        acks = measured["result"]["acks"]
        responses = [ack["response"] for ack in acks]
        require(len(responses) == count, "missing rename responses")
        require(reference is None or responses == reference, "staging responses differ between arms")
        grouped, trailing_reads = phases(measured, arm, count)
        ack_file = trial / "acks.json"
        save(ack_file, acks)
        mode = "rename-verify"
        verified = invoke(target, actor, sha, trial, mode, arm, count, budget, ack_file)
        require(verified["result"]["verified"] == count
                and all(row["method"] in ("GET", "HEAD") for row in verified["requests"]),
                "fresh-process replay did not remain read-only")
        save(trial / "result.json", {
            "arm": arm, "count": count, "repeat": repeat + 1, "phases": grouped,
            "trailing_reads": trailing_reads,
            "verification": {**verified["measurement"], "retries": verified["retries"]},
        })
        return responses
    except Exception as error:
        process_path = trial / f"{mode}-process.json"
        try:
            process = json.loads(process_path.read_text())
        except (OSError, ValueError):
            process = {}
        if not isinstance(process, dict):
            process = {}
        reason = diagnostic(error)
        try:
            save(trial / "failed.json", {
                **process, "trial": trial.name, "mode": mode, "reason": reason,
            })
        except OSError:
            pass
        raise QualificationFailure(f"{trial.name} {mode}: {reason}") from None


def run(target, actor, sha, evidence, budget):
    # Time the largest stock verification before spending on the rest of the matrix.
    pilot = run_trial(target, actor, sha, evidence, 12, 0, "stock", budget)
    for count in (12, 6):
        for repeat in range(len(ARMS)):
            reference = None
            for arm in ARMS[repeat:] + ARMS[:repeat]:
                if (count, repeat, arm) == (12, 0, "stock"):
                    reference = pilot
                else:
                    responses = run_trial(target, actor, sha, evidence, count, repeat, arm,
                                          budget, reference)
                    if reference is None:
                        reference = responses


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--actor", required=True, type=Path)
    parser.add_argument("--actor-sha256", required=True)
    parser.add_argument("--base-target", required=True, type=Path)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--campaign-attempts", required=True, type=int)
    parser.add_argument("--campaign-submitted-bytes", required=True, type=int)
    parser.add_argument("--process-attempts", required=True, type=int)
    parser.add_argument("--process-submitted-bytes", required=True, type=int)
    args = parser.parse_args()
    caps = {name: getattr(args, name) for name in (
        "campaign_attempts", "campaign_submitted_bytes", "process_attempts", "process_submitted_bytes"
    )}
    validate_caps(caps)
    budget = Budget(args.campaign_attempts, args.campaign_submitted_bytes,
                    args.process_attempts, args.process_submitted_bytes)
    actor = args.actor.resolve(strict=True)
    require(re.fullmatch(PREFIX, args.prefix), "expected a reserved indexed rename prefix")
    require(digest(actor) == args.actor_sha256, "unexpected actor checksum")
    sha = capture("git", "rev-parse", "HEAD")
    require(not capture("git", "status", "--porcelain"), "staging runner checkout is dirty")
    built = json.loads(subprocess.check_output([actor, "--rename-build-id"], timeout=10))
    require(built["source_sha"] == sha, "actor source SHA differs from runner checkout")
    require(built["rename_build_profile"] == "release" and not built["debug_assertions"],
            "build the actor with ARCO_INDEXED_BUILD_PROFILE=release and Cargo --release")
    evidence = args.evidence.resolve()
    require(not evidence.is_relative_to(ROOT), "evidence must be outside the checkout")
    require(args.base_target.is_file(), "base target is missing")
    os.umask(0o077)
    evidence.mkdir()
    save(evidence / "run.json", {
        "source_sha": sha, "actor_sha256": args.actor_sha256, "prefix": args.prefix,
        "workloads": [6, 12], "arms": ARMS, "repeats": len(ARMS),
        "accounting": "HTTP attempts and adapter-submitted/returned object body bytes",
        "maintenance": "indexed packing and checkpointing only",
        "build_profile": "release", "caps": caps,
        "budget_scope": "actor traffic; STS and empty-prefix preflight are separate",
    })
    try:
        target = make_target(args.base_target, evidence, args.prefix)
        target.admit()
        run(target, actor, sha, evidence, budget)
    except (Exception, KeyboardInterrupt) as error:
        reason = "interrupted" if isinstance(error, KeyboardInterrupt) else diagnostic(error)
        try:
            save(evidence / "incomplete.json", {
                "status": "failed", "reason": reason,
                "attempts_unspent_or_unobserved": budget.attempts,
                "submitted_bytes_unspent_or_unobserved": budget.submitted_bytes,
            })
        except OSError:
            pass
        if isinstance(error, KeyboardInterrupt):
            raise
        raise SystemExit(reason) from None
    save(evidence / "complete.json", {"status": "passed", "attempts_remaining": budget.attempts,
                                     "submitted_bytes_remaining": budget.submitted_bytes})


if __name__ == "__main__":
    main()
