#!/usr/bin/env python3
"""Run the catalog-shaped bounded journal against a fresh scoped S3 prefix."""

import argparse
import hashlib
import json
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from moraine_one_put_staging import Staging, require, save

ROOT = Path(__file__).resolve().parents[2]
WORKSPACE = "catalog-journal-staging"


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def make_target(base_path, evidence, prefix):
    base = json.loads(base_path.read_text())
    target = {
        key: base[key]
        for key in ("profile", "region", "role_arn", "bucket", "client_env")
        if key in base
    }
    target.update(prefix=prefix, session_policy="session-policy.json")
    input_dir = evidence / "target-input"
    input_dir.mkdir(mode=0o700)
    input_path = input_dir / "target.json"
    save(input_path, target)

    base_arn = f"arn:aws:s3:::{target['bucket']}"
    root = f"{prefix}/*"
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": ["s3:GetBucketLocation"],
                "Resource": base_arn,
            },
            {
                "Effect": "Allow",
                "Action": ["s3:ListBucket"],
                "Resource": base_arn,
                "Condition": {"StringLike": {"s3:prefix": root}},
            },
            {
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:PutObject"],
                "Resource": f"{base_arn}/{root}",
            },
        ],
    }
    save(input_dir / "session-policy.json", policy)
    return input_path


class Run:
    def __init__(self, target, actor, evidence, endpoint=None, actor_timeout=180):
        self.target = target
        self.actor = actor
        self.evidence = evidence
        self.endpoint = endpoint
        self.actor_timeout = actor_timeout
        self.trials = []

    def call(self, label, command, *args):
        started = datetime.now(UTC).isoformat()
        env = {
            **self.target.env,
            "MORAINE_BUCKET": self.target.bucket,
            "MORAINE_PREFIX": self.target.prefix,
        }
        if self.endpoint:
            env["AWS_ENDPOINT"] = self.endpoint
        proc = subprocess.run(
            [self.actor, "staging", WORKSPACE, command, *args],
            cwd=self.evidence,
            env=env,
            capture_output=True,
            text=True,
            timeout=self.actor_timeout,
            check=False,
        )
        stdout = proc.stdout.strip()
        stderr = proc.stderr.strip()
        record = {
            "label": label,
            "command": [command, *args],
            "started": started,
            "exit": proc.returncode,
            "stdout_sha256": hashlib.sha256(proc.stdout.encode()).hexdigest(),
            "stderr": stderr,
        }
        if proc.returncode == 0:
            lines = stdout.splitlines()
            require(lines, f"{label}: actor returned no JSON")
            record["outcome"] = json.loads(lines[-1])
        save(self.evidence / f"{label}.json", record)
        self.trials.append(record)
        require(proc.returncode == 0, f"{label}: actor failed ({proc.returncode})")
        return record["outcome"]


def exercise(run):
    initialized = run.call("journal-init", "journal-init")
    require(initialized == {"status": "initialized"}, "journal initialization failed")

    seed = run.call("journal-seed", "journal-create", "hot", "seed", "seed")
    created = run.call("journal-create", "journal-create", "hot", "orders", "orders")
    renamed = run.call(
        "journal-rename",
        "journal-rename",
        "hot",
        "orders",
        "orders_v2",
        "orders-rename",
    )
    require(seed["status"] == created["status"] == renamed["status"] == "applied", "create sequence failed")
    require(renamed["table"]["id"] == created["table"]["id"], "rename changed table identity")

    replay = run.call("journal-replay", "journal-create", "hot", "orders", "orders")
    require(replay["status"] == "replayed", "receipt replay was not read-only")
    require(
        (replay["revision"], replay["witness"])
        == (created["revision"], created["witness"]),
        "receipt replay changed the committed revision",
    )

    before = run.call(
        "journal-read-before-pack",
        "journal-read",
        "hot",
        str(renamed["revision"]),
        renamed["witness"],
    )
    expected_latest = {
        "orders_v2": renamed["table"]["id"],
        "seed": seed["table"]["id"],
    }
    require(before["value"] == expected_latest, "pre-pack exact read mismatch")

    packed = run.call("journal-pack", "journal-pack", "2")
    require(packed == {"status": "packed"}, "pack did not complete")

    after = run.call(
        "journal-read-after-pack",
        "journal-read",
        "hot",
        str(renamed["revision"]),
        renamed["witness"],
    )
    require(after == before, "pack changed the exact latest historical read")

    old = run.call(
        "journal-read-old-after-pack",
        "journal-read",
        "hot",
        str(created["revision"]),
        created["witness"],
    )
    require(
        old["value"]
        == {"orders": created["table"]["id"], "seed": seed["table"]["id"]},
        "pack changed the older retained revision",
    )

    cleanup = run.call("journal-cleanup-candidates", "journal-cleanup-candidates")
    require(cleanup["status"] == "cleanup_candidates", "cleanup planner failed")
    require(not cleanup["candidates"], "selected pack was reported as reclaimable")
    return {
        "status": "passed",
        "revision": renamed["revision"],
        "witness": renamed["witness"],
        "trials": len(run.trials),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("actor", type=Path, help="built catalog_journal_s3 actor")
    parser.add_argument("--base-target", type=Path, required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument(
        "--endpoint",
        help="optional canonical regional AWS endpoint for path-style diagnosis",
    )
    parser.add_argument(
        "--actor-timeout",
        type=int,
        default=180,
        help="maximum seconds for each fresh actor process",
    )
    args = parser.parse_args()

    require(__debug__, "assertions required")
    actor = args.actor.resolve(strict=True)
    require(5 <= args.actor_timeout <= 300, "actor timeout must be between 5 and 300 seconds")
    evidence = args.evidence.resolve()
    require(not evidence.is_relative_to(ROOT), "use private evidence outside the checkout")
    require(not evidence.exists(), "evidence directory must be new")
    os.umask(0o077)
    evidence.mkdir(mode=0o700, parents=True)
    try:
        target_input = make_target(args.base_target.resolve(strict=True), evidence, args.prefix)
        target = Staging(target_input, evidence)
        target.admit()
        run = Run(target, str(actor), evidence, args.endpoint, args.actor_timeout)
        summary = exercise(run)
        summary.update(
            {
                "actor_sha256": digest(actor),
                "source_head": subprocess.check_output(
                    ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
                ).strip(),
                "target_prefix": target.prefix,
                "bucket": target.bucket,
                "endpoint": args.endpoint,
                "actor_timeout": args.actor_timeout,
            }
        )
        save(evidence / "summary.json", summary)
        print(json.dumps(summary, indent=2))
    except Exception as exc:
        save(evidence / "failed.json", {"error": str(exc)})
        raise


if __name__ == "__main__":
    main()
