#!/usr/bin/env python3
"""Run the catalog-shaped bounded journal against a fresh scoped S3 prefix."""

import argparse
import hashlib
import json
import os
import subprocess
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from moraine_one_put_staging import Staging, aws, require, save

ROOT = Path(__file__).resolve().parents[2]
WORKSPACE = "catalog-journal-staging"


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def make_target(base_path, evidence, prefix, *, enable_gc=False):
    base = json.loads(base_path.read_text())
    target = {
        key: base[key]
        for key in ("profile", "region", "role_arn", "bucket", "client_env")
        if key in base
    }
    target.update(prefix=prefix, session_policy="session-policy.json", gc=enable_gc)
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
    if enable_gc:
        policy["Statement"][1]["Action"].append("s3:ListBucketVersions")
        policy["Statement"].append(
            {
                "Effect": "Allow",
                "Action": ["s3:DeleteObject"],
                "Resource": [
                    f"{base_arn}/{prefix}/*/journal/v2/packs/*",
                    f"{base_arn}/{prefix}/*/sealed-wal/v1/slots/*",
                ],
            }
        )
    save(input_dir / "session-policy.json", policy)
    return input_path


class Run:
    def __init__(
        self,
        target,
        actor,
        evidence,
        endpoint=None,
        actor_timeout=180,
        actor_sha256="",
        source_head="",
    ):
        self.target = target
        self.actor = actor
        self.evidence = evidence
        self.endpoint = endpoint
        self.actor_timeout = actor_timeout
        self.actor_sha256 = actor_sha256
        self.source_head = source_head
        self.trials = []

    @staticmethod
    def _output_bytes(value):
        if value is None:
            return b""
        return value if isinstance(value, bytes) else value.encode()

    @staticmethod
    def _http_summary(rows):
        http = [row for row in rows if "method" in row]
        methods = Counter(row["method"] for row in http)
        responses = Counter(
            f"{row['method']} {row['status'] if row.get('status') is not None else 'transport-error'}"
            for row in http
        )
        return {
            "attempts": len(http),
            "methods": dict(methods),
            "responses": dict(responses),
        }

    def _post_timeout_listing(self):
        try:
            listing = aws(
                [
                    "s3api",
                    "list-objects-v2",
                    "--bucket",
                    self.target.bucket,
                    "--prefix",
                    self.target.prefix + "/",
                    "--max-keys",
                    "10",
                    "--no-paginate",
                ],
                self.target.cli_env(),
            )
            return {
                "status": "completed",
                "key_count": listing.get("KeyCount", 0),
                "is_truncated": listing.get("IsTruncated", False),
                "sample_keys": [
                    row["Key"] for row in listing.get("Contents", [])[:10] if "Key" in row
                ],
            }
        except Exception as exc:
            return {"status": "error", "error": str(exc)}

    def call(
        self,
        label,
        command,
        *args,
        workspace=WORKSPACE,
        extra_env=None,
        require_success=True,
    ):
        started = datetime.now(UTC).isoformat()
        started_clock = time.monotonic()
        env = {
            **self.target.env,
            "MORAINE_BUCKET": self.target.bucket,
            "MORAINE_PREFIX": self.target.prefix,
            "MORAINE_TRACE": "1",
        }
        if extra_env:
            env.update(extra_env)
        if self.endpoint:
            env["AWS_ENDPOINT"] = self.endpoint
        actor_command = [self.actor, "staging", workspace, command, *args]
        try:
            proc = subprocess.run(
                actor_command,
                cwd=self.evidence,
                env=env,
                capture_output=True,
                text=True,
                timeout=self.actor_timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            stdout = self._output_bytes(getattr(exc, "stdout", exc.output))
            stderr = self._output_bytes(exc.stderr)
            record = {
                "label": label,
                "workspace": workspace,
                "command": [command, *args],
                "started": started,
                "elapsed_ms": round((time.monotonic() - started_clock) * 1000, 3),
                "exit": "timeout",
                "timeout_seconds": self.actor_timeout,
                "actor_sha256": self.actor_sha256,
                "source_head": self.source_head,
                "stdout_bytes": len(stdout),
                "stderr_bytes": len(stderr),
                "stdout_sha256": hashlib.sha256(stdout).hexdigest(),
                "stderr_sha256": hashlib.sha256(stderr).hexdigest(),
                "post_timeout_listing": self._post_timeout_listing(),
            }
            save(self.evidence / f"{label}.json", record)
            self.trials.append(record)
            raise RuntimeError(
                f"{label}: actor timed out after {self.actor_timeout} seconds"
            ) from exc
        stdout = proc.stdout.strip()
        stderr = proc.stderr.strip()
        record = {
            "label": label,
            "workspace": workspace,
            "command": [command, *args],
            "started": started,
            "elapsed_ms": round((time.monotonic() - started_clock) * 1000, 3),
            "exit": proc.returncode,
            "timeout_seconds": self.actor_timeout,
            "actor_sha256": self.actor_sha256,
            "source_head": self.source_head,
            "stdout_sha256": hashlib.sha256(proc.stdout.encode()).hexdigest(),
            "stderr": stderr,
        }
        rows = [json.loads(line) for line in stdout.splitlines()]
        record["http"] = self._http_summary(rows)
        if proc.returncode == 0:
            require(rows, f"{label}: actor returned no JSON")
            record["outcome"] = rows[-1]
        save(self.evidence / f"{label}.json", record)
        self.trials.append(record)
        if require_success:
            require(proc.returncode == 0, f"{label}: actor failed ({proc.returncode})")
            return record["outcome"]
        return record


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


def exercise_gc(run):
    workspace = "catalog-journal-gc"
    run.call("gc-init", "journal-init", workspace=workspace)
    seed = run.call("gc-seed", "journal-create", "hot", "gc-seed", "gc-seed", workspace=workspace)
    first = run.call("gc-first", "journal-create", "hot", "gc-first", "gc-first", workspace=workspace)
    run.call("gc-pack-first", "journal-pack", "2", workspace=workspace)
    run.call("gc-second", "journal-create", "hot", "gc-second", "gc-second", workspace=workspace)
    run.call("gc-third", "journal-create", "hot", "gc-third", "gc-third", workspace=workspace)
    run.call("gc-pack-second", "journal-pack", "2", workspace=workspace)
    run.call("gc-consolidate", "journal-consolidate", workspace=workspace)
    candidates = run.call("gc-candidates", "journal-cleanup-candidates", workspace=workspace)
    require(len(candidates["candidates"]) == 2, "consolidation did not leave two orphan packs")

    armed = run.call("gc-arm", "journal-gc-arm", workspace=workspace)
    require(armed["status"] == "gc_armed" and armed["candidate_count"] == 2, "GC arm mismatch")
    partial = run.call("gc-delete-one", "journal-gc-delete", "1", workspace=workspace)
    require(partial["deleted"] == 1 and partial["remaining"] == 1, "partial GC delete mismatch")
    blocked = run.call("gc-release-blocked", "journal-gc-release", workspace=workspace, require_success=False)
    require(blocked["exit"] != 0, "GC released with a candidate still visible")
    finished = run.call("gc-delete-rest", "journal-gc-delete", "99", workspace=workspace)
    require(finished["deleted"] == 1 and finished["remaining"] == 0, "GC resume mismatch")
    released = run.call("gc-release", "journal-gc-release", workspace=workspace)
    require(released["status"] == "gc_released", "GC release failed")
    after = run.call(
        "gc-exact-read",
        "journal-read",
        "hot",
        str(first["revision"]),
        first["witness"],
        workspace=workspace,
    )
    require(after["value"] == {"gc-seed": seed["table"]["id"], "gc-first": first["table"]["id"]}, "GC changed exact read")
    return {
        "status": "passed",
        "candidate_count": len(candidates["candidates"]),
        "partial_delete": partial["deleted"],
    }


def list_versions(target):
    try:
        listing = aws(
            [
                "s3api",
                "list-object-versions",
                "--bucket",
                target.bucket,
                "--prefix",
                target.prefix + "/",
                "--max-keys",
                "1000",
                "--no-paginate",
            ],
            target.cli_env(),
        )
    except RuntimeError as error:
        return {"status": "unavailable", "error": str(error)}
    return {
        "status": "available",
        "versions": [
            {
                "key": row["Key"],
                "version_id": row.get("VersionId"),
                "is_latest": row.get("IsLatest", False),
            }
            for row in listing.get("Versions", [])
        ],
        "delete_markers": [
            {
                "key": row["Key"],
                "version_id": row.get("VersionId"),
                "is_latest": row.get("IsLatest", False),
            }
            for row in listing.get("DeleteMarkers", [])
        ],
        "is_truncated": listing.get("IsTruncated", False),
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
    parser.add_argument("--gc", action="store_true", help="run the v2 S3 GC exercise")
    args = parser.parse_args()

    require(__debug__, "assertions required")
    actor = args.actor.resolve(strict=True)
    require(5 <= args.actor_timeout <= 300, "actor timeout must be between 5 and 300 seconds")
    actor_sha256 = digest(actor)
    source_head = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
    ).strip()
    evidence = args.evidence.resolve()
    require(not evidence.is_relative_to(ROOT), "use private evidence outside the checkout")
    require(not evidence.exists(), "evidence directory must be new")
    os.umask(0o077)
    evidence.mkdir(mode=0o700, parents=True)
    try:
        target_input = make_target(
            args.base_target.resolve(strict=True), evidence, args.prefix, enable_gc=args.gc
        )
        target = Staging(target_input, evidence)
        target.admit()
        run = Run(
            target,
            str(actor),
            evidence,
            args.endpoint,
            args.actor_timeout,
            actor_sha256,
            source_head,
        )
        summary = exercise(run)
        if args.gc:
            summary["gc"] = exercise_gc(run)
            summary["version_state"] = list_versions(target)
        summary.update(
            {
                "actor_sha256": actor_sha256,
                "source_head": source_head,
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
