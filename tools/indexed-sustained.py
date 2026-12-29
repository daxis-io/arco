#!/usr/bin/env python3
"""Run the locked indexed_catalog_http test actor in one fresh process per trial."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

TEST = "tenant_s3::sustained::indexed_sustained_s3"
PROFILES = (("direct", 1), ("queued", 1), ("competing", 1), ("queued", 3), ("competing", 3))


def environment(transport):
    env = {
        "PATH": os.defpath,
        "AWS_CONFIG_FILE": os.devnull,
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        "AWS_EC2_METADATA_DISABLED": "true",
        "ARCO_INDEXED_TENANT_BENCH": transport,
    }
    if transport == "loopback":
        env.update(
            AWS_REGION="us-east-1",
            AWS_ALLOW_HTTP="true",
            AWS_ENDPOINT="http://127.0.0.1:9000",
            AWS_ACCESS_KEY_ID="arco-emulator",
            AWS_SECRET_ACCESS_KEY="arco-emulator-password",
        )
    else:
        for name in (
            "AWS_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
            "ARCO_INDEXED_TENANT_DATA_BUCKET", "ARCO_INDEXED_TENANT_REGISTRY_BUCKET",
        ):
            if not os.environ.get(name):
                raise SystemExit(f"Missing required setting {name}")
            env[name] = os.environ[name]
    return env


def sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def schedule(pressure, pairs):
    for mode, issuers in (PROFILES if pressure else PROFILES[:3]):
        yield mode, issuers, 0, "control"
    for pair in range(1, pairs + 1):
        for issuers in (1, 3):
            arms = ("control", "early")
            if (pair % 2 == 0) != (issuers == 3):
                arms = arms[::-1]
            for arm in arms:
                yield "queued", issuers, pair, arm


def trial(actor, env, mode, issuers, seconds, output, arm):
    settings = dict(env, ARCO_SUSTAINED_MODE=mode, ARCO_SUSTAINED_ISSUERS=str(issuers),
                    ARCO_SUSTAINED_SECONDS=str(seconds), ARCO_SUSTAINED_CHECKPOINT=arm)
    with output.open("xb") as log:
        result = subprocess.run([actor, "--ignored", "--exact", TEST, "--nocapture"],
                                env=settings, stdout=log, stderr=subprocess.STDOUT,
                                timeout=600, check=False)
    lines = output.read_text().splitlines()
    reports = [json.loads(line[line.index("{"):]) for line in lines if "{" in line and '"observations":' in line]
    if len(reports) != 1:
        raise SystemExit(f"{output.name} did not produce one complete report")
    report = reports[0]
    summary = report["summary"]
    offered = issuers * seconds * 25
    if (report["transport"] != env["ARCO_INDEXED_TENANT_BENCH"] or
            report["mode"] != mode or report["issuers"] != issuers or
            report["seconds"] != seconds or report["rate"] != issuers * 25 or
            report["early_checkpoint"] is not (arm == "early") or
            report["checkpoint_at"] != 12 or report["sample_interval_ms"] != 250 or
            report["maintenance_interval_ms"] != 1000 or report["unacknowledged_visible"] != 0 or
            summary["scheduled"] != offered or
            report["verified"] != summary["outcomes"].get("success", 0)):
        raise SystemExit(f"Unexpected workload or verification result in {output.name}")
    wire = report["load_and_maintenance_wire"]
    samples = [m for m in report["maintenance"] if m["action"] == "checkpoint_only"]
    if bool(samples) != (arm == "early"):
        raise SystemExit(f"Unexpected upkeep schedule in {output.name}")
    missed = summary["completed_in_window"] != offered
    # Only the final throughput assertion is a measurement miss. An invariant
    # failure, panic, or an unexpected successful exit must fail even in CI.
    if missed:
        if result.returncode != 101 or not any("missed fixed-window target" in s for s in lines):
            raise SystemExit(f"Unexpected failure in {output.name}")
    elif result.returncode:
        raise SystemExit(f"Verification failed in {output.name}")
    return {
        "mode": mode, "issuers": issuers, "rate": report["rate"], "seconds": seconds,
        "actor_status": result.returncode, "met_target": not missed, "summary": summary,
        "arm": arm, "log": output.name, "prefix": report["prefix"],
        "samples": len(samples), "checkpoints": sum(m["result"]["outcome"] == "checkpointed" for m in samples),
        "indexed_head_gets": wire["indexed_head_gets"], "cas_puts": wire["cas_puts"],
        "precondition_failures": wire["statuses"].get("412", 0),
        "publication_refusals": report["publication_refusals"],
        "drain_us": report["drain_us"], "verified": report["verified"],
        "setup_peak_rss_kib": report["setup_peak_rss_kib"],
        "load_peak_rss_kib": report["load_peak_rss_kib"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("transport", choices=["loopback", "regional"])
    parser.add_argument("actor", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--seconds", type=int, choices=range(2, 61), default=10)
    parser.add_argument("--pressure", action="store_true", help="also run three simultaneous issuers")
    parser.add_argument("--observe", action="store_true", help="allow measured misses on loopback only")
    parser.add_argument("--checkpoint-pairs", type=int, choices=range(7), default=0,
                        help="additional paired queued trials per rate at 25/s and 75/s")
    args = parser.parse_args()
    if args.observe and args.transport != "loopback":
        parser.error("--observe is for diagnostic loopback runs only")
    env = environment(args.transport)
    actor = args.actor.resolve(strict=True)
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    source = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, env={"PATH": os.defpath}).strip()
    manifest = {
        "source": source, "actor_sha256": sha256(actor), "lock_sha256": sha256(Path("Cargo.lock")),
        "transport": args.transport, "region": env["AWS_REGION"],
        "checkpoint_pairs": args.checkpoint_pairs, "seconds": args.seconds, "pressure": args.pressure,
    }
    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    prefixes = set()
    misses = 0
    with (args.output / "results.jsonl").open("x") as results:
        for mode, issuers, pair, arm in schedule(args.pressure, args.checkpoint_pairs):
            suffix = f"-pair{pair}-{arm}" if pair else ""
            output = args.output / f"{mode}-{issuers}{suffix}.log"
            row = trial(actor, env, mode, issuers, args.seconds, output, arm)
            row["pair"] = pair
            if row["prefix"] in prefixes:
                raise SystemExit("Reused fixture prefix")
            prefixes.add(row["prefix"])
            print(json.dumps(row), file=results, flush=True)
            print(json.dumps(row), flush=True)
            if not row["met_target"]:
                print(f"Target missed in {output.name}", file=sys.stderr)
                misses += 1
    return int(misses > 0 and not args.observe)


if __name__ == "__main__":
    sys.exit(main())
