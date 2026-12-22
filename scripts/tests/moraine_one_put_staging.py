#!/usr/bin/env python3
"""Paired #557 creates and independent recovery/race actors under one reserved S3 prefix."""

import argparse
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import UTC, datetime
from pathlib import Path

from moraine_one_put_loopback import EDIT, ORIGINAL, SEED

ROOT = Path(__file__).resolve().parents[2]
STORAGE = ROOT / "crates/arco-storage-s3"
EXAMPLE = "moraine_one_put_staging"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def save(path, value):
    with path.open("x") as f:
        json.dump(value, f, indent=2)
        f.write("\n")


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def capture(*args, env=None):
    return subprocess.check_output(args, cwd=ROOT, text=True, env=env).strip()


def source_build_id(head, sources, build_options=None):
    identity = [head, sources]
    if build_options is not None:
        identity.append(build_options)
    payload = json.dumps(identity, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def verify_actor_build(rows, manifest):
    expected = source_build_id(
        manifest["head"], manifest["sources"], manifest.get("build_options")
    )
    require(
        manifest.get("build_id") == expected
        and rows
        and rows[0] == {"build_id": expected},
        "actor executable does not match the recorded source build",
    )


def build_sources(extra_sources):
    return [
        Path(__file__),
        ROOT / "Cargo.lock",
        *(
            ROOT / path
            for path in (
                "crates/arco-core/src/storage.rs",
                "crates/arco-core/src/error.rs",
                "crates/arco-core/src/scoped_storage.rs",
                "crates/arco-core/src/root_storage.rs",
                "crates/arco-core/src/authority_storage.rs",
                "crates/arco-storage-object-store/src/lib.rs",
                "crates/arco-storage-s3/src/lib.rs",
                "crates/arco-catalog/src/error.rs",
                "crates/arco-catalog/Cargo.toml",
                "crates/arco-catalog/src/state_store/control_mvp.rs",
                "crates/arco-catalog/src/state_store/control_mvp/read_cache.rs",
                "crates/arco-catalog/src/state_store/control_mvp/lazy.rs",
            )
        ),
        *extra_sources,
        STORAGE / "examples/moraine/mod.rs",
        STORAGE / f"examples/{EXAMPLE}.rs",
        Path(__file__).with_name("moraine_one_put_loopback.py"),
        Path(__file__).with_name("moraine_one_put_rehearsal.py"),
    ]


def build(evidence, hosted, extra_sources=()):
    profile = os.environ.get("ARCO_QUALIFICATION_PROFILE", "dev")
    require(profile in {"dev", "release"}, "expected dev or release build profile")
    parallel = os.environ.get("ARCO_QUALIFICATION_PARALLEL_PUBLICATION", "0")
    require(parallel in {"0", "1"}, "expected parallel publication mode 0 or 1")
    features = ["moraine-staging"]
    if parallel == "1":
        features.append("arco-catalog/experimental-parallel-publication")
    build_options = {"profile": profile, "features": features}
    head = capture("git", "rev-parse", "HEAD")
    dirty = bool(capture("git", "status", "--porcelain"))
    require(not hosted or not dirty, "hosted run requires committed source")
    sources = {
        str(p.relative_to(ROOT)): digest(p) for p in build_sources(extra_sources)
    }
    build_id = source_build_id(head, sources, build_options)
    cargo = ["cargo", "shared"] if shutil.which("cargo-shared") else ["cargo"]
    args = [
        *cargo,
        "build",
        "--locked",
        "--profile",
        profile,
        "--target-dir",
        os.environ.get("CARGO_TARGET_DIR", str(evidence / "target")),
        "-j",
        "2",
        "-p",
        "arco-storage-s3",
        "--features",
        ",".join(features),
        "--example",
        EXAMPLE,
        "--message-format=json",
    ]
    records = map(
        json.loads,
        capture(
            *args, env={**os.environ, "ARCO_QUALIFICATION_BUILD_ID": build_id}
        ).splitlines(),
    )
    (built,) = [
        r["executable"]
        for r in records
        if r.get("executable") and r["target"]["name"] == EXAMPLE
    ]
    require(
        capture("git", "rev-parse", "HEAD") == head
        and sources
        == {str(p.relative_to(ROOT)): digest(p) for p in build_sources(extra_sources)},
        "source changed during actor build",
    )
    actor = evidence / EXAMPLE
    shutil.copy2(built, actor)
    manifest = {
        "head": head,
        "dirty": dirty,
        "command": args,
        "rustc": capture("rustc", "-Vv"),
        "executable_sha256": digest(actor),
        "build_id": build_id,
        "build_options": build_options,
        "sources": sources,
    }
    save(evidence / "build.json", manifest)
    verify_actor_build([json.loads(capture(str(actor), "--build-id"))], manifest)
    return actor


def aws(args, env, profile=None):
    cmd = ["aws", "--no-cli-pager", "--output", "json"]
    proc = subprocess.run(
        [*cmd, *(["--profile", profile] if profile else []), *args],
        env=env,
        check=False,
        capture_output=True,
        timeout=60,
    )
    if proc.returncode:
        # AWS CLI error text can contain signed requests. Retain the error code only.
        code = re.search(rb"An error occurred \(([A-Za-z0-9.]+)\)", proc.stderr)
        raise RuntimeError(
            f"AWS {args[0]} {args[1]} failed ({code[1].decode() if code else proc.returncode})"
        )
    return json.loads(proc.stdout)


class Staging:
    mode = "staging"

    def __init__(self, path, evidence, *, disposable_key=None):
        target = json.loads(path.read_text())
        required = {
            "profile",
            "region",
            "role_arn",
            "bucket",
            "prefix",
            "session_policy",
        }
        require(
            required <= target.keys() <= required | {"client_env"},
            "unexpected target fields",
        )
        require(
            set(target.get("client_env", {}))
            <= {
                "AWS_SERVER_SIDE_ENCRYPTION",
                "AWS_SSE_KMS_KEY_ID",
                "AWS_SSE_BUCKET_KEY_ENABLED",
                "AWS_REQUEST_PAYER",
            },
            "unrecognized staging client option",
        )
        self.target, self.evidence = target, evidence
        self.prefix = target["prefix"].rstrip("/")
        require(
            re.fullmatch(
                r"(?:[a-zA-Z0-9_-]+/)*moraine-one-put-[a-z0-9-]+", self.prefix
            ),
            "invalid reserved prefix",
        )
        self.bucket = target["bucket"]
        require(re.fullmatch(r"[a-z0-9.-]{3,63}", self.bucket), "invalid bucket name")
        match = re.fullmatch(
            r"arn:aws:iam::([0-9]{12}):role/(?:[\w+=,.@-]+/)*([\w+=,.@-]+)",
            target["role_arn"],
        )
        require(match, "expected an IAM role ARN")
        self.account, self.role = match.groups()
        base = f"arn:aws:s3:::{self.bucket}"
        root = self.prefix + "/*"
        self.policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["s3:GetBucketLocation"],
                    "Resource": base,
                },
                {
                    "Effect": "Allow",
                    "Action": ["s3:ListBucket"],
                    "Resource": base,
                    "Condition": {"StringLike": {"s3:prefix": root}},
                },
                {
                    "Effect": "Allow",
                    "Action": ["s3:GetObject", "s3:PutObject"],
                    "Resource": f"{base}/{root}",
                },
            ],
        }
        if disposable_key is not None:
            require(
                re.fullmatch(r"[a-z0-9=/.-]+", disposable_key)
                and ".." not in disposable_key,
                "invalid disposable object key",
            )
            self.policy["Statement"].append(
                {
                    "Effect": "Allow",
                    "Action": ["s3:DeleteObject"],
                    "Resource": f"{base}/{self.prefix}/{disposable_key}",
                }
            )
        require(
            json.loads((path.parent / target["session_policy"]).read_text())
            == self.policy,
            "admitted session policy differs from exact run scope",
        )
        self.generation = 0
        self.expires = 0
        self.env = {}
        save(evidence / "target.json", target)
        save(evidence / "session-policy.json", self.policy)

    def renew(self, *, force=False):
        if not force and self.expires - datetime.now(UTC).timestamp() > 240:
            return
        t = self.target
        region = t["region"]
        require(re.fullmatch(r"[a-z]{2}-[a-z]+-[0-9]+", region), "invalid region")
        issuer = {
            k: os.environ[k]
            for k in ("PATH", "HOME", "AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE")
            if k in os.environ
        }
        issuer.update(
            AWS_DEFAULT_REGION=region, AWS_IGNORE_CONFIGURED_ENDPOINT_URLS="true"
        )
        session = "moraine-" + uuid.uuid4().hex
        issued = aws(
            [
                "sts",
                "assume-role",
                "--role-arn",
                t["role_arn"],
                "--role-session-name",
                session,
                "--duration-seconds",
                "900",
                "--policy",
                json.dumps(self.policy, separators=(",", ":")),
            ],
            issuer,
            t["profile"],
        )["Credentials"]
        self.env = {
            "AWS_CONFIG_FILE": os.devnull,
            "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_DEFAULT_REGION": region,
            "AWS_ACCESS_KEY_ID": issued["AccessKeyId"],
            "AWS_SECRET_ACCESS_KEY": issued["SecretAccessKey"],
            "AWS_SESSION_TOKEN": issued["SessionToken"],
        }
        self.env.update(t.get("client_env", {}))
        ident = aws(["sts", "get-caller-identity"], self.cli_env())
        require(
            ident["Arn"]
            == f"arn:aws:sts::{self.account}:assumed-role/{self.role}/{session}",
            "STS returned the wrong scoped identity",
        )
        self.expires = datetime.fromisoformat(issued["Expiration"]).timestamp()
        self.generation += 1
        save(
            self.evidence / f"session-{self.generation}.json",
            {"arn": ident["Arn"], "expires": issued["Expiration"]},
        )

    def cli_env(self):
        return {
            **self.env,
            "PATH": os.environ["PATH"],
            "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true",
        }

    def admit(self):
        self.renew()
        listing = aws(
            [
                "s3api",
                "list-objects-v2",
                "--bucket",
                self.bucket,
                "--prefix",
                self.prefix + "/",
                "--expected-bucket-owner",
                self.account,
                "--max-keys",
                "1",
                "--no-paginate",
            ],
            self.cli_env(),
        )
        require(
            listing["KeyCount"] == 0 and not listing["IsTruncated"],
            "reserved prefix is occupied",
        )
        save(
            self.evidence / "empty-prefix.json",
            {"key_count": 0, "at": datetime.now(UTC).isoformat()},
        )


class Run:
    def __init__(self, target, actor, evidence):
        self.target, self.actor, self.evidence = target, actor, evidence
        self.trials = []

    def call(self, phase, arm, workspace, label, command, *args, want, fault=None):
        path = self.evidence / f"{workspace}-{label}.jsonl"
        env = {
            **self.target.env,
            "MORAINE_BUCKET": self.target.bucket,
            "MORAINE_PREFIX": self.target.prefix,
        }
        if command == "warm-verify":
            # The rehearsal store has one fixed Last-Modified timestamp.
            now = (
                datetime.now(UTC)
                if self.target.mode == "staging"
                else datetime(2026, 9, 10, tzinfo=UTC)
            )
            env["ARCO_FIXTURE_NOW_SECONDS"] = str(int(now.timestamp()))
        if fault:
            env["MORAINE_FAULT"] = fault
        started = datetime.now(UTC).isoformat()
        with path.open("x") as out:
            proc = subprocess.Popen(
                [self.actor, self.target.mode, workspace, command, *args],
                env=env,
                cwd=self.evidence,
                stdout=out,
                stderr=subprocess.DEVNULL,
            )
            try:
                code = proc.wait(timeout=150)
            except subprocess.TimeoutExpired:
                code = "timeout"
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        http = [r for r in rows if "method" in r]
        result = rows[-1] if rows else {}
        record = {
            "phase": phase,
            "arm": arm,
            "workspace": workspace,
            "label": label,
            "trace": path.name,
            "pid": proc.pid,
            "started": started,
            "exit": code,
            "command": [command, *args],
            "session": self.target.generation,
            "elapsed_ns": result.get("elapsed_ns"),
        }
        if "ARCO_FIXTURE_NOW_SECONDS" in env and command.startswith("combined-"):
            record["clock"] = int(env["ARCO_FIXTURE_NOW_SECONDS"])
        self.trials.append(record)
        save(path.with_suffix(".json"), record)
        verify_actor_build(rows, json.loads((self.evidence / "build.json").read_text()))
        require(http, f"{path.name}: no observed HTTP")
        if fault == "lost":
            require(
                code == 86 and http[-1] == {"method": "PUT", "retry": 0, "status": 200},
                "missing discarded successful HTTP PUT",
            )
        else:
            require(code == 0, f"{path.name}: actor failed ({code})")
        if command.startswith("combined-"):
            if fault == "lost":
                require(
                    not any("outcome" in r for r in rows), "fault delivered an outcome"
                )
                return None
            require(result["outcome"]["status"] == want, "unexpected combined outcome")
            return result["outcome"]
        if command in {"warm-pair", "warm-verify", "warm-replay"}:
            outcome = result["outcome"]
            require(outcome["status"] == want, "unexpected warm actor result")
            return outcome
        if command == "inspect":
            require(all(r["method"] != "PUT" for r in http), "inspection sent PUT")
            return result["image"]
        if fault != "lost":
            actual = result["outcome"]["status"]
            require(
                actual in (("applied", "conflict") if want == "race" else (want,)),
                f"{path.name}: unexpected outcome",
            )
            want = actual
        puts = [r for r in http if r["method"] == "PUT"]
        if want in {"unresolved", "replayed", "name-conflict"} and fault != "lost":
            require(not puts, f"{path.name}: read-only replay/refusal sent PUT")
        if fault == "lost" or want == "applied":
            require(
                len(puts) == 1 and puts[0]["status"] == 200,
                f"{path.name}: expected one successful PUT",
            )
        if want == "conflict":
            require(
                [r["status"] for r in puts] in ([409], [412]),
                "loser lacked a single rejected CAS",
            )
        if want == "returned":
            require(
                len([r for r in puts if r["status"] == 200]) == 5,
                f"{path.name}: stock publication differs",
            )
        return result.get("outcome", {}).get("value")

    def summarize(self, pairs):
        counts = defaultdict(Counter)
        retries = defaultdict(Counter)
        durations = defaultdict(list)
        for t in self.trials:
            group = f"{t['phase']}/{t['arm']}"
            for row in map(
                json.loads, (self.evidence / t["trace"]).read_text().splitlines()
            ):
                if "method" in row:
                    key = f"{row['method']} {row['status'] or 'transport-error'}"
                    counts[group][key] += 1
                    if row["retry"]:
                        retries[group][key] += 1
            if t["phase"] == "measurement":
                durations[t["arm"]].append(t["elapsed_ns"])
        latency = {}
        for arm in ("stock", "experiment"):
            samples = sorted(durations[arm])
            require(len(samples) == pairs, "incomplete matched observations")
            latency[arm] = {
                f"p{p}_ms": samples[math.ceil(p * pairs / 100) - 1] / 1e6
                for p in (50, 95)
            }
        return {
            "mode": self.target.mode,
            "pairs": pairs,
            "latency": latency,
            "http": counts,
            "retries": {g: retries[g] for g in counts},
        }


def check_image(image, visible, entries):
    require(
        image["sequence"] == len(entries)
        and image["catalogs"] == {visible["name"]: visible}
        and set(image["receipts"])
        == set(image["outbox"])
        == {args[0] for _, args, _ in entries},
        "unexpected authoritative rows, receipts or outbox",
    )
    for action, (key, name, description), result in entries:
        fingerprint = hashlib.sha256(
            json.dumps([action, name, description], separators=(",", ":")).encode()
        ).hexdigest()
        require(
            result["id"]
            and result["name"] == name
            and result["description"] == description
            and image["receipts"][key] == {"digest": fingerprint, "result": result}
            and image["outbox"][key] == {"action": action, "catalog_id": result["id"]},
            "authoritative receipt/intent mismatch",
        )


def correctness(run):
    def lost(label, command, *args, **kwargs):
        return run.call(
            "recovery", "experiment", "lost", label, command, *args, **kwargs
        )

    lost("bootstrap", "bootstrap", want="applied")
    lost("discard", "create", *ORIGINAL, want="unresolved", fault="lost")
    initial = lost("readback", "inspect", want=None)
    original = lost("replay", "recover-create", *ORIGINAL, want="replayed")
    entries = [("create", ORIGINAL, original)]
    check_image(initial, original, entries)
    edited = lost("edit", "edit", *EDIT, want="applied")
    require(edited == {**original, "description": EDIT[2]}, "edit changed identity")
    require(
        lost("replay-after-edit", "recover-create", *ORIGINAL, want="replayed")
        == original,
        "post-edit replay lost original result",
    )
    check_image(
        lost("final", "inspect", want=None), edited, [*entries, ("edit", EDIT, edited)]
    )

    def race(label, command, *args, **kwargs):
        return run.call("race", "experiment", "race", label, command, *args, **kwargs)

    race("bootstrap", "bootstrap", want="applied")
    intents = {side: (side + "-key", "example", side) for side in ("left", "right")}

    def contend(side):
        # Both actors park after their second HEAD. Either actor can win the real CAS.
        return race(side, "create", *intents[side], want="race", fault=side)

    with ThreadPoolExecutor(2) as pool:
        wins = dict(zip(intents, pool.map(contend, intents)))
    require(
        sum(result is not None for result in wins.values()) == 1,
        "race did not produce exactly one winner",
    )
    require(
        all((run.evidence / side).is_file() for side in intents),
        "race missed the pinned-read rendezvous",
    )
    winner, loser = sorted(intents, key=lambda side: wins[side] is None)
    result = race("winner-replay", "recover-create", *intents[winner], want="replayed")
    require(
        result == wins[winner], "race winner replay differs from acknowledged result"
    )
    race("loser-recover", "recover-create", *intents[loser], want="unresolved")
    race("loser-repeat", "create", *intents[loser], want="name-conflict")
    check_image(
        race("final", "inspect", want=None),
        result,
        [("create", intents[winner], result)],
    )


def exercise(run, pairs):
    for i in range(pairs):
        run.target.renew()
        arms = ("experiment", "stock") if i % 2 == 0 else ("stock", "experiment")
        for arm in arms:
            ws = f"{arm}-{i:03}"
            if arm == "experiment":
                run.call("setup", arm, ws, "bootstrap", "bootstrap", want="applied")
            command, want = (
                ("create", "applied")
                if arm == "experiment"
                else ("stock-create", "returned")
            )
            seed = run.call("setup", arm, ws, "seed", command, *SEED, want=want)
            require(
                seed["name"] == SEED[1] and seed["description"] == SEED[2],
                "invalid seed",
            )
        for order, arm in enumerate(arms):
            command, want = (
                ("create", "applied")
                if arm == "experiment"
                else ("stock-create", "returned")
            )
            result = run.call(
                "measurement",
                arm,
                f"{arm}-{i:03}",
                f"order-{order}",
                command,
                *ORIGINAL,
                want=want,
            )
            require(
                result["id"]
                and result["name"] == ORIGINAL[1]
                and result["description"] == ORIGINAL[2],
                "invalid matched create",
            )
    run.target.renew()
    correctness(run)
    return run.summarize(pairs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--target", type=Path, help="private staging target JSON")
    mode.add_argument("--rehearse", action="store_true", help="synthetic local fixture")
    parser.add_argument(
        "--evidence", type=Path, required=True, help="new private run directory"
    )
    parser.add_argument("--pairs", type=int, default=40)
    args = parser.parse_args()
    require(__debug__, "assertions required for loopback fixture")
    minimum = 2 if args.rehearse else 40
    require(
        minimum <= args.pairs <= 100 and args.pairs % 2 == 0,
        "require an even bounded pair count",
    )
    os.umask(0o077)
    evidence = args.evidence.resolve()
    require(
        not evidence.is_relative_to(ROOT),
        "use a private evidence directory outside the source checkout",
    )
    evidence.mkdir(mode=0o700)
    try:
        actor = build(evidence, bool(args.target))
        if args.target:
            provider = nullcontext(Staging(args.target, evidence))
        else:
            from moraine_one_put_rehearsal import rehearsal

            provider = rehearsal(evidence)
        with provider as target:
            target.admit()
            summary = exercise(Run(target, actor, evidence), args.pairs)
        save(evidence / "summary.json", summary)
        print(json.dumps(summary, indent=2))
    except Exception as exc:
        save(evidence / "failed.json", {"error": str(exc)})
        raise


if __name__ == "__main__":
    main()
