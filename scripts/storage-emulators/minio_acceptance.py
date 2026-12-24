"""Run the ignored Unity Catalog acceptance cases against disposable, loopback MinIO."""

from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from uuid import uuid4


TARGET = "unity_catalog_table_read_production"
LOGFOOD_SEED = "packaged_logfood::packaged_logfood_seed"
LOGFOOD_PUT = "packaged_logfood::packaged_logfood_put_output"
R2_RETENTION = "worker_pull_freezes_the_exact_managed_delta_snapshot_on_r2_profile_minio"
RETENTION_DRIVER = (
    Path(__file__).resolve().parents[2] / "crates/arco-api/tests/hosted_delta_reader_retention_minio.py"
)
R2_GOVERNED_RANGE = tuple(f"r2_governed_range::{case}" for case in (
    "preparation_is_bound_to_tenant_workspace_and_table_uuid",
    "denied_principal_is_audited_and_reads_no_table_object",
    "delta_rs_and_datafusion_read_the_authorized_version_through_arco_ranges",
    "replaced_objects_and_paths_outside_the_snapshot_are_denied",
    "identical_reupload_is_served_only_as_content_equivalent",
    "object_replaced_while_a_range_is_in_flight_is_denied",
    "select_revocation_denies_ranges_and_preparations_until_regrant",
))
R2_ASYMMETRIC_VERSION = "r2_governed_range::version_id_on_only_one_get_kind_denies_every_range"
R2_CATALOG_LIFECYCLE = tuple(f"r2_catalog_lifecycle::{case}" for case in (
    "keyed_create_replays_one_table_and_refuses_a_changed_body",
    "update_drop_and_grant_bind_the_authorized_table_id",
    "interrupted_registration_and_retirement_recover_once_after_a_restart",
    "managed_commits_are_fenced_by_etag_and_lost_responses_are_recovered",
    "retirement_evidence_with_hold_records_copied_to_a_co_located_store_deletes_nothing",
    "full_request_log_has_no_version_request_and_only_allowed_deletes",
    "audit_evidence_covers_allow_deny_create_and_drop_without_secrets",
))
EXCLUSIONS = (
    *((case, "The governed-range job runs this case with r2_governed_range.py on an R2 emulation.")
      for case in (*R2_GOVERNED_RANGE, R2_ASYMMETRIC_VERSION, *R2_CATALOG_LIFECYCLE)),
    ("datafusion_delta_read::external_datafusion_reads_pinned_delta_and_resumes_over_loopback_http",
     "The governed-delta-preview workflow runs this in-memory proof with pinned DataFusion wheels."),
    ("event_streams::performance::event_stream_append_cost",
     "Performance measurement, not a correctness proof."),
    ("event_streams::production_event_stream_replays_legacy_logfood_minio",
     "Requires a pre-event-stream Logfood snapshot and its recorded table and event IDs."),
    ("local_governed_delta_preview::local_governed_delta_preview_minio",
     "The local_governed_delta_preview.py launcher supplies the issuer and Axon oracle fixture."),
    ("local_governed_delta_preview::local_governed_delta_preview_benchmark_orders_minio",
     "The preview launcher requires the reviewed private benchmark orders packet."),
)
DELTA_DECODE = ("v0-observed.json", "v1-observed.json")
REQUIRED_EVIDENCE = {
    "production_owner_path_minio_native_delta": DELTA_DECODE,
    "managed_delta_placement::production_managed_delta_allocation_minio": DELTA_DECODE,
    "table_select_admin::production_table_select_admin_minio": DELTA_DECODE,
    "governed_catalog_read::governed_catalog_minio_pinned_join": ("orders.parquet", "refunds.parquet"),
    "usage::production_usage_owner_minio": ("usage-pin-replay.json",),
}
BUCKETS = ("arco-acceptance", "arco-acceptance-analytics")


def run(*args, **kwargs):
    return subprocess.run(args, text=True, stdout=subprocess.PIPE, **kwargs).stdout


def executable(messages):
    binaries = [
        event["executable"]
        for line in messages.splitlines()
        if (event := json.loads(line)).get("reason") == "compiler-artifact"
        and event["target"]["name"] == TARGET
        and event["target"]["kind"] == ["test"]
        and event.get("executable")
    ]
    if len(binaries) != 1:
        raise ValueError(f"expected one {TARGET} executable, found {len(binaries)}")
    return Path(binaries[0]).resolve(strict=True)


def discover(listing):
    *entries, count = listing.strip().splitlines() or [""]
    names = []
    for entry in entries:
        if not entry:
            continue
        match = re.fullmatch(r"([^\s:/\\|`]+(?:::[^\s:/\\|`]+)*): test", entry)
        if not match:
            raise ValueError(f"unexpected libtest listing entry: {entry!r}")
        names.append(match[1])
    if (
        not names
        or len(set(names)) != len(names)
        or not re.fullmatch(rf"{len(names)} tests?\s*,\s*0 benchmarks?", count)
    ):
        raise ValueError(f"empty, duplicate, or incomplete ignored test listing: {listing!r}")
    return names


def select(names, exclusions):
    excluded = {}
    for name, reason in exclusions:
        if name not in names or name in excluded or not reason.strip():
            raise ValueError(f"unknown, duplicate, or unexplained exact exclusion: {name!r}")
        excluded[name] = reason
    if len(excluded) == len(names):
        raise ValueError("no runnable ignored cases")
    return excluded


def verify_execution(name, output):
    lines = output.splitlines()
    results = [line for line in lines if line.startswith("test result: ")]
    if (
        lines.count("running 1 test") != 1
        or lines.count(f"test {name} ... ok") != 1
        or len(results) != 1
        or not results[0].startswith("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured;")
    ):
        raise ValueError(f"libtest did not report exactly one pass for {name}")


def verify_evidence(directory, required):
    for name in required:
        path = directory / name
        if not path.is_file() or not path.stat().st_size:
            raise ValueError(f"missing or empty required evidence: {path}")
        if path.suffix == ".json":
            value = json.loads(path.read_text())
            if not isinstance(value, dict) or not value:
                raise ValueError(f"empty or invalid evidence object: {path}")


def seed_buckets(container):
    # A signed root listing proves readiness and detects reuse before any bucket is created.
    for _ in range(45):
        try:
            buckets = run(
                "docker", "exec", container, "sh", "-ec",
                'mc alias set emulator http://127.0.0.1:9000 "$MINIO_ROOT_USER" '
                '"$MINIO_ROOT_PASSWORD" >/dev/null && mc ls emulator',
                check=True, timeout=3, stderr=subprocess.DEVNULL,
            )
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            time.sleep(1)
        else:
            if buckets.strip():
                raise ValueError(f"MinIO is not empty before setup: {buckets!r}")
            break
    else:
        raise ValueError("MinIO did not accept a signed bucket listing")
    run("docker", "exec", container, "mc", "mb", *(f"emulator/{b}" for b in BUCKETS),
        check=True, timeout=15)


@contextmanager
def minio(service, directory):
    container = f"arco-acceptance-{uuid4().hex}"
    settings = service["environment"]
    run(
        "docker", "create", "--name", container,
        "--publish", "127.0.0.1::9000", "--volume", "/data",
        "--env", f"MINIO_ROOT_USER={settings['MINIO_ROOT_USER']}",
        "--env", f"MINIO_ROOT_PASSWORD={settings['MINIO_ROOT_PASSWORD']}",
        service["image"], *service["command"], check=True,
    )
    try:
        run("docker", "start", container, check=True)
        address = run("docker", "port", container, "9000/tcp", check=True).strip()
        if not re.fullmatch(r"127\.0\.0\.1:[1-9][0-9]{0,4}", address):
            raise ValueError(f"expected a single loopback MinIO port, got {address!r}")
        seed_buckets(container)
        yield {
            "AWS_ENDPOINT": f"http://{address}",
            "AWS_ACCESS_KEY_ID": settings["MINIO_ROOT_USER"],
            "AWS_SECRET_ACCESS_KEY": settings["MINIO_ROOT_PASSWORD"],
        }
    finally:
        with (directory / "minio.log").open("w") as log:
            subprocess.run(("docker", "logs", container), stdout=log, stderr=log, check=False)
        # Remove only the container and anonymous volume created for this case.
        run("docker", "rm", "--force", "--volumes", container, check=True)


def run_test(command, name, directory, env):
    with (directory / "test.log").open("w") as log:
        result = subprocess.run(
            command, stdout=log, stderr=subprocess.STDOUT, timeout=180, env=env,
        )
    output = (directory / "test.log").read_text(errors="replace")
    print(output.rstrip(), flush=True)
    result.check_returncode()
    verify_execution(name, output)


def run_retention(binary, directory, service):
    with TemporaryDirectory() as tmp:
        # Use the same pinned MinIO build as the disposable containers. The driver owns TLS.
        minio_binary = Path(tmp) / "minio"
        with minio_binary.open("wb") as stream:
            subprocess.run(
                ("docker", "run", "--rm", "--network", "none", "--entrypoint", "sh", service["image"],
                 "-ec", 'cat "$(command -v minio)"'),
                stdout=stream, check=True, timeout=120,
            )
        minio_binary.chmod(0o700)
        run_test((sys.executable, RETENTION_DRIVER, binary), R2_RETENTION, directory,
                 {"PATH": f"{tmp}{os.pathsep}{os.environ['PATH']}"})


def run_s3_case(binary, name, directory, service):
    with minio(service, directory) as s3, TemporaryDirectory() as tmp:
        scratch = Path(tmp)
        env = {
            "PATH": os.defpath,
            "RUST_BACKTRACE": "1",
            "AWS_ALLOW_HTTP": "true",
            "AWS_REGION": "us-east-1",
            "AWS_EC2_METADATA_DISABLED": "true",
            "ARCO_DELTA_PROOF_BUCKET": f"s3://{BUCKETS[0]}",
            "ARCO_DELTA_PROOF_ANALYTICAL_BUCKET": f"s3://{BUCKETS[1]}",
            "ARCO_DELTA_PROOF_EVIDENCE": str(directory),
            "ARCO_DELTA_PROOF_PYTHON": sys.executable,
            **s3,
        }
        if name == LOGFOOD_SEED:
            env["ARCO_LOGFOOD_SEED_DIR"] = tmp
        if name == LOGFOOD_PUT:
            import pyarrow as pa
            import pyarrow.parquet as pq

            parquet = scratch / "output.parquet"
            pq.write_table(pa.table({"executed": [2]}), parquet)
            evidence = directory / "output.json"
            env.update(ARCO_LOGFOOD_RUN_ID="acceptance",
                       ARCO_LOGFOOD_PARQUET_FILE=str(parquet),
                       ARCO_LOGFOOD_OUTPUT_JSON=str(evidence))

        run_test((binary, "--ignored", "--exact", name, "--color", "never", "--show-output"),
                 name, directory, env)

        if name == LOGFOOD_SEED:
            # The manifest contains fixture tokens. Check it in scratch and keep only test logs.
            verify_evidence(scratch, ("seed-manifest.json", "fixture-v2.parquet", "fixture-v3.parquet"))
        if name == LOGFOOD_PUT:
            verify_evidence(directory, (evidence.name,))
            observed = json.loads(evidence.read_text())
            data = parquet.read_bytes()
            if (
                observed.get("objectPath") != "outputs/usage/acceptance.parquet"
                or observed.get("readBackByteSize") != len(data)
                or observed.get("readBackSha256") != sha256(data).hexdigest()
                or not observed.get("objectVersion")
            ):
                raise ValueError("Logfood output readback does not match the staged Parquet")


def run_case(binary, name, directory, service):
    directory.mkdir()
    if name == R2_RETENTION:
        run_retention(binary, directory, service)
    else:
        run_s3_case(binary, name, directory, service)
    verify_evidence(directory, REQUIRED_EVIDENCE.get(name, ()))
    files = sorted(path.name for path in directory.iterdir() if path.stat().st_size)
    return ", ".join(f"`{directory.name}/{name}`" for name in files)


def main(messages, output):
    output = output.resolve()
    output.mkdir(parents=True)
    report = ["## Unity Catalog acceptance on loopback MinIO", "",
              "Emulator regression coverage only. No provider or cloud qualification.", ""]
    try:
        binary = executable(messages.read_text())
        names = discover(run(binary, "--ignored", "--list", "--color", "never", check=True))
        excluded = select(names, EXCLUSIONS)
        fixture_cases = REQUIRED_EVIDENCE.keys() | {LOGFOOD_SEED, LOGFOOD_PUT, R2_RETENTION}
        if unknown := fixture_cases - (set(names) - excluded.keys()):
            raise ValueError(f"fixture configured for unknown or excluded cases: {sorted(unknown)}")
        services = json.loads(run("docker", "compose", "config", "--format", "json", check=True))["services"]
        service = services["minio"]
        if not re.search(r"@sha256:[0-9a-f]{64}$", service["image"]):
            raise ValueError("the Compose MinIO image must be pinned by digest")
        report.extend([f"Image: `{service['image']}`", "", "| Case | Result | Evidence or reason |",
                       "| --- | --- | --- |"])
        passed = failed = 0
        for index, name in enumerate(names, start=1):
            if name in excluded:
                report.append(f"| `{name}` | NOT RUN | {excluded[name]} |")
                continue
            directory = output / f"case-{index:02d}"
            try:
                evidence = run_case(binary, name, directory, service)
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                print(f"{name}: {error}", file=sys.stderr, flush=True)
                report.append(f"| `{name}` | FAILED | See logs in `{directory.name}/` |")
                failed += 1
            else:
                report.append(f"| `{name}` | PASS | {evidence} |")
                passed += 1
        report.extend(["", f"**Discovered {len(names)} · Passed {passed} · Failed {failed} · NOT RUN {len(excluded)}**"])
        return int(failed > 0)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        report.append(f"Setup or discovery failed: {error}")
        return 1
    finally:
        summary = "\n".join(report) + "\n"
        print(summary, flush=True)
        (output / "summary.md").write_text(summary)
        if path := os.environ.get("GITHUB_STEP_SUMMARY"):
            with Path(path).open("a") as stream:
                stream.write(summary)


if __name__ == "__main__":
    sys.exit(main(*map(Path, sys.argv[1:])))
