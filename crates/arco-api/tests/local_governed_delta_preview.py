"""Qualify and optionally serve the pinned #690 owner against fresh private MinIO.

For an observed Linux campaign, launch with --benchmark-orders-packet --serve --observer
and --campaign-nonce (the collector's 32-digit lowercase hex nonce). Wait for this
launcher to print receipt.json. It independently verifies the private setup against
the current boot and time namespace, its own launch/run, the validated packet, and
the exact owner receipt before allowing observer activation. Seed time covers the
actor's fixture setup through its final seed readbacks, excluding MinIO provisioning
and readiness probes. Keep the preparation handle in the private handoff.

Start the recorder with receipt.json's benchmark_observer mapping and source.json's
minio_origin. Run control <socket> observe <ready-loopback-url> --recorder-pid <pid>
and wait for observing before sending benchmark calls. Use the PID visible to the actor.
At activation, the actor checks that PID owns the IPv4 loopback listener and that
neither TCP socket table has another listener on the port. Keep the recorder and
its listener alive through drain in the isolated fixture network namespace.
Plain HTTP cannot authenticate a replacement listener. The launcher reports no
measured arm.

Arco emits owner and analytical provider-attempt rows. A unique canonical caller
UUIDv4 is echoed; callers supplying an ID verify that echo. Each provider span ends
at headers or an observed transport failure/cancellation. A dropped in-flight
attempt can have null status and provider ID; an interrupted process can leave no
completion row. evidence_complete covers provider IDs for reported attempts only.
The Turntable #124 recorder owns the one-to-one provider-ID/status join, uniqueness,
interval containment, counts, and complete body evidence. Preserve partial rows but
reject the affected arm if any required evidence is absent or ambiguous. The count
command remains the process-lifetime analytical-attempt total including setup.

Phase-capable actors also emit a range_phases v1 row for a successful observed
conditional range. Join it to the echoed owner ID and successful provider attempt
using (owner_request_id, logical_request_id, retry_index). Require exactly one such
row for each range being timed. The host-monotonic nanosecond fields cover range
entry, bounded body begin/end, JSON/base64 encode begin/end and final authorization
end. Encode end immediately precedes the final source/disclosure checks, including
the allow audit. The phase row supplements the existing body and attempt evidence.

Reader A can list on the same preparation before its expiry using the bound identity
and exact snapshot. The service returns a TTL, so the handoff brackets expiry using the
real prepare call. If the caller differs or time runs out, readiness preparations are
guaranteed expired at readiness_capacity_clear_by_ns. Wait until that bound before
counting on full capacity, and account explicitly for any new control preparation.
"""

import argparse
from base64 import b64encode
from contextlib import contextmanager
from hashlib import md5, sha256
import json
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, build_opener
from uuid import UUID, uuid4
from xml.etree import ElementTree


ARCO_BASE = "d6e2bd0af58ffc015b2925b5343a328dfacb297e"
AXON = "268c909468cf3e594097d32f063495a4d57db15f"
ORACLE = "poc/upstream-wasm-fork-stack/fixtures/snappy"
ORACLE_FILES = ("_delta_log/00000000000000000000.json", "part-00000.snappy.parquet")
ORDERS_FILES = {"_delta_log/00000000000000000000.json": 885, "orders-0.parquet": 1374}
TEST = "local_governed_delta_preview::local_governed_delta_preview_minio"
BENCHMARK_TEST = "local_governed_delta_preview::local_governed_delta_preview_benchmark_orders_minio"
BENCHMARK_MANIFEST_SHA = "38dbd93fc6c6a8c19f0119752188657aad665b4fde77f5ce75d118e1fb225735"
BENCHMARK_FILES_SHA = "fadf7133121da312d90e7eee4bca18b57837d82f3e9e5509f87e44645c7ca870"


def benchmark_packet_members(packet):
    def pinned(path, size, digest):
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"benchmark packet member must be a regular file: {path}")
        with path.open("rb") as member:
            blob = member.read(size + 1)
        if len(blob) != size or sha256(blob).hexdigest() != digest:
            raise ValueError(f"benchmark packet pin mismatch: {path}")
        return blob

    delta = packet / "delta"
    log = delta / "_delta_log"
    for directory, names in (
        (packet, {"manifest.json", "delta"}),
        (delta, {"_delta_log", "orders-0.parquet"}),
        (log, {"00000000000000000000.json"}),
    ):
        if (directory.is_symlink() or not directory.is_dir()
                or {entry.name for entry in directory.iterdir()} != names):
            raise ValueError(f"benchmark packet inventory mismatch: {directory}")
    manifest_bytes = pinned(packet / "manifest.json", 4758, BENCHMARK_MANIFEST_SHA)
    files = json.loads(manifest_bytes)["files"]
    canonical = json.dumps(files, sort_keys=True, separators=(",", ":")).encode()
    if sha256(canonical).hexdigest() != BENCHMARK_FILES_SHA:
        raise ValueError("benchmark packet canonical file list pin mismatch")
    return {"manifest.json": manifest_bytes, **{
        entry["path"]: pinned(delta / entry["path"], entry["byte_size"], entry["sha256"])
        for entry in files
    }}


@contextmanager
def child(command, env, log):
    with log.open("wb") as output, subprocess.Popen(
        command, env=env, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
    ) as process:
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def minio_endpoint(process, log):
    # MinIO binds port zero itself. Only use the address announced by our child.
    opener = build_opener(ProxyHandler({}))
    for _ in range(200):
        if process.poll() is not None:
            break
        match = re.search(r"^API: (http://127\.0\.0\.1:([0-9]+)) *$", log.read_text(), re.M)
        if match and 1024 < int(match[2]) <= 65535:
            try:
                with opener.open(match[1] + "/minio/health/ready", timeout=0.5) as reply:
                    if reply.status == 200:
                        return match[1]
            except HTTPError as error:
                error.close()
            except URLError:
                pass
        time.sleep(0.05)
    raise RuntimeError(f"loopback MinIO did not become ready; see {log}")


def create_private_bucket(endpoint, bucket, user, password, env):
    signed = ["curl", "-q", "--config", "-", "--noproxy", "*", "--proto", "=http",
              "--aws-sigv4", "aws:amz:us-east-1:s3", "--fail", "--silent", "--show-error",
              "--max-time", "10"]
    credentials = f'user = "{user}:{password}"\n'.encode()
    url = f"{endpoint}/{bucket}"
    subprocess.run([*signed, "--request", "PUT", url], input=credentials, env=env, check=True)
    xml = b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>'
    checksum = b64encode(md5(xml, usedforsecurity=False).digest()).decode()
    subprocess.run([*signed, "--request", "PUT", "--header", f"Content-MD5: {checksum}",
                    "--data-binary", xml.decode(), url + "?versioning"],
                   input=credentials, env=env, check=True)
    versioning = subprocess.check_output([*signed, url + "?versioning"], input=credentials, env=env)
    if ElementTree.fromstring(versioning).findtext("{*}Status") != "Enabled":
        raise RuntimeError("fixture bucket versioning is not enabled")
    opener = build_opener(ProxyHandler({}))
    try:
        with opener.open(f"{endpoint}/{bucket}?list-type=2", timeout=3):
            raise RuntimeError("fixture bucket permits anonymous listing")
    except HTTPError as error:
        error.close()
        if error.code != 403:
            raise


def git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args])


def fixture_actor(orders_fixture, benchmark_packet):
    if benchmark_packet:
        if orders_fixture:
            raise ValueError("benchmark and legacy orders fixtures are mutually exclusive")
        return BENCHMARK_TEST, {}
    return TEST, {"ARCO_PREVIEW_ORDERS": "1"} if orders_fixture else {}


def observer_options(benchmark_packet, serve, observer, campaign_nonce):
    if observer and not (benchmark_packet and serve):
        raise ValueError("--observer requires --benchmark-orders-packet and --serve")
    if observer or campaign_nonce is not None:
        if not observer or sys.platform != "linux" or not re.fullmatch(
            r"[0-9a-f]{32}", campaign_nonce or ""
        ):
            raise ValueError("--observer requires Linux and --campaign-nonce with 32 lowercase hex digits")


def campaign_identity(nonce):
    return {
        "nonce": nonce, "clock": "CLOCK_MONOTONIC", "unit": "ns",
        "boot_id": str(UUID(Path("/proc/sys/kernel/random/boot_id").read_text().strip())),
        "time_namespace": os.readlink("/proc/self/ns/time"),
    }


def canonical_digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def check_observer_handoff(receipt, nonce, run_id, packet_members, launch_ns):
    raw = receipt.read_bytes()
    owner = json.loads(raw)
    observer = owner.get("benchmark_observer", {})
    if observer.get("schema_version") != 1:
        raise RuntimeError("actor did not publish the requested observer handoff")
    path = receipt.with_name("benchmark-setup.json")
    if not path.is_file() or path.is_symlink() or path.stat().st_mode & 0o777 != 0o600:
        raise RuntimeError("actor did not publish a private benchmark setup handoff")
    handoff = json.loads(path.read_bytes())
    if (handoff.get("schema_version") != 1 or handoff.get("campaign") != campaign_identity(nonce)
            or handoff.get("owner_receipt_sha256") != sha256(raw).hexdigest()):
        raise RuntimeError("benchmark setup handoff does not bind the host, campaign and receipt")

    manifest_bytes = packet_members["manifest.json"]
    manifest = json.loads(manifest_bytes)
    files = manifest["files"]
    manifest_sha, files_sha = sha256(manifest_bytes).hexdigest(), canonical_digest(files)
    identity = dict(owner.get("input_identity", {}))
    snapshot_id = identity.pop("snapshot_id", None)
    table = identity.get("table_id")
    if not isinstance(table, str) or not re.fullmatch(
        r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", table
    ):
        raise RuntimeError("benchmark owner receipt has an invalid table identity")
    workspace = f"preview-{run_id}"
    pin = owner.get("fixture_pin", {})
    if (
        owner.get("fixture_profile") != "benchmark-orders"
        or handoff.get("fixture_run_id") != run_id
        or observer.get("bucket") != f"arco-preview-{run_id}"
        or observer.get("prefix") != f"tenant=tenant1/workspace={workspace}/tables/{table}/"
        or observer.get("paths") != [member["path"] for member in files]
        or observer.get("clock") != "host-monotonic"
        or observer.get("owner_request_id_header") != "x-request-id"
        or observer.get("journal") != str(receipt.with_name("arco-provider-attempts.jsonl"))
        or owner.get("control_socket") != str(receipt.with_name("control.sock"))
        or handoff.get("fixture_manifest_sha256") != manifest_sha
        or pin.get("manifest_sha256") != manifest_sha
        or handoff.get("fixture_files_sha256") != files_sha
        or pin.get("files_sha256") != files_sha
        or pin.get("fixture") != manifest["fixture"]
        or pin.get("manifest_version") != manifest["manifest_version"]
        or pin.get("delta_table_id") != manifest["delta"]["table_id"]
        or pin.get("delta_version") != manifest["delta"]["version"]
        or identity.get("tenant") != "tenant1" or identity.get("workspace") != workspace
        or identity.get("delta_table_id") != manifest["delta"]["table_id"]
        or identity.get("delta_version") != manifest["delta"]["version"]
        or identity.get("manifest_sha256") != files_sha
        or identity.get("byte_size") != sum(member["byte_size"] for member in files)
        or snapshot_id != canonical_digest(identity)
        or owner.get("manifest") != files
    ):
        raise RuntimeError("benchmark setup handoff does not bind the launched fixture and packet")

    seed = handoff.get("seed", {})
    start, end = seed.get("start_ns"), seed.get("end_ns")
    if (type(start) is not int or type(end) is not int
            or not 0 < launch_ns <= start < end < time.clock_gettime_ns(time.CLOCK_MONOTONIC)):
        raise RuntimeError("benchmark seed interval is outside the actor launch")
    prep = handoff.get("reader_a", {})
    if prep.get("principal") != "user_reader" or prep.get("input_identity") != owner["input_identity"]:
        raise RuntimeError("benchmark readiness preparation does not bind reader A and the fixture")


def admit_observer(receipt, nonce, run_id, packet_members, launch_ns):
    check_observer_handoff(receipt, nonce, run_id, packet_members, launch_ns)
    fd = os.open(receipt.with_name("observer-admitted"), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)


def run(actor, axon, orders_fixture, serve, storage_parent, benchmark_packet=None,
        observer=False, campaign_nonce=None):
    observer_options(benchmark_packet, serve, observer, campaign_nonce)
    repo = Path(__file__).resolve().parents[3]
    subprocess.run(["git", "-C", str(repo), "merge-base", "--is-ancestor", ARCO_BASE, "HEAD"],
                   check=True)
    test, fixture_env = fixture_actor(orders_fixture, benchmark_packet)
    inventory = subprocess.check_output([actor, "--list", "--exact", test], text=True)
    if f"{test}: test" not in inventory.splitlines():
        raise ValueError(f"{actor} does not contain {test}; build the fixture actor with --features aws")
    verified = benchmark_packet_members(benchmark_packet) if benchmark_packet else None
    run_id = uuid4().hex
    directory = Path(tempfile.mkdtemp(dir="/tmp", prefix="arco-preview-")).resolve()
    print(directory, flush=True)
    data = directory / "data" if storage_parent is None else Path(
        tempfile.mkdtemp(dir=storage_parent.resolve(strict=True), prefix="arco-preview-minio-")
    )
    for name in verified or (ORACLE_FILES if axon else ORDERS_FILES):
        destination = directory / "oracle" / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        if verified:
            data_bytes = verified[name]
        elif axon:
            data_bytes = git(axon, "show", f"{AXON}:{ORACLE}/{name}")
        else:
            size = ORDERS_FILES[name]
            with (orders_fixture / name).open("rb") as member:
                data_bytes = member.read(size + 1)
            if len(data_bytes) != size:
                raise ValueError(f"orders fixture {name} must be {size} bytes")
        destination.write_bytes(data_bytes)

    # Start with an allowlist so inherited proxy, S3 and identity settings cannot route requests.
    env = {"PATH": os.environ["PATH"]}
    key = subprocess.run(["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"],
                         env=env, capture_output=True, check=True).stdout
    public = subprocess.check_output(["openssl", "pkey", "-pubout"], input=key, env=env)
    (directory / "issuer.pub.pem").write_bytes(public)
    user, password = "preview-" + run_id, secrets.token_hex(32)
    bucket = "arco-preview-" + run_id
    log = directory / "minio.log"
    certs = directory / "certs"
    certs.mkdir()
    with child(["minio", "server", "--address", "127.0.0.1:0", "--console-address", "127.0.0.1:0",
                "--certs-dir", str(certs), str(data)],
               dict(env, MINIO_ROOT_USER=user, MINIO_ROOT_PASSWORD=password,
                    MINIO_UPDATE="off", MINIO_BROWSER="off"), log) as minio:
        endpoint = minio_endpoint(minio, log)
        create_private_bucket(endpoint, bucket, user, password, env)
        with actor.open("rb") as binary:
            binary_sha = sha256()
            for chunk in iter(lambda: binary.read(1024 * 1024), b""):
                binary_sha.update(chunk)
        source = {
            "arco_base": ARCO_BASE,
            "checkout_head": git(repo, "rev-parse", "HEAD").decode().strip(),
            "checkout_status": git(repo, "status", "--porcelain").decode().splitlines(),
            "actor_path": str(actor),
            "actor_sha256": binary_sha.hexdigest(),
            "fixture_profile": "benchmark-orders" if benchmark_packet else "snappy" if axon else "orders",
            "axon_oracle": AXON if axon else None,
            "orders_fixture": str(orders_fixture) if orders_fixture else None,
            "minio_origin": endpoint,
            "minio_data_directory": str(data),
            "anonymous_bucket_list": 403,
            "bucket_versioning": "Enabled",
        }
        if benchmark_packet:
            source["benchmark_orders_packet"] = str(benchmark_packet)
        (directory / "source.json").write_text(json.dumps(source, indent=2) + "\n")
        actor_env = dict(env, AWS_ENDPOINT=endpoint, AWS_ALLOW_HTTP="true", AWS_REGION="us-east-1",
                         AWS_ACCESS_KEY_ID=user, AWS_SECRET_ACCESS_KEY=password,
                         ARCO_PREVIEW_RUN=run_id, ARCO_PREVIEW_DIRECTORY=str(directory),
                         ARCO_PREVIEW_PRIVATE_KEY=key.decode())
        actor_env.update(fixture_env)
        if observer:
            actor_env["ARCO_PREVIEW_OBSERVER"] = "1"
        if campaign_nonce is not None:
            actor_env["ARCO_PREVIEW_CAMPAIGN_NONCE"] = campaign_nonce
        if serve:
            actor_env["ARCO_PREVIEW_SERVE"] = "1"
        actor_log = directory / "owner.log"
        try:
            launch_ns = time.clock_gettime_ns(time.CLOCK_MONOTONIC) if observer else None
            with child([actor, "--ignored", "--exact", test], actor_env, actor_log) as owner:
                receipt = directory / "receipt.json"
                deadline = time.monotonic() + 120
                while not receipt.exists() and owner.poll() is None and minio.poll() is None:
                    if time.monotonic() >= deadline:
                        raise RuntimeError(f"owner qualification timed out; see {actor_log}")
                    time.sleep(0.05)
                if not receipt.exists():
                    raise RuntimeError(f"owner qualification failed; see {actor_log}")
                if observer:
                    admit_observer(receipt, campaign_nonce, run_id, verified, launch_ns)
                print(receipt, flush=True)
                shutdown_deadline = deadline + (3600 if serve else 0)
                while owner.poll() is None and minio.poll() is None:
                    if time.monotonic() >= shutdown_deadline:
                        raise RuntimeError(f"fixture did not shut down on time; see {actor_log}")
                    time.sleep(0.2)
                if owner.poll() != 0:
                    raise RuntimeError(f"fixture process failed; see {actor_log} and {log}")
        finally:
            if serve:
                for name in ("reader-a.jwt", "reader-b.jwt", "activation.jwt"):
                    (directory / name).unlink(missing_ok=True)


def control(path, command, origin=None, recorder_pid=None):
    if command == "observe":
        match = re.fullmatch(r"http://127\.0\.0\.1:([1-9][0-9]{0,4})", origin or "")
        if not match or not 1024 < int(match[1]) <= 65535:
            raise ValueError("observe requires a canonical http://127.0.0.1:<port> origin")
        if type(recorder_pid) is not int or not 1 < recorder_pid <= (1 << 31) - 1:
            raise ValueError("observe requires --recorder-pid")
        command += f" {origin} {recorder_pid}"
    elif origin is not None or recorder_pid is not None:
        raise ValueError("an observer origin and recorder PID are only valid with observe")
    with socket.socket(socket.AF_UNIX) as connection:
        connection.settimeout(20)
        connection.connect(str(path))
        connection.sendall((command + "\n").encode())
        connection.shutdown(socket.SHUT_WR)
        with connection.makefile() as reply:
            result = reply.readline().strip()
        if result not in {"204", "observing", "stopped"} and not result.isdecimal():
            raise RuntimeError("fixture control failed")
        print(result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    launch = sub.add_parser("run")
    launch.add_argument("--actor", required=True, type=Path)
    fixture = launch.add_mutually_exclusive_group(required=True)
    fixture.add_argument("--axon", type=Path, help="local Axon clone for the default Snappy fixture")
    fixture.add_argument("--orders-fixture", type=Path, help="local directory with the pinned orders v0 files")
    fixture.add_argument("--benchmark-orders-packet", type=Path,
                         help="root of the reviewed benchmark packet with manifest.json and delta/")
    launch.add_argument("--serve", action="store_true")
    launch.add_argument("--observer", action="store_true",
                        help="allow loopback observer handoff after benchmark admission")
    launch.add_argument("--campaign-nonce", help="external campaign nonce for the private Linux handoff")
    launch.add_argument("--storage-parent", type=Path, help="filesystem for retained MinIO data")
    command = sub.add_parser("control")
    command.add_argument("socket", type=Path)
    command.add_argument("command", choices=("revoke", "restore", "count", "observe", "stop"))
    command.add_argument("origin", nargs="?")
    command.add_argument("--recorder-pid", type=int)
    args = parser.parse_args()
    if args.mode == "run":
        try:
            observer_options(args.benchmark_orders_packet, args.serve, args.observer, args.campaign_nonce)
        except ValueError as error:
            parser.error(str(error))

        def shutdown(_signal, _frame):
            raise SystemExit(143)

        signal.signal(signal.SIGTERM, shutdown)
        run(args.actor.resolve(strict=True), args.axon.resolve(strict=True) if args.axon else None,
            args.orders_fixture.resolve(strict=True) if args.orders_fixture else None,
            args.serve, args.storage_parent, args.benchmark_orders_packet, args.observer, args.campaign_nonce)
    else:
        try:
            control(args.socket, args.command, args.origin, args.recorder_pid)
        except ValueError as error:
            parser.error(str(error))


if __name__ == "__main__":
    main()
