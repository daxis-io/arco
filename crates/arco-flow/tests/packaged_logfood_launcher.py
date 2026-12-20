"""Scenario controller for the packaged synthetic Flow Logfood process proof.

Runs the packaged binaries against loopback MinIO on one guest. Every artifact the run executes or
imports is checked against a digest pinned in this file before use, so the proof does not trust
self-reported hashes. The run asserts the owner-side behavior it claims and retains only
allowlisted, redacted evidence. Nothing here contacts a provider or a live Workspace.

Trust anchors pinned below: pristine integrated head dccace52 (git tree b01eb725), the two
proof-only overlay files, the product binaries, the overlay test binary, the MinIO executable,
the eight wheels for the scoped Delta and DataFusion readers, and the #620 helper modules from
commit ea4ff1d4.

Credentials and seed material live only in a transient 0700 scratch directory that is removed at
the end of the run. Retained evidence is built from an allowlist and contains no raw logs.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import ipaddress
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock, Thread
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

# --- topology -----------------------------------------------------------------------------------

LOOPBACK = "127.0.0.1"
API_PORT = 5187
DISPATCHER_PORT = 5188
SWEEPER_PORT = 5189
RECONCILER_PORT = 5190
COMPACTOR_PORT = 5191
INGRESS_PORT = 5198
DISPATCH_TARGET_PORT = 5199
CONTROL_PORT = 5200
S3_PORT = 9000
MINIO_CONSOLE_PORT = 9001
STACK_PORTS = (
    API_PORT, DISPATCHER_PORT, SWEEPER_PORT, RECONCILER_PORT, COMPACTOR_PORT,
    INGRESS_PORT, DISPATCH_TARGET_PORT, CONTROL_PORT, S3_PORT, MINIO_CONSOLE_PORT,
)

TENANT = "tenant1"
WORKSPACE = "workspace1"
TASK = "analytics.surface_usage_hourly"
TRANSFORM = "95b6a9fab555dc8e0d535249da21f2083a5b746a3c16aab58b4db4540dece521"
INGRESS_TOKEN = "ingress-secret"
DISPATCH_SECRET = "local-secret"
TASK_SECRET = "logfood-task-secret-0123456789abcdef-proof"
INTERNAL_ISSUER = "https://issuer.logfood-internal.test"
INTERNAL_AUDIENCE = "arco-orch-compactor"
INTERNAL_SUBJECT = "logfood-proof-operator"
INTERNAL_SECRET = "logfood-internal-hs256-secret-0123456789abcdef"
JWT_ISSUER = "https://issuer.table-read.test"  # the overlay test JWT_ISSUER (RS256 verification)
JWT_AUDIENCE = "arco-table-read"  # the overlay test JWT_AUDIENCE (RS256 verification)
ACTIVITY_BATCH = "/api/v1/event-streams/query-activity/events/batch"
PINS = "/api/v1/event-streams/query-activity/pins"
USAGE = "/api/v1/usage/hourly"
RECEIPT = USAGE + "/receipt"
NETWORK_TIMEOUT = 60
PATH_ENV = "/usr/local/bin:/usr/bin:/bin"

# --- trust anchors (pinned; see module docstring) -----------------------------------------------

# Source pins follow the harness base, polly/logfood-proof-worker (#620 head). They are deterministic
# git/SHA-256 values of the source tree and overlay bytes only; they do not attest any binary.
PRISTINE_HEAD = "63b25bf6fe2fecdc6d14f71c7d6d135c1d39fb6b"  # landed #620 squash on main (tree identical to stack base 598c06c1)
PRISTINE_TREE = "5b4a9ca45a9e637407cb4a41ac37cf4b23883ebc"
HELPER_COMMIT = "c553b1ecdfc78c10f8616e0ec1b782ecc69be163"
HELPER_MODULES = {
    "packaged_logfood_worker.py": "7a660d60cdc016639f911388de88626ba9d094a28fef664c13a81cd0063444a5",
    "packaged_logfood_proxy.py": "8b71643fb5d0a570a634507f1fd5fe37daf58af8f9b35c99e9eab0643d8c77a4",
    "representative_callback_proxy.py": "e4603b73e0ef354bf2205cb4ae33dbfcbc8dd8df6d3d5a404fe7840df3d6fd1a",
}
OVERLAY_FILES = {
    "crates/arco-api/tests/support/packaged_logfood.rs": "aa30acfcfed55615c57cca5056de801308ed7b9b861abd506958dc9f20b34274",
    "crates/arco-api/tests/unity_catalog_table_read_production.rs": "f4054281a25639a1ea9df4e117c306a4713366fb1580f95d786ee2d410f19caf",
}
# Binary identities from the landed-commit guest build (sourceCommit 63b25bf6, pristine tree 5b4a9ca4,
# receipt sha256 b444a6b4...). The five product binaries are byte-identical to the stack build of 598c06c1.
# The overlay test binary differs from the stack build (428b9a4c...) because it embeds the checkout path:
# the stack build used src/pristine and the landed build used src/landed. Stack provenance is kept in
# the commit history (e74377be); it is not relabelled here.
BUILD_RECEIPT_SHA256 = "b444a6b443e81082158274c7caf64361896f7138e952c0853346cb0f341f7c4e"  # landed guest build receipt
PRODUCT_BINARIES = {
    "arco-api": "141595de59dbaef5b539c81c104f52f228dae7a61ff43311bd77264c6d171c41",
    "arco_flow_automation_reconciler": "9964abd956ab83007ac295ed3758b3fd61e77ee7bc510f4cf37119306be2f322",
    "arco_flow_dispatcher": "4dde04ac6332eb18aafa5090adb9f6253bb8d528dd0968945ebcf489f7e87166",
    "arco_flow_sweeper": "88b2b3ea91e975b2020fd195459ba64be4200b3351e048cb009668659313ae9a",
    "arco_flow_compactor": "7b1fecb5aa5424b750b5a5a7db127017ad779c7a284937dac8621d4bc6645b25",
}
TEST_BINARY_SHA256 = "768f12a9567808720bacbe6f3996b3b9152bbfd9713f96aab546ff4588843a43"  # landed overlay test binary
MINIO_SHA256 = "2fd48aa1ba7c667fb381141c16ac874592af09183a38d40eb25b8383a19e3c0c"
WHEELS = {
    "Deprecated-1.2.18-py2.py3-none-any.whl": "bd5011788200372a32418f888e326a09ff80d0214bd961147cfed01b5c018eec",
    "arro3_core-0.9.1-cp311-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl": "2b0dd4f5a064c05304c3027e999bbc194015719f499a2b9d01bfa71f4ed57795",
    "cloudpickle-3.1.3-py3-none-any.whl": "1654f4f18e416447210a63c5c25a135d65a292156aa5fa519dfa4baf7726dddb",
    "datafusion-55.0.0-cp310-abi3-manylinux_2_28_x86_64.whl": "4901c5ab4f77e6f808550e8effaa643f0a6b6b28f5dcacc883485f4825eff39d",
    "deltalake-1.2.1-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl": "21ba497201450bbf4ded349264b4a024e3fd55631104ae1e81c385c8ccf348a0",
    "pyarrow-26.0.1-cp311-cp311-manylinux_2_28_x86_64.whl": "39cb0f2418282c24bea6ceda77b03e5a8f0a5766b63a8bf194d4e2a2c423548c",
    "typing_extensions-4.16.0-py3-none-any.whl": "481caa481374e813c1b176ada14e97f1f67a4539ce9cfeb3f350d78d6370c2e8",
    "wrapt-1.17.3-cp311-cp311-manylinux1_x86_64.manylinux_2_28_x86_64.manylinux_2_5_x86_64.whl": "b32888aad8b6e68f83a8fdccbf3165f5469702a7544472bdf41f582970ed3311",
}


class ProofRefusal(RuntimeError):
    """A proof precondition failed. The run stops before it can claim the behavior."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ProofRefusal(message)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_digest(label: str, path: Path, expected: str) -> str:
    require(path.is_file(), f"{label} is missing")
    actual = sha256_file(path)
    require(actual == expected, f"{label} digest mismatch: expected {expected[:12]} got {actual[:12]}")
    return actual


# --- configuration and environments -------------------------------------------------------------


@dataclass
class Config:
    bin_dir: Path  # packaged product binaries pinned in PRODUCT_BINARIES
    test_bin: Path  # overlay test executable pinned in TEST_BINARY_SHA256
    minio_bin: Path  # MinIO executable pinned in MINIO_SHA256
    module_dir: Path  # worker, proxy and callback modules pinned in HELPER_MODULES
    out_dir: Path  # retained evidence root; created fresh, mode 0700
    pylib: Path  # wheel directory pinned in WHEELS
    overlay_dir: Path  # overlay tree root holding the two proof-only files
    s3_ak: str = "logfood-local"
    s3_sk: str = "logfood-local-secret"
    bucket: str = "arco-logfood-local"
    site: Path = Path(".")  # fresh extraction of the verified wheels; set per run
    extra: dict[str, str] = field(default_factory=dict)

    @property
    def root(self) -> str:
        return f"s3://{self.bucket}"

    @property
    def s3_endpoint(self) -> str:
        return f"http://{LOOPBACK}:{S3_PORT}"


def sanitized_env(scratch: Path) -> dict[str, str]:
    """The only environment a child process receives: no inherited credentials or config."""
    return {
        "PATH": PATH_ENV,
        "LANG": "C.UTF-8",
        "HOME": str(scratch),
        "TMPDIR": str(scratch),
        "PYTHONNOUSERSITE": "1",
    }


def aws_env(config: Config, scratch: Path) -> dict[str, str]:
    return {
        **sanitized_env(scratch),
        "AWS_ACCESS_KEY_ID": config.s3_ak,
        "AWS_SECRET_ACCESS_KEY": config.s3_sk,
        "AWS_REGION": "us-east-1",
        "AWS_DEFAULT_REGION": "us-east-1",
        "AWS_ENDPOINT_URL": config.s3_endpoint,
        "AWS_ALLOW_HTTP": "true",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_CONFIG_FILE": "/dev/null",
        "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
        "NO_PROXY": f"{LOOPBACK},localhost",
    }


def base_env(config: Config, scratch: Path) -> dict[str, str]:
    """One loopback profile for every product process, built from explicit values only."""
    return {
        **aws_env(config, scratch),
        "PYTHONPATH": str(config.pylib),
        "ARCO_STORAGE_BUCKET": config.root,
        "ARCO_TENANT_ID": TENANT,
        "ARCO_WORKSPACE_ID": WORKSPACE,
        "ARCO_ENVIRONMENT": "prod",
        "ARCO_API_PUBLIC": "false",
        "ARCO_DEBUG": "false",
        "ARCO_BIND_IP": LOOPBACK,
        "ARCO_FLOW_BIND_IP": LOOPBACK,
        "ARCO_JWT_ISSUER": JWT_ISSUER,
        "ARCO_JWT_AUDIENCE": JWT_AUDIENCE,
        "ARCO_JWT_PUBLIC_KEY_PATH": str(scratch / "rs256-public.pem"),
        "ARCO_TASK_TOKEN_SECRET": TASK_SECRET,
        "ARCO_TASK_TOKEN_ISSUER": "reference",
        "ARCO_TASK_TOKEN_AUDIENCE": "arco-worker",
        "ARCO_TASK_TOKEN_TTL_SECS": "3600",
        "ARCO_FLOW_TASK_TOKEN_SECRET": TASK_SECRET,
        "ARCO_FLOW_TASK_TOKEN_ISSUER": "reference",
        "ARCO_FLOW_TASK_TOKEN_AUDIENCE": "arco-worker",
        "ARCO_FLOW_TASK_TOKEN_TTL_SECS": "3600",
        "ARCO_FLOW_WORKER_TRANSPORT": "http",
        "ARCO_FLOW_HTTP_INGRESS_URL": f"http://{LOOPBACK}:{INGRESS_PORT}/accept",
        "ARCO_FLOW_HTTP_INGRESS_TOKEN": INGRESS_TOKEN,
        "ARCO_FLOW_DISPATCH_TARGET_URL": f"http://{LOOPBACK}:{DISPATCH_TARGET_PORT}/dispatch",
        "ARCO_FLOW_WORKER_DISPATCH_SECRET": DISPATCH_SECRET,
        "ARCO_FLOW_CALLBACK_BASE_URL": f"http://{LOOPBACK}:{API_PORT}",
        "ARCO_CONTROL_STORE_OPERATOR_ENDPOINTS": "true",
        "ARCO_CONTROL_STORE_OPERATOR_GROUP": "arco-operators",
        "ARCO_UNITY_CATALOG_ENABLED": "true",
        "ARCO_UNITY_CATALOG_TABLE_READS_ENABLED": "true",
        "ARCO_HTTP_PORT": str(API_PORT),
    }


def write_private(path: Path, text: str) -> Path:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(text)
    return path


# --- HTTP clients: loopback only, no environment proxies, no redirects ---------------------------


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_args: Any, **_kwargs: Any) -> None:
        return None  # a 3xx answer reaches the caller as an error; it is never followed


OPENER = build_opener(ProxyHandler({}), _NoRedirect())


def loopback_url(url: str) -> str:
    parsed = urlparse(url)
    require(parsed.scheme == "http" and parsed.hostname == LOOPBACK, "non-loopback URL refused")
    return url


def http(
    method: str,
    url: str,
    token: str | None = None,
    payload: Any = None,
    expected: int | tuple[int, ...] = 200,
) -> tuple[int, Any]:
    loopback_url(url)
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    data = None if payload is None else json.dumps(payload).encode()
    req = Request(url, data=data, headers=headers, method=method)
    try:
        with OPENER.open(req, timeout=NETWORK_TIMEOUT) as r:
            status, body = r.status, r.read()
    except HTTPError as e:
        status, body = e.code, e.read()
    want = (expected,) if isinstance(expected, int) else expected
    require(status in want, f"{method} {urlparse(url).path} -> {status}")
    return status, (json.loads(body) if body else None)


def http_raw(method: str, url: str, token: str) -> bytes:
    """A direct owner read that returns the exact response bytes. Used only outside the hold."""
    loopback_url(url)
    req = Request(url, headers={"Authorization": "Bearer " + token}, method=method)
    with OPENER.open(req, timeout=NETWORK_TIMEOUT) as r:
        require(r.status == 200, f"direct owner read returned {r.status}")
        return r.read()


def status_only(url: str) -> int:
    """Return the status a loopback GET receives without following redirects."""
    loopback_url(url)
    try:
        with OPENER.open(Request(url, method="GET"), timeout=NETWORK_TIMEOUT) as r:
            return r.status
    except HTTPError as e:
        return e.code


def ready(url: str, deadline_s: float = 60.0) -> None:
    loopback_url(url)
    end = time.monotonic() + deadline_s
    while time.monotonic() < end:
        try:
            with OPENER.open(url, timeout=1) as r:
                if r.status == 200:
                    return
        except (URLError, TimeoutError, OSError):
            time.sleep(0.2)
    raise ProofRefusal(f"readiness deadline: {urlparse(url).path}")


# --- listeners: every stack port must be loopback and owned by the expected process --------------


def _hex_ip(value: str) -> str:
    """Decode a /proc/net/tcp address: IPv4 is one little-endian word, IPv6 four of them."""
    raw = bytes.fromhex(value)
    if len(raw) == 4:
        return str(ipaddress.IPv4Address(raw[::-1]))
    return str(ipaddress.IPv6Address(b"".join(raw[i:i + 4][::-1] for i in range(0, 16, 4))))


def listening_sockets() -> list[dict[str, Any]]:
    """Read LISTEN sockets from /proc and resolve each socket inode to its owning pid."""
    entries: list[dict[str, Any]] = []
    for proto in ("tcp", "tcp6"):
        try:
            lines = Path(f"/proc/net/{proto}").read_text().splitlines()[1:]
        except OSError:
            continue
        for line in lines:
            fields = line.split()
            if fields[3] != "0A":  # TCP_LISTEN
                continue
            ip_hex, port_hex = fields[1].split(":")
            entries.append({"ip": _hex_ip(ip_hex), "port": int(port_hex, 16), "inode": fields[9]})
    inode_to_pid: dict[str, int] = {}
    for fd_dir in Path("/proc").glob("[0-9]*/fd"):
        try:
            pid = int(fd_dir.parent.name)
            for link in fd_dir.iterdir():
                target = os.readlink(link)
                if target.startswith("socket:["):
                    inode_to_pid.setdefault(target[8:-1], pid)
        except OSError:
            continue
    for entry in entries:
        entry["pid"] = inode_to_pid.get(entry["inode"], -1)
        del entry["inode"]
    return entries


def process_name(pid: int) -> str:
    try:
        cmd = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")[0]
        return Path(cmd.decode()).name
    except OSError:
        return "?"


def await_listeners(expected: dict[int, int], watch: tuple[int, ...], deadline_s: float = 20.0) -> list[dict[str, Any]]:
    """Wait for the expected listeners to bind; wrong owners or non-loopback binds still refuse at once."""
    end = time.monotonic() + deadline_s
    while True:
        try:
            return check_listeners(expected, watch)
        except ProofRefusal as error:
            if "absent" not in str(error) or time.monotonic() >= end:
                raise
            time.sleep(0.2)


def check_listeners(expected: dict[int, int], watch: tuple[int, ...] = STACK_PORTS) -> list[dict[str, Any]]:
    """Fail closed on a watched port with a non-loopback listener, a foreign owner, or a gap."""
    seen: list[dict[str, Any]] = []
    sockets = listening_sockets()
    for port in watch:
        matches = [s for s in sockets if s["port"] == port]
        if port not in expected:
            require(not matches, f"unexpected listener on watched port {port}")
            continue
        require(bool(matches), f"expected listener on port {port} is absent")
        for m in matches:
            require(ipaddress.ip_address(m["ip"]).is_loopback,
                    f"listener on port {port} bound to {m['ip']}, not loopback")
            require(m["pid"] == expected[port], f"listener on port {port} is owned by an unexpected process")
            seen.append({"port": port, "ip": m["ip"], "process": process_name(m["pid"])})
    return seen


# --- process control ----------------------------------------------------------------------------


class Procs:
    def __init__(self, out_dir: Path) -> None:
        # Raw subprocess logs are private from the first byte: a protected sibling, never the output dir.
        self.raw_dir = out_dir.parent / f"{out_dir.name}-raw-private"
        self.raw_dir.mkdir(mode=0o700)
        self.items: dict[str, subprocess.Popen[bytes]] = {}
        self.started: list[str] = []
        self.argv_names: dict[str, str] = {}
        self.logs: list[Any] = []
        self.reaped: list[dict[str, Any]] = []

    def start(self, name: str, argv: list[str], env: dict[str, str]) -> subprocess.Popen[bytes]:
        log = (self.raw_dir / f"{name}.log").open("wb")
        self.logs.append(log)
        proc = subprocess.Popen(argv, env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        self.items[name] = proc
        self.started.append(name)
        self.argv_names[name] = Path(argv[0]).name
        return proc

    def stop(self, name: str) -> None:
        proc = self.items.pop(name)
        proc.terminate()
        self._reap(name, proc)

    def _reap(self, name: str, proc: subprocess.Popen[bytes]) -> None:
        try:
            code = proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            code = proc.wait(timeout=15)
        self.reaped.append({"process": name, "exitCode": code})

    def stop_all(self) -> None:
        for name in list(self.items):
            self.stop(name)
        for log in self.logs:
            log.close()

    def all_reaped(self) -> bool:
        return sorted(self.started) == sorted(r["process"] for r in self.reaped)


class Servers:
    """Loopback HTTP servers owned by the launcher; each is shut down and closed explicitly."""

    def __init__(self) -> None:
        self.items: list[ThreadingHTTPServer] = []

    def add(self, server: ThreadingHTTPServer) -> ThreadingHTTPServer:
        self.items.append(server)
        Thread(target=server.serve_forever, daemon=True).start()
        return server

    def close(self) -> None:
        for server in self.items:
            server.shutdown()
            server.server_close()
        self.items.clear()


# --- seeded state, queue, dispatch target and the scoped output writer --------------------------


def validate_staged(evidence: dict[str, Any], object_path: str, parquet: bytes) -> dict[str, Any]:
    """Accept only the structured read-back contract, and only when it matches the staged bytes."""
    for field_name in ("readBackSha256", "readBackByteSize", "objectVersion"):
        require(field_name in evidence, f"staged output evidence is missing {field_name}")
    require(evidence.get("objectPath") == object_path, "scoped writer reported a different object path")
    version = evidence["objectVersion"]
    require(isinstance(version, str) and bool(version.strip()), "staged object version is blank")
    require(type(evidence["readBackByteSize"]) is int, "read-back byte size is not an integer")
    require(evidence["readBackByteSize"] == len(parquet), "read-back byte size differs from the staged Parquet")
    require(evidence["readBackSha256"] == sha256_bytes(parquet), "read-back SHA-256 differs from the staged Parquet")
    return {
        "readBackSha256": evidence["readBackSha256"],
        "readBackByteSize": evidence["readBackByteSize"],
        "objectVersion": version,
    }


class StageOutput:
    """Scoped object writer: the test-only put helper reads the staged object back itself."""

    def __init__(self, config: Config, scratch: Path, env: dict[str, str]) -> None:
        self.config = config
        self.scratch = scratch
        self.env = env
        self.count = 0
        self.staged: list[dict[str, Any]] = []
        self.refusals: list[str] = []
        self.tamper_next = False

    def __call__(self, object_path: str, parquet: bytes) -> dict[str, Any]:
        run_id = Path(object_path).stem
        self.count += 1
        local = self.scratch / f"output-{self.count}.parquet"
        local.write_bytes(parquet)
        out_json = self.scratch / f"output-{self.count}.json"
        env = {
            **self.env,
            "ARCO_DELTA_PROOF_BUCKET": self.config.root,
            "ARCO_LOGFOOD_RUN_ID": run_id,
            "ARCO_LOGFOOD_PARQUET_FILE": str(local),
            "ARCO_LOGFOOD_OUTPUT_JSON": str(out_json),
        }
        run_test(self.config, "packaged_logfood::packaged_logfood_put_output", env)
        evidence = json.loads(out_json.read_text())
        if self.tamper_next:
            # Adverse case: the read-back length differs from the staged Parquet.
            self.tamper_next = False
            evidence = {**evidence, "readBackByteSize": evidence["readBackByteSize"] + 1}
        try:
            staged = validate_staged(evidence, object_path, parquet)
        except ProofRefusal as error:
            self.refusals.append(str(error))
            raise
        self.staged.append({"objectPath": object_path, **staged})
        return staged


def run_test(config: Config, name: str, env: dict[str, str]) -> None:
    result = subprocess.run(
        [str(config.test_bin), "--ignored", "--exact", name, "--nocapture"],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=600, check=False,
    )
    require(result.returncode == 0, f"test helper {name.rsplit('::', 1)[-1]} exited {result.returncode}")


class Queue:
    """Ingress that stores dispatch envelopes on disk, and a control drain that delivers them."""

    def __init__(self, root: Path) -> None:
        self.pending = root / "pending"
        self.done = root / "done"
        for p in (self.pending, self.done):
            p.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.lock = Lock()

    def accept(self, headers: dict[str, str], body: bytes) -> int:
        lowered = {k.lower(): v for k, v in headers.items()}
        if lowered.get("authorization") != f"Bearer {INGRESS_TOKEN}":
            return 403
        task = json.loads(body)
        name = sha256_bytes(task["taskId"].encode()) + ".json"
        path = self.pending / name
        if path.exists() or (self.done / name).exists():
            return 409
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(body)
            f.flush()
            os.fsync(f.fileno())
        return 202

    def drain(self, deliver: Any) -> int:
        delivered = 0
        with self.lock:
            for path in sorted(self.pending.glob("*.json")):
                task = json.loads(path.read_text())
                status = deliver(task["body"].encode(), dict(task.get("headers") or {}))
                require(status in (200, 202, 204), f"dispatch target returned {status}")
                os.link(path, self.done / path.name)
                os.unlink(path)
                delivered += 1
        return delivered

    def envelope_for(self, run_id: str) -> dict[str, Any]:
        matches = [json.loads(json.loads(p.read_text())["body"]) for p in self.pending.glob("*.json")]
        matches = [e for e in matches if e.get("runId") == run_id]
        require(len(matches) == 1, f"expected one pending envelope for the run, found {len(matches)}")
        return matches[0]


def make_dispatch_target(
    queue: Queue, worker: Any, config: Config, scratch: Path, env: dict[str, str], servers: Servers,
) -> tuple[ThreadingHTTPServer, list[dict[str, Any]]]:
    stage = StageOutput(config, scratch, env)
    results: list[dict[str, Any]] = []
    source_token_file = scratch / "reader.token"

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args: object) -> None:
            pass

        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            if self.path != "/dispatch" or self.headers.get("X-Arco-Dispatch-Secret") != DISPATCH_SECRET:
                self.send_response(403)
                self.end_headers()
                return
            envelope = json.loads(body)
            try:
                evidence = worker.run_dispatch(
                    envelope, api_port=API_PORT, source_token_file=source_token_file, stage_output=stage,
                )
            except Exception:
                # Fail closed: no completion is sent, and the error text is never echoed back.
                self.send_response(500)
                self.end_headers()
                return
            results.append(evidence)
            self.send_response(204)
            self.end_headers()

    server = servers.add(ThreadingHTTPServer((LOOPBACK, DISPATCH_TARGET_PORT), Handler))
    server.stage = stage  # type: ignore[attr-defined]
    return server, results


def make_control_and_ingress(queue: Queue, servers: Servers) -> None:
    class Ingress(BaseHTTPRequestHandler):
        def log_message(self, *_args: object) -> None:
            pass

        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            status = queue.accept(dict(self.headers.items()), body) if self.path == "/accept" else 404
            self.send_response(status)
            self.end_headers()

    class Control(BaseHTTPRequestHandler):
        def log_message(self, *_args: object) -> None:
            pass

        def do_POST(self) -> None:
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            if self.path != "/drain":
                self.send_response(404)
                self.end_headers()
                return

            def deliver(body: bytes, headers: dict[str, str]) -> int:
                req = Request(
                    loopback_url(f"http://{LOOPBACK}:{DISPATCH_TARGET_PORT}/dispatch"),
                    data=body, headers={"Content-Type": "application/json", **headers}, method="POST",
                )
                try:
                    with OPENER.open(req, timeout=NETWORK_TIMEOUT) as response:
                        return response.status
                except HTTPError as error:
                    return error.code

            try:
                count = queue.drain(deliver)
            except ProofRefusal:
                self.send_response(502)
                self.end_headers()
                return
            data = json.dumps({"delivered": count}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    servers.add(ThreadingHTTPServer((LOOPBACK, INGRESS_PORT), Ingress))
    servers.add(ThreadingHTTPServer((LOOPBACK, CONTROL_PORT), Control))


# --- JWT, checkpoint and Delta helpers ----------------------------------------------------------


def hs256(secret: str, payload: dict[str, Any]) -> str:
    def enc(v: Any) -> bytes:
        return base64.urlsafe_b64encode(json.dumps(v, separators=(",", ":")).encode()).rstrip(b"=")

    msg = enc({"alg": "HS256", "typ": "JWT"}) + b"." + enc(payload)
    sig = base64.urlsafe_b64encode(hmac.digest(secret.encode(), msg, "sha256")).rstrip(b"=")
    return (msg + b"." + sig).decode()


def checkpoint_key(run_id: str) -> str:
    return f"tenant={TENANT}/workspace={WORKSPACE}/flow/usage-completions/{run_id}.json"


def s3_head(config: Config, scratch: Path, key: str) -> bool:
    r = subprocess.run(
        ["aws", "--endpoint-url", config.s3_endpoint, "s3api", "head-object", "--bucket", config.bucket, "--key", key],
        env=aws_env(config, scratch), capture_output=True, text=True, timeout=60, check=False,
    )
    if r.returncode == 0:
        return True
    if "404" in r.stderr or "NoSuchKey" in r.stderr or "Not Found" in r.stderr:
        return False
    raise ProofRefusal("object head failed unexpectedly")


def s3_read_json(config: Config, scratch: Path, key: str) -> dict[str, Any]:
    target = scratch / "checkpoint-read.json"
    subprocess.run(
        ["aws", "--endpoint-url", config.s3_endpoint, "s3", "cp", f"s3://{config.bucket}/{key}", str(target)],
        env=aws_env(config, scratch), check=True, timeout=60, capture_output=True,
    )
    data = json.loads(target.read_text())
    target.unlink()
    return data


_DELTA_READ_SCRIPT = r'''
import hashlib, json, os, sys
sys.path.insert(0, sys.argv[4])  # explicit wheel directory; the child runs isolated (-I)
from deltalake import DeltaTable
from datafusion import SessionContext

root, table_id, selection = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
opts = {
    "AWS_ENDPOINT_URL": os.environ["AWS_ENDPOINT_URL"],
    "AWS_ACCESS_KEY_ID": os.environ["AWS_ACCESS_KEY_ID"],
    "AWS_SECRET_ACCESS_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}
location = f"{root}/tenant=tenant1/workspace=workspace1/tables/{table_id}"
latest = DeltaTable(location, storage_options=opts).version()
versions = list(range(latest + 1)) if selection == "all" else selection
import deltalake, datafusion
result = {"latest": latest, "versions": {}, "modules": {
    "deltalake": os.path.relpath(deltalake.__file__, sys.argv[4]),
    "datafusion": os.path.relpath(datafusion.__file__, sys.argv[4]),
}}
for v in versions:
    dt = DeltaTable(location, version=v, storage_options=opts)
    ctx = SessionContext()
    ctx.from_arrow(dt.to_pyarrow_table(), "usage")
    rows = ctx.sql(
        "select workspace_id, hour_start_ms, surface_id, source_delta_version, executed from usage "
        "order by hour_start_ms, surface_id, source_delta_version"
    ).to_arrow_table().to_pylist()
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
    result["versions"][str(v)] = {"deltaVersion": dt.version(), "rows": rows, "rowDigestSha256": digest}
print(json.dumps(result, sort_keys=True))
'''


def delta_read(config: Config, scratch: Path, table_id: str, selection: Any) -> dict[str, Any]:
    script = scratch / "delta_read.py"  # transient scratch only; never retained
    script.write_text(_DELTA_READ_SCRIPT)
    out = subprocess.check_output(
        [sys.executable, "-I", str(script), config.root, table_id, json.dumps(selection), str(config.site)],
        env=aws_env(config, scratch), text=True, timeout=300, cwd=str(scratch),
    )
    result = json.loads(out)
    for name, module_path in result["modules"].items():
        require(not module_path.startswith(".."), f"{name} was loaded from outside the wheel directory")
    return result


def reconciler_env(base: dict[str, str], scratch: Path, owner_url: str, seed: dict[str, Any]) -> dict[str, str]:
    completion = {
        "owner_url": owner_url,
        "publisher_token_file": str(scratch / "publisher.token"),
        "reader_token_file": str(scratch / "usage-reader.token"),
        "source_reader_token_file": str(scratch / "reader.token"),
        "usage_table_id": seed["usageTableId"],
        "source_table_id": seed["activityTableId"],
        "hour_start_ms": seed["hourStartMs"],
        "transform_sha256": seed["transformSha256"],
    }
    return {**base, "ARCO_FLOW_PORT": str(RECONCILER_PORT), "ARCO_FLOW_USAGE_COMPLETION": json.dumps(completion)}


def rs256_public_key_pem(config: Config) -> str:
    """Extract the test RS256 public key from the pinned overlay test source."""
    text = (config.overlay_dir / "crates/arco-api/tests/unity_catalog_table_read_production.rs").read_text()
    match = re.search(
        r'const TEST_RSA_PUBLIC_KEY_PEM: &str = r"(-----BEGIN RSA PUBLIC KEY-----.*?-----END RSA PUBLIC KEY-----)";',
        text, re.S,
    )
    require(match is not None, "TEST_RSA_PUBLIC_KEY_PEM not found in the pinned overlay test source")
    return match.group(1) + "\n"


# --- trust anchors and source manifest ----------------------------------------------------------


def extract_wheel_members(wheels: list[tuple[str, bytes]], dest: Path) -> dict[str, str]:
    """Extract already-verified wheel bytes into a fresh directory. Refuses unsafe or ambiguous members."""
    import io
    import zipfile

    dest.mkdir(mode=0o700)
    owners: dict[str, str] = {}
    for name, data in wheels:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            for info in archive.infolist():
                member = info.filename
                parts = member.split("/")
                require(not member.startswith("/") and "\\" not in member
                        and all(part not in ("", ".", "..") for part in parts[:-1] if part) and ".." not in parts,
                        "wheel member path escapes the install root")
                require(((info.external_attr >> 16) & 0o170000) != 0o120000, "wheel member is a symlink")
                if info.is_dir():
                    continue
                require(member not in owners, "two wheels provide the same file")
                owners[member] = name
                target = dest / member
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(archive.read(info))  # zipfile checks the member CRC
    return owners


def extract_pinned_wheels(wheel_dir: Path, dest: Path) -> dict[str, str]:
    """Verify each pinned wheel's bytes, then extract them fresh. The installed tree is never trusted."""
    pairs = []
    for name, expected in WHEELS.items():
        data = (wheel_dir / name).read_bytes()
        require(sha256_bytes(data) == expected, f"wheel {name.split('-')[0]} bytes differ from the pin")
        pairs.append((name, data))
    return extract_wheel_members(pairs, dest)


def verify_wheel_records(pylib: Path, wheel_names: Any = None) -> dict[str, int]:
    """Check every extracted file against the RECORD of its wheel, so loaded code is the wheel's code."""
    counts: dict[str, int] = {}
    for name in (WHEELS if wheel_names is None else wheel_names):
        dist = pylib / ("-".join(name.split("-")[:2]) + ".dist-info")
        require(dist.is_dir(), f"installed dist-info missing for {name.split('-')[0]}")
        checked = 0
        for line in (dist / "RECORD").read_text().splitlines():
            rel, hash_field, _size = (line.split(",") + ["", "", ""])[:3]
            if not hash_field or rel.endswith("RECORD"):
                continue
            algo, _, expected = hash_field.partition("=")
            require(algo == "sha256", "RECORD uses an unexpected hash algorithm")
            target = pylib / rel
            require(target.is_file(), f"RECORD names a missing file in {name.split('-')[0]}")
            actual = base64.urlsafe_b64encode(hashlib.sha256(target.read_bytes()).digest()).rstrip(b"=").decode()
            require(actual == expected, f"installed file differs from its wheel RECORD in {name.split('-')[0]}")
            checked += 1
        counts[name.split("-")[0]] = checked
    return counts


def verify_build_receipt(config: Config) -> dict[str, Any]:
    """Bind the product binaries to the reviewed, pinned build receipt for the claimed source."""
    receipt_path = config.bin_dir.parent / "BUILD-RECEIPT.json"
    verify_digest("build receipt", receipt_path, BUILD_RECEIPT_SHA256)
    receipt = json.loads(receipt_path.read_text())
    require(receipt.get("sourceCommit") == PRISTINE_HEAD and receipt.get("sourceTree") == PRISTINE_TREE,
            "build receipt names a different source")
    for name, expected in PRODUCT_BINARIES.items():
        require(receipt["productBinaries"].get(name) == expected, f"build receipt disagrees for {name}")
    return receipt


def verify_trust_anchors(config: Config) -> dict[str, Any]:
    """Verify every executed or imported artifact against its pinned digest. Fails closed."""
    verified: dict[str, Any] = {"helperModules": {}, "productBinaries": {}, "wheels": {}, "overlay": {}}
    verified["buildReceipt"] = verify_build_receipt(config)
    for name, expected in HELPER_MODULES.items():
        verified["helperModules"][name] = verify_digest(f"helper module {name}", config.module_dir / name, expected)
    for name, expected in PRODUCT_BINARIES.items():
        verified["productBinaries"][name] = verify_digest(f"product binary {name}", config.bin_dir / name, expected)
    verified["testBinary"] = verify_digest("overlay test binary", config.test_bin, TEST_BINARY_SHA256)
    verified["minio"] = verify_digest("MinIO executable", config.minio_bin, MINIO_SHA256)
    for name, expected in WHEELS.items():
        verified["wheels"][name] = verify_digest(f"wheel {name}", config.pylib / name, expected)
    for rel, expected in OVERLAY_FILES.items():
        verified["overlay"][rel] = verify_digest(f"overlay file {rel}", config.overlay_dir / rel, expected)
    return verified


def source_manifest(verified: dict[str, Any]) -> dict[str, Any]:
    return {
        "headCommit": PRISTINE_HEAD,
        "pristineTree": PRISTINE_TREE,
        "helperCommit": HELPER_COMMIT,
        "helperModules": verified["helperModules"],
        "overlayFiles": verified["overlay"],
        "productBinaries": verified["productBinaries"],
        "testBinarySha256": verified["testBinary"],
        "minioSha256": verified["minio"],
        "wheels": verified["wheels"],
        "wheelRecordFiles": verified["wheelRecordFiles"],
        "wheelMembers": verified["wheelMembers"],
        "buildReceiptSha256": BUILD_RECEIPT_SHA256,
        "buildReceipt": verified["buildReceipt"],
    }


# --- fail-closed controls (no stack required) ---------------------------------------------------


def run_controls(config: Config, scratch: Path) -> dict[str, Any]:
    """Each control must be refused. A control that passes means the check itself has failed."""
    outcomes: dict[str, Any] = {}

    def expect_refused(name: str, fn: Any, reason_prefix: str) -> None:
        """Each control must be refused with its exact reason. Any other outcome aborts the run."""
        try:
            fn()
        except ProofRefusal as error:
            require(str(error).startswith(reason_prefix),
                    f"control {name} refused for the wrong reason: {error}")
            outcomes[name] = {"refused": True, "reason": reason_prefix}
            return
        raise ProofRefusal(f"control {name} was not refused")

    import io
    import zipfile

    def synthetic_wheel(members: dict[str, bytes], symlink: str | None = None) -> bytes:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as archive:
            for member, data in members.items():
                archive.writestr(member, data)
            if symlink is not None:
                info = zipfile.ZipInfo(symlink)
                info.external_attr = (0o120777 << 16)
                archive.writestr(info, "target")
        return buf.getvalue()

    ctl = scratch / "loader-controls"
    ctl.mkdir(mode=0o700)
    expect_refused("wheelTraversalMember", lambda: extract_wheel_members(
        [("bad-1.0-py3-none-any.whl", synthetic_wheel({"../escape.py": b"x"}))], ctl / "traversal"),
        "wheel member path escapes the install root")
    expect_refused("wheelSymlinkMember", lambda: extract_wheel_members(
        [("bad-1.0-py3-none-any.whl", synthetic_wheel({"ok.py": b"x"}, symlink="link.py"))], ctl / "symlink"),
        "wheel member is a symlink")
    expect_refused("wheelAmbiguousOverwrite", lambda: extract_wheel_members([
        ("a-1.0-py3-none-any.whl", synthetic_wheel({"pkg/mod.py": b"one"})),
        ("b-1.0-py3-none-any.whl", synthetic_wheel({"pkg/mod.py": b"two"}))], ctl / "overwrite"),
        "two wheels provide the same file")

    record_bytes = b"syn/mod.py\n"
    record_hash = base64.urlsafe_b64encode(hashlib.sha256(b"print(1)\n").digest()).rstrip(b"=").decode()
    record = f"syn/mod.py,sha256={record_hash},10\nsyn-1.0.dist-info/RECORD,,\n".encode()
    synthetic = synthetic_wheel({"syn/mod.py": b"print(1)\n", "syn-1.0.dist-info/RECORD": record})
    tree = ctl / "tamper-tree"
    extract_wheel_members([("syn-1.0-py3-none-any.whl", synthetic)], tree)
    verify_wheel_records(tree, ["syn-1.0-py3-none-any.whl"])  # the honest extraction satisfies its RECORD
    (tree / "syn" / "mod.py").write_bytes(b"print(2)\n")
    expect_refused("tamperedInstalledBytes", lambda: verify_wheel_records(tree, ["syn-1.0-py3-none-any.whl"]),
                   "installed file differs from its wheel RECORD")
    _ = record_bytes

    # An alternative helper import on the search path cannot satisfy the pinned gate.
    shadow = ctl / "shadow"
    shadow.mkdir(mode=0o700)
    (shadow / "packaged_logfood_worker.py").write_text("raise SystemExit('shadow helper imported')\n")
    saved_path = list(sys.path)
    sys.path.insert(0, str(shadow))
    try:
        loaded = load_pinned_module("packaged_logfood_worker", config.module_dir / "packaged_logfood_worker.py",
                                    HELPER_MODULES["packaged_logfood_worker.py"])
        identity_ok = Path(loaded.__file__).resolve() == (config.module_dir / "packaged_logfood_worker.py").resolve()
    finally:
        sys.path[:] = saved_path
    outcomes["shadowedHelperIgnored"] = {"refused": identity_ok, "reason": "explicit pinned file was loaded"}
    require(identity_ok, "a shadowed helper was loaded instead of the pinned file")

    corrupt = scratch / "corrupt-helper"
    corrupt.mkdir(mode=0o700)
    shutil.copy(config.module_dir / "packaged_logfood_worker.py", corrupt / "packaged_logfood_worker.py")
    with (corrupt / "packaged_logfood_worker.py").open("ab") as handle:
        handle.write(b"\n# tampered\n")
    expect_refused("helperDigestMismatch", lambda: verify_digest(
        "helper module", corrupt / "packaged_logfood_worker.py", HELPER_MODULES["packaged_logfood_worker.py"]),
        "helper module digest mismatch")

    # Every control carries a valid object path and valid fields; only the named field is wrong.
    parquet = b"PAR1-control-bytes-PAR1"
    path = "outputs/usage/control.parquet"
    good = {"objectPath": path, "readBackSha256": sha256_bytes(parquet),
            "readBackByteSize": len(parquet), "objectVersion": "v1"}
    expect_refused("legacyVersionStringContract", lambda: validate_staged(
        {"objectPath": path, "objectVersion": "v1"}, path, parquet),
        "staged output evidence is missing readBackSha256")
    expect_refused("wrongByteCount", lambda: validate_staged(
        {**good, "readBackByteSize": len(parquet) + 1}, path, parquet),
        "read-back byte size differs from the staged Parquet")
    expect_refused("sameLengthDifferentBytes", lambda: validate_staged(
        {**good, "readBackSha256": sha256_bytes(b"X" * len(parquet))}, path, parquet),
        "read-back SHA-256 differs from the staged Parquet")
    expect_refused("blankObjectVersion", lambda: validate_staged(
        {**good, "objectVersion": "  "}, path, parquet), "staged object version is blank")
    expect_refused("wrongObjectPath", lambda: validate_staged(
        {**good, "objectPath": "outputs/usage/other.parquet"}, path, parquet),
        "scoped writer reported a different object path")
    accepted = validate_staged(good, path, parquet)
    outcomes["structuredContractAccepted"] = {"accepted": accepted["objectVersion"] == "v1"}
    require(outcomes["structuredContractAccepted"]["accepted"], "valid structured evidence was not accepted")

    expect_refused("binaryDigestMismatch", lambda: verify_digest(
        "product binary control", config.bin_dir / "arco-api", "0" * 64),
        "product binary control digest mismatch")

    class Redirect(BaseHTTPRequestHandler):
        def log_message(self, *_args: object) -> None:
            pass

        def do_GET(self) -> None:
            self.send_response(302)
            self.send_header("Location", f"http://{LOOPBACK}:9/unreached")
            self.end_headers()

    redirect_server = ThreadingHTTPServer((LOOPBACK, 0), Redirect)
    Thread(target=redirect_server.serve_forever, daemon=True).start()
    try:
        status = status_only(f"http://{LOOPBACK}:{redirect_server.server_port}/start")
    finally:
        redirect_server.shutdown()
        redirect_server.server_close()
    require(status == 302, "a loopback redirect was followed")
    outcomes["redirectNotFollowed"] = {"status": status, "refused": True}

    wide = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    wide.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    wide.bind(("0.0.0.0", 0))
    wide.listen(1)
    wide_port = wide.getsockname()[1]
    try:
        expect_refused("nonLoopbackListener", lambda: check_listeners(
            {wide_port: os.getpid()}, watch=(wide_port,)), "listener on port")
    finally:
        wide.close()
    return outcomes


# --- scenario -----------------------------------------------------------------------------------


def post_events(events: list[dict[str, Any]], recorder: str) -> None:
    api = f"http://{LOOPBACK}:{API_PORT}"
    _, body = http("POST", api + ACTIVITY_BATCH, recorder, {"events": events})
    results = body.get("results") if isinstance(body, dict) else None
    require(isinstance(results, list) and len(results) == len(events), "Activity batch result count differs")
    require(all(isinstance(r, dict) and r.get("commitVersion") is not None for r in results),
            "Activity batch has an uncommitted or rejected event")


def uuid7() -> str:
    raw = bytearray(os.urandom(16))
    raw[0:6] = int(time.time() * 1000).to_bytes(6, "big")
    raw[6] = 0x70 | (raw[6] & 0x0F)
    raw[8] = 0x80 | (raw[8] & 0x3F)
    return str(uuid.UUID(bytes=bytes(raw)))


def activity_event(hour: int, offset: int, operation: str) -> dict[str, Any]:
    return {
        "schemaVersion": 1,
        "sourceEventId": uuid7(),
        "occurredAtMs": hour + offset,
        "fields": {"stage": "execution", "outcome": "succeeded", "surface_id": "revenue",
                   "release_id": "rel_revenue", "operation_id": operation},
    }


def pin_stream(reader_token: str, min_version: int = 0, deadline_s: float = 90.0) -> dict[str, Any]:
    """Issue a pin once the Activity stream has published at least ``min_version`` commits."""
    api = f"http://{LOOPBACK}:{API_PORT}"
    end = time.monotonic() + deadline_s
    while True:
        _, pin = http("POST", api + PINS, reader_token, {})
        require(isinstance(pin.get("pinId"), str) and bool(pin["pinId"]), "pin response has no pin ID")
        if pin.get("publishedVersion", 0) >= min_version:
            return pin
        require(time.monotonic() < end, f"Activity stream published {pin.get('publishedVersion')} < {min_version}")
        time.sleep(1.0)


def dispatch_and_drain(queue: Queue, run_id: str) -> dict[str, Any]:
    dispatcher_url = f"http://{LOOPBACK}:{DISPATCHER_PORT}"
    control_url = f"http://{LOOPBACK}:{CONTROL_PORT}"
    _, emitted = http("POST", dispatcher_url + "/run", None, {})
    require(emitted["ready_dispatch_emitted"] == 1, "dispatcher did not emit the ready dispatch")
    _, enqueued = http("POST", dispatcher_url + "/run", None, {})
    require(enqueued["dispatch_enqueued"] == 1 and enqueued["dispatch_failed"] == 0, "dispatch not enqueued")
    envelope = queue.envelope_for(run_id)
    _, drained = http("POST", control_url + "/drain", None, {})
    require(drained["delivered"] == 1, "control drain did not deliver exactly one envelope")
    return envelope


def audit_actors(api_log: Path) -> dict[str, set[str]]:
    """Owner AUTH_ALLOW decisions grouped by route, with actors reduced to short hashes."""
    groups: dict[str, set[str]] = {}
    for line in api_log.read_text(errors="replace").splitlines():
        if "security_decision" not in line or '"action":"AUTH_ALLOW"' not in line:
            continue
        actor = re.search(r'"actor":"([^"]*)"', line)
        resource = re.search(r'"resource":"([^"]*)"', line)
        if not actor or not resource:
            continue
        groups.setdefault(resource.group(1), set()).add(sha256_bytes(actor.group(1).encode())[:16])
    return groups


def task_callbacks(api_log: Path, task_id: str) -> dict[str, int]:
    """Count owner-authorized started and completed callbacks for one task, from structured audit."""
    resources = []
    for line in api_log.read_text(errors="replace").splitlines():
        if "security_decision" not in line or '"action":"AUTH_ALLOW"' not in line:
            continue
        match = re.search(r'"resource":"([^"]*)"', line)
        if match:
            resources.append(match.group(1))
    return {leaf: sum(1 for r in resources if r == f"/tasks/{task_id}/{leaf}") for leaf in ("started", "completed")}


def load_pinned_module(name: str, path: Path, expected_sha256: str) -> Any:
    """Load one helper from the exact bytes whose digest is checked.

    The file is read once. Those bytes are hashed, compiled and executed directly, so no
    adjacent __pycache__ entry (or any other bytecode cache) can supply different code.
    """
    import importlib.util

    data = path.read_bytes()
    require(sha256_bytes(data) == expected_sha256, f"{name} source digest mismatch")
    spec = importlib.util.spec_from_file_location(name, path)
    require(spec is not None, f"cannot identify {name} from its pinned file")
    module = importlib.util.module_from_spec(spec)  # stable __name__, __file__, __spec__
    sys.modules[name] = module
    exec(compile(data, str(path), "exec", dont_inherit=True), module.__dict__)  # never reads a .pyc
    require(Path(module.__file__).resolve() == path.resolve(), f"{name} was not loaded from its pinned file")
    return module


def load_helpers(config: Config, site: Path) -> tuple[Any, Any]:
    """Isolated import path: only the fresh site, then the pinned helper files, by explicit path."""
    sys.path[:] = [str(site)] + [p for p in sys.path if p.startswith("/usr/lib/python3")]
    pinned = {n: config.module_dir / n for n in HELPER_MODULES}
    load_pinned_module("representative_callback_proxy", pinned["representative_callback_proxy.py"],
                       HELPER_MODULES["representative_callback_proxy.py"])
    proxy = load_pinned_module("packaged_logfood_proxy", pinned["packaged_logfood_proxy.py"],
                               HELPER_MODULES["packaged_logfood_proxy.py"])
    worker = load_pinned_module("packaged_logfood_worker", pinned["packaged_logfood_worker.py"],
                                HELPER_MODULES["packaged_logfood_worker.py"])
    return worker, proxy


def stack_listeners(procs: Procs, minio_pid: int) -> dict[int, int]:
    return {
        API_PORT: procs.items["api"].pid,
        DISPATCHER_PORT: procs.items["dispatcher"].pid,
        SWEEPER_PORT: procs.items["sweeper"].pid,
        COMPACTOR_PORT: procs.items["compactor"].pid,
        S3_PORT: minio_pid,
        MINIO_CONSOLE_PORT: minio_pid,
        INGRESS_PORT: os.getpid(),
        DISPATCH_TARGET_PORT: os.getpid(),
        CONTROL_PORT: os.getpid(),
    }


def run_scenario(config: Config, scratch: Path) -> dict[str, Any]:
    verified = verify_trust_anchors(config)
    site = scratch / "site"
    owners = extract_pinned_wheels(config.pylib, site)
    config.site = site
    verified["wheelRecordFiles"] = verify_wheel_records(site)
    verified["wheelMembers"] = len(owners)
    worker, proxy_mod = load_helpers(config, site)
    evidence: dict[str, Any] = {"schema": "packaged-logfood-proof/v2", "cases": {}}
    evidence["sourceManifest"] = source_manifest(verified)
    evidence["controls"] = run_controls(config, scratch)
    controls = evidence["controls"]
    evidence["cases"]["failClosedControls"] = all(
        v["refused"] is True for k, v in controls.items() if k != "structuredContractAccepted"
    ) and controls["structuredContractAccepted"]["accepted"] is True

    env = base_env(config, scratch)
    write_private(scratch / "rs256-public.pem", rs256_public_key_pem(config))
    procs = Procs(config.out_dir)
    servers = Servers()
    api_log = procs.raw_dir / "api.log"
    try:
        store = scratch / "minio-store"
        store.mkdir(mode=0o700)
        minio_env = {**sanitized_env(scratch), "MINIO_ROOT_USER": config.s3_ak,
                     "MINIO_ROOT_PASSWORD": config.s3_sk, "MINIO_UPDATE": "off"}
        minio = procs.start("minio", [
            str(config.minio_bin), "server", str(store),
            "--address", f"{LOOPBACK}:{S3_PORT}", "--console-address", f"{LOOPBACK}:{MINIO_CONSOLE_PORT}",
        ], minio_env)
        ready(config.s3_endpoint + "/minio/health/ready")
        evidence["cases"]["minioListenersBeforeBucketMutation"] = await_listeners(
            {S3_PORT: minio.pid, MINIO_CONSOLE_PORT: minio.pid}, watch=(S3_PORT, MINIO_CONSOLE_PORT))
        env_aws = aws_env(config, scratch)
        for args in (["create-bucket", "--bucket", config.bucket],
                     ["put-bucket-versioning", "--bucket", config.bucket,
                      "--versioning-configuration", "Status=Enabled"]):
            subprocess.run(["aws", "--endpoint-url", config.s3_endpoint, "s3api", *args],
                           env=env_aws, check=True, timeout=60, capture_output=True)
        versioning = subprocess.run(
            ["aws", "--endpoint-url", config.s3_endpoint, "s3api", "get-bucket-versioning",
             "--bucket", config.bucket, "--query", "Status", "--output", "text"],
            env=env_aws, check=True, capture_output=True, text=True, timeout=60,
        ).stdout.strip()
        require(versioning == "Enabled", "bucket versioning is not enabled")
        evidence["cases"]["bucketVersioning"] = "Enabled"

        seed_dir = scratch / "seed"
        seed_dir.mkdir(mode=0o700)
        seed_env = {**env, "ARCO_DELTA_PROOF_BUCKET": config.root, "ARCO_LOGFOOD_SEED_DIR": str(seed_dir)}
        run_test(config, "packaged_logfood::packaged_logfood_seed", seed_env)
        seed = json.loads((seed_dir / "seed-manifest.json").read_text())
        for name, token in (("reader", seed["tokens"]["reader"]), ("publisher", seed["tokens"]["publisher"]),
                            ("usage-reader", seed["tokens"]["usageReader"]), ("recorder", seed["tokens"]["recorder"])):
            write_private(scratch / f"{name}.token", token)
        base = dict(env)
        base["ARCO_ACTIVITY_TABLE_BINDINGS"] = json.dumps(seed["activityTableBindings"])
        base["ARCO_USAGE_TABLE_BINDINGS"] = json.dumps(seed["usageBindings"])
        internal_token = hs256(INTERNAL_SECRET, {
            "iss": INTERNAL_ISSUER, "aud": INTERNAL_AUDIENCE, "sub": INTERNAL_SUBJECT,
            "iat": int(time.time()), "exp": int(time.time()) + 3600,
        })
        compactor_url = f"http://bearer:{internal_token}@{LOOPBACK}:{COMPACTOR_PORT}"
        base["ARCO_FLOW_COMPACTOR_URL"] = compactor_url
        base["ARCO_ORCH_COMPACTOR_URL"] = compactor_url
        evidence["cases"]["seedManifest"] = "written"

        queue = Queue(scratch / "queue")
        make_control_and_ingress(queue, servers)
        dispatch_server, dispatch_results = make_dispatch_target(queue, worker, config, scratch, base, servers)
        api_url = f"http://{LOOPBACK}:{API_PORT}"

        procs.start("compactor", [str(config.bin_dir / "arco_flow_compactor")], {
            **base, "ARCO_FLOW_PORT": str(COMPACTOR_PORT),
            "ARCO_INTERNAL_AUTH_ISSUER": INTERNAL_ISSUER, "ARCO_INTERNAL_AUTH_AUDIENCE": INTERNAL_AUDIENCE,
            "ARCO_INTERNAL_AUTH_ALLOWED_SUBS": INTERNAL_SUBJECT, "ARCO_INTERNAL_AUTH_HS256_SECRET": INTERNAL_SECRET,
            "ARCO_INTERNAL_AUTH_ALLOW_HS256": "true",
        })
        ready(f"http://{LOOPBACK}:{COMPACTOR_PORT}/health")
        procs.start("api", [str(config.bin_dir / "arco-api")], {**base, "ARCO_HTTP_PORT": str(API_PORT)})
        ready(api_url + "/health")
        procs.start("dispatcher", [str(config.bin_dir / "arco_flow_dispatcher")],
                    {**base, "ARCO_FLOW_PORT": str(DISPATCHER_PORT)})
        procs.start("sweeper", [str(config.bin_dir / "arco_flow_sweeper")],
                    {**base, "ARCO_FLOW_PORT": str(SWEEPER_PORT)})
        ready(f"http://{LOOPBACK}:{DISPATCHER_PORT}/health")
        ready(f"http://{LOOPBACK}:{SWEEPER_PORT}/health")
        evidence["cases"]["listenersLoopbackOwned"] = check_listeners(stack_listeners(procs, minio.pid))
        evidence["cases"]["serviceStart"] = "ready"

        ws = f"/api/v1/workspaces/{WORKSPACE}"
        hour = seed["hourStartMs"]
        publisher, recorder = seed["tokens"]["publisher"], seed["tokens"]["recorder"]
        reader, usage_reader = seed["tokens"]["reader"], seed["tokens"]["usageReader"]

        post_events([activity_event(hour, 1000 + i, f"req_{i}") for i in range(2)], recorder)
        pin1 = pin_stream(reader, min_version=1)
        manifest = {
            "manifestVersion": "1.0", "codeVersionId": "logfood-" + pin1["pinId"][:8],
            "assets": [{"key": {"namespace": "analytics", "name": "surface_usage_hourly"}, "id": "usage_asset",
                        "code": {"entrypoint": "usage_rollup"},
                        "execution": {"payload": {"streamPinId": pin1["pinId"], "hourStartMs": hour,
                                                  "transformSha256": TRANSFORM}}}],
        }
        http("POST", api_url + ws + "/manifests", publisher, manifest, expected=201)
        _, run1 = http("POST", api_url + ws + "/runs", publisher,
                       {"selection": [TASK], "runKey": f"logfood:{hour}:{pin1['pinId']}"}, expected=201)
        env1 = dispatch_and_drain(queue, run1["runId"])
        require(len(dispatch_results) == 1, "run-1 dispatch did not produce exactly one result")
        dispatch1 = dispatch_results[0]
        require(dispatch1["runId"] == run1["runId"] == env1["runId"], "run-1 identity differs across dispatch")

        reconciler_url = f"http://{LOOPBACK}:{RECONCILER_PORT}"
        key1 = checkpoint_key(run1["runId"])
        with proxy_mod.UsageProxy(API_PORT, drop_once=True) as proxy:
            rec_env = reconciler_env(base, scratch, proxy.url, seed)
            procs.start("reconciler-1", [str(config.bin_dir / "arco_flow_automation_reconciler")], rec_env)
            ready(reconciler_url + "/health")
            proxy_port = urlparse(proxy.url).port
            evidence["cases"]["reconcilerAndProxyListeners"] = check_listeners(
                {RECONCILER_PORT: procs.items["reconciler-1"].pid, proxy_port: os.getpid()},
                watch=(RECONCILER_PORT, proxy_port))
            status1, body1 = http("POST", reconciler_url + "/run", None, {}, expected=(200, 500, 502, 503))
            require(proxy.dropped.wait(timeout=120), "owner Usage response was not dropped")
            tick1_entries = proxy.evidence()
            require(status1 == 503 and body1 == {"error": "dispatch error: Usage owner unavailable"},
                    "first tick did not fail closed after the dropped response")
            tick1_posts = [e for e in tick1_entries if e["method"] == "POST" and e["path"] == USAGE]
            require(len(tick1_posts) == 1 and tick1_posts[0]["dropped"] is True and tick1_posts[0]["status"] == 200,
                    "exactly one committed owner POST must be dropped in the first tick")
            require(not s3_head(config, scratch, key1), "checkpoint must be absent before receipt recovery")
            evidence["cases"]["tick1"] = {
                "status": status1, "error": body1["error"], "ownerPostsCommittedAndDropped": 1,
                "checkpointAbsentBeforeRecovery": True,
            }
            procs.stop("reconciler-1")
            require(hasattr(proxy, "arm_receipt_hold") and hasattr(proxy, "release_receipt")
                    and hasattr(proxy, "receipt_held"),
                    "pinned helper lacks the one-shot receipt hold; recovery cannot be claimed")
            procs.start("reconciler-2", [str(config.bin_dir / "arco_flow_automation_reconciler")], rec_env)
            ready(reconciler_url + "/health")
            check_listeners({RECONCILER_PORT: procs.items["reconciler-2"].pid}, watch=(RECONCILER_PORT,))
            # Hold the next successful receipt GET after the owner answers and before any byte is
            # forwarded. The tick must block with no checkpoint, then forward the exact held response.
            proxy.arm_receipt_hold()
            tick2: dict[str, Any] = {}

            def recovery_tick() -> None:
                try:
                    tick2["body"] = http("POST", reconciler_url + "/run", None, {})[1]
                except (ProofRefusal, OSError) as error:  # surfaced below; never treated as success
                    tick2["error"] = str(error)

            tick_thread = Thread(target=recovery_tick, daemon=True)
            tick_thread.start()
            require(proxy.receipt_held.wait(timeout=20), "the receipt GET was not held within 20 seconds")
            hold_started = time.monotonic()
            held_entries = [e for e in proxy.evidence() if e.get("receiptHeld") is True]
            require(len(held_entries) == 1 and held_entries[0]["method"] == "GET"
                    and held_entries[0]["path"] == RECEIPT and held_entries[0]["status"] == 200,
                    "the held entry is not one successful owner receipt GET")
            held = held_entries[0]
            require(not s3_head(config, scratch, key1), "checkpoint present while the receipt is held")
            require(tick_thread.is_alive() and "body" not in tick2, "the tick completed before the receipt was released")
            # The owner's hold ends after 20 seconds with a 504; the in-hold checks must finish sooner.
            require(time.monotonic() - hold_started < 15, "in-hold checks exceeded the release budget")
            proxy.release_receipt()
            tick_thread.join(timeout=60)
            require(not tick_thread.is_alive() and "error" not in tick2, "recovery tick failed after release")
            recovered = tick2["body"]
            require(recovered.get("usage_publications") == 1 and recovered.get("usage_rejections") == 0,
                    "recovery did not checkpoint exactly one candidate")
            proxy_all = proxy.evidence()
            procs.stop("reconciler-2")
        require(s3_head(config, scratch, key1), "checkpoint missing after receipt-gated recovery")
        usage_entries = [(i, e) for i, e in enumerate(proxy_all) if e["method"] == "POST" and e["path"] == USAGE]
        receipt_entries = [(i, e) for i, e in enumerate(proxy_all) if e["method"] == "GET" and e["path"] == RECEIPT]
        require(len(usage_entries) == 2 and usage_entries[0][1]["dropped"] and not usage_entries[1][1]["dropped"],
                "replay ordering: dropped POST then one forwarded replay expected")
        require(usage_entries[0][1]["requestBodySha256"] == usage_entries[1][1]["requestBodySha256"]
                and usage_entries[1][1]["status"] == 200, "replay body or status differs from the dropped POST")
        require(receipt_entries and receipt_entries[0][0] > usage_entries[1][0]
                and receipt_entries[0][1]["status"] == 200, "receipt GET must follow the replayed POST")

        dispatch1_publication = dispatch1["publication"]
        receipt_query = f"hour_start_ms={hour}&source_delta_version={pin1['publishedVersion']}"
        direct_bytes = http_raw("GET", f"{api_url}{RECEIPT}?{receipt_query}", usage_reader)
        require(sha256_bytes(direct_bytes) == held["responseSha256"]
                and len(direct_bytes) == held["responseByteSize"],
                "the held receipt bytes do not match the owner's receipt read after release")
        receipt = json.loads(direct_bytes)
        checkpoint = s3_read_json(config, scratch, key1)
        require(all(checkpoint.get(k) == v for k, v in receipt.items()), "checkpoint does not match the owner receipt")
        require(receipt.get("run_id") == run1["runId"] and receipt.get("attempt_id") == dispatch1["attemptId"],
                "receipt is not correlated to the run and attempt")
        require(receipt.get("source_delta_version") == dispatch1["sourceDeltaVersion"] == pin1["publishedVersion"],
                "receipt source version does not match the confirmed pin")

        actors = audit_actors(api_log)
        publisher_actors = actors.get("/hourly", set())
        manifest_actors = actors.get("/workspaces/workspace1/manifests", set())
        receipt_actors = actors.get("/hourly/receipt", set())
        reader_actors = actors.get("/query-activity/pins", set())
        require(publisher_actors and publisher_actors == manifest_actors, "publisher role not observed consistently")
        require(receipt_actors and len(receipt_actors) == 1, "receipt GET must have one usage-reader actor")
        require(receipt_actors.isdisjoint(publisher_actors), "receipt GET was authorized as the publisher")
        require(receipt_actors.isdisjoint(reader_actors), "receipt GET was authorized as the pin reader")

        evidence["cases"]["receiptHold"] = {
            "heldStatus": held["status"], "heldResponseByteSize": held["responseByteSize"],
            "heldResponseSha256": held["responseSha256"], "checkpointAbsentWhileHeld": True,
            "exactReleaseMatchesOwnerReadAfterRelease": True,
        }
        evidence["cases"]["recovery"] = {
            "usage_publications": recovered["usage_publications"],
            "replayBodySha256Matches": True, "receiptAfterReplay": True,
            "checkpointMatchesOwnerReceipt": True, "receiptSourceDeltaVersion": pin1["publishedVersion"],
        }
        evidence["cases"]["identities"] = {
            "run": sha256_bytes(run1["runId"].encode())[:16],
            "attempt": dispatch1["attempt"],
            "attemptIdSha256": sha256_bytes(dispatch1["attemptId"].encode())[:16],
            "publicationVersion": dispatch1_publication["version"],
            "objectVersionSha256": sha256_bytes(dispatch1_publication["objectVersion"].encode()),
            "receiptSourceDeltaVersion": receipt["source_delta_version"],
            "checkpointKeySha256": sha256_bytes(key1.encode())[:16],
        }
        evidence["cases"]["roleSeparation"] = {
            "publisherActorsSeen": len(publisher_actors),
            "usageReaderActorsSeen": len(receipt_actors),
            "receiptDistinctFromPublisher": True,
            "receiptDistinctFromPinReader": True,
        }
        evidence["cases"]["walkedToCheckpoint"] = True

        # Late Activity commits a new source version for the same hour; a new pin replaces it.
        post_events([activity_event(hour, 2000, "req_late")], recorder)
        pin2 = pin_stream(reader, min_version=pin1["publishedVersion"] + 1)
        require(pin2["pinId"] != pin1["pinId"], "late Activity did not create a new pin")
        manifest["codeVersionId"] = "logfood-" + pin2["pinId"][:8]
        manifest["assets"][0]["execution"]["payload"]["streamPinId"] = pin2["pinId"]
        http("POST", api_url + ws + "/manifests", publisher, manifest, expected=201)
        _, run2 = http("POST", api_url + ws + "/runs", publisher,
                       {"selection": [TASK], "runKey": f"logfood:{hour}:{pin2['pinId']}"}, expected=201)
        dispatch_and_drain(queue, run2["runId"])
        require(len(dispatch_results) == 2, "run-2 dispatch did not produce a second result")
        dispatch2 = dispatch_results[1]
        with proxy_mod.UsageProxy(API_PORT, drop_once=False) as proxy2:
            procs.start("reconciler-3", [str(config.bin_dir / "arco_flow_automation_reconciler")],
                        reconciler_env(base, scratch, proxy2.url, seed))
            ready(reconciler_url + "/health")
            port2 = urlparse(proxy2.url).port
            evidence["cases"]["replacementListeners"] = check_listeners(
                {RECONCILER_PORT: procs.items["reconciler-3"].pid, port2: os.getpid()},
                watch=(RECONCILER_PORT, port2))
            _, replaced = http("POST", reconciler_url + "/run", None, {})
            procs.stop("reconciler-3")
        require(replaced.get("usage_publications") == 1, "late pin did not checkpoint exactly one replacement")
        require(s3_head(config, scratch, checkpoint_key(run2["runId"])), "replacement checkpoint missing")
        evidence["cases"]["lateReplacement"] = {
            "usage_publications": replaced["usage_publications"],
            "sourceDeltaVersion": dispatch2["sourceDeltaVersion"],
            "publishedVersion": pin2["publishedVersion"],
        }

        usage_table = seed["usageTableId"]
        before_adverse = delta_read(config, scratch, usage_table, "all")
        latest_before = before_adverse["latest"]
        require(latest_before == 2, f"usage Delta latest must be 2 before the adverse phase, got {latest_before}")
        v2_before = before_adverse["versions"]["2"]["rowDigestSha256"]
        results_before = len(dispatch_results)

        # Adverse: a third run whose staged read-back length differs from the staged Parquet.
        post_events([activity_event(hour, 3000, "req_adverse")], recorder)
        pin3 = pin_stream(reader, min_version=pin2["publishedVersion"] + 1)
        manifest["codeVersionId"] = "logfood-" + pin3["pinId"][:8]
        manifest["assets"][0]["execution"]["payload"]["streamPinId"] = pin3["pinId"]
        http("POST", api_url + ws + "/manifests", publisher, manifest, expected=201)
        _, run3 = http("POST", api_url + ws + "/runs", publisher,
                       {"selection": [TASK], "runKey": f"logfood:{hour}:{pin3['pinId']}"}, expected=201)
        dispatch_server.stage.tamper_next = True  # type: ignore[attr-defined]
        drain_refused = False
        try:
            dispatch_and_drain(queue, run3["runId"])
        except (ProofRefusal, OSError, json.JSONDecodeError):
            drain_refused = True
        require(drain_refused, "adverse dispatch was not refused at the drain")
        refusals = dispatch_server.stage.refusals  # type: ignore[attr-defined]
        require(refusals and "read-back byte size" in refusals[-1], "adverse refusal reason is not the mismatch")
        require(len(dispatch_results) == results_before, "refused dispatch produced a result")
        task3 = queue.envelope_for(run3["runId"])["taskId"]  # the refused envelope stays pending
        staged_object_present = s3_head(
            config, scratch, f"tenant={TENANT}/workspace={WORKSPACE}/outputs/usage/{run3['runId']}.parquet")
        with proxy_mod.UsageProxy(API_PORT, drop_once=False) as proxy3:
            procs.start("reconciler-4", [str(config.bin_dir / "arco_flow_automation_reconciler")],
                        reconciler_env(base, scratch, proxy3.url, seed))
            ready(reconciler_url + "/health")
            port3 = urlparse(proxy3.url).port
            evidence["cases"]["adverseListeners"] = check_listeners(
                {RECONCILER_PORT: procs.items["reconciler-4"].pid, port3: os.getpid()},
                watch=(RECONCILER_PORT, port3))
            _, adverse_tick = http("POST", reconciler_url + "/run", None, {})
            procs.stop("reconciler-4")
            adverse_posts = [e for e in proxy3.evidence() if e["path"] == USAGE]
        require(adverse_tick.get("usage_publications") == 0, "reconciler checkpointed the refused run")
        require(not adverse_posts, "owner received a Usage publish for the refused run")
        require(not s3_head(config, scratch, checkpoint_key(run3["runId"])), "refused run has a checkpoint")
        adverse_callbacks = task_callbacks(api_log, task3)
        require(adverse_callbacks == {"started": 1, "completed": 0},
                "refused run must show one started callback and no completed callback")
        after_adverse = delta_read(config, scratch, usage_table, "all")
        require(after_adverse["latest"] == latest_before, "Usage Delta latest advanced after the refusal")
        require(after_adverse["versions"]["2"]["rowDigestSha256"] == v2_before,
                "latest Usage version changed after the refusal")
        evidence["cases"]["adverseStagedMismatch"] = {
            "refusal": refusals[-1],
            "resultsProduced": 0,
            "callbacksForRefusedTask": adverse_callbacks,
            "ownerUsagePostsForRun": 0,
            "reconcilerUsagePublications": adverse_tick["usage_publications"],
            "checkpointPresent": False,
            "stagedUnverifiedObjectPresent": staged_object_present,
            "usageDeltaLatestBefore": latest_before,
            "usageDeltaLatestAfter": after_adverse["latest"],
            "newUsageCommits": 0,
        }
        evidence["knownGaps"] = {
            "ownerBadVersionSubmission": "not exercised. The launcher refuses the mismatch locally; that "
                                         "does not prove the owner rejects a mismatched publication version.",
            "stagedUnverifiedObject": "the scoped writer stages the object before read-back validation. It is "
                                      "unreferenced by any publication or checkpoint.",
        }

        final = delta_read(config, scratch, usage_table, [0, 1, 2])
        versions = final["versions"]
        require(versions["0"]["rows"] == [], "Usage v0 must have no active rows")
        require(len(versions["1"]["rows"]) == 1 and len(versions["2"]["rows"]) == 1,
                "Usage v1 and v2 must each have exactly one active row")
        r1, r2 = versions["1"]["rows"][0], versions["2"]["rows"][0]
        require(r1["hour_start_ms"] == hour and r2["hour_start_ms"] == hour, "Usage rows name the wrong hour")
        require(r1["surface_id"] == "revenue" and r2["surface_id"] == "revenue", "Usage rows name the wrong surface")
        require(r1["source_delta_version"] == pin1["publishedVersion"] and r1["executed"] == 2,
                "v1 must carry the confirmed source pin and executed=2")
        require(r2["source_delta_version"] == pin2["publishedVersion"] and r2["executed"] == 3,
                "v2 must carry the new source pin and executed=3")
        require(final["latest"] == 2 and versions["2"]["rowDigestSha256"] == v2_before,
                "v2 identity changed after the adverse phase")
        evidence["cases"]["deltaRows"] = {
            "v0Rows": 0,
            "v1": {"rows": 1, "sourceDeltaVersion": r1["source_delta_version"], "executed": r1["executed"]},
            "v2": {"rows": 1, "sourceDeltaVersion": r2["source_delta_version"], "executed": r2["executed"]},
            "latest": final["latest"],
            "v2DigestUnchangedAfterAdverse": True,
        }
        for label, task in (("run1", dispatch1["taskId"]), ("run2", dispatch2["taskId"])):
            require(task_callbacks(api_log, task) == {"started": 1, "completed": 1},
                    f"{label} must show one started and one completed callback")
            evidence["cases"][f"{label}Callbacks"] = task_callbacks(api_log, task)
        evidence["cases"]["proxyEvidence"] = [
            {k: e[k] for k in ("method", "path", "status", "dropped", "receiptHeld", "requestTargetSha256",
                                "requestBodySha256", "responseSha256", "responseByteSize") if k in e}
            for e in proxy_all
        ]
        evidence["cases"]["dispatchEvidence"] = [
            {"run": sha256_bytes(d["runId"].encode())[:16], "attempt": d["attempt"],
             "sourceDeltaVersion": d["sourceDeltaVersion"], "rowCount": d["rowCount"],
             "publicationVersion": d["publication"]["version"],
             "readBackSha256": d["publication"]["checksumSha256"]}
            for d in dispatch_results
        ]
        evidence["cases"]["listenersAfterRun"] = check_listeners(stack_listeners(procs, minio.pid))
    except ProofRefusal as error:
        error.partial = evidence  # allowlisted observations up to the refusal; never raw logs
        raise
    finally:
        servers.close()
        procs.stop_all()
        evidence["cases"]["processes"] = {
            "argv": procs.argv_names, "reaped": procs.reaped, "allReaped": procs.all_reaped(),
        }
    return evidence


def fresh_out(config: Config) -> None:
    config.out_dir.mkdir(mode=0o700, parents=True, exist_ok=False)


def _config_from_env() -> Config:
    def need(name: str) -> str:
        value = os.environ.get(name)
        require(bool(value), f"{name} is required")
        return value or ""

    return Config(
        bin_dir=Path(need("LOGFOOD_BIN_DIR")),
        test_bin=Path(need("LOGFOOD_TEST_BIN")),
        minio_bin=Path(need("LOGFOOD_MINIO_BIN")),
        module_dir=Path(need("LOGFOOD_MODULE_DIR")),
        out_dir=Path(need("LOGFOOD_OUT_DIR")),
        pylib=Path(need("LOGFOOD_PYLIB")),
        overlay_dir=Path(need("LOGFOOD_OVERLAY_DIR")),
    )


def main() -> int:
    config = _config_from_env()
    fresh_out(config)
    scratch = Path(tempfile.mkdtemp(prefix="logfood-scratch-", dir=config.out_dir.parent))
    scratch.chmod(0o700)
    try:
        result = run_scenario(config, scratch)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)  # credentials and seed material never persist
    text = json.dumps(result, sort_keys=True, indent=2, default=str)
    write_private(config.out_dir / "evidence.json", text)
    digest = sha256_bytes(text.encode())
    write_private(config.out_dir / "SHA256SUMS", f"{digest}  evidence.json\n")
    print(json.dumps({"ok": True, "evidenceSha256": digest}, sort_keys=True))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except ProofRefusal as error:
        partial = getattr(error, "partial", {})
        receipt = {"ok": False, "refused": str(error), "schema": "packaged-logfood-proof/v2",
                   "partialCases": partial.get("cases", {}), "controls": partial.get("controls", {})}
        try:
            write_private(Path(os.environ["LOGFOOD_OUT_DIR"]) / "refusal.json",
                          json.dumps(receipt, sort_keys=True, indent=2))
        except OSError:
            pass
        print(json.dumps(receipt, sort_keys=True))
        raise SystemExit(2)
