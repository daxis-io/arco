"""Scenario controller for the packaged synthetic Flow Logfood process proof.

Runs the packaged binaries against loopback MinIO. It owns the seed invocation, the queue and
dispatch target that call the worker's ``run_dispatch``, the reconciler configuration, a single
``UsageProxy`` context kept alive across both reconciler processes, receipt and checkpoint
assertions, and explicit Delta selected-version reads through DataFusion.

The worker (``packaged_logfood_worker``) and proxy (``packaged_logfood_proxy``) modules are
imported from ``LOGFOOD_MODULE_DIR`` so their pinned source can be supplied without editing them.
Nothing here contacts a provider or a live Workspace; every endpoint is loopback.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock, Thread
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

API_PORT = 5187
DISPATCHER_PORT = 5188
SWEEPER_PORT = 5189
S3_PORT = 9000
INGRESS_PORT = 5198
DISPATCH_TARGET_PORT = 5199
CONTROL_PORT = 5200
COMPACTOR_PORT = 5191
INTERNAL_ISSUER = "https://issuer.logfood-internal.test"  # lab-local HS256 issuer for the orchestration compactor
INTERNAL_AUDIENCE = "arco-orch-compactor"
INTERNAL_SUBJECT = "logfood-proof-operator"
INTERNAL_SECRET = "logfood-internal-hs256-secret-0123456789abcdef"  # local development only; never logged

TENANT = "tenant1"
WORKSPACE = "workspace1"
TASK = "analytics.surface_usage_hourly"
HOUR_MS = 1_800_000_000_000
TRANSFORM = "95b6a9fab555dc8e0d535249da21f2083a5b746a3c16aab58b4db4540dece521"
INGRESS_TOKEN = "ingress-secret"
DISPATCH_SECRET = "local-secret"
TASK_SECRET = "logfood-task-secret-0123456789abcdef-proof"
JWT_SECRET = "logfood-jwt-secret"
ACTIVITY_EVENTS = "/api/v1/event-streams/query-activity/events"
ACTIVITY_BATCH = ACTIVITY_EVENTS + "/batch"
PINS = "/api/v1/event-streams/query-activity/pins"
USAGE = "/api/v1/usage/hourly"
RECEIPT = USAGE + "/receipt"
NETWORK_TIMEOUT = 60
JWT_ISSUER = "https://issuer.table-read.test"  # the overlay test JWT_ISSUER (RS256 verification)
JWT_AUDIENCE = "arco-table-read"  # the overlay test JWT_AUDIENCE (RS256 verification)
LOOPBACK_HOST = "127.0.0.1"


@dataclass
class Config:
    """Paths supplied by the caller. Every path is explicit; nothing is discovered globally."""

    bin_dir: Path  # packaged binaries: arco-api, arco_flow_dispatcher, arco_flow_sweeper, ...
    test_bin: Path  # unity_catalog_table_read_production test executable (seed + put helper)
    minio_bin: Path
    module_dir: Path  # holds packaged_logfood_worker.py, packaged_logfood_proxy.py, representative_callback_proxy.py
    out_dir: Path  # retained evidence root; created fresh
    pylib: Path | None = None  # Linux Python wheels (deltalake, pyarrow, datafusion, arro3)
    test_source: Path | None = None  # overlay unity_catalog_table_read_production.rs (RS256 public key)
    stage_contract: str = "structured"  # "structured" (#620 contract) or "version-string" (prototype 003595a7)
    s3_ak: str = "logfood-local"
    s3_sk: str = "logfood-local-secret"
    bucket: str = "arco-logfood-local"
    extra: dict[str, str] = field(default_factory=dict)

    @property
    def root(self) -> str:
        return f"s3://{self.bucket}"

    @property
    def s3_endpoint(self) -> str:
        return f"http://{LOOPBACK_HOST}:{S3_PORT}"


def load_modules(config: Config) -> tuple[Any, Any]:
    """Import the worker and proxy modules from the configured directory."""
    if config.pylib:
        sys.path.insert(0, str(config.pylib))
    sys.path.insert(0, str(config.module_dir))
    import packaged_logfood_proxy  # type: ignore[import-not-found]
    import packaged_logfood_worker  # type: ignore[import-not-found]

    return packaged_logfood_worker, packaged_logfood_proxy


def fresh_out(config: Config) -> None:
    config.out_dir.mkdir(mode=0o700, parents=True, exist_ok=False)


def base_env(config: Config, scratch: Path) -> dict[str, str]:
    """Clear inherited provider and Arco configuration, then assign one loopback profile."""
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("ARCO_", "AWS_", "GOOGLE_", "GCP_", "AZURE_", "CLOUDSDK_"))
        and k not in ("PORT", "PYTHONOPTIMIZE")
        and k.lower() not in ("http_proxy", "https_proxy", "all_proxy")
    }
    if config.pylib:
        env["PYTHONPATH"] = str(config.pylib)
    env.update(
        {
            "AWS_ACCESS_KEY_ID": config.s3_ak,
            "AWS_SECRET_ACCESS_KEY": config.s3_sk,
            "AWS_REGION": "us-east-1",
            "AWS_DEFAULT_REGION": "us-east-1",
            "AWS_ENDPOINT": config.s3_endpoint,
            "AWS_ENDPOINT_URL": config.s3_endpoint,
            "AWS_ALLOW_HTTP": "true",
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_CONFIG_FILE": "/dev/null",
            "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
            "NO_PROXY": f"{LOOPBACK_HOST},localhost",
            "ARCO_STORAGE_BUCKET": config.root,
            "ARCO_TENANT_ID": TENANT,
            "ARCO_WORKSPACE_ID": WORKSPACE,
            "ARCO_ENVIRONMENT": "prod",
            "ARCO_API_PUBLIC": "false",
            "ARCO_DEBUG": "false",
            "ARCO_HTTP_PORT": str(API_PORT),
            "ARCO_JWT_ISSUER": JWT_ISSUER,
            "ARCO_JWT_AUDIENCE": JWT_AUDIENCE,
            "ARCO_TASK_TOKEN_SECRET": TASK_SECRET,
            "ARCO_TASK_TOKEN_ISSUER": "reference",
            "ARCO_TASK_TOKEN_AUDIENCE": "arco-worker",
            "ARCO_TASK_TOKEN_TTL_SECS": "3600",
            "ARCO_FLOW_TASK_TOKEN_SECRET": TASK_SECRET,
            "ARCO_FLOW_TASK_TOKEN_ISSUER": "reference",
            "ARCO_FLOW_TASK_TOKEN_AUDIENCE": "arco-worker",
            "ARCO_FLOW_TASK_TOKEN_TTL_SECS": "3600",
            "ARCO_FLOW_WORKER_TRANSPORT": "http",
            "ARCO_FLOW_HTTP_INGRESS_URL": f"http://{LOOPBACK_HOST}:{INGRESS_PORT}/accept",
            "ARCO_FLOW_HTTP_INGRESS_TOKEN": INGRESS_TOKEN,
            "ARCO_FLOW_DISPATCH_TARGET_URL": f"http://{LOOPBACK_HOST}:{DISPATCH_TARGET_PORT}/dispatch",
            "ARCO_FLOW_WORKER_DISPATCH_SECRET": DISPATCH_SECRET,
            "ARCO_FLOW_CALLBACK_BASE_URL": f"http://{LOOPBACK_HOST}:{API_PORT}",
            "ARCO_CONTROL_STORE_OPERATOR_ENDPOINTS": "true",
            "ARCO_CONTROL_STORE_OPERATOR_GROUP": "arco-operators",
            "ARCO_UNITY_CATALOG_ENABLED": "true",
            "ARCO_UNITY_CATALOG_TABLE_READS_ENABLED": "true",
            "ARCO_JWT_PUBLIC_KEY_PATH": str(scratch / "rs256-public.pem"),
        }
    )
    env.update(config.extra)
    return env


def write_rs256_public_key(config: Config, scratch: Path) -> Path:
    """Write the test RS256 public key that the seed's table-read tokens are signed to match."""
    if config.test_source is None:
        raise SystemExit("LOGFOOD_TEST_SOURCE is required to configure RS256 table-read verification")
    text = config.test_source.read_text()
    match = re.search(r'const TEST_RSA_PUBLIC_KEY_PEM: &str = r"(-----BEGIN RSA PUBLIC KEY-----.*?-----END RSA PUBLIC KEY-----)";', text, re.S)
    if not match:
        raise AssertionError("TEST_RSA_PUBLIC_KEY_PEM not found in the overlay test source")
    path = scratch / "rs256-public.pem"
    path.write_text(match.group(1) + "\n")
    path.chmod(0o600)
    return path


def write_secret(path: Path, value: str) -> Path:
    path.write_text(value)
    path.chmod(0o600)
    return path


# --- queue, ingress, control and dispatch target -------------------------------------------------


class Queue:
    """Ingress that stores dispatch envelopes, plus a control drain that POSTs them to the target."""

    def __init__(self, root: Path) -> None:
        self.pending = root / "pending"
        self.done = root / "done"
        self.received = root / "received"
        for p in (self.pending, self.done, self.received):
            p.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.lock = Lock()

    def accept(self, headers: dict[str, str], body: bytes) -> int:
        lowered = {k.lower(): v for k, v in headers.items()}
        if lowered.get("authorization") != f"Bearer {INGRESS_TOKEN}":
            return 403
        task = json.loads(body)
        name = hashlib.sha256(task["taskId"].encode()).hexdigest() + ".json"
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
        """Deliver each pending message to the dispatch target and retire it on a 2xx response."""
        delivered = 0
        with self.lock:
            for path in sorted(self.pending.glob("*.json")):
                task = json.loads(path.read_text())
                status = deliver(task["body"].encode(), dict(task.get("headers") or {}))
                if status not in (200, 202, 204):
                    raise RuntimeError(f"dispatch target returned {status}")
                os.link(path, self.done / path.name)
                os.unlink(path)
                delivered += 1
        return delivered

    def envelope_for(self, run_id: str) -> dict[str, Any]:
        """Return the single pending envelope for a run, without draining it."""
        matches = [json.loads(json.loads(p.read_text())["body"]) for p in self.pending.glob("*.json")]
        matches = [e for e in matches if e.get("runId") == run_id]
        if len(matches) != 1:
            raise AssertionError(f"expected one pending envelope for {run_id}, found {len(matches)}")
        return matches[0]


class StageOutput:
    """Scoped object writer for the structured #620 contract.

    Calls the test-only put helper, which reads the staged object back through scoped storage.
    Returns ``{"readBackSha256", "readBackByteSize", "objectVersion"}`` and rejects a missing
    field, a blank version, or read-back bytes whose length or SHA-256 differ from the intended
    Parquet bytes, before the completion callback can be sent.
    """

    REQUIRED = ("readBackSha256", "readBackByteSize", "objectVersion")

    def __init__(self, config: Config, scratch: Path, base_env: dict[str, str]) -> None:
        self.config = config
        self.scratch = scratch
        self.base_env = base_env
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
            **self.base_env,
            "ARCO_DELTA_PROOF_BUCKET": self.config.root,
            "ARCO_LOGFOOD_RUN_ID": run_id,
            "ARCO_LOGFOOD_PARQUET_FILE": str(local),
            "ARCO_LOGFOOD_OUTPUT_JSON": str(out_json),
        }
        run_test(self.config, "packaged_logfood::packaged_logfood_put_output", env)
        evidence = json.loads(out_json.read_text())
        if self.tamper_next:
            # Adverse case: report a read-back length that differs from the staged Parquet.
            self.tamper_next = False
            evidence = {**evidence, "readBackByteSize": evidence["readBackByteSize"] + 1}
        try:
            staged = validate_staged(evidence, object_path, parquet)
        except AssertionError as error:
            self.refusals.append(str(error))
            raise
        self.staged.append({"objectPath": object_path, **staged})
        return staged


def validate_staged(evidence: dict[str, Any], object_path: str, parquet: bytes) -> dict[str, Any]:
    """Reject any read-back evidence that is absent, blank, or differs from the intended bytes."""
    for field in StageOutput.REQUIRED:
        if field not in evidence:
            raise AssertionError(f"staged output evidence is missing {field}")
    if evidence.get("objectPath") != object_path:
        raise AssertionError("scoped writer reported a different object path")
    version = evidence["objectVersion"]
    if not isinstance(version, str) or not version.strip():
        raise AssertionError("staged object version is blank")
    if type(evidence["readBackByteSize"]) is not int or evidence["readBackByteSize"] != len(parquet):
        raise AssertionError("read-back byte size differs from the staged Parquet")
    if evidence["readBackSha256"] != hashlib.sha256(parquet).hexdigest():
        raise AssertionError("read-back SHA-256 differs from the staged Parquet")
    return {
        "readBackSha256": evidence["readBackSha256"],
        "readBackByteSize": evidence["readBackByteSize"],
        "objectVersion": version,
    }


def run_test(config: Config, name: str, env: dict[str, str]) -> None:
    subprocess.run(
        [str(config.test_bin), "--ignored", "--exact", name, "--nocapture"],
        env=env,
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        timeout=600,
    )


def make_dispatch_target(
    queue: Queue, worker: Any, config: Config, scratch: Path, base_env: dict[str, str]
) -> ThreadingHTTPServer:
    stage_structured = StageOutput(config, scratch, base_env)
    if config.stage_contract == "structured":
        stage = stage_structured
    elif config.stage_contract == "version-string":
        # Prototype only: the pinned 003595a7 worker takes a version string. Validation still runs
        # in full before the string is returned, so a mismatch is refused before completion.
        stage = lambda path, data: stage_structured(path, data)["objectVersion"]  # noqa: E731
    else:
        raise SystemExit(f"unknown stage contract {config.stage_contract!r}")
    source_token_file = scratch / "reader.token"
    results: list[dict[str, Any]] = []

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
            evidence = worker.run_dispatch(
                envelope,
                api_port=API_PORT,
                source_token_file=source_token_file,
                stage_output=stage,
            )
            results.append(evidence)
            Path(scratch / f"dispatch-{envelope['runId']}.json").write_text(
                json.dumps(evidence, sort_keys=True, indent=2)
            )
            self.send_response(204)
            self.end_headers()

    server = ThreadingHTTPServer((LOOPBACK_HOST, DISPATCH_TARGET_PORT), Handler)
    server.evidence = results  # type: ignore[attr-defined]
    server.stage_output = stage_structured  # type: ignore[attr-defined]
    server.source_token_file = source_token_file  # type: ignore[attr-defined]
    Thread(target=server.serve_forever, daemon=True).start()
    return server


def make_control_and_ingress(queue: Queue) -> list[ThreadingHTTPServer]:
    class Ingress(BaseHTTPRequestHandler):
        def log_message(self, *_args: object) -> None:
            pass

        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            if self.path != "/accept":
                self.send_response(404)
                self.end_headers()
                return
            status = queue.accept(dict(self.headers.items()), body)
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
                    f"http://{LOOPBACK_HOST}:{DISPATCH_TARGET_PORT}/dispatch",
                    data=body,
                    headers={"Content-Type": "application/json", **headers},
                    method="POST",
                )
                with urlopen(req, timeout=NETWORK_TIMEOUT) as response:
                    return response.status

            count = queue.drain(deliver)
            data = json.dumps({"delivered": count}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    servers = [
        ThreadingHTTPServer((LOOPBACK_HOST, INGRESS_PORT), Ingress),
        ThreadingHTTPServer((LOOPBACK_HOST, CONTROL_PORT), Control),
    ]
    for s in servers:
        Thread(target=s.serve_forever, daemon=True).start()
    return servers


# --- process and HTTP helpers --------------------------------------------------------------------


class Procs:
    def __init__(self, out_dir: Path) -> None:
        self.out_dir = out_dir
        self.items: list[tuple[str, subprocess.Popen[bytes]]] = []

    def start(self, name: str, argv: list[str], env: dict[str, str]) -> subprocess.Popen[bytes]:
        log = (self.out_dir / f"{name}.log").open("wb")
        proc = subprocess.Popen(argv, env=env, stdout=log, stderr=log)
        self.items.append((name, proc))
        return proc

    def stop(self, proc: subprocess.Popen[bytes]) -> None:
        proc.terminate()
        proc.wait(timeout=10)

    def stop_all(self) -> None:
        for _name, proc in reversed(self.items):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()


def ready(url: str, deadline_s: float = 60.0) -> None:
    end = time.monotonic() + deadline_s
    while time.monotonic() < end:
        try:
            with urlopen(url, timeout=1) as r:
                if r.status == 200:
                    return
        except (URLError, TimeoutError, OSError):
            time.sleep(0.2)
    raise AssertionError(f"readiness deadline: {url}")


def http(
    method: str,
    url: str,
    token: str | None = None,
    payload: Any = None,
    expected: int | tuple[int, ...] = 200,
) -> tuple[int, Any]:
    assert urlparse_host(url) == LOOPBACK_HOST, "proof must stay on loopback"
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    data = None if payload is None else json.dumps(payload).encode()
    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=NETWORK_TIMEOUT) as r:
            status, body = r.status, r.read()
    except HTTPError as e:
        status, body = e.code, e.read()
    want = (expected,) if isinstance(expected, int) else expected
    if status not in want:
        raise AssertionError(f"{method} {url} -> {status}: {body[:500]!r}")
    return status, (json.loads(body) if body else None)


def urlparse_host(url: str) -> str:
    from urllib.parse import urlparse

    return urlparse(url).hostname or ""


# --- JWT and scenario ----------------------------------------------------------------------------


def hs256(secret: str, payload: dict[str, Any]) -> str:
    import base64
    import hmac

    def enc(v: Any) -> bytes:
        return base64.urlsafe_b64encode(json.dumps(v, separators=(",", ":")).encode()).rstrip(b"=")

    msg = enc({"alg": "HS256", "typ": "JWT"}) + b"." + enc(payload)
    sig = base64.urlsafe_b64encode(hmac.digest(secret.encode(), msg, "sha256")).rstrip(b"=")
    return (msg + b"." + sig).decode()


def operator_jwt() -> str:
    now = int(time.time())
    return hs256(
        JWT_SECRET,
        {
            "sub": "reference-operator",
            "tenant": TENANT,
            "workspace": WORKSPACE,
            "groups": ["arco-operators"],
            "iss": "reference",
            "aud": "arco-api",
            "exp": now + 3600,
            "iat": now,
        },
    )


def checkpoint_key(run_id: str) -> str:
    return f"tenant={TENANT}/workspace={WORKSPACE}/flow/usage-completions/{run_id}.json"


def s3_head(config: Config, key: str) -> bool:
    """Return True if the object exists. Uses the guest AWS CLI against loopback MinIO."""
    env = {**os.environ, "AWS_ACCESS_KEY_ID": config.s3_ak, "AWS_SECRET_ACCESS_KEY": config.s3_sk,
           "AWS_REGION": "us-east-1", "AWS_CONFIG_FILE": "/dev/null", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null"}
    r = subprocess.run(
        ["aws", "--endpoint-url", config.s3_endpoint, "s3api", "head-object",
         "--bucket", config.bucket, "--key", key],
        env=env, capture_output=True, text=True, timeout=60,
    )
    if r.returncode == 0:
        return True
    if "404" in r.stderr or "NoSuchKey" in r.stderr or "Not Found" in r.stderr:
        return False
    raise AssertionError(f"head-object failed unexpectedly: {r.stderr[:300]}")


def reconciler_env(base: dict[str, str], config: Config, scratch: Path, owner_url: str, seed: dict[str, Any]) -> dict[str, str]:
    """Build the opt-in ARCO_FLOW_USAGE_COMPLETION profile for one reconciler process."""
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
    return {**base, "ARCO_FLOW_PORT": "5190", "ARCO_FLOW_USAGE_COMPLETION": json.dumps(completion)}


def delta_versions(config: Config, table_id: str, versions: list[int], pylib_env: dict[str, str]) -> dict[int, dict[str, Any]]:
    """Read explicit Delta versions via delta-rs and aggregate them with DataFusion.

    Returns per-version row counts and executed sums, keyed by source_delta_version, so the
    assertions compare exact selected snapshots rather than the latest table state.
    """
    script = Path(config.out_dir / "delta_read.py")
    script.write_text(_DELTA_READ_SCRIPT)
    out = subprocess.check_output(
        [sys.executable, str(script), config.root, config.bucket, table_id, json.dumps(versions)],
        env=pylib_env, text=True, timeout=300,
    )
    return {int(k): v for k, v in json.loads(out).items()}


_DELTA_READ_SCRIPT = r'''
import json, sys
from deltalake import DeltaTable
from datafusion import SessionContext
import pyarrow as pa

root, bucket, table_id, versions_json = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
selection = json.loads(versions_json)
opts = {
    "AWS_ENDPOINT_URL": "http://127.0.0.1:9000",
    "AWS_ACCESS_KEY_ID": "logfood-local",
    "AWS_SECRET_ACCESS_KEY": "logfood-local-secret",
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}
location = f"{root}/tenant=tenant1/workspace=workspace1/tables/{table_id}"
if selection == "all":
    # Enumerate every committed version explicitly; each one is then read by its own version.
    versions = list(range(DeltaTable(location, storage_options=opts).version() + 1))
else:
    versions = selection
result = {}
for v in versions:
    dt = DeltaTable(location, version=v, storage_options=opts)
    table = dt.to_pyarrow_table()
    ctx = SessionContext()
    df = ctx.from_arrow(table, "usage")
    rows = df.to_arrow_table().to_pylist()
    result[str(v)] = {
        "deltaVersion": dt.version(),
        "rowCount": len(rows),
        "executed": sum(r["executed"] for r in rows),
        "sourceDeltaVersions": sorted({r["source_delta_version"] for r in rows}),
    }
print(json.dumps(result, sort_keys=True))
'''


def run_scenario(config: Config) -> dict[str, Any]:
    """Drive the proof. Returns the assembled evidence; raises on the first failed assertion."""
    fresh_out(config)
    scratch = Path(tempfile.mkdtemp(prefix="logfood-scratch-", dir=config.out_dir.parent))
    scratch.chmod(0o700)
    worker, proxy_mod = load_modules(config)
    write_rs256_public_key(config, scratch)
    base = base_env(config, scratch)
    internal_token = hs256(INTERNAL_SECRET, {
        "iss": INTERNAL_ISSUER, "aud": INTERNAL_AUDIENCE, "sub": INTERNAL_SUBJECT,
        "iat": int(time.time()), "exp": int(time.time()) + 3600,
    })
    compactor_url = f"http://bearer:{internal_token}@{LOOPBACK_HOST}:{COMPACTOR_PORT}"
    base["ARCO_FLOW_COMPACTOR_URL"] = compactor_url
    base["ARCO_ORCH_COMPACTOR_URL"] = compactor_url
    procs = Procs(config.out_dir)
    evidence: dict[str, Any] = {"cases": {}, "config": {"bucket": config.bucket}}
    try:
        store = Path(tempfile.mkdtemp(prefix="logfood-store-", dir=config.out_dir.parent))
        minio_env = {
            **os.environ,
            "MINIO_ROOT_USER": config.s3_ak,
            "MINIO_ROOT_PASSWORD": config.s3_sk,
            "MINIO_UPDATE": "off",
        }
        procs.start(
            "minio",
            [str(config.minio_bin), "server", str(store),
             "--address", f"{LOOPBACK_HOST}:{S3_PORT}", "--console-address", f"{LOOPBACK_HOST}:9001"],
            minio_env,
        )
        ready(config.s3_endpoint + "/minio/health/ready")
        aws_env = {**base, "AWS_ENDPOINT_URL": config.s3_endpoint}
        subprocess.run(["aws", "--endpoint-url", config.s3_endpoint, "s3api", "create-bucket",
                        "--bucket", config.bucket], env=aws_env, check=True, timeout=60)
        subprocess.run(["aws", "--endpoint-url", config.s3_endpoint, "s3api", "put-bucket-versioning",
                        "--bucket", config.bucket, "--versioning-configuration", "Status=Enabled"],
                       env=aws_env, check=True, timeout=60)
        status = subprocess.run(["aws", "--endpoint-url", config.s3_endpoint, "s3api", "get-bucket-versioning",
                                 "--bucket", config.bucket, "--query", "Status", "--output", "text"],
                                env=aws_env, check=True, capture_output=True, text=True, timeout=60)
        assert status.stdout.strip() == "Enabled", status.stdout
        evidence["cases"]["bucketVersioning"] = "Enabled"
        seed_dir = config.out_dir / "seed"
        seed_dir.mkdir(mode=0o700)
        seed_env = {**base, "ARCO_DELTA_PROOF_BUCKET": config.root, "ARCO_LOGFOOD_SEED_DIR": str(seed_dir)}
        run_test(config, "packaged_logfood::packaged_logfood_seed", seed_env)
        seed = json.loads((seed_dir / "seed-manifest.json").read_text())
        # Bind the seeded Activity and Usage tables into the packaged API from the seed manifest.
        base["ARCO_ACTIVITY_TABLE_BINDINGS"] = json.dumps(seed["activityTableBindings"])
        base["ARCO_USAGE_TABLE_BINDINGS"] = json.dumps(seed["usageBindings"])
        write_secret(scratch / "reader.token", seed["tokens"]["reader"])
        write_secret(scratch / "publisher.token", seed["tokens"]["publisher"])
        write_secret(scratch / "usage-reader.token", seed["tokens"]["usageReader"])
        write_secret(scratch / "recorder.token", seed["tokens"]["recorder"])
        evidence["cases"]["seedManifest"] = "written"

        queue_root = scratch / "queue"
        queue = Queue(queue_root)
        control_servers = make_control_and_ingress(queue)
        dispatch = make_dispatch_target(queue, worker, config, scratch, base)
        evidence["cases"]["dispatchTargetLoopback"] = True
        _ = control_servers, dispatch  # kept alive by their threads

        api_url = f"http://{LOOPBACK_HOST}:{API_PORT}"
        compactor_env = {
            **base,
            "ARCO_FLOW_PORT": str(COMPACTOR_PORT),
            "ARCO_INTERNAL_AUTH_ISSUER": INTERNAL_ISSUER,
            "ARCO_INTERNAL_AUTH_AUDIENCE": INTERNAL_AUDIENCE,
            "ARCO_INTERNAL_AUTH_ALLOWED_SUBS": INTERNAL_SUBJECT,
            "ARCO_INTERNAL_AUTH_HS256_SECRET": INTERNAL_SECRET,
            "ARCO_INTERNAL_AUTH_ALLOW_HS256": "true",
        }
        procs.start("compactor", [str(config.bin_dir / "arco_flow_compactor")], compactor_env)
        ready(f"http://{LOOPBACK_HOST}:{COMPACTOR_PORT}/health")
        evidence["cases"]["orchestrationCompactorReady"] = True
        api = procs.start("arco-api", [str(config.bin_dir / "arco-api")], base)
        ready(api_url + "/health")
        dispatcher = procs.start(
            "dispatcher", [str(config.bin_dir / "arco_flow_dispatcher")], {**base, "ARCO_FLOW_PORT": str(DISPATCHER_PORT)}
        )
        procs.start("sweeper", [str(config.bin_dir / "arco_flow_sweeper")], {**base, "ARCO_FLOW_PORT": str(SWEEPER_PORT)})
        ready(f"http://{LOOPBACK_HOST}:{DISPATCHER_PORT}/health")
        ready(f"http://{LOOPBACK_HOST}:{SWEEPER_PORT}/health")
        evidence["cases"]["serviceStart"] = "ready"
        _ = api
        run_steps(config, procs, base, scratch, seed, queue, dispatch, worker, proxy_mod, evidence)
    finally:
        procs.stop_all()
    return evidence


def post_events(events: list[dict[str, Any]], recorder: str) -> None:
    api = f"http://{LOOPBACK_HOST}:{API_PORT}"
    _, body = http("POST", api + ACTIVITY_BATCH, recorder, {"events": events})
    results = body.get("results") if isinstance(body, dict) else None
    assert isinstance(results, list) and len(results) == len(events), body
    # Each Activity event must be committed, not merely accepted, before a pin is issued.
    uncommitted = [r for r in results if not isinstance(r, dict) or r.get("commitVersion") is None]
    assert not uncommitted, f"Activity batch has uncommitted results: {uncommitted!r}"


def uuid7() -> str:
    """Return a UUIDv7 (the Activity source-event ID form the API accepts)."""
    import uuid

    raw = bytearray(os.urandom(16))
    millis = int(time.time() * 1000)
    raw[0:6] = millis.to_bytes(6, "big")
    raw[6] = 0x70 | (raw[6] & 0x0F)
    raw[8] = 0x80 | (raw[8] & 0x3F)
    return str(uuid.UUID(bytes=bytes(raw)))


def activity_event(hour: int, offset: int, operation: str) -> dict[str, Any]:
    return {
        "schemaVersion": 1,
        "sourceEventId": uuid7(),
        "occurredAtMs": hour + offset,
        "fields": {
            "stage": "execution",
            "outcome": "succeeded",
            "surface_id": "revenue",
            "release_id": "rel_revenue",
            "operation_id": operation,
        },
    }


def pin_stream(reader_token: str, min_version: int = 0, deadline_s: float = 90.0) -> dict[str, Any]:
    """Issue a pin once the Activity stream has published at least ``min_version`` events.

    The pin is taken from the published head, so a pin issued before the commits are finalized
    reports version 0. Poll until the finalized head reaches the expected count, or fail.
    """
    api = f"http://{LOOPBACK_HOST}:{API_PORT}"
    end = time.monotonic() + deadline_s
    while True:
        _, pin = http("POST", api + PINS, reader_token, {})
        assert isinstance(pin.get("pinId"), str) and pin["pinId"], pin
        if pin.get("publishedVersion", 0) >= min_version:
            return pin
        if time.monotonic() >= end:
            raise AssertionError(f"Activity stream published {pin.get('publishedVersion')} < {min_version}: {pin}")
        time.sleep(1.0)


def dispatch_and_drain(queue: Queue, run_id: str, dispatcher_url: str, control_url: str) -> dict[str, Any]:
    _, emitted = http("POST", dispatcher_url + "/run", None, {})
    assert emitted["ready_dispatch_emitted"] == 1, emitted
    _, enqueued = http("POST", dispatcher_url + "/run", None, {})
    assert enqueued["dispatch_enqueued"] == 1 and enqueued["dispatch_failed"] == 0, enqueued
    envelope = queue.envelope_for(run_id)
    _, drained = http("POST", control_url + "/drain", None, {})
    assert drained["delivered"] == 1, drained
    return envelope


def run_steps(
    config: Config,
    procs: Procs,
    base: dict[str, str],
    scratch: Path,
    seed: dict[str, Any],
    queue: Queue,
    dispatch: ThreadingHTTPServer,
    worker: Any,
    proxy_mod: Any,
    evidence: dict[str, Any],
) -> None:
    api = f"http://{LOOPBACK_HOST}:{API_PORT}"
    dispatcher_url = f"http://{LOOPBACK_HOST}:{DISPATCHER_PORT}"
    control_url = f"http://{LOOPBACK_HOST}:{CONTROL_PORT}"
    reconciler_url = f"http://{LOOPBACK_HOST}:5190"
    hour = seed["hourStartMs"]
    publisher = seed["tokens"]["publisher"]
    recorder = seed["tokens"]["recorder"]
    reader = seed["tokens"]["reader"]
    ws = f"/api/v1/workspaces/{WORKSPACE}"

    # Activity: two executions in the approved hour, then a pinned rollup run.
    post_events([activity_event(hour, 1000 + i, f"req_{i}") for i in range(2)], recorder)
    # The published version counts commits: the two-event batch is one commit.
    pin1 = pin_stream(reader, min_version=1)
    manifest_body = {
        "manifestVersion": "1.0",
        "codeVersionId": "logfood-" + pin1["pinId"][:8],
        "assets": [{
            "key": {"namespace": "analytics", "name": "surface_usage_hourly"},
            "id": "usage_asset",
            "code": {"entrypoint": "usage_rollup"},
            "execution": {"payload": {
                "streamPinId": pin1["pinId"], "hourStartMs": hour, "transformSha256": TRANSFORM,
            }},
        }],
    }
    http("POST", api + ws + "/manifests", publisher, manifest_body, expected=201)
    _, run1 = http("POST", api + ws + "/runs", publisher,
                   {"selection": [TASK], "runKey": f"logfood:{hour}:{pin1['pinId']}"}, expected=201)
    envelope1 = dispatch_and_drain(queue, run1["runId"], dispatcher_url, control_url)
    evidence["cases"]["run1Dispatched"] = envelope1["runId"] == run1["runId"]

    # Phase 1: one shared UsageProxy across reconciler process 1 (dropped response) and 2 (restart).
    key1 = checkpoint_key(run1["runId"])
    with proxy_mod.UsageProxy(API_PORT, drop_once=True) as proxy:
        completion_env = reconciler_env(base, config, scratch, proxy.url, seed)
        rec1 = procs.start("reconciler-1", [str(config.bin_dir / "arco_flow_automation_reconciler")], completion_env)
        ready(reconciler_url + "/health")
        status1, body1 = http("POST", reconciler_url + "/run", None, {}, expected=(200, 500, 502, 503))
        evidence["cases"]["tick1Response"] = {"status": status1, "body": body1}
        assert proxy.dropped.wait(timeout=120), f"owner publish response was never dropped; tick1 status={status1} body={body1!r}"
        evidence["cases"]["tick1FailedAfterDrop"] = status1 != 200
        assert not s3_head(config, key1), "checkpoint must be absent before independent receipt recovery"
        evidence["cases"]["checkpointAbsentBeforeRecovery"] = True
        procs.stop(rec1)

        rec2 = procs.start("reconciler-2", [str(config.bin_dir / "arco_flow_automation_reconciler")], completion_env)
        ready(reconciler_url + "/health")
        _, recovered = http("POST", reconciler_url + "/run", None, {})
        # The reconciler summary reports the owner-confirmed checkpoints as usage_publications.
        assert recovered.get("usage_publications") == 1 and recovered.get("usage_rejections") == 0, recovered
        assert s3_head(config, key1), "checkpoint missing after authorized receipt recovery"
        evidence["cases"]["checkpointAfterReceiptRecovery"] = recovered
        evidence["proxy"] = proxy.evidence()
        procs.stop(rec2)

    # Phase 2: late Activity changes the same hour and creates a new pin that replaces it.
    post_events([activity_event(hour, 2000, "req_late")], recorder)
    pin2 = pin_stream(reader, min_version=pin1["publishedVersion"] + 1)
    assert pin2["pinId"] != pin1["pinId"], f"late Activity must create a new pin: pin1={pin1} pin2={pin2}"
    manifest_body["codeVersionId"] = "logfood-" + pin2["pinId"][:8]
    manifest_body["assets"][0]["execution"]["payload"]["streamPinId"] = pin2["pinId"]
    http("POST", api + ws + "/manifests", publisher, manifest_body, expected=201)
    _, run2 = http("POST", api + ws + "/runs", publisher,
                   {"selection": [TASK], "runKey": f"logfood:{hour}:{pin2['pinId']}"}, expected=201)
    dispatch_and_drain(queue, run2["runId"], dispatcher_url, control_url)
    with proxy_mod.UsageProxy(API_PORT, drop_once=False) as proxy2:
        env2 = reconciler_env(base, config, scratch, proxy2.url, seed)
        rec3 = procs.start("reconciler-3", [str(config.bin_dir / "arco_flow_automation_reconciler")], env2)
        ready(reconciler_url + "/health")
        _, replaced = http("POST", reconciler_url + "/run", None, {})
        assert s3_head(config, checkpoint_key(run2["runId"])), "replacement checkpoint missing"
        evidence["cases"]["lateActivityReplacement"] = replaced
        procs.stop(rec3)

    # Adverse: a third run whose staged read-back length differs from the Parquet it staged.
    # The launcher must refuse before completion, so no owner publication or checkpoint follows.
    post_events([activity_event(hour, 3000, "req_adverse")], recorder)
    pin3 = pin_stream(reader, min_version=pin2["publishedVersion"] + 1)
    manifest_body["codeVersionId"] = "logfood-" + pin3["pinId"][:8]
    manifest_body["assets"][0]["execution"]["payload"]["streamPinId"] = pin3["pinId"]
    http("POST", api + ws + "/manifests", publisher, manifest_body, expected=201)
    _, run3 = http("POST", api + ws + "/runs", publisher,
                   {"selection": [TASK], "runKey": f"logfood:{hour}:{pin3['pinId']}"}, expected=201)
    dispatch.stage_output.tamper_next = True  # type: ignore[attr-defined]
    refused = None
    try:
        dispatch_and_drain(queue, run3["runId"], dispatcher_url, control_url)
    except Exception as error:  # the dispatch target answers with an error; completion is never sent
        refused = type(error).__name__
    refusals = dispatch.stage_output.refusals  # type: ignore[attr-defined]
    assert refusals and "read-back byte size" in refusals[-1], refusals
    evidence["cases"]["adverseStagedMismatchRefused"] = {
        "refusal": refusals[-1], "drainError": refused, "runId": run3["runId"],
    }
    with proxy_mod.UsageProxy(API_PORT, drop_once=False) as proxy3:
        env3 = reconciler_env(base, config, scratch, proxy3.url, seed)
        rec4 = procs.start("reconciler-4", [str(config.bin_dir / "arco_flow_automation_reconciler")], env3)
        ready(reconciler_url + "/health")
        _, adverse_tick = http("POST", reconciler_url + "/run", None, {})
        procs.stop(rec4)
    assert adverse_tick.get("usage_publications") == 0, adverse_tick
    assert not s3_head(config, checkpoint_key(run3["runId"])), "refused run must have no checkpoint"
    evidence["cases"]["adverseOwnerState"] = {
        "checkpointAbsent": True, "reconcilerTick": adverse_tick,
        "ownerPublishForRun": [e for e in proxy3.evidence() if e["method"] == "POST" and e["path"] == USAGE],
    }

    # Explicit Delta selections: old version (two executions) and latest (three executions).
    evidence["cases"]["delta"] = delta_versions(config, seed["usageTableId"], "all", base)
    evidence["cases"]["dispatchEvidenceDir"] = str(scratch)



def _config_from_env() -> Config:
    def need(name: str) -> str:
        value = os.environ.get(name)
        if not value:
            raise SystemExit(f"{name} is required")
        return value

    pylib = os.environ.get("LOGFOOD_PYLIB")
    test_source = os.environ.get("LOGFOOD_TEST_SOURCE")
    return Config(
        test_source=Path(test_source) if test_source else None,
        stage_contract=os.environ.get("LOGFOOD_STAGE_CONTRACT", "structured"),
        bin_dir=Path(need("LOGFOOD_BIN_DIR")),
        test_bin=Path(need("LOGFOOD_TEST_BIN")),
        minio_bin=Path(need("LOGFOOD_MINIO_BIN")),
        module_dir=Path(need("LOGFOOD_MODULE_DIR")),
        out_dir=Path(need("LOGFOOD_OUT_DIR")),
        pylib=Path(pylib) if pylib else None,
    )


if __name__ == "__main__":
    cfg = _config_from_env()
    result = run_scenario(cfg)
    digests = {
        str(p.relative_to(cfg.out_dir)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(cfg.out_dir.rglob("*"))
        if p.is_file() and p.name != "evidence.json" and "seed" not in p.parts[-2:-1]
    }
    result["evidenceSha256"] = digests
    (cfg.out_dir / "evidence.json").write_text(json.dumps(result, sort_keys=True, indent=2, default=str))
    print(json.dumps(result["cases"], sort_keys=True, default=str))
