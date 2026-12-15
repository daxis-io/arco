"""Versioned loopback-only Arco Flow #542 missing-pointer and recovery proof.

Reuses ``qualify_minio.py`` and ``worker_pull_pilot_proof.py`` against real
``arco-api`` and ``arco_flow_compactor`` binaries on isolated versioned
loopback MinIO buckets. Run-submission refusal probes cover accepted-key replay
only, using the original payload. Bucket comparisons require unchanged
non-lock history and check each required lock pair in its call window.

- ``push``: provision once -> publish a selected manifest chain via ``arco-api`` ->
  export a cut and bind its pointer and manifest subset -> delete selected
  pointer inside owned MinIO -> observe retained versions and typed 409
  refusals across API and compactor surfaces -> reject stale fence -> execute
  fenced ``/restore`` -> verify restored readback and live successor publication.
- ``worker-pull``: provision once -> publish chained worker-pull selection ->
  prove push ``/export`` refuses worker-pull authority -> delete selected
  pointer inside owned MinIO -> observe retained versions and typed 409 refusals
  across API, worker-pull, and compactor surfaces -> observe fenced
  ``/restore`` refuse worker-pull ownership
  while the selected pointer remains absent.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time
import traceback
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator
from urllib.error import HTTPError
from urllib.parse import quote, urlparse
from urllib.request import ProxyHandler, Request, build_opener

sys.dont_write_bytecode = True

SOURCE_ROOT = Path(__file__).resolve().parents[3]
PULL_DIR = SOURCE_ROOT / "crates/arco-flow/examples/operator_owned_worker_pull"
API_TESTS_DIR = SOURCE_ROOT / "crates/arco-api/tests"
for _dir in (PULL_DIR, API_TESTS_DIR):
    if str(_dir) not in sys.path:
        sys.path.insert(0, str(_dir))

import worker_pull_pilot_proof as pilot  # noqa: E402
from qualify_minio import (  # noqa: E402
    MINIO_PASSWORD,
    MINIO_USER,
    NoRedirect,
    aws_call,
    serve_minio,
    sha256,
)
from qualify_minio import now as utc_iso  # noqa: E402
from qualify_minio import save as save_json  # noqa: E402

TENANT, PUSH_WS, PULL_WS = "proof", "flow-push", "flow-pull"
POINTER_SUFFIX = "state/orchestration/manifest.pointer.json"
RESERVATION_SUFFIX = "state/orchestration/bootstrap-reservation.v1"
MANIFESTS_PREFIX = "state/orchestration/manifests/"
RECOVERY_CUT_SUFFIX = "state/orchestration/recovery-cuts/sealed-cut.json"
LOCK_KEY = "locks/orchestration.compaction.lock.json"
PENDING_BYTES, RESERVATION_BYTES = b'{"bootstrap":"pending-v1"}', b"v1"
API_ISS, API_AUD = "api-pilot", "arco-api"
INT_AUD, INT_SUB = "arco-flow-compactor", "flow-542-operator"
CASES = ("push", "worker-pull")
SAFE_ENV = {"PATH": os.defpath}
MANIFEST_PATH = re.compile(r"state/orchestration/manifests/([0-9]{20})\.json")
ALREADY_PROVISIONED = 'Error: Configuration { message: "workspace already has an orchestration pointer" }'
DIGEST_MISMATCH = "retained cut digest does not match the trusted recovery inventory"
PULL_CUT_REFUSAL = "core error: invalid input: invalid selected cut: worker pull owns this workspace"
REJECTED_PREFIXES = ("AWS_", "GOOGLE_", "GCP_", "CLOUDSDK_", "AZURE_", "ARCO_TEST_R2_")
REJECTED_EXACT = frozenset(
    {
        "ARCO_PULL_TEST_MODE",
        "ARCO_STORAGE_BUCKET",
        "ARCO_ORCH_COMPACTOR_URL",
        "ARCO_FLOW_COMPACTOR_URL",
        "ARCO_FLOW_WORKER_PULL_PILOT_PATH",
    }
)
REJECTED_LOWER = frozenset({"http_proxy", "https_proxy", "all_proxy"})
OPENER = build_opener(ProxyHandler({}), NoRedirect())


def reject_ambient_provider_env(environ: dict[str, str] | os._Environ[str]) -> None:
    rejected = sorted(
        k for k in environ if k.startswith(REJECTED_PREFIXES) or k in REJECTED_EXACT or k.lower() in REJECTED_LOWER
    )
    if rejected:
        raise RuntimeError(f"loopback-only proof rejects ambient provider/proxy env: {', '.join(rejected)}")


def assert_loopback_url(url: str) -> None:
    p = urlparse(url)
    if p.scheme != "http" or p.hostname != "127.0.0.1" or p.port is None or p.username or p.password:
        raise ValueError(f"proof URL must stay on plain loopback 127.0.0.1:<port>: {url!r}")


def assert_loopback_s3_env(s3_env: dict[str, str]) -> None:
    endpoint = s3_env.get("AWS_ENDPOINT", "")
    assert_loopback_url(endpoint)
    if endpoint != f"http://127.0.0.1:{urlparse(endpoint).port}":
        raise ValueError("loopback S3 endpoint must be a bare origin")
    expected = {
        **SAFE_ENV,
        "AWS_ACCESS_KEY_ID": MINIO_USER,
        "AWS_SECRET_ACCESS_KEY": MINIO_PASSWORD,
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        "AWS_CONFIG_FILE": os.devnull,
        "NO_PROXY": "127.0.0.1",
    }
    if s3_env.keys() != expected.keys() | {"AWS_ENDPOINT"}:
        raise ValueError("loopback S3 env keys differ from the fixture allowlist")
    for key, value in expected.items():
        if s3_env[key] != value:
            raise ValueError(f"loopback S3 env mismatch for {key}")


def stack_ports() -> tuple[int, int, int]:
    with ExitStack() as sockets:
        listeners = [sockets.enter_context(socket.socket()) for _ in range(3)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        comp, api, grpc = listeners
        return comp.getsockname()[1], api.getsockname()[1], grpc.getsockname()[1]


def internal_jwt(secret: str) -> str:
    def b64(obj: dict[str, Any]) -> bytes:
        return base64.urlsafe_b64encode(json.dumps(obj, separators=(",", ":")).encode()).rstrip(b"=")

    now = int(time.time())
    msg = (
        b64({"alg": "HS256", "typ": "JWT"})
        + b"."
        + b64({"sub": INT_SUB, "iss": API_ISS, "aud": INT_AUD, "iat": now, "nbf": now - 1, "exp": now + 3600})
    )
    return (msg + b"." + base64.urlsafe_b64encode(hmac.digest(secret.encode(), msg, "sha256")).rstrip(b"=")).decode(
        "ascii"
    )


def http_raw(
    url: str, *, method: str = "GET", token: str | None = None, body: Any = None, expected: int = 200
) -> tuple[int, dict[str, str], bytes]:
    assert_loopback_url(url)
    headers = {"Content-Type": "application/json"} if body is not None else {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = Request(url, data=None if body is None else json.dumps(body).encode(), headers=headers, method=method)
    try:
        with OPENER.open(req, timeout=30) as resp:
            status, hdrs, raw = resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except HTTPError as err:
        status, hdrs, raw = err.code, {k.lower(): v for k, v in err.headers.items()}, err.read()
    if status != expected:
        raise AssertionError(
            f"{method} {url} -> HTTP {status}, expected {expected}: {raw.decode(errors='replace')[:800]}"
        )
    return status, hdrs, raw


def http_json(
    url: str, *, method: str = "GET", token: str | None = None, body: Any = None, expected: int = 200
) -> tuple[int, Any]:
    st, _, raw = http_raw(url, method=method, token=token, body=body, expected=expected)
    return st, json.loads(raw) if raw else None


def s3_api(aws: str, s3_env: dict[str, str], *args: str) -> dict[str, Any]:
    assert_loopback_s3_env(s3_env)
    return aws_call(aws, s3_env, *args)


def assert_pointer_absent(aws: str, s3_env: dict[str, str], bucket: str, key: str) -> dict[str, Any]:
    assert_loopback_s3_env(s3_env)
    result = subprocess.run(
        [
            aws,
            "--region",
            "us-east-1",
            "--endpoint-url",
            s3_env["AWS_ENDPOINT"],
            "--no-cli-pager",
            "s3api",
            "head-object",
            "--bucket",
            bucket,
            "--key",
            key,
        ],
        env=s3_env,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    diagnostic = result.stderr.strip()
    assert result.returncode == 254 and diagnostic in {
        "An error occurred (404) when calling the HeadObject operation: Not Found",
        "An error occurred (NotFound) when calling the HeadObject operation: Not Found",
    }, (result.returncode, diagnostic)
    return {"exitCode": result.returncode, "diagnostic": diagnostic}


def create_versioned_bucket(aws: str, s3_env: dict[str, str], bucket: str) -> dict[str, Any]:
    s3_api(aws, s3_env, "create-bucket", "--bucket", bucket)
    s3_api(aws, s3_env, "put-bucket-versioning", "--bucket", bucket, "--versioning-configuration", "Status=Enabled")
    versioning = s3_api(aws, s3_env, "get-bucket-versioning", "--bucket", bucket)
    assert versioning.get("Status") == "Enabled", versioning
    return versioning


def fetch_object(
    case_dir: Path, label: str, aws: str, s3_env: dict[str, str], bucket: str, key: str
) -> tuple[bytes, dict[str, Any]]:
    head = s3_api(aws, s3_env, "head-object", "--bucket", bucket, "--key", key)
    return fetch_version(case_dir, label, aws, s3_env, bucket, key, head, head["ContentLength"])


def fetch_version(
    case_dir: Path,
    label: str,
    aws: str,
    s3_env: dict[str, str],
    bucket: str,
    key: str,
    version: dict[str, Any],
    size: int,
) -> tuple[bytes, dict[str, Any]]:
    ver, etag = version.get("VersionId"), version.get("ETag")
    assert ver and ver != "null" and etag, version
    target = case_dir / f"{label}.bin"
    meta = s3_api(
        aws,
        s3_env,
        "get-object",
        "--bucket",
        bucket,
        "--key",
        key,
        "--version-id",
        ver,
        "--if-match",
        etag,
        str(target),
    )
    assert (meta.get("VersionId"), meta.get("ETag")) == (ver, etag)
    data = target.read_bytes()
    assert len(data) == size
    return data, {
        "key": key,
        "versionId": ver,
        "etag": etag,
        "byteSize": size,
        "sha256": hashlib.sha256(data).hexdigest(),
    }


def list_versions(
    aws: str, s3_env: dict[str, str], bucket: str, prefix: str
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    out = s3_api(aws, s3_env, "list-object-versions", "--bucket", bucket, "--prefix", prefix, "--no-paginate")
    assert not out.get("IsTruncated"), out
    return list(out.get("Versions", [])), list(out.get("DeleteMarkers", []))


def authority_inventory(aws: str, s3_env: dict[str, str], bucket: str) -> dict[str, list[dict[str, Any]]]:
    versions, markers = list_versions(aws, s3_env, bucket, "")
    return {"versions": sorted(versions, key=version_order), "deleteMarkers": sorted(markers, key=version_order)}


def version_order(entry: dict[str, Any]) -> tuple[str, str]:
    return entry["Key"], entry["VersionId"]


def snapshot_paths(inventory: dict[str, Any], ws_prefix: str) -> list[str]:
    return sorted(
        {
            entry["Key"].removeprefix(ws_prefix)
            for entry in inventory["versions"]
            if entry["IsLatest"]
            and entry["Key"].startswith(ws_prefix)
            and MANIFEST_PATH.fullmatch(entry["Key"].removeprefix(ws_prefix))
        }
    )


def assert_authority_unchanged(before: dict[str, Any], after: dict[str, Any]) -> None:
    for kind in ("versions", "deleteMarkers"):
        if before[kind] != after[kind]:
            missing = [entry for entry in before[kind] if entry not in after[kind]]
            added = [entry for entry in after[kind] if entry not in before[kind]]
            raise AssertionError(f"{kind} changed: missing or modified={missing}; added or modified={added}")


def assert_lock_inventory_transition(
    before: dict[str, Any],
    after: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    (prior,) = [v for v in before["versions"] if v["Key"] == LOCK_KEY and v["IsLatest"]]
    old_versions = {version_order(v) for v in before["versions"]}
    added = [v for v in after["versions"] if v["Key"] == LOCK_KEY and version_order(v) not in old_versions]
    assert len(added) == 2, f"wanted exactly one acquire/release pair: {added}"
    (released,) = [v for v in added if v["IsLatest"]]
    (acquired,) = [v for v in added if not v["IsLatest"]]
    expected = [{**v, "IsLatest": False} if v == prior else v for v in before["versions"]] + added
    assert_authority_unchanged({**before, "versions": sorted(expected, key=version_order)}, after)
    return prior, acquired, released


def assert_lock_records(
    prior: dict[str, Any],
    acquired: dict[str, Any],
    released: dict[str, Any],
    started: datetime,
    finished: datetime,
) -> None:
    acquired_at = datetime.fromisoformat(acquired["acquiredAt"])
    assert started <= acquired_at <= finished
    assert datetime.fromisoformat(prior["expiresAt"]) <= acquired_at < datetime.fromisoformat(acquired["expiresAt"])
    assert acquired["sequenceNumber"] == prior["sequenceNumber"] + 1
    assert acquired["holderId"] and acquired["holderId"] != prior["holderId"]
    assert acquired.get("operation") is None and released.get("operation") is None
    assert released == {**acquired, "expiresAt": released["expiresAt"]}
    assert acquired_at - timedelta(seconds=1) <= datetime.fromisoformat(released["expiresAt"]) <= finished


@contextmanager
def checked_bucket(
    case_dir: Path,
    aws: str,
    s3_env: dict[str, str],
    bucket: str,
    label: str,
    *,
    require_lock_pair: bool = False,
) -> Iterator[dict[str, Any]]:
    before = authority_inventory(aws, s3_env, bucket)
    before_file = f"inventory-{label}-before.json"
    after_file = f"inventory-{label}-after.json"
    save_json(case_dir / before_file, before)
    evidence: dict[str, Any] = {
        "scope": "all versions and delete markers in the bucket",
        "before": before_file,
        "after": after_file,
    }
    started = datetime.now(timezone.utc)
    try:
        yield evidence
    finally:
        finished = datetime.now(timezone.utc)
        after = authority_inventory(aws, s3_env, bucket)
        save_json(case_dir / after_file, after)
    if require_lock_pair:
        prior, acquired, released = assert_lock_inventory_transition(before, after)
        lock_effects = {}
        for phase, version in (("prior", prior), ("acquired", acquired), ("released", released)):
            label_phase = f"lock-{label}-{phase}"
            raw, identity = fetch_version(
                case_dir,
                label_phase,
                aws,
                s3_env,
                bucket,
                LOCK_KEY,
                version,
                version["Size"],
            )
            lock_effects[phase] = {**identity, "record": json.loads(raw), "file": f"{label_phase}.bin"}
        assert_lock_records(
            lock_effects["prior"]["record"],
            lock_effects["acquired"]["record"],
            lock_effects["released"]["record"],
            started,
            finished,
        )
        evidence["requiredLockAcquireReleasePair"] = lock_effects
        evidence["lockObservation"] = {
            "scope": "isolated call window",
            "startedAt": started.isoformat(),
            "finishedAt": finished.isoformat(),
            "requestBoundHolderCorrelation": False,
        }
    else:
        assert_authority_unchanged(before, after)
        evidence["requiredLockAcquireReleasePair"] = None
    evidence["noNonLockWritesObserved"] = True


def assert_pointer_transition(
    before: dict[str, Any],
    after: dict[str, Any],
    key: str,
    old_kind: str,
    old_version: str,
    new_kind: str,
    new_version: str,
) -> None:
    expected = {kind: [dict(entry) for entry in entries] for kind, entries in before.items()}
    old = [entry for entry in expected[old_kind] if version_order(entry) == (key, old_version)]
    assert len(old) == 1 and old[0]["IsLatest"], old
    old[0]["IsLatest"] = False
    assert not any(version_order(entry) == (key, new_version) for entries in before.values() for entry in entries)
    new = [entry for entry in after[new_kind] if version_order(entry) == (key, new_version)]
    assert len(new) == 1 and new[0]["IsLatest"], new
    expected[new_kind].append(new[0])
    expected[new_kind].sort(key=version_order)
    assert after == expected, f"unexpected history change:\nexpected={expected}\nafter={after}"


def observe_manifest_chain(
    case_dir: Path,
    aws: str,
    s3_env: dict[str, str],
    bucket: str,
    ws_prefix: str,
    pointer: dict[str, Any],
) -> tuple[dict[str, bytes], list[dict[str, Any]]]:
    path = pointer["manifest_path"]
    objects: dict[str, bytes] = {}
    identities = []
    while path is not None:
        match = MANIFEST_PATH.fullmatch(path)
        assert match and path not in objects, path
        label = "manifest-head" if not objects else f"manifest-predecessor-{match[1]}"
        raw, identity = fetch_object(case_dir, label, aws, s3_env, bucket, ws_prefix + path)
        manifest = json.loads(raw)
        assert manifest["manifest_id"] == match[1], manifest
        if not objects:
            assert manifest["manifest_id"] == pointer["manifest_id"] and manifest["epoch"] == pointer["epoch"]
        objects[path] = raw
        identities.append(
            {
                **identity,
                "path": path,
                "manifestId": manifest["manifest_id"],
                "epoch": manifest["epoch"],
                "previousManifestPath": manifest.get("previous_manifest_path"),
            }
        )
        path = manifest.get("previous_manifest_path")
    assert len(identities) >= 2, identities
    return objects, identities


def assert_exported_pointer_and_manifests(cut: dict[str, Any], pointer: bytes, manifests: dict[str, bytes]) -> None:
    assert (cut["format_version"], cut["profile"], cut["tenant_id"], cut["workspace_id"]) == (
        1,
        "push",
        TENANT,
        PUSH_WS,
    )
    assert base64.b64decode(cut["pointer"], validate=True) == pointer
    assert re.fullmatch(r"sha256:[0-9a-f]{64}", cut["projection_sha256"])
    # Cuts also contain ledger events and projection artifacts.
    exported_manifests = {
        path: base64.b64decode(data, validate=True)
        for path, data in cut["objects"].items()
        if path.startswith(MANIFESTS_PREFIX)
    }
    assert exported_manifests == manifests, "exported manifest keys or bytes differ from the observed selected chain"


def expected_missing_pointer_message(snapshots: list[str]) -> str:
    joined = ", ".join(json.dumps(s) for s in sorted(snapshots))
    return f"orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [{joined}])"


def assert_missing_pointer_conflict(label: str, status: int, body: Any, snapshots: list[str]) -> dict[str, Any]:
    expected = expected_missing_pointer_message(snapshots)
    assert (
        status == 409 and isinstance(body, dict) and body.get("code") == "CONFLICT" and body.get("message") == expected
    ), (label, status, body, expected)
    return {"httpStatus": status, "code": body["code"], "message": body["message"]}


def build_worker_pull_cut_probe(
    workspace: str, pointer_bytes: bytes, manifest_path: str, manifest_bytes: bytes
) -> bytes:
    return json.dumps(
        {
            "format_version": 1,
            "profile": "push",
            "tenant_id": TENANT,
            "workspace_id": workspace,
            "pointer": base64.b64encode(pointer_bytes).decode("ascii"),
            "objects": {manifest_path: base64.b64encode(manifest_bytes).decode("ascii")},
            "projection_sha256": "sha256:" + ("0" * 64),
        },
        separators=(",", ":"),
    ).encode()


@contextmanager
def held_lock(case_dir: Path, aws: str, s3_env: dict[str, str], bucket: str, step: str) -> Iterator[int]:
    raw, meta = fetch_object(case_dir, f"lock-before-{step}", aws, s3_env, bucket, LOCK_KEY)
    existing = json.loads(raw)
    now = datetime.now(timezone.utc)
    assert datetime.fromisoformat(existing["expiresAt"].replace("Z", "+00:00")) <= now, existing
    next_seq = int(existing["sequenceNumber"]) + 1
    info = {
        "holderId": f"flow-542-{secrets.token_hex(8)}",
        "acquiredAt": now.isoformat(),
        "expiresAt": (now + timedelta(seconds=120)).isoformat(),
        "sequenceNumber": next_seq,
        "operation": f"flow-542-{step}",
    }
    acq = case_dir / f"lock-acq-{step}.json"
    acq.write_text(json.dumps(info, separators=(",", ":")), encoding="utf-8")
    etag = s3_api(
        aws, s3_env, "put-object", "--bucket", bucket, "--key", LOCK_KEY, "--if-match", meta["etag"], "--body", str(acq)
    )["ETag"]
    try:
        yield next_seq
    finally:
        rel = case_dir / f"lock-rel-{step}.json"
        rel.write_text(
            json.dumps(
                {
                    "holderId": info["holderId"],
                    "acquiredAt": info["acquiredAt"],
                    "expiresAt": (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat(),
                    "sequenceNumber": next_seq,
                },
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )
        s3_api(aws, s3_env, "put-object", "--bucket", bucket, "--key", LOCK_KEY, "--if-match", etag, "--body", str(rel))


def assert_provision_refusal(result: subprocess.CompletedProcess[str], expected: str) -> dict[str, Any]:
    diagnostic = result.stderr.strip()
    assert result.returncode == 1 and diagnostic == expected, (result.returncode, diagnostic)
    return {"exitCode": result.returncode, "stderr": diagnostic}


def run_provision(
    compactor_bin: Path,
    s3_env: dict[str, str],
    bucket: str,
    workspace: str,
    *,
    refusal: str | None = None,
) -> dict[str, Any]:
    assert_loopback_s3_env(s3_env)
    env = {**s3_env, "ARCO_STORAGE_BUCKET": f"s3://{bucket}", "ARCO_TENANT_ID": TENANT, "ARCO_WORKSPACE_ID": workspace}
    result = subprocess.run(
        [str(compactor_bin), "provision-workspace"], env=env, capture_output=True, text=True, timeout=20, check=False
    )
    if refusal is not None:
        return assert_provision_refusal(result, refusal)
    assert result.returncode == 0, (result.returncode, result.stderr)
    return {"exitCode": result.returncode}


def missing_pointer_cli_diagnostic(snapshots: list[str]) -> str:
    return "Error: MissingManifestPointer { reason: CanonicalSnapshots(" + json.dumps(snapshots) + ") }"


def provision_once(
    case_dir: Path, compactor_bin: Path, aws: str, s3_env: dict[str, str], bucket: str, workspace: str, ws_prefix: str
) -> dict[str, Any]:
    run_provision(compactor_bin, s3_env, bucket, workspace)
    res_b, res_id = fetch_object(case_dir, "reservation-initial", aws, s3_env, bucket, ws_prefix + RESERVATION_SUFFIX)
    pend_b, pend_id = fetch_object(case_dir, "pointer-pending", aws, s3_env, bucket, ws_prefix + POINTER_SUFFIX)
    assert res_b == RESERVATION_BYTES and pend_b == PENDING_BYTES
    with checked_bucket(case_dir, aws, s3_env, bucket, "reprovision-before-loss") as inventory:
        reprov = run_provision(compactor_bin, s3_env, bucket, workspace, refusal=ALREADY_PROVISIONED)
    reprov["inventory"] = inventory
    return {"reservation": res_id, "pendingPointer": pend_id, "reprovisionBeforeLoss": reprov}


def assert_reservation_unchanged(
    case_dir: Path, aws: str, s3_env: dict[str, str], bucket: str, res_key: str, expected_id: dict[str, Any]
) -> None:
    _, after_id = fetch_object(case_dir, "reservation-after", aws, s3_env, bucket, res_key)
    vers, marks = list_versions(aws, s3_env, bucket, res_key)
    assert after_id == expected_id and len(vers) == 1 and not marks


@contextmanager
def running_stack(
    case_dir: Path,
    api_bin: Path,
    compactor_bin: Path,
    s3_env: dict[str, str],
    bucket: str,
    workspace: str,
    *,
    pull_host: dict[str, Any] | None = None,
    tenant_secret_b64: str | None = None,
) -> Iterator[tuple[str, str, str, str]]:
    assert_loopback_s3_env(s3_env)
    comp_port, api_port, grpc_port = stack_ports()
    jwt_secret, int_secret = secrets.token_hex(32), secrets.token_hex(32)
    comp_origin, api_origin = f"http://127.0.0.1:{comp_port}", f"http://127.0.0.1:{api_port}"
    int_tok, usr_tok = internal_jwt(int_secret), pilot.jwt(jwt_secret, workspace)
    comp_env = {
        **s3_env,
        "ARCO_STORAGE_BUCKET": f"s3://{bucket}",
        "ARCO_TENANT_ID": TENANT,
        "ARCO_WORKSPACE_ID": workspace,
        "ARCO_FLOW_BIND_IP": "127.0.0.1",
        "ARCO_FLOW_PORT": str(comp_port),
        "ARCO_INTERNAL_AUTH_ISSUER": API_ISS,
        "ARCO_INTERNAL_AUTH_AUDIENCE": INT_AUD,
        "ARCO_INTERNAL_AUTH_ALLOWED_SUBS": INT_SUB,
        "ARCO_INTERNAL_AUTH_ENFORCE": "true",
        "ARCO_INTERNAL_AUTH_ALLOW_HS256": "true",
        "ARCO_INTERNAL_AUTH_HS256_SECRET": int_secret,
    }
    if tenant_secret_b64 is not None:
        comp_env.update(ARCO_TENANT_SECRET_B64=tenant_secret_b64, ARCO_REQUIRE_TENANT_SECRET="true")
    api_env = {
        **s3_env,
        "ARCO_STORAGE_BUCKET": f"s3://{bucket}",
        "ARCO_ENVIRONMENT": "staging" if pull_host is not None else "prod",
        "ARCO_API_PUBLIC": "false",
        "ARCO_DEBUG": "false",
        "ARCO_BIND_IP": "127.0.0.1",
        "ARCO_HTTP_PORT": str(api_port),
        "ARCO_GRPC_PORT": str(grpc_port),
        "ARCO_JWT_SECRET": jwt_secret,
        "ARCO_JWT_ISSUER": API_ISS,
        "ARCO_JWT_AUDIENCE": API_AUD,
        "ARCO_TASK_TOKEN_SECRET": secrets.token_hex(32),
        "ARCO_TASK_TOKEN_ISSUER": API_ISS,
        "ARCO_TASK_TOKEN_AUDIENCE": "arco-worker",
    }
    if pull_host is not None:
        config = case_dir / "pilot.json"
        save_json(
            config,
            {
                "tenant": TENANT,
                "workspace": workspace,
                "host": {
                    **pull_host,
                    "callbackBaseUrl": api_origin + pilot.PULL,
                },
            },
        )
        config.chmod(0o600)
        api_env["ARCO_FLOW_WORKER_PULL_PILOT_PATH"] = str(config)
    else:
        api_env["ARCO_ORCH_COMPACTOR_URL"] = f"http://bearer:{int_tok}@127.0.0.1:{comp_port}"
    with ExitStack() as children:
        for name, binary, env, origin in (
            ("compactor", compactor_bin, comp_env, comp_origin),
            ("api", api_bin, api_env, api_origin),
        ):
            log = children.enter_context((case_dir / f"{name}.log").open("wb"))
            proc = subprocess.Popen(
                [str(binary)], env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT
            )
            children.callback(pilot.stop, proc)
            pilot.ready(origin, proc)
        yield comp_origin, api_origin, int_tok, usr_tok


def simulate_pointer_loss(
    aws: str,
    s3_env: dict[str, str],
    bucket: str,
    ptr_key: str,
    pre_loss_version_id: str,
) -> dict[str, Any]:
    before = authority_inventory(aws, s3_env, bucket)
    reply = s3_api(aws, s3_env, "delete-object", "--bucket", bucket, "--key", ptr_key)
    assert reply.get("DeleteMarker") is True and reply.get("VersionId"), reply
    absence = assert_pointer_absent(aws, s3_env, bucket, ptr_key)
    after = authority_inventory(aws, s3_env, bucket)
    assert_pointer_transition(
        before, after, ptr_key, "versions", pre_loss_version_id, "deleteMarkers", reply["VersionId"]
    )
    return {"deleteMarkerVersionId": reply["VersionId"], "headAbsent": absence, "before": before, "after": after}


def run_push_case(
    root: Path, api_bin: Path, compactor_bin: Path, aws: str, s3_env: dict[str, str], nonce: str
) -> dict[str, Any]:
    case_dir, bucket = root / "push", f"arco-flow-542-push-{nonce}"
    case_dir.mkdir(mode=0o700)
    ws_prefix = f"tenant={TENANT}/workspace={PUSH_WS}/"
    ptr_key, res_key = ws_prefix + POINTER_SUFFIX, ws_prefix + RESERVATION_SUFFIX
    versioning = create_versioned_bucket(aws, s3_env, bucket)
    provisioned = provision_once(case_dir, compactor_bin, aws, s3_env, bucket, PUSH_WS, ws_prefix)

    tenant_secret = base64.b64encode(secrets.token_bytes(32)).decode("ascii")
    with running_stack(case_dir, api_bin, compactor_bin, s3_env, bucket, PUSH_WS, tenant_secret_b64=tenant_secret) as (
        comp,
        api,
        int_tok,
        usr_tok,
    ):
        base = f"{api}/api/v1/workspaces/{PUSH_WS}"
        _, deployed = http_json(f"{base}/manifests", method="POST", token=usr_tok, body=pilot.manifest(), expected=201)
        run1_request = {"selection": ["proof/alpha"], "runKey": "flow-542-push-1"}
        _, run1 = http_json(
            f"{base}/runs",
            method="POST",
            token=usr_tok,
            body=run1_request,
            expected=201,
        )
        _, run2 = http_json(
            f"{base}/runs",
            method="POST",
            token=usr_tok,
            body={"selection": ["proof/alpha"], "runKey": "flow-542-push-2"},
            expected=201,
        )

        orig_ptr_b, orig_ptr_id = fetch_object(case_dir, "pointer-selected", aws, s3_env, bucket, ptr_key)
        orig_ptr = json.loads(orig_ptr_b)
        mpath = orig_ptr["manifest_path"]
        manifest_bytes, chain = observe_manifest_chain(case_dir, aws, s3_env, bucket, ws_prefix, orig_ptr)
        ptr_vers, ptr_marks = list_versions(aws, s3_env, bucket, ptr_key)
        assert not ptr_marks and len(ptr_vers) >= 3
        snaps = snapshot_paths(authority_inventory(aws, s3_env, bucket), ws_prefix)
        assert manifest_bytes.keys() <= set(snaps)

        with checked_bucket(case_dir, aws, s3_env, bucket, "export-before-loss") as export_inventory:
            _, exp_hdrs, cut_bytes = http_raw(f"{comp}/export", method="POST", token=int_tok, expected=200)
        cut_sha = f"sha256:{hashlib.sha256(cut_bytes).hexdigest()}"
        assert exp_hdrs.get("x-arco-retained-cut-sha256") == cut_sha
        cut_file = case_dir / "sealed-cut.json"
        cut_file.write_bytes(cut_bytes)
        cut_doc = json.loads(cut_bytes)
        assert_exported_pointer_and_manifests(cut_doc, orig_ptr_b, manifest_bytes)

        loss = simulate_pointer_loss(aws, s3_env, bucket, ptr_key, orig_ptr_id["versionId"])

        refusals: dict[str, Any] = {}
        for label, url, method, tok, payload in (
            ("apiGetRun", f"{base}/runs/{run1['runId']}", "GET", usr_tok, None),
            (
                "apiRetryAcceptedRun",
                f"{base}/runs",
                "POST",
                usr_tok,
                run1_request,
            ),
            ("apiCancelRun", f"{base}/runs/{run1['runId']}/cancel", "POST", usr_tok, {"reason": "loss"}),
            ("compactorExport", f"{comp}/export", "POST", int_tok, None),
            ("compactorDestructiveReconcile", f"{comp}/internal/reconcile", "POST", int_tok, {"repair": True}),
        ):
            with checked_bucket(
                case_dir,
                aws,
                s3_env,
                bucket,
                label,
                require_lock_pair=label in {"apiCancelRun"},
            ) as inventory:
                st, body = http_json(url, method=method, token=tok, body=payload, expected=409)
                refusals[label] = assert_missing_pointer_conflict(label, st, body, snaps)
            refusals[label]["inventory"] = inventory
        with checked_bucket(case_dir, aws, s3_env, bucket, "compactorReadOnlyReconcile") as inventory:
            st, ro = http_json(
                f"{comp}/internal/reconcile",
                method="POST",
                token=int_tok,
                body={"repair": False},
                expected=200,
            )
            assert sorted(ro["report"]["orphan_manifest_snapshots"]) == snaps
        refusals["compactorReadOnlyReconcile"] = {
            "httpStatus": st,
            "orphanManifestSnapshots": snaps,
            "inventory": inventory,
        }
        with checked_bucket(case_dir, aws, s3_env, bucket, "cliReprovision") as inventory:
            refusals["cliReprovision"] = run_provision(
                compactor_bin,
                s3_env,
                bucket,
                PUSH_WS,
                refusal=missing_pointer_cli_diagnostic(snaps),
            )
        refusals["cliReprovision"]["inventory"] = inventory

        s3_api(
            aws,
            s3_env,
            "put-object",
            "--bucket",
            bucket,
            "--key",
            ws_prefix + RECOVERY_CUT_SUFFIX,
            "--body",
            str(cut_file),
        )
        with held_lock(case_dir, aws, s3_env, bucket, "restore") as fence:
            # Push restore explicitly rejects a destination fence below the cut head epoch.
            assert fence >= orig_ptr["epoch"]
            request = {
                "retained_cut_path": RECOVERY_CUT_SUFFIX,
                "retained_cut_sha256": cut_sha,
                "fencing_token": fence,
                "lock_path": LOCK_KEY,
            }
            stale_fence = fence - 1
            with checked_bucket(case_dir, aws, s3_env, bucket, "restore-stale-fence") as stale_inventory:
                stale_st, stale_body = http_json(
                    f"{comp}/restore",
                    method="POST",
                    token=int_tok,
                    body={**request, "fencing_token": stale_fence},
                    expected=409,
                )
                message = f"stale fencing token: expected {fence}, got {stale_fence}"
                assert stale_body.get("code") == "CONFLICT" and stale_body.get("message") == message, stale_body

            wrong_sha = "sha256:" + ("0" if cut_sha[7] != "0" else "1") + cut_sha[8:]
            with checked_bucket(case_dir, aws, s3_env, bucket, "restore-digest-mismatch") as digest_inventory:
                digest_st, digest_body = http_json(
                    f"{comp}/restore",
                    method="POST",
                    token=int_tok,
                    body={**request, "retained_cut_sha256": wrong_sha},
                    expected=400,
                )
                assert digest_body == {"error": DIGEST_MISMATCH}, digest_body
            absent_before_restore = assert_pointer_absent(aws, s3_env, bucket, ptr_key)

            before_restore = authority_inventory(aws, s3_env, bucket)
            save_json(case_dir / "inventory-before-restore.json", before_restore)
            rest_st, rest_body = http_json(f"{comp}/restore", method="POST", token=int_tok, body=request, expected=200)
            assert rest_body["manifest_id"] == orig_ptr["manifest_id"] and rest_body["visibility_status"] == "visible"
            rest_ptr_b, rest_ptr_id = fetch_object(case_dir, "pointer-restored", aws, s3_env, bucket, ptr_key)
            assert rest_ptr_b == orig_ptr_b and rest_ptr_id["etag"] == orig_ptr_id["etag"]
            assert json.loads(rest_body["pointer_version"]) == {
                "e_tag": rest_ptr_id["etag"],
                "version": rest_ptr_id["versionId"],
            }
            after_restore = authority_inventory(aws, s3_env, bucket)
            assert_pointer_transition(
                before_restore,
                after_restore,
                ptr_key,
                "deleteMarkers",
                loss["deleteMarkerVersionId"],
                "versions",
                rest_ptr_id["versionId"],
            )
            save_json(case_dir / "inventory-after-restore.json", after_restore)

        assert_reservation_unchanged(case_dir, aws, s3_env, bucket, res_key, provisioned["reservation"])

        with checked_bucket(case_dir, aws, s3_env, bucket, "apiReadbackAfterRestore") as readback_inventory:
            _, listing = http_json(f"{base}/runs", token=usr_tok, expected=200)
            readback_ids = sorted(r["runId"] for r in listing["runs"])
            assert readback_ids == sorted([run1["runId"], run2["runId"]])
        _, run3 = http_json(
            f"{base}/runs",
            method="POST",
            token=usr_tok,
            body={"selection": ["proof/alpha"], "runKey": "flow-542-push-3"},
            expected=201,
        )
        succ_ptr_b, succ_ptr_id = fetch_object(case_dir, "pointer-successor", aws, s3_env, bucket, ptr_key)
        succ_ptr = json.loads(succ_ptr_b)
        succ_head = json.loads(
            fetch_object(case_dir, "manifest-successor", aws, s3_env, bucket, ws_prefix + succ_ptr["manifest_path"])[0]
        )
        assert succ_head["previous_manifest_path"] == mpath and succ_ptr["epoch"] > orig_ptr["epoch"]

        return {
            "passed": True,
            "authority": "push",
            "bucket": bucket,
            "versioning": versioning,
            "provisioned": provisioned,
            "selectedChain": {
                "deployedManifestId": deployed["manifestId"],
                "runIds": [run1["runId"], run2["runId"]],
                "canonicalSnapshots": snaps,
                "headManifest": chain[0],
                "previousManifestPath": chain[0]["previousManifestPath"],
                "manifestChain": chain,
                "pointer": {**orig_ptr_id, "manifestId": orig_ptr["manifest_id"], "epoch": orig_ptr["epoch"]},
                "retainedPointerVersionsBeforeLoss": len(ptr_vers),
            },
            "sealedCut": {
                "supported": True,
                "sha256": cut_sha,
                "byteSize": len(cut_bytes),
                "projectionSha256": cut_doc["projection_sha256"],
                "cutObjectCount": len(cut_doc["objects"]),
                "projectionSha256Check": "format only",
                "matchesObservedPointerBytes": True,
                "objectComparison": {
                    "scope": "manifest objects only",
                    "exactKeysAndBytesMatched": sorted(manifest_bytes),
                },
                "exportInventory": export_inventory,
                "file": "push/sealed-cut.json",
            },
            "simulatedPointerLoss": loss,
            "refusals": refusals,
            "runSubmissionProbe": {
                "scope": "accepted-key replay",
                "notCovered": "fresh-key submission",
                "payload": run1_request,
            },
            "restore": {
                "supported": True,
                "staleFenceRefusal": {
                    "httpStatus": stale_st,
                    **stale_body,
                    "fence": stale_fence,
                    "inventory": stale_inventory,
                },
                "digestMismatchRefusal": {
                    "httpStatus": digest_st,
                    **digest_body,
                    "fence": fence,
                    "submittedSha256": wrong_sha,
                    "inventory": digest_inventory,
                },
                "pointerAbsentAfterRefusals": absent_before_restore,
                "restoreFence": fence,
                "response": {
                    "path": "/restore",
                    "httpStatus": rest_st,
                    "submittedRetainedCutSha256": request["retained_cut_sha256"],
                    "acceptanceScope": (
                        "HTTP 200 for the submitted digest. The harness did not independently validate "
                        "ledger and projection contents."
                    ),
                    "manifestId": rest_body["manifest_id"],
                    "visibilityStatus": rest_body["visibility_status"],
                    "pointerVersion": rest_body["pointer_version"],
                },
                "restoredPointer": {**rest_ptr_id, "matchesOriginalBytes": True, "distinctVersionId": True},
                "reservationUnchanged": True,
                "allPriorVersionsAndDeleteMarkersPreserved": True,
                "readbackRunIds": readback_ids,
                "readbackInventory": readback_inventory,
                "postRestoreSuccessor": {
                    "runId": run3["runId"],
                    "manifestId": succ_ptr["manifest_id"],
                    "previousManifestPath": succ_head["previous_manifest_path"],
                    "epoch": succ_ptr["epoch"],
                    "pointerVersionId": succ_ptr_id["versionId"],
                },
            },
        }


def run_worker_pull_case(
    root: Path, api_bin: Path, compactor_bin: Path, aws: str, s3_env: dict[str, str], nonce: str
) -> dict[str, Any]:
    case_dir, bucket = root / "worker-pull", f"arco-flow-542-pull-{nonce}"
    case_dir.mkdir(mode=0o700)
    ws_prefix = f"tenant={TENANT}/workspace={PULL_WS}/"
    ptr_key, res_key = ws_prefix + POINTER_SUFFIX, ws_prefix + RESERVATION_SUFFIX
    versioning = create_versioned_bucket(aws, s3_env, bucket)
    provisioned = provision_once(case_dir, compactor_bin, aws, s3_env, bucket, PULL_WS, ws_prefix)

    ctrl_tok, sess_tok = secrets.token_hex(28), secrets.token_hex(28)
    pull_host = {
        "permits": 1,
        "claimKey": list(secrets.token_bytes(32)),
        "controlToken": ctrl_tok,
        "sessions": {"worker": sess_tok},
    }
    with running_stack(case_dir, api_bin, compactor_bin, s3_env, bucket, PULL_WS, pull_host=pull_host) as (
        comp,
        api,
        int_tok,
        usr_tok,
    ):
        base = f"{api}/api/v1/workspaces/{PULL_WS}"
        _, deployed = http_json(f"{base}/manifests", method="POST", token=usr_tok, body=pilot.manifest(), expected=201)
        run_request = {"selection": ["proof/alpha"], "runKey": "flow-542-pull-1"}
        _, run = http_json(
            f"{base}/runs",
            method="POST",
            token=usr_tok,
            body=run_request,
            expected=201,
        )
        assert (
            http_json(f"{api}/worker-pull/run", method="POST", token=ctrl_tok, body={}, expected=200)[1]["advanced"]
            == 1
        )
        prior_ptr_bytes, prior_ptr_id = fetch_object(case_dir, "pointer-before-claim", aws, s3_env, bucket, ptr_key)
        prior_ptr = json.loads(prior_ptr_bytes)
        _, claim = http_json(
            f"{api}/worker-pull/api/v1/tasks/claim",
            method="POST",
            token=sess_tok,
            body={"requestId": "pull-claim-1"},
            expected=200,
        )
        assert claim["status"] == "granted"
        env = claim["grant"]["envelope"]
        callback_base = env["callbackBaseUrl"]
        assert callback_base == api + pilot.PULL, callback_base

        orig_ptr_b, orig_ptr_id = fetch_object(case_dir, "pointer-selected", aws, s3_env, bucket, ptr_key)
        orig_ptr = json.loads(orig_ptr_b)
        mpath = orig_ptr["manifest_path"]
        manifest_bytes, chain = observe_manifest_chain(case_dir, aws, s3_env, bucket, ws_prefix, orig_ptr)
        assert (chain[1]["path"], chain[1]["manifestId"], chain[1]["epoch"]) == (
            prior_ptr["manifest_path"],
            prior_ptr["manifest_id"],
            prior_ptr["epoch"],
        )
        head_b = manifest_bytes[mpath]
        assert json.loads(head_b).get("worker_pull") is not None
        ptr_vers, ptr_marks = list_versions(aws, s3_env, bucket, ptr_key)
        assert not ptr_marks and len(ptr_vers) >= 4
        snaps = snapshot_paths(authority_inventory(aws, s3_env, bucket), ws_prefix)
        assert len(snaps) >= 3 and manifest_bytes.keys() <= set(snaps)

        with checked_bucket(case_dir, aws, s3_env, bucket, "export-ownership-before-loss") as export_inventory:
            exp_st, exp_err = http_json(f"{comp}/export", method="POST", token=int_tok, expected=400)
            assert exp_err == {"error": PULL_CUT_REFUSAL}, exp_err

        loss = simulate_pointer_loss(aws, s3_env, bucket, ptr_key, orig_ptr_id["versionId"])

        task_url = f"{callback_base}/api/v1/tasks/{quote(env['taskId'], safe='')}/started"
        refusals: dict[str, Any] = {}
        for label, url, method, tok, payload in (
            ("apiGetRun", f"{base}/runs/{run['runId']}", "GET", usr_tok, None),
            (
                "apiRetryAcceptedRun",
                f"{base}/runs",
                "POST",
                usr_tok,
                run_request,
            ),
            (
                "apiRerun",
                f"{base}/runs/{run['runId']}/rerun",
                "POST",
                usr_tok,
                {"mode": "subset", "selection": ["proof/alpha"]},
            ),
            ("workerPullWake", f"{api}/worker-pull/run", "POST", ctrl_tok, {}),
            ("workerPullClaim", f"{api}/worker-pull/api/v1/tasks/claim", "POST", sess_tok, {"requestId": "pull-loss"}),
            (
                "workerPullStarted",
                task_url,
                "POST",
                env["taskToken"],
                {"attempt": env["attempt"], "attemptId": env["attemptId"], "workerId": "worker"},
            ),
            ("compactorExport", f"{comp}/export", "POST", int_tok, None),
            ("compactorDestructiveReconcile", f"{comp}/internal/reconcile", "POST", int_tok, {"repair": True}),
        ):
            with checked_bucket(
                case_dir,
                aws,
                s3_env,
                bucket,
                label,
                require_lock_pair=label in {"apiRetryAcceptedRun", "workerPullClaim", "workerPullStarted"},
            ) as inventory:
                st, body = http_json(url, method=method, token=tok, body=payload, expected=409)
                refusals[label] = assert_missing_pointer_conflict(label, st, body, snaps)
            refusals[label]["inventory"] = inventory
        with checked_bucket(case_dir, aws, s3_env, bucket, "cliReprovision") as inventory:
            refusals["cliReprovision"] = run_provision(
                compactor_bin,
                s3_env,
                bucket,
                PULL_WS,
                refusal=missing_pointer_cli_diagnostic(snaps),
            )
        refusals["cliReprovision"]["inventory"] = inventory

        probe = build_worker_pull_cut_probe(PULL_WS, orig_ptr_b, mpath, head_b)
        probe_path = case_dir / "worker-pull-cut-probe.json"
        probe_path.write_bytes(probe)
        s3_api(
            aws,
            s3_env,
            "put-object",
            "--bucket",
            bucket,
            "--key",
            ws_prefix + RECOVERY_CUT_SUFFIX,
            "--body",
            str(probe_path),
        )
        with held_lock(case_dir, aws, s3_env, bucket, "restore-refusal") as fence:
            with checked_bucket(case_dir, aws, s3_env, bucket, "restore-ownership") as restore_inventory:
                rest_st, rest_err = http_json(
                    f"{comp}/restore",
                    method="POST",
                    token=int_tok,
                    body={
                        "retained_cut_path": RECOVERY_CUT_SUFFIX,
                        "retained_cut_sha256": f"sha256:{hashlib.sha256(probe).hexdigest()}",
                        "fencing_token": fence,
                        "lock_path": LOCK_KEY,
                    },
                    expected=400,
                )
                assert rest_err == {"error": PULL_CUT_REFUSAL}, rest_err
        still_absent = assert_pointer_absent(aws, s3_env, bucket, ptr_key)
        assert_reservation_unchanged(case_dir, aws, s3_env, bucket, res_key, provisioned["reservation"])

        return {
            "passed": True,
            "authority": "worker-pull",
            "callbackBaseUrl": callback_base,
            "bucket": bucket,
            "versioning": versioning,
            "provisioned": provisioned,
            "selectedChain": {
                "deployedManifestId": deployed["manifestId"],
                "runId": run["runId"],
                "canonicalSnapshots": snaps,
                "headManifest": chain[0],
                "previousManifestPath": chain[0]["previousManifestPath"],
                "manifestChain": chain,
                "pointerBeforeClaim": {**prior_ptr_id, "manifestPath": prior_ptr["manifest_path"]},
                "pointer": {**orig_ptr_id, "manifestId": orig_ptr["manifest_id"], "epoch": orig_ptr["epoch"]},
                "retainedPointerVersionsBeforeLoss": len(ptr_vers),
            },
            "sealedCut": {
                "supported": False,
                "exportRefusalBeforeLoss": {
                    "httpStatus": exp_st,
                    "error": exp_err["error"],
                    "inventory": export_inventory,
                },
            },
            "simulatedPointerLoss": loss,
            "refusals": refusals,
            "runSubmissionProbe": {
                "scope": "accepted-key replay",
                "notCovered": "fresh-key submission",
                "payload": run_request,
            },
            "restore": {
                "supported": False,
                "restoreFenceTested": fence,
                "restoreRefusalAfterLoss": {
                    "httpStatus": rest_st,
                    "error": rest_err["error"],
                    "inventory": restore_inventory,
                },
                "pointerStillAbsent": still_absent,
                "reservationUnchanged": True,
                "retainedPreLossPointerVersionPreserved": True,
            },
        }


def main(argv: list[str] | None = None) -> int:
    if sys.flags.optimize:
        raise SystemExit("proof requires unoptimized Python for its evidence assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bin_dir", nargs="?", type=Path)
    parser.add_argument("receipt_dir", nargs="?", type=Path)
    parser.add_argument("--case", choices=CASES, action="append")
    parser.add_argument("--validate-guards", action="store_true")
    args = parser.parse_args(argv)
    reject_ambient_provider_env(os.environ)
    if args.validate_guards:
        return 0
    if args.bin_dir is None or args.receipt_dir is None:
        parser.error("bin_dir and receipt_dir are required unless --validate-guards is set")

    bin_dir = args.bin_dir.resolve(strict=True)
    api_bin, compactor_bin = (
        (bin_dir / "arco-api").resolve(strict=True),
        (bin_dir / "arco_flow_compactor").resolve(strict=True),
    )
    minio, aws = shutil.which("minio"), shutil.which("aws")
    assert minio and aws, "local minio and aws binaries are required"
    root = args.receipt_dir.resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=False)

    selected = tuple(dict.fromkeys(args.case or CASES))
    nonce = secrets.token_hex(4)
    receipt: dict[str, Any] = {
        "proof": "arco-flow-542-loopback-recovery",
        "passed": False,
        "loopbackOnly": True,
        "command": sys.orig_argv,
        "providerQualification": "not-applicable-loopback-only",
        "startedAt": utc_iso(),
        "harnessSourceCommit": subprocess.check_output(
            ["git", "-C", str(SOURCE_ROOT), "rev-parse", "HEAD"], env=SAFE_ENV, text=True
        ).strip(),
        "harnessSourceDiffSha256": hashlib.sha256(
            subprocess.check_output(["git", "-C", str(SOURCE_ROOT), "diff", "HEAD"], env=SAFE_ENV)
        ).hexdigest(),
        "harnessSha256": sha256(Path(__file__).resolve()),
        "qualifyMinioSha256": sha256((PULL_DIR / "qualify_minio.py").resolve()),
        "workerPullPilotSha256": sha256((API_TESTS_DIR / "worker_pull_pilot_proof.py").resolve()),
        "binaries": {
            binary.name: {
                "path": str(binary),
                "sha256": sha256(binary),
                "buildSource": "unknown (externally supplied executable)",
            }
            for binary in (api_bin, compactor_bin)
        },
        "evidenceScope": "Loopback behavior of the listed binary hashes. The harness commit identifies Python proof source.",
        "emulator": {
            "kind": "minio",
            "bind": "serve_minio selects API and console addresses with ephemeral 127.0.0.1 binds, then passes both to MinIO",
            "environment": {
                "server": "MinIO settings and synthetic root credentials with a fixed PATH",
                "clients": "allowlisted loopback S3 fixture settings, plus explicit Arco process settings",
            },
            "minioSha256": sha256(Path(minio).resolve()),
            "minioVersion": subprocess.check_output([minio, "--version"], env=SAFE_ENV, text=True).splitlines()[0],
            "awsCliVersion": subprocess.check_output([aws, "--version"], env=SAFE_ENV, text=True).strip(),
        },
        "cases": {},
    }
    runners = {"push": run_push_case, "worker-pull": run_worker_pull_case}
    try:
        with serve_minio(root, minio) as s3_env:
            assert_loopback_s3_env(s3_env)
            for name in selected:
                try:
                    receipt["cases"][name] = runners[name](root, api_bin, compactor_bin, aws, s3_env, nonce)
                except Exception:
                    receipt["cases"][name] = {"passed": False, "error": traceback.format_exc()}
        for binary in (api_bin, compactor_bin):
            assert sha256(binary) == receipt["binaries"][binary.name]["sha256"], f"changed during proof: {binary}"
        receipt["passed"] = len(receipt["cases"]) == len(selected) and all(
            c.get("passed") is True for c in receipt["cases"].values()
        )
    except (KeyboardInterrupt, SystemExit):
        receipt["interrupted"] = True
        raise
    except Exception:
        receipt["passed"] = False
        receipt["error"] = traceback.format_exc()
    finally:
        receipt["finishedAt"] = utc_iso()
        save_json(root / "receipt.json", receipt)
    print(json.dumps(receipt, indent=2, sort_keys=True))
    return 0 if receipt["passed"] else 1


def exit_on_signal(signum: int, _frame: Any) -> None:
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, exit_on_signal)
    raise SystemExit(main())
