"""Versioned loopback-only Arco Flow #542 missing-pointer and recovery proof.

Reuses ``qualify_minio.py`` and ``worker_pull_pilot_proof.py`` against real
``arco-api`` and ``arco_flow_compactor`` binaries on isolated versioned
loopback MinIO buckets:

- ``push``: provision once -> publish two-manifest chain via ``arco-api`` ->
  export sealed cut -> delete selected pointer inside owned MinIO -> observe
  retained versions and typed 409 refusals across API and compactor surfaces
  without new authority publication or reservation mutation -> reject stale
  fence -> execute fenced ``/restore`` -> verify restored readback and live
  successor publication.
- ``worker-pull``: provision once -> publish chained worker-pull selection ->
  prove push ``/export`` refuses worker-pull authority -> delete selected
  pointer inside owned MinIO -> observe retained versions and typed 409 refusals
  across API, worker-pull, and compactor surfaces without new authority
  publication or reservation mutation -> prove fenced ``/restore`` refuses
  worker-pull authority -> keep workspace offline and report unsupported
  worker-pull restore explicitly.
"""

from __future__ import annotations

import argparse
import base64
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess
import sys
import time
import traceback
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

from qualify_minio import (  # noqa: E402
    MINIO_PASSWORD,
    MINIO_USER,
    NoRedirect,
    aws_call,
    now as utc_iso,
    save as save_json,
    serve_minio,
    sha256,
)
import worker_pull_pilot_proof as pilot  # noqa: E402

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
REJECTED_PREFIXES = ("AWS_", "GOOGLE_", "GCP_", "CLOUDSDK_", "AZURE_", "ARCO_TEST_R2_")
REJECTED_EXACT = frozenset({
    "ARCO_PULL_TEST_MODE", "ARCO_STORAGE_BUCKET", "ARCO_ORCH_COMPACTOR_URL",
    "ARCO_FLOW_COMPACTOR_URL", "ARCO_FLOW_WORKER_PULL_PILOT_PATH",
})
REJECTED_LOWER = frozenset({"http_proxy", "https_proxy", "all_proxy"})
OPENER = build_opener(ProxyHandler({}), NoRedirect())


def reject_ambient_provider_env(environ: dict[str, str] | os._Environ[str]) -> None:
    rejected = sorted(
        k for k in environ
        if k.startswith(REJECTED_PREFIXES) or k in REJECTED_EXACT or k.lower() in REJECTED_LOWER
    )
    if rejected:
        raise RuntimeError(f"loopback-only proof rejects ambient provider/proxy env: {', '.join(rejected)}")


def assert_loopback_url(url: str) -> None:
    p = urlparse(url)
    if p.scheme != "http" or p.hostname != "127.0.0.1" or p.port is None or p.username or p.password:
        raise ValueError(f"proof URL must stay on plain loopback 127.0.0.1:<port>: {url!r}")


def assert_loopback_s3_env(s3_env: dict[str, str]) -> None:
    assert_loopback_url(s3_env.get("AWS_ENDPOINT", ""))
    bad = [k for k in ("AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_PROXY_URL") if k in s3_env]
    if bad:
        raise ValueError(f"loopback S3 env contains forbidden keys: {', '.join(bad)}")
    for k, expected in (
        ("AWS_ACCESS_KEY_ID", MINIO_USER), ("AWS_SECRET_ACCESS_KEY", MINIO_PASSWORD),
        ("AWS_REGION", "us-east-1"), ("AWS_ALLOW_HTTP", "true"),
        ("AWS_EC2_METADATA_DISABLED", "true"), ("AWS_SHARED_CREDENTIALS_FILE", os.devnull),
        ("AWS_CONFIG_FILE", os.devnull),
    ):
        if s3_env.get(k) != expected:
            raise ValueError(f"loopback S3 env mismatch for {k}")


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def internal_jwt(secret: str) -> str:
    b64 = lambda obj: base64.urlsafe_b64encode(json.dumps(obj, separators=(",", ":")).encode()).rstrip(b"=")
    now = int(time.time())
    msg = b64({"alg": "HS256", "typ": "JWT"}) + b"." + b64({"sub": INT_SUB, "iss": API_ISS, "aud": INT_AUD, "iat": now, "nbf": now - 1, "exp": now + 3600})
    return (msg + b"." + base64.urlsafe_b64encode(hmac.digest(secret.encode(), msg, "sha256")).rstrip(b"=")).decode("ascii")


def http_raw(url: str, *, method: str = "GET", token: str | None = None, body: Any = None, expected: int = 200) -> tuple[int, dict[str, str], bytes]:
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
        raise AssertionError(f"{method} {url} -> HTTP {status}, expected {expected}: {raw.decode(errors='replace')[:800]}")
    return status, hdrs, raw


def http_json(url: str, *, method: str = "GET", token: str | None = None, body: Any = None, expected: int = 200) -> tuple[int, Any]:
    st, _, raw = http_raw(url, method=method, token=token, body=body, expected=expected)
    return st, json.loads(raw) if raw else None


def s3_api(aws: str, s3_env: dict[str, str], *args: str) -> dict[str, Any]:
    assert_loopback_s3_env(s3_env)
    return aws_call(aws, s3_env, *args)


def s3_head_exists(aws: str, s3_env: dict[str, str], bucket: str, key: str) -> bool:
    assert_loopback_s3_env(s3_env)
    return subprocess.run(
        [aws, "--region", "us-east-1", "--endpoint-url", s3_env["AWS_ENDPOINT"], "--no-cli-pager",
         "s3api", "head-object", "--bucket", bucket, "--key", key],
        env=s3_env, capture_output=True, text=True, timeout=20, check=False,
    ).returncode == 0


def create_versioned_bucket(aws: str, s3_env: dict[str, str], bucket: str) -> dict[str, Any]:
    s3_api(aws, s3_env, "create-bucket", "--bucket", bucket)
    s3_api(aws, s3_env, "put-bucket-versioning", "--bucket", bucket, "--versioning-configuration", "Status=Enabled")
    versioning = s3_api(aws, s3_env, "get-bucket-versioning", "--bucket", bucket)
    assert versioning.get("Status") == "Enabled", versioning
    return versioning


def fetch_object(case_dir: Path, label: str, aws: str, s3_env: dict[str, str], bucket: str, key: str) -> tuple[bytes, dict[str, Any]]:
    head = s3_api(aws, s3_env, "head-object", "--bucket", bucket, "--key", key)
    ver, etag = head.get("VersionId"), head.get("ETag")
    assert ver and ver != "null" and etag, head
    target = case_dir / f"{label}.bin"
    meta = s3_api(aws, s3_env, "get-object", "--bucket", bucket, "--key", key, "--if-match", etag, str(target))
    assert (meta.get("VersionId"), meta.get("ETag")) == (ver, etag)
    data = target.read_bytes()
    assert len(data) == head["ContentLength"]
    return data, {"key": key, "versionId": ver, "etag": etag, "byteSize": len(data), "sha256": hashlib.sha256(data).hexdigest()}


def list_versions(aws: str, s3_env: dict[str, str], bucket: str, prefix: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    out = s3_api(aws, s3_env, "list-object-versions", "--bucket", bucket, "--prefix", prefix, "--no-paginate")
    assert not out.get("IsTruncated"), out
    return list(out.get("Versions", [])), list(out.get("DeleteMarkers", []))


def authority_inventory(aws: str, s3_env: dict[str, str], bucket: str, ws_prefix: str) -> dict[str, Any]:
    versions, markers = list_versions(aws, s3_env, bucket, ws_prefix + "state/orchestration/")
    ptr, res, snaps_prefix = ws_prefix + POINTER_SUFFIX, ws_prefix + RESERVATION_SUFFIX, ws_prefix + MANIFESTS_PREFIX
    sig = lambda v: [v["VersionId"], v.get("ETag", ""), bool(v.get("IsLatest"))]
    snaps: dict[str, list[list[Any]]] = {}
    for v in versions:
        if v["Key"].startswith(snaps_prefix) and v["Key"].endswith(".json"):
            snaps.setdefault(v["Key"], []).append(sig(v))
    return {
        "reservationVersions": sorted(sig(v) for v in versions if v["Key"] == res),
        "reservationDeleteMarkers": sorted([m["VersionId"], bool(m.get("IsLatest"))] for m in markers if m["Key"] == res),
        "pointerVersions": sorted(sig(v) for v in versions if v["Key"] == ptr),
        "pointerDeleteMarkers": sorted([m["VersionId"], bool(m.get("IsLatest"))] for m in markers if m["Key"] == ptr),
        "snapshots": {k: sorted(v) for k, v in sorted(snaps.items())},
        "snapshotDeleteMarkers": sorted([m["Key"], m["VersionId"], bool(m.get("IsLatest"))] for m in markers if m["Key"].startswith(snaps_prefix)),
    }


def assert_authority_unchanged(before: dict[str, Any], after: dict[str, Any]) -> None:
    if before != after:
        raise AssertionError(f"authority/reservation mutated during refusal:\nbefore={before}\nafter={after}")


def expected_missing_pointer_message(snapshots: list[str]) -> str:
    joined = ", ".join(json.dumps(s) for s in sorted(snapshots))
    return f"orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [{joined}])"


def assert_missing_pointer_conflict(label: str, status: int, body: Any, snapshots: list[str]) -> dict[str, Any]:
    expected = expected_missing_pointer_message(snapshots)
    assert status == 409 and isinstance(body, dict) and body.get("code") == "CONFLICT" and body.get("message") == expected, (label, status, body, expected)
    return {"httpStatus": status, "code": body["code"], "message": body["message"]}


def build_worker_pull_cut_probe(workspace: str, pointer_bytes: bytes, manifest_path: str, manifest_bytes: bytes) -> bytes:
    return json.dumps({
        "format_version": 1, "profile": "push", "tenant_id": TENANT, "workspace_id": workspace,
        "pointer": base64.b64encode(pointer_bytes).decode("ascii"),
        "objects": {manifest_path: base64.b64encode(manifest_bytes).decode("ascii")},
        "projection_sha256": "sha256:" + ("0" * 64),
    }, separators=(",", ":")).encode()


@contextmanager
def held_lock(case_dir: Path, aws: str, s3_env: dict[str, str], bucket: str, step: str) -> Iterator[int]:
    raw, meta = fetch_object(case_dir, f"lock-before-{step}", aws, s3_env, bucket, LOCK_KEY)
    existing = json.loads(raw)
    now = datetime.now(timezone.utc)
    assert datetime.fromisoformat(existing["expiresAt"].replace("Z", "+00:00")) <= now, existing
    next_seq = int(existing["sequenceNumber"]) + 1
    info = {"holderId": f"flow-542-{secrets.token_hex(8)}", "acquiredAt": now.isoformat(),
            "expiresAt": (now + timedelta(seconds=30)).isoformat(), "sequenceNumber": next_seq, "operation": f"flow-542-{step}"}
    acq = case_dir / f"lock-acq-{step}.json"
    acq.write_text(json.dumps(info, separators=(",", ":")), encoding="utf-8")
    etag = s3_api(aws, s3_env, "put-object", "--bucket", bucket, "--key", LOCK_KEY, "--if-match", meta["etag"], "--body", str(acq))["ETag"]
    try:
        yield next_seq
    finally:
        rel = case_dir / f"lock-rel-{step}.json"
        rel.write_text(json.dumps({"holderId": info["holderId"], "acquiredAt": info["acquiredAt"],
                                   "expiresAt": (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat(),
                                   "sequenceNumber": next_seq}, separators=(",", ":")), encoding="utf-8")
        s3_api(aws, s3_env, "put-object", "--bucket", bucket, "--key", LOCK_KEY, "--if-match", etag, "--body", str(rel))


def run_provision(compactor_bin: Path, s3_env: dict[str, str], bucket: str, workspace: str, *, expect_ok: bool) -> subprocess.CompletedProcess[str]:
    assert_loopback_s3_env(s3_env)
    env = {**s3_env, "ARCO_STORAGE_BUCKET": f"s3://{bucket}", "ARCO_TENANT_ID": TENANT, "ARCO_WORKSPACE_ID": workspace}
    res = subprocess.run([str(compactor_bin), "provision-workspace"], env=env, capture_output=True, text=True, timeout=20, check=False)
    assert (res.returncode == 0) == expect_ok, (res.returncode, res.stderr)
    return res


def provision_once(case_dir: Path, compactor_bin: Path, aws: str, s3_env: dict[str, str], bucket: str, workspace: str, ws_prefix: str) -> dict[str, Any]:
    run_provision(compactor_bin, s3_env, bucket, workspace, expect_ok=True)
    res_b, res_id = fetch_object(case_dir, "reservation-initial", aws, s3_env, bucket, ws_prefix + RESERVATION_SUFFIX)
    pend_b, pend_id = fetch_object(case_dir, "pointer-pending", aws, s3_env, bucket, ws_prefix + POINTER_SUFFIX)
    assert res_b == RESERVATION_BYTES and pend_b == PENDING_BYTES
    reprov = run_provision(compactor_bin, s3_env, bucket, workspace, expect_ok=False)
    return {"reservation": res_id, "pendingPointer": pend_id, "reprovisionBeforeLossExitCode": reprov.returncode}


def assert_reservation_unchanged(case_dir: Path, aws: str, s3_env: dict[str, str], bucket: str, res_key: str, expected_id: dict[str, Any]) -> None:
    _, after_id = fetch_object(case_dir, "reservation-after", aws, s3_env, bucket, res_key)
    vers, marks = list_versions(aws, s3_env, bucket, res_key)
    assert after_id == expected_id and len(vers) == 1 and not marks


@contextmanager
def running_stack(case_dir: Path, api_bin: Path, compactor_bin: Path, s3_env: dict[str, str], bucket: str, workspace: str, *, pull_pilot: Path | None = None, tenant_secret_b64: str | None = None) -> Iterator[tuple[str, str, str, str]]:
    comp_port, api_port, grpc_port = free_port(), free_port(), free_port()
    jwt_secret, int_secret = secrets.token_hex(32), secrets.token_hex(32)
    comp_origin, api_origin = f"http://127.0.0.1:{comp_port}", f"http://127.0.0.1:{api_port}"
    int_tok, usr_tok = internal_jwt(int_secret), pilot.jwt(jwt_secret, workspace)
    comp_env = {
        **s3_env, "ARCO_STORAGE_BUCKET": f"s3://{bucket}", "ARCO_TENANT_ID": TENANT, "ARCO_WORKSPACE_ID": workspace,
        "ARCO_FLOW_BIND_IP": "127.0.0.1", "ARCO_FLOW_PORT": str(comp_port),
        "ARCO_INTERNAL_AUTH_ISSUER": API_ISS, "ARCO_INTERNAL_AUTH_AUDIENCE": INT_AUD,
        "ARCO_INTERNAL_AUTH_ALLOWED_SUBS": INT_SUB, "ARCO_INTERNAL_AUTH_ENFORCE": "true",
        "ARCO_INTERNAL_AUTH_ALLOW_HS256": "true", "ARCO_INTERNAL_AUTH_HS256_SECRET": int_secret,
    }
    if tenant_secret_b64 is not None:
        comp_env.update(ARCO_TENANT_SECRET_B64=tenant_secret_b64, ARCO_REQUIRE_TENANT_SECRET="true")
    api_env = {
        **s3_env, "ARCO_STORAGE_BUCKET": f"s3://{bucket}", "ARCO_ENVIRONMENT": "staging" if pull_pilot else "prod",
        "ARCO_API_PUBLIC": "false", "ARCO_DEBUG": "false", "ARCO_BIND_IP": "127.0.0.1",
        "ARCO_HTTP_PORT": str(api_port), "ARCO_GRPC_PORT": str(grpc_port),
        "ARCO_JWT_SECRET": jwt_secret, "ARCO_JWT_ISSUER": API_ISS, "ARCO_JWT_AUDIENCE": API_AUD,
        "ARCO_TASK_TOKEN_SECRET": secrets.token_hex(32), "ARCO_TASK_TOKEN_ISSUER": API_ISS, "ARCO_TASK_TOKEN_AUDIENCE": "arco-worker",
    }
    if pull_pilot is not None:
        api_env["ARCO_FLOW_WORKER_PULL_PILOT_PATH"] = str(pull_pilot)
    else:
        api_env["ARCO_ORCH_COMPACTOR_URL"] = f"http://bearer:{int_tok}@127.0.0.1:{comp_port}"
    procs: list[tuple[subprocess.Popen[bytes], Any]] = []
    try:
        for name, binary, env, origin in (("compactor", compactor_bin, comp_env, comp_origin), ("api", api_bin, api_env, api_origin)):
            log = (case_dir / f"{name}.log").open("wb")
            proc = subprocess.Popen([str(binary)], env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
            procs.append((proc, log))
            pilot.ready(origin, proc)
        yield comp_origin, api_origin, int_tok, usr_tok
    finally:
        for proc, log in reversed(procs):
            pilot.stop(proc)
            log.close()


def simulate_pointer_loss(aws: str, s3_env: dict[str, str], bucket: str, ptr_key: str, pre_loss_version_id: str) -> dict[str, Any]:
    reply = s3_api(aws, s3_env, "delete-object", "--bucket", bucket, "--key", ptr_key)
    assert reply.get("DeleteMarker") is True and reply.get("VersionId"), reply
    assert not s3_head_exists(aws, s3_env, bucket, ptr_key)
    versions, markers = list_versions(aws, s3_env, bucket, ptr_key)
    assert any(v["VersionId"] == pre_loss_version_id and not v["IsLatest"] for v in versions)
    assert any(m["VersionId"] == reply["VersionId"] and m["IsLatest"] for m in markers)
    return {"deleteMarkerVersionId": reply["VersionId"], "retainedPreLossPointerVersionId": pre_loss_version_id, "retainedPointerVersionCount": len(versions), "headAbsent": True}


def run_push_case(root: Path, api_bin: Path, compactor_bin: Path, aws: str, s3_env: dict[str, str], nonce: str) -> dict[str, Any]:
    case_dir, bucket = root / "push", f"arco-flow-542-push-{nonce}"
    case_dir.mkdir(mode=0o700)
    ws_prefix = f"tenant={TENANT}/workspace={PUSH_WS}/"
    ptr_key, res_key = ws_prefix + POINTER_SUFFIX, ws_prefix + RESERVATION_SUFFIX
    versioning = create_versioned_bucket(aws, s3_env, bucket)
    provisioned = provision_once(case_dir, compactor_bin, aws, s3_env, bucket, PUSH_WS, ws_prefix)

    tenant_secret = base64.b64encode(secrets.token_bytes(32)).decode("ascii")
    with running_stack(case_dir, api_bin, compactor_bin, s3_env, bucket, PUSH_WS, tenant_secret_b64=tenant_secret) as (comp, api, int_tok, usr_tok):
        base = f"{api}/api/v1/workspaces/{PUSH_WS}"
        _, deployed = http_json(f"{base}/manifests", method="POST", token=usr_tok, body=pilot.manifest(), expected=201)
        _, run1 = http_json(f"{base}/runs", method="POST", token=usr_tok, body={"selection": ["proof/alpha"], "runKey": "flow-542-push-1"}, expected=201)
        _, run2 = http_json(f"{base}/runs", method="POST", token=usr_tok, body={"selection": ["proof/alpha"], "runKey": "flow-542-push-2"}, expected=201)

        orig_ptr_b, orig_ptr_id = fetch_object(case_dir, "pointer-selected", aws, s3_env, bucket, ptr_key)
        orig_ptr = json.loads(orig_ptr_b)
        mpath = orig_ptr["manifest_path"]
        head_b, head_id = fetch_object(case_dir, "manifest-head", aws, s3_env, bucket, ws_prefix + mpath)
        head = json.loads(head_b)
        assert re.fullmatch(r"state/orchestration/manifests/[0-9]{20}\.json", head.get("previous_manifest_path") or "")
        ptr_vers, ptr_marks = list_versions(aws, s3_env, bucket, ptr_key)
        assert not ptr_marks and len(ptr_vers) >= 3
        snaps = sorted(k.removeprefix(ws_prefix) for k in authority_inventory(aws, s3_env, bucket, ws_prefix)["snapshots"])
        assert len(snaps) >= 2 and mpath in snaps

        _, exp_hdrs, cut_bytes = http_raw(f"{comp}/export", method="POST", token=int_tok, expected=200)
        cut_sha = f"sha256:{hashlib.sha256(cut_bytes).hexdigest()}"
        assert exp_hdrs.get("x-arco-retained-cut-sha256") == cut_sha
        cut_file = case_dir / "sealed-cut.json"
        cut_file.write_bytes(cut_bytes)
        cut_doc = json.loads(cut_bytes)
        assert cut_doc["format_version"] == 1 and cut_doc["profile"] == "push"

        loss = simulate_pointer_loss(aws, s3_env, bucket, ptr_key, orig_ptr_id["versionId"])
        before_refusals = authority_inventory(aws, s3_env, bucket, ws_prefix)

        refusals: dict[str, Any] = {}
        for label, url, method, tok, payload in (
            ("apiGetRun", f"{base}/runs/{run1['runId']}", "GET", usr_tok, None),
            ("apiCreateRun", f"{base}/runs", "POST", usr_tok, {"selection": ["proof/alpha"], "runKey": "flow-542-refused"}),
            ("apiCancelRun", f"{base}/runs/{run1['runId']}/cancel", "POST", usr_tok, {"reason": "loss"}),
            ("compactorExport", f"{comp}/export", "POST", int_tok, None),
            ("compactorDestructiveReconcile", f"{comp}/internal/reconcile", "POST", int_tok, {"repair": True}),
        ):
            st, body = http_json(url, method=method, token=tok, body=payload, expected=409)
            refusals[label] = assert_missing_pointer_conflict(label, st, body, snaps)
        st, ro = http_json(f"{comp}/internal/reconcile", method="POST", token=int_tok, body={"repair": False}, expected=200)
        assert sorted(ro["report"]["orphan_manifest_snapshots"]) == snaps
        refusals["compactorReadOnlyReconcile"] = {"httpStatus": st, "orphanManifestSnapshots": snaps}
        reprov_after = run_provision(compactor_bin, s3_env, bucket, PUSH_WS, expect_ok=False)
        assert "MissingManifestPointer" in reprov_after.stderr and all(s in reprov_after.stderr for s in snaps), reprov_after.stderr
        refusals["cliReprovision"] = {"exitCode": reprov_after.returncode, "stderr": reprov_after.stderr.strip().splitlines()[-1][:400]}
        assert_authority_unchanged(before_refusals, authority_inventory(aws, s3_env, bucket, ws_prefix))

        s3_api(aws, s3_env, "put-object", "--bucket", bucket, "--key", ws_prefix + RECOVERY_CUT_SUFFIX, "--body", str(cut_file))
        stale_st, stale_body = http_json(f"{comp}/restore", method="POST", token=int_tok, body={"retained_cut_path": RECOVERY_CUT_SUFFIX, "retained_cut_sha256": cut_sha, "fencing_token": 0, "lock_path": LOCK_KEY}, expected=409)
        assert stale_body.get("code") == "CONFLICT" and not s3_head_exists(aws, s3_env, bucket, ptr_key)

        with held_lock(case_dir, aws, s3_env, bucket, "restore") as fence:
            assert fence >= orig_ptr["epoch"]
            rest_st, rest_body = http_json(f"{comp}/restore", method="POST", token=int_tok, body={"retained_cut_path": RECOVERY_CUT_SUFFIX, "retained_cut_sha256": cut_sha, "fencing_token": fence, "lock_path": LOCK_KEY}, expected=200)
        assert rest_body["manifest_id"] == orig_ptr["manifest_id"] and rest_body["visibility_status"] == "visible"

        rest_ptr_b, rest_ptr_id = fetch_object(case_dir, "pointer-restored", aws, s3_env, bucket, ptr_key)
        assert rest_ptr_b == orig_ptr_b and rest_ptr_id["versionId"] != orig_ptr_id["versionId"]
        assert_reservation_unchanged(case_dir, aws, s3_env, bucket, res_key, provisioned["reservation"])
        post_vers, post_marks = list_versions(aws, s3_env, bucket, ptr_key)
        assert any(v["VersionId"] == orig_ptr_id["versionId"] and not v["IsLatest"] for v in post_vers)
        assert any(m["VersionId"] == loss["deleteMarkerVersionId"] and not m["IsLatest"] for m in post_marks)

        _, listing = http_json(f"{base}/runs", token=usr_tok, expected=200)
        readback_ids = sorted(r["runId"] for r in listing["runs"])
        assert readback_ids == sorted([run1["runId"], run2["runId"]])
        _, run3 = http_json(f"{base}/runs", method="POST", token=usr_tok, body={"selection": ["proof/alpha"], "runKey": "flow-542-push-3"}, expected=201)
        succ_ptr_b, succ_ptr_id = fetch_object(case_dir, "pointer-successor", aws, s3_env, bucket, ptr_key)
        succ_ptr = json.loads(succ_ptr_b)
        succ_head = json.loads(fetch_object(case_dir, "manifest-successor", aws, s3_env, bucket, ws_prefix + succ_ptr["manifest_path"])[0])
        assert succ_head["previous_manifest_path"] == mpath and succ_ptr["epoch"] > fence

        return {
            "passed": True, "authority": "push", "bucket": bucket, "versioning": versioning, "provisioned": provisioned,
            "selectedChain": {"deployedManifestId": deployed["manifestId"], "runIds": [run1["runId"], run2["runId"]], "canonicalSnapshots": snaps, "headManifest": head_id, "previousManifestPath": head["previous_manifest_path"], "pointer": {**orig_ptr_id, "manifestId": orig_ptr["manifest_id"], "epoch": orig_ptr["epoch"]}, "retainedPointerVersionsBeforeLoss": len(ptr_vers)},
            "sealedCut": {"supported": True, "sha256": cut_sha, "byteSize": len(cut_bytes), "projectionSha256": cut_doc["projection_sha256"], "file": "push/sealed-cut.json"},
            "simulatedPointerLoss": loss, "refusals": {**refusals, "noNewAuthorityPublication": True, "noReservationMutation": True},
            "restore": {
                "supported": True, "staleFenceRefusal": {"httpStatus": stale_st, "code": stale_body.get("code")},
                "restoreFence": fence, "response": {"httpStatus": rest_st, "manifestId": rest_body["manifest_id"], "visibilityStatus": rest_body["visibility_status"], "pointerVersion": rest_body["pointer_version"]},
                "restoredPointer": {**rest_ptr_id, "matchesOriginalBytes": True, "distinctVersionId": True},
                "reservationUnchanged": True, "postRestorePointerVersions": len(post_vers), "postRestoreDeleteMarkersPreserved": len(post_marks),
                "readbackRunIds": readback_ids,
                "postRestoreSuccessor": {"runId": run3["runId"], "manifestId": succ_ptr["manifest_id"], "previousManifestPath": succ_head["previous_manifest_path"], "epoch": succ_ptr["epoch"], "pointerVersionId": succ_ptr_id["versionId"]},
            },
        }


def run_worker_pull_case(root: Path, api_bin: Path, compactor_bin: Path, aws: str, s3_env: dict[str, str], nonce: str) -> dict[str, Any]:
    case_dir, bucket = root / "worker-pull", f"arco-flow-542-pull-{nonce}"
    case_dir.mkdir(mode=0o700)
    ws_prefix = f"tenant={TENANT}/workspace={PULL_WS}/"
    ptr_key, res_key = ws_prefix + POINTER_SUFFIX, ws_prefix + RESERVATION_SUFFIX
    versioning = create_versioned_bucket(aws, s3_env, bucket)
    provisioned = provision_once(case_dir, compactor_bin, aws, s3_env, bucket, PULL_WS, ws_prefix)

    ctrl_tok, sess_tok = secrets.token_hex(28), secrets.token_hex(28)
    cfg_path = case_dir / "pilot.json"
    save_json(cfg_path, {"tenant": TENANT, "workspace": PULL_WS, "host": {
        "permits": 1, "callbackBaseUrl": "http://127.0.0.1:8297/worker-pull",
        "claimKey": list(secrets.token_bytes(32)), "controlToken": ctrl_tok, "sessions": {"worker": sess_tok},
    }})
    cfg_path.chmod(0o600)

    with running_stack(case_dir, api_bin, compactor_bin, s3_env, bucket, PULL_WS, pull_pilot=cfg_path) as (comp, api, int_tok, usr_tok):
        base = f"{api}/api/v1/workspaces/{PULL_WS}"
        _, deployed = http_json(f"{base}/manifests", method="POST", token=usr_tok, body=pilot.manifest(), expected=201)
        _, run = http_json(f"{base}/runs", method="POST", token=usr_tok, body={"selection": ["proof/alpha"], "runKey": "flow-542-pull-1"}, expected=201)
        assert http_json(f"{api}/worker-pull/run", method="POST", token=ctrl_tok, body={}, expected=200)[1]["advanced"] == 1
        _, claim = http_json(f"{api}/worker-pull/api/v1/tasks/claim", method="POST", token=sess_tok, body={"requestId": "pull-claim-1"}, expected=200)
        assert claim["status"] == "granted"
        env = claim["grant"]["envelope"]

        orig_ptr_b, orig_ptr_id = fetch_object(case_dir, "pointer-selected", aws, s3_env, bucket, ptr_key)
        orig_ptr = json.loads(orig_ptr_b)
        mpath = orig_ptr["manifest_path"]
        head_b, head_id = fetch_object(case_dir, "manifest-head", aws, s3_env, bucket, ws_prefix + mpath)
        head = json.loads(head_b)
        assert head.get("worker_pull") is not None and head.get("previous_manifest_path")
        ptr_vers, ptr_marks = list_versions(aws, s3_env, bucket, ptr_key)
        assert not ptr_marks and len(ptr_vers) >= 4
        snaps = sorted(k.removeprefix(ws_prefix) for k in authority_inventory(aws, s3_env, bucket, ws_prefix)["snapshots"])
        assert len(snaps) >= 3 and mpath in snaps

        exp_st, exp_err = http_json(f"{comp}/export", method="POST", token=int_tok, expected=400)
        assert "worker pull owns this workspace" in exp_err.get("error", ""), exp_err

        loss = simulate_pointer_loss(aws, s3_env, bucket, ptr_key, orig_ptr_id["versionId"])
        before_refusals = authority_inventory(aws, s3_env, bucket, ws_prefix)

        task_url = f"{api}/worker-pull/api/v1/tasks/{quote(env['taskId'], safe='')}/started"
        refusals: dict[str, Any] = {}
        for label, url, method, tok, payload in (
            ("apiGetRun", f"{base}/runs/{run['runId']}", "GET", usr_tok, None),
            ("apiCreateRun", f"{base}/runs", "POST", usr_tok, {"selection": ["proof/alpha"], "runKey": "flow-542-pull-refused"}),
            ("apiRerun", f"{base}/runs/{run['runId']}/rerun", "POST", usr_tok, {"mode": "subset", "selection": ["proof/alpha"]}),
            ("workerPullWake", f"{api}/worker-pull/run", "POST", ctrl_tok, {}),
            ("workerPullClaim", f"{api}/worker-pull/api/v1/tasks/claim", "POST", sess_tok, {"requestId": "pull-loss"}),
            ("workerPullStarted", task_url, "POST", env["taskToken"], {"attempt": env["attempt"], "attemptId": env["attemptId"], "workerId": "worker"}),
            ("compactorExport", f"{comp}/export", "POST", int_tok, None),
            ("compactorDestructiveReconcile", f"{comp}/internal/reconcile", "POST", int_tok, {"repair": True}),
        ):
            st, body = http_json(url, method=method, token=tok, body=payload, expected=409)
            refusals[label] = assert_missing_pointer_conflict(label, st, body, snaps)
        reprov_after = run_provision(compactor_bin, s3_env, bucket, PULL_WS, expect_ok=False)
        assert "MissingManifestPointer" in reprov_after.stderr and all(s in reprov_after.stderr for s in snaps), reprov_after.stderr
        refusals["cliReprovision"] = {"exitCode": reprov_after.returncode, "stderr": reprov_after.stderr.strip().splitlines()[-1][:400]}

        probe = build_worker_pull_cut_probe(PULL_WS, orig_ptr_b, mpath, head_b)
        probe_path = case_dir / "worker-pull-cut-probe.json"
        probe_path.write_bytes(probe)
        s3_api(aws, s3_env, "put-object", "--bucket", bucket, "--key", ws_prefix + RECOVERY_CUT_SUFFIX, "--body", str(probe_path))
        with held_lock(case_dir, aws, s3_env, bucket, "restore-refusal") as fence:
            rest_st, rest_err = http_json(f"{comp}/restore", method="POST", token=int_tok, body={"retained_cut_path": RECOVERY_CUT_SUFFIX, "retained_cut_sha256": f"sha256:{hashlib.sha256(probe).hexdigest()}", "fencing_token": fence, "lock_path": LOCK_KEY}, expected=400)
        assert "worker pull owns this workspace" in rest_err.get("error", ""), rest_err

        assert_authority_unchanged(before_refusals, authority_inventory(aws, s3_env, bucket, ws_prefix))
        assert not s3_head_exists(aws, s3_env, bucket, ptr_key)
        assert_reservation_unchanged(case_dir, aws, s3_env, bucket, res_key, provisioned["reservation"])

        return {
            "passed": True, "authority": "worker-pull", "bucket": bucket, "versioning": versioning, "provisioned": provisioned,
            "selectedChain": {"deployedManifestId": deployed["manifestId"], "runId": run["runId"], "canonicalSnapshots": snaps, "headManifest": head_id, "previousManifestPath": head["previous_manifest_path"], "pointer": {**orig_ptr_id, "manifestId": orig_ptr["manifest_id"], "epoch": orig_ptr["epoch"]}, "retainedPointerVersionsBeforeLoss": len(ptr_vers)},
            "sealedCut": {"supported": False, "exportRefusalBeforeLoss": {"httpStatus": exp_st, "error": exp_err.get("error")}},
            "simulatedPointerLoss": loss, "refusals": {**refusals, "noNewAuthorityPublication": True, "noReservationMutation": True},
            "restore": {
                "supported": False,
                "reason": "Push selected-cut export and /restore do not support worker-pull authority; keep workspace offline until recovered from an independent authoritative backup.",
                "restoreFenceTested": fence, "restoreRefusalAfterLoss": {"httpStatus": rest_st, "error": rest_err.get("error")},
                "pointerStillAbsent": True, "reservationUnchanged": True,
                "retainedPreLossPointerVersionPreserved": True, "workspaceKeptOffline": True,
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
    api_bin, compactor_bin = (bin_dir / "arco-api").resolve(strict=True), (bin_dir / "arco_flow_compactor").resolve(strict=True)
    minio, aws = shutil.which("minio"), shutil.which("aws")
    assert minio and aws, "local minio and aws binaries are required"
    root = args.receipt_dir.resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=False)

    selected = tuple(dict.fromkeys(args.case or CASES))
    nonce = secrets.token_hex(4)
    receipt: dict[str, Any] = {
        "proof": "arco-flow-542-loopback-recovery", "passed": False, "loopbackOnly": True,
        "providerQualification": "not-applicable-loopback-only", "startedAt": utc_iso(),
        "sourceCommit": subprocess.check_output(["git", "-C", str(SOURCE_ROOT), "rev-parse", "HEAD"], text=True).strip(),
        "sourceDiffSha256": hashlib.sha256(subprocess.check_output(["git", "-C", str(SOURCE_ROOT), "diff", "HEAD"])).hexdigest(),
        "harnessSha256": sha256(Path(__file__).resolve()),
        "qualifyMinioSha256": sha256((PULL_DIR / "qualify_minio.py").resolve()),
        "workerPullPilotSha256": sha256((API_TESTS_DIR / "worker_pull_pilot_proof.py").resolve()),
        "binaries": {"arco-api": {"sha256": sha256(api_bin)}, "arco_flow_compactor": {"sha256": sha256(compactor_bin)}},
        "emulator": {
            "kind": "minio", "minioSha256": sha256(Path(minio).resolve()),
            "minioVersion": subprocess.check_output([minio, "--version"], text=True).splitlines()[0],
            "awsCliVersion": subprocess.check_output([aws, "--version"], text=True).strip(),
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
        receipt["passed"] = len(receipt["cases"]) == len(selected) and all(c.get("passed") is True for c in receipt["cases"].values())
    except Exception:
        receipt["passed"] = False
        receipt["error"] = traceback.format_exc()
    finally:
        receipt["finishedAt"] = utc_iso()
        save_json(root / "receipt.json", receipt)
    print(json.dumps(receipt, indent=2, sort_keys=True))
    return 0 if receipt["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
