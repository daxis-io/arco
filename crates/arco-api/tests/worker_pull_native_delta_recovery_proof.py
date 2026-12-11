"""Prove automatic native Delta recovery with a versioned object store."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from http.client import HTTPConnection, RemoteDisconnected
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import base64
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
from tempfile import TemporaryDirectory
from threading import Event, Thread
from urllib.error import URLError
from urllib.parse import quote, unquote, urlparse

import worker_pull_pilot_proof as pilot


LOCK = "locks/orchestration.compaction.lock.json"
ANALYTICAL_BUCKET = "arco-pull-analytical"
ANALYTICAL_PREFIX = "approved/managed"
MANAGED_ROOT = f"s3://{ANALYTICAL_BUCKET}/{ANALYTICAL_PREFIX}"
SCOPE = f"tenant={pilot.TENANT}/workspace={pilot.WORKSPACE}/"
POINTER = SCOPE + "state/orchestration/manifest.pointer.json"
NATIVE_ROOTS = pilot.BASE + "/storage-governance/managed-roots/"
UC_ROOTS = "/api/2.1/unity-catalog/storage-governance/managed-roots/"


@contextmanager
def pause_lock_after_log(endpoint, bucket, log_bucket, log_key):
    upstream = urlparse(endpoint)
    assert upstream.scheme == "http" and upstream.hostname == "127.0.0.1"
    log_written, lock_written, release = Event(), Event(), Event()
    witness = {}

    class Proxy(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def forward(self):
            assert "Transfer-Encoding" not in self.headers
            length = int(self.headers.get("Content-Length", 0))
            assert 0 <= length <= 4 * 1024 * 1024
            body = self.rfile.read(length) if length else None
            with closing(HTTPConnection(upstream.hostname, upstream.port, timeout=10)) as proxy:
                proxy.request(self.command, self.path, body, dict(self.headers))
                reply = proxy.getresponse()
                content = reply.read()
                key = unquote(urlparse(self.path).path)
                if self.command == "PUT" and reply.status == 200:
                    identity = {"versionId": reply.getheader("x-amz-version-id"),
                                "etag": reply.getheader("ETag")}
                    if key == f"/{log_bucket}/{log_key}":
                        witness["log"] = identity
                        log_written.set()
                    elif key == f"/{bucket}/{LOCK}" and log_written.is_set() and not lock_written.is_set():
                        lock = json.loads(body)
                        if datetime.fromisoformat(lock["expiresAt"]) > datetime.now(timezone.utc):
                            witness["lock"] = {**identity, **lock}
                            lock_written.set()
                            assert release.wait(10), "test did not release the paused S3 response"
                try:
                    self.send_response_only(reply.status, reply.reason)
                    for name, value in reply.getheaders():
                        if name.lower() not in {"connection", "transfer-encoding", "content-length"}:
                            self.send_header(name, value)
                    self.send_header("Content-Length", reply.getheader("Content-Length", "0")
                                     if self.command == "HEAD" else str(len(content)))
                    self.end_headers()
                    if content:
                        self.wfile.write(content)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = forward

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_address[1]}", lock_written, witness, release, lambda: None
        finally:
            release.set()
            server.shutdown()
            thread.join(timeout=5)


@contextmanager
def watch_s3_log(aws, env, bucket, log_key):
    armed, visible, finished = Event(), Event(), Event()
    witness = {}

    def watch():
        while not finished.is_set() and not armed.wait(0.2):
            pass
        for _ in range(24):
            if finished.is_set():
                return
            try:
                meta = pilot.s3_call(aws, env, bucket, True, "head-object", "--key", log_key)
                witness["log"] = {"versionId": meta["VersionId"], "etag": meta["ETag"]}
            except RuntimeError as error:
                if "(404)" in str(error):
                    finished.wait(0.15)
                    continue
                witness["error"] = str(error)
            except (KeyError, subprocess.TimeoutExpired) as error:
                witness["error"] = type(error).__name__
            visible.set()
            return

    thread = Thread(target=watch, daemon=True)
    thread.start()
    try:
        yield None, visible, witness, finished, armed.set
    finally:
        finished.set()
        thread.join(timeout=16)


def api_environment(root, env, bucket, table, prefix):
    with socket.socket() as http, socket.socket() as grpc:
        http.bind(("127.0.0.1", 0))
        grpc.bind(("127.0.0.1", 0))
        http_port, grpc_port = http.getsockname()[1], grpc.getsockname()[1]
    origin = f"http://127.0.0.1:{http_port}"
    secret = secrets.token_hex(32)
    host = {"permits": 1, "callbackBaseUrl": origin + pilot.PULL, "claimKey": list(secrets.token_bytes(32)),
            "controlToken": secrets.token_hex(28), "sessions": {"worker": secrets.token_hex(28)}}
    config = root / "pilot.json"
    settings = {"tenant": pilot.TENANT, "workspace": pilot.WORKSPACE,
                "nativeDeltaTableId": table, "host": host}
    if prefix:
        settings["storagePrefix"] = prefix
    pilot.save(config, settings)
    config.chmod(0o600)
    api_env = {**env, "ARCO_FLOW_WORKER_PULL_PILOT_PATH": str(config), "ARCO_BIND_IP": "127.0.0.1",
               "ARCO_ENVIRONMENT": "staging", "ARCO_API_PUBLIC": "false", "ARCO_DEBUG": "false",
               "ARCO_STORAGE_BUCKET": f"s3://{bucket}", "ARCO_HTTP_PORT": str(http_port),
               "ARCO_GRPC_PORT": str(grpc_port), "ARCO_JWT_SECRET": secret, "ARCO_JWT_ISSUER": "api-pilot",
               "ARCO_JWT_AUDIENCE": "arco-api", "ARCO_TASK_TOKEN_SECRET": secrets.token_hex(32),
               "ARCO_TASK_TOKEN_ISSUER": "api-pilot", "ARCO_TASK_TOKEN_AUDIENCE": "arco-worker"}
    return origin, pilot.jwt(secret), host, api_env


def fixture_uuid7():
    timestamp = f"{int(datetime.now(timezone.utc).timestamp() * 1000):012x}"
    random = secrets.token_hex(9)
    return f"{timestamp[:8]}-{timestamp[8:]}-7{random[:3]}-8{random[3:6]}-{random[6:]}"


@contextmanager
def packaged_pull(root, worker, origin, host, request_id, label):
    env = {
        "PATH": os.defpath,
        "ARCO_FLOW_API_URL": origin,
        "ARCO_FLOW_TENANT_ID": pilot.TENANT,
        "ARCO_FLOW_WORKSPACE_ID": pilot.WORKSPACE,
        "ARCO_FLOW_WORKER_ID": "worker",
        "ARCO_FLOW_WORKER_PULL_SESSION_TOKEN": host["sessions"]["worker"],
    }
    stdout = root / f"{label}-worker.json"
    stderr = root / f"{label}-worker.log"
    with stdout.open("xb") as out, stderr.open("xb") as err:
        with subprocess.Popen([str(worker), "pull-once", request_id], env=env,
                              stdout=out, stderr=err) as process:
            try:
                yield process, stdout, stderr
            finally:
                pilot.stop(process)


def expect_packaged_pull(root, worker, origin, host, request_id, label, status):
    with packaged_pull(root, worker, origin, host, request_id, label) as (process, stdout, stderr):
        assert process.wait(timeout=35) == 0, stderr.read_text()
        reply = pilot.read(stdout)
        assert reply["status"] == status, reply
        return reply


def provision_with_native_api(root, binary, seeder, env, bucket, prefix):
    def seed_authorization(mode, *arguments):
        seed = subprocess.run(
            [str(seeder), str(root), mode, *arguments], env=env,
            capture_output=True, text=True, check=False, timeout=30,
        )
        log = pilot.redact(seed.stderr, env) if prefix else seed.stderr
        (root / f"{mode[2:]}.stderr.log").write_text(log)
        seed.check_returncode()

    seed_authorization("--prepare-native-authorization")
    with TemporaryDirectory(prefix="arco-native-provision-") as config:
        origin, admin, _, settings = api_environment(Path(config), env, bucket, None, prefix)
        if not prefix:
            del settings["ARCO_FLOW_WORKER_PULL_PILOT_PATH"]
        with (root / "provision-api.log").open("xb") as output:
            process = subprocess.Popen([str(binary)], env=settings, stdout=output, stderr=subprocess.STDOUT)
        try:
            pilot.ready(origin, process)

            def request(path, body=None, expected=200, method=None, idem=None):
                return pilot.request(
                    origin, path, admin, body, expected, root / "provision-client.jsonl",
                    method, idempotency_key=idem,
                )[0]

            root_id = fixture_uuid7()
            path = NATIVE_ROOTS + root_id
            request(UC_ROOTS + root_id, expected=404, method="PUT")
            request(path, expected=404, method="DELETE")
            created = request(path, expected=201, method="PUT")
            assert created["root_id"] == root_id and created["lifecycle_state"] == "active"
            assert created["owner"] == "worker-pull-proof"
            assert created["url"] == f"{env['ARCO_MANAGED_DELTA_ROOT']}/{SCOPE}"
            assert request(path, method="PUT") == created
            request("/api/v1/catalogs", {"name": "turntable"}, 201)
            request("/api/v1/catalogs/turntable/schemas", {"name": "verification"}, 201)
            table_path = "/api/v1/catalogs/turntable/schemas/verification/tables/managed_delta_fixture"
            request(table_path, expected=404)
            intent = {
                "operation_id": fixture_uuid7(), "owner": "worker-pull-proof",
                "provisioning_fingerprint": "fresh-native-flow-root-lifecycle",
            }
            allocation = request("/api/v1/managed-delta/ensure", intent)
            assert request("/api/v1/managed-delta/ensure", intent) == allocation
            table = allocation["id"]
            seed_authorization("--grant-native-table", table)

            fields = [{"name": name, "type": "long", "nullable": False, "metadata": {}}
                      for name in ("id", "amount")]
            protocol = {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}
            metadata = {"metaData": {
                "id": table, "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps({"type": "struct", "fields": fields}),
                "partitionColumns": [], "configuration": {},
            }}
            payload = f"{json.dumps(protocol)}\n{json.dumps(metadata)}\n"
            commits = f"/api/v1/delta/tables/{table}/commits"
            staged = request(commits + "/stage", {"payload": payload})
            committed = request(commits, {"read_version": -1, **staged}, idem=fixture_uuid7())
            assert committed["version"] == 0
            table_root = f"tables/{table}"
            assert committed["delta_log_path"] == table_root + "/_delta_log/00000000000000000000.json"
        finally:
            pilot.stop(process)
    return {"tableId": table, "tableRoot": table_root, "seedVersion": committed["version"],
            "location": allocation["location"], "managedRootId": root_id}


def exercise(root, binary, seeder, aws, env, bucket, placed=False, prefix="", native_provision=False, worker=None):
    hosted = bool(prefix)
    if not hosted:
        pilot.provision_private_minio(binary, env, bucket)
    if hosted:
        env = {**env, "ARCO_MANAGED_DELTA_ROOT": f"s3://{bucket}/{prefix}/analytical",
               "ARCO_NATIVE_DELTA_QUALIFICATION_PREFIX": prefix}
    elif placed:
        env = {**env, "ARCO_MANAGED_DELTA_ROOT": MANAGED_ROOT, "ARCO_UNITY_CATALOG_ENABLED": "true"}
    if native_provision:
        assert placed
        env = {**env, "ARCO_UNITY_CATALOG_ENABLED": "false"}
        fixture = provision_with_native_api(root, binary, seeder, env, bucket, prefix)
    else:
        seed = subprocess.run([str(seeder), str(root)], env=env, capture_output=True,
                              text=True, check=False, timeout=75 if hosted else 30)
        (root / "seeder.stderr.log").write_text(pilot.redact(seed.stderr, env) if hosted else seed.stderr)
        seed.check_returncode()
        fixture = json.loads(seed.stdout)
    pilot.save(root / "fixture.json", fixture)
    origin, user, host, api_env = api_environment(root, env, bucket, fixture["tableId"], prefix)
    catalog_prefix = f"{prefix}/" if hosted else ""
    raw_lock = catalog_prefix + LOCK
    analytical_bucket = ANALYTICAL_BUCKET if placed and not hosted else bucket
    analytical_prefix = f"{prefix}/analytical/" if hosted else (ANALYTICAL_PREFIX + "/" if placed else "")
    table_root = analytical_prefix + SCOPE + fixture["tableRoot"]
    log_prefix = table_root + "/_delta_log/"
    log_key = log_prefix + "00000000000000000001.json"

    def request(path, token, body=None, expected=200):
        return pilot.request(origin, path, token, body, expected, root / "client.jsonl")[0]

    def get(key, filename, version=None, source_bucket=None):
        path = root / filename
        options = ["--version-id", version] if version and not hosted else []
        meta = pilot.s3_call(aws, env, source_bucket or bucket, hosted, "get-object",
                             "--key", key, *options, str(path))
        if version:
            assert meta["VersionId"] == version
        return path, meta

    def selected(label):
        pointer_path, _ = get(catalog_prefix + POINTER, f"{label}-pointer.json")
        pointer = pilot.read(pointer_path)
        manifest_path, _ = get(catalog_prefix + SCOPE + pointer["manifest_path"], f"{label}-manifest.json")
        manifest = pilot.read(manifest_path)
        assert manifest["manifest_id"] == pointer["manifest_id"]
        return manifest

    def log_versions(label):
        if hosted:
            versions = pilot.s3_call(aws, env, analytical_bucket, True, "list-objects-v2",
                                     "--prefix", log_prefix, "--max-keys", "3", "--no-paginate")
            assert not versions.get("IsTruncated")
            rows = []
            for item in versions.get("Contents", []):
                key = item["Key"]
                meta = pilot.s3_call(aws, env, analytical_bucket, True, "head-object", "--key", key)
                rows.append((key, meta["VersionId"], meta["ETag"]))
            pilot.save(root / f"{label}-delta-versions.json", rows)
            return sorted(rows)
        versions = pilot.aws_call(aws, env, "list-object-versions", "--bucket", analytical_bucket,
                                  "--prefix", log_prefix, "--no-paginate")
        assert not versions.get("IsTruncated") and not versions.get("DeleteMarkers")
        pilot.save(root / f"{label}-delta-versions.json", versions)
        return sorted((row["Key"], row["VersionId"], row["ETag"]) for row in versions["Versions"])

    gate = (watch_s3_log(aws, env, analytical_bucket, log_key) if hosted else
            pause_lock_after_log(env["AWS_ENDPOINT"], bucket, analytical_bucket, log_key))
    with gate as (proxy, cut, witness, release, arm):
        with (root / "pre-crash-api.log").open("xb") as output:
            writer_env = api_env if hosted else {**api_env, "AWS_ENDPOINT": proxy}
            api = subprocess.Popen([str(binary)], env=writer_env, stdout=output, stderr=subprocess.STDOUT)
        try:
            pilot.ready(origin, api)
            manifest = pilot.manifest()
            manifest["assets"] = manifest["assets"][:1]
            manifest["assets"][0].pop("publishesOutput")
            manifest["assets"][0]["io"] = {"format": "delta", "tableId": fixture["tableId"]}
            request(pilot.BASE + "/manifests", user, manifest, 201)
            run = request(pilot.BASE + "/runs", user,
                          {"selection": ["proof/alpha"], "runKey": "native-delta-recurring-wake"}, 201)
            assert request(pilot.WAKE, host["controlToken"], {})["advanced"] == 1

            def interrupt_publication(is_waiting):
                arm()
                try:
                    limit = 32 if worker else 16
                    assert cut.wait(limit) and "error" not in witness, witness.get("error", "crash point was not observed")
                    assert is_waiting(), "publication acknowledged before SIGKILL"
                    api.kill()
                    assert api.wait(timeout=5) == -9
                finally:
                    release.set()

            staged = None
            if worker:
                with packaged_pull(root, worker, origin, host, "append", "interrupted") as (process, stdout, stderr):
                    interrupt_publication(lambda: process.poll() is None)
                    assert process.wait(timeout=15) != 0
                    assert not stdout.read_bytes() and "Delta commit request failed" in stderr.read_text()
            else:
                grant = request(pilot.CLAIM, host["sessions"]["worker"], {"requestId": "append"})["grant"]
                task = grant["envelope"]
                task_path = pilot.PULL + "/api/v1/tasks/" + quote(task["taskId"], safe="")
                claim = {"workerId": "worker", "attempt": task["attempt"], "attemptId": task["attemptId"]}
                request(task_path + "/started", task["taskToken"], claim)
                output_file = root / "attempt-b.parquet"
                staged = request(task_path + "/delta/stage", task["taskToken"],
                                 {**claim, "dataBase64": base64.b64encode(output_file.read_bytes()).decode()})
                assert staged["sha256"] == pilot.sha256(output_file)
                with ThreadPoolExecutor(max_workers=1) as workers:
                    writer = workers.submit(request, task_path + "/delta/commit", task["taskToken"],
                                            {**claim, "stagedSha256": staged["sha256"]})
                    interrupt_publication(lambda: not writer.done())
                    try:
                        writer.result(timeout=5)
                    except (RemoteDisconnected, ConnectionResetError, URLError):
                        pass
                    else:
                        raise AssertionError("worker received a commit response across SIGKILL")
        finally:
            pilot.stop(api)

    pilot.save(root / "crash-witness.json", {"pid": api.pid, "exit": api.returncode, **witness})
    locked, lock_meta = get(raw_lock, "abandoned-lock.json")
    lock = pilot.read(locked)
    expiry = datetime.fromisoformat(lock["expiresAt"])
    if not hosted:
        assert expiry > datetime.now(timezone.utc) and lock["sequenceNumber"] == witness["lock"]["sequenceNumber"]
        assert (lock_meta["VersionId"], lock_meta["ETag"]) == (witness["lock"]["versionId"], witness["lock"]["etag"])
    before = selected("before-recovery")
    state = before["worker_pull"]
    pending = state["receipts"]["append"]
    intent = pending["native_delta_intent"]
    if staged is not None:
        assert intent["stage"] == staged and grant["generation"] == intent["generation"]
    staged = intent["stage"]
    assert not pending.get("native_delta_receipt")
    assert state["permits"] == [intent["generation"]]
    committed_fence = int(before["manifest_id"])
    held_after_crash = committed_fence < lock["sequenceNumber"] and expiry > datetime.now(timezone.utc)
    if not hosted:
        assert held_after_crash
    original = log_versions("before-recovery")
    assert len(original) == 2 and original[1] == (log_key, witness["log"]["versionId"], witness["log"]["etag"])

    command = [sys.executable, "-B", str(Path(pilot.__file__).resolve()), "--scheduler",
               str(root), str(binary), origin]
    agenda = root / "scheduler.jsonl"
    denial = None
    with (root / "scheduler.log").open("xb") as output:
        scheduler = subprocess.Popen(command, env=api_env, stdout=output, stderr=subprocess.STDOUT)
    try:
        def observed(predicate):
            if scheduler.poll() is not None:
                raise RuntimeError("scheduler exited before the recovery proof completed")
            return next((entry for entry in pilot.records(agenda) if predicate(entry)), None)

        def wake(code, advanced=None):
            return lambda e: (e["event"] == "wake" and e["httpStatus"] == code
                              and (advanced is None or e["response"]["advanced"] == advanced))

        recovered = pilot.eventually("recurring wake recovers the selected intent", lambda: observed(wake(200, 1)), 75)
        deferred = observed(wake(503))
        if held_after_crash:
            assert datetime.fromisoformat(recovered["finishedAt"]) >= expiry
        if not hosted:
            assert deferred and datetime.fromisoformat(deferred["finishedAt"]) < expiry
        idle = pilot.eventually("next recurring wake observes the same revision", lambda: observed(wake(200, 0)), 18)
        assert (idle["response"]["observedRevision"] == recovered["response"]["observedRevision"])
        assert recovered["schedulerPid"] == scheduler.pid != api.pid and recovered["pid"] != api.pid
        if deferred:
            assert recovered["pid"] == deferred["pid"] and deferred["schedulerPid"] == scheduler.pid
        assert request(pilot.BASE + "/runs/" + run["runId"], user)["state"] == "SUCCEEDED"
        if worker:
            replay = expect_packaged_pull(root, worker, origin, host, "append", "replayed", "completed")
            assert replay["generation"] == intent["generation"] and replay["finalState"] == "SUCCEEDED"
            expect_packaged_pull(root, worker, origin, host, "empty", "empty", "empty")
        if placed:
            assert intent["target"]["analyticalLocation"] == fixture["location"]
            if not hosted or native_provision:
                denial = check_revocation(
                    root, origin, user, host, fixture, request, selected, log_versions, native_provision,
                )
    finally:
        (root / "stop").touch()
        try:
            scheduler.wait(timeout=22)
        except subprocess.TimeoutExpired:
            pilot.stop(scheduler)
    assert scheduler.returncode == 0

    after = selected("after-recovery")["worker_pull"]
    receipt = after["receipts"]["append"]["native_delta_receipt"]
    if denial and not native_provision:
        assert after["permits"] == [denial["generation"]]
    else:
        assert after["permits"] == [None]
    assert receipt["stage"] == staged
    assert receipt["commitKey"] == intent["commitKey"] and receipt["generation"] == intent["generation"]
    assert receipt["log"]["version"] == 1 and analytical_prefix + SCOPE + receipt["log"]["path"] == log_key
    log_version = json.loads(receipt["log"]["objectVersion"])["version"]
    assert log_version == original[1][1] and receipt["log"]["etag"] == original[1][2]
    path, meta = get(log_key, "published-log.json", log_version, analytical_bucket)
    assert meta["VersionId"] == log_version and pilot.sha256(path) == receipt["log"]["sha256"]
    data_version = json.loads(staged["objectVersion"])["version"]
    data_key = table_root + "/" + pilot.read(path)["add"]["path"]
    path, meta = get(data_key, "published.parquet", data_version, analytical_bucket)
    assert meta["VersionId"] == data_version
    assert path.stat().st_size == staged["byteSize"] and pilot.sha256(path) == staged["sha256"]
    if not worker:
        assert path.read_bytes() == output_file.read_bytes()
    assert log_versions("after-recovery") == original
    if placed:
        control_data_prefix = catalog_prefix + SCOPE + fixture["tableRoot"] + "/"
        if hosted:
            catalog_data = pilot.s3_call(aws, env, bucket, True, "list-objects-v2",
                                         "--prefix", control_data_prefix, "--max-keys", "1", "--no-paginate")
            assert catalog_data["KeyCount"] == 0
        else:
            catalog_data = pilot.aws_call(aws, env, "list-object-versions", "--bucket", bucket,
                                          "--prefix", control_data_prefix, "--no-paginate")
        assert not catalog_data.get("IsTruncated")
        assert not catalog_data.get("Versions") and not catalog_data.get("DeleteMarkers")
    assert [row["httpStatus"] for row in pilot.records(root / "client.jsonl") if row["path"] == pilot.WAKE] == [200]
    return {"passed": True, "crashedPid": api.pid, "schedulerPid": scheduler.pid,
            "restartedPid": recovered["pid"], "leaseExpiresAt": lock["expiresAt"],
            "heldLeaseAfterCrash": held_after_crash, "mode": "hosted" if hosted else "minio",
            "placed": placed, "physicalTablePrefix": table_root, "runPrefix": catalog_prefix,
            "deferredWake": deferred, "recoveryWake": recovered, "idleWake": idle,
            "deltaLogVersions": original, "receipt": receipt, "rootRevocation": denial,
            "nativeProvisioned": native_provision, "finalPermits": after["permits"],
            "packagedWorker": worker is not None}


def check_revocation(root, origin, user, host, fixture, request, selected, log_versions, native_provision):
    before = selected("before-revocation-run")["worker_pull"]
    assert before["permits"] == [None]
    run = request(pilot.BASE + "/runs", user,
                  {"selection": ["proof/alpha"], "runKey": "native-delta-revoked"}, 201)

    def ready_grant():
        reply = request(pilot.CLAIM, host["sessions"]["worker"], {"requestId": "revoked"})
        assert reply["status"] in ("granted", "empty", "busy")
        return reply.get("grant")

    grant = pilot.eventually("dispatch to stage before root revocation", ready_grant, 20)
    task = grant["envelope"]
    token = task["taskToken"]
    path = pilot.PULL + "/api/v1/tasks/" + quote(task["taskId"], safe="")
    claim = {"workerId": "worker", "attempt": task["attempt"], "attemptId": task["attemptId"]}
    request(path + "/started", token, claim)
    data = (root / "attempt-a.parquet").read_bytes()
    staged = request(path + "/delta/stage", token, {**claim, "dataBase64": base64.b64encode(data).decode()})
    before = selected("before-revoked-commit")
    versions = log_versions("before-revoked-commit")
    revoke = (NATIVE_ROOTS if native_provision else UC_ROOTS) + fixture["managedRootId"]
    revoked, _ = pilot.request(origin, revoke, user, expected=200, log=root / "client.jsonl", method="DELETE")
    closed = selected("after-root-revocation")
    assert closed["revision_ulid"] != before["revision_ulid"]
    assert closed["worker_pull"]["native_delta_admission_closed"]
    assert closed["worker_pull"]["receipts"] == before["worker_pull"]["receipts"]
    request(path + "/delta/commit", token, {**claim, "stagedSha256": staged["sha256"]}, 409)
    after = selected("after-revoked-commit")
    assert closed == after and after["worker_pull"]["permits"] == [grant["generation"]]
    assert not after["worker_pull"]["receipts"]["revoked"].get("native_delta_intent")
    assert log_versions("after-revoked-commit") == versions
    stale_status = None
    if native_provision:
        assert revoked["lifecycle_state"] == "deleted" and revoked["root_id"] == fixture["managedRootId"]
        assert pilot.request(origin, revoke, user, log=root / "client.jsonl", method="DELETE")[0] == revoked
        pilot.request(origin, revoke, user, expected=409, log=root / "client.jsonl", method="PUT")
        request(pilot.BASE + "/runs/" + run["runId"] + "/cancel", user, {})
        completed = request(path + "/completed", token, {**claim, "outcome": "CANCELLED"})
        assert completed["acknowledged"] and completed["finalState"] == "CANCELLED"
        assert selected("after-revocation-cancel")["worker_pull"]["permits"] == [None]
        late, _ = pilot.request(origin, path + "/heartbeat", token, claim, expected=409,
                                log=root / "client.jsonl")
        assert late["error"] == "claim no longer owns its execution permit"
        stale_status = 409
    return {"httpStatus": 409, "generation": grant["generation"], "flowRevisionUnchanged": True,
            "closureRevision": closed["revision_ulid"], "deltaVersionsUnchanged": True,
            "staleClaimStatus": stale_status}


def main():
    assert not sys.flags.optimize
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("api", type=Path)
    parser.add_argument("seeder", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--api-sha256", required=True)
    parser.add_argument("--seeder-sha256", required=True)
    parser.add_argument("--placed", action="store_true")
    parser.add_argument("--native-provision", action="store_true",
                        help="create the Catalog managed root and table by Arco API with UC disabled")
    parser.add_argument("--worker", type=Path, help="exercise the packaged pull-once worker")
    parser.add_argument("--worker-sha256")
    parser.add_argument(
        "--hosted-run",
        help="operator-allocated ID in conformance/s3/flow-worker-pull-RUN. "
             "The operator records the never-used prefix and runs "
             "arco_flow_compactor provision-workspace PREFIX once for proof/wake. "
             "Quarantine uncertain scopes. The hosted runner only verifies current Flow markers.",
    )
    args = parser.parse_args()
    if args.hosted_run and args.native_provision and not args.worker:
        parser.error("hosted native provisioning requires the packaged worker")
    if args.native_provision:
        args.placed = True
    if bool(args.worker) != bool(args.worker_sha256) or (args.worker and not args.native_provision):
        parser.error("--worker and --worker-sha256 require --native-provision and must be supplied together")
    if args.worker:
        args.worker = args.worker.resolve(strict=True)
        assert pilot.sha256(args.worker) == args.worker_sha256
    api, seeder = args.api.resolve(strict=True), args.seeder.resolve(strict=True)
    assert pilot.sha256(api) == args.api_sha256 and pilot.sha256(seeder) == args.seeder_sha256
    root = args.output.resolve()
    root.mkdir(mode=0o700)
    aws = shutil.which("aws")
    assert aws
    if args.hosted_run:
        # The pilot helper adds the sibling Flow driver directory for direct invocation.
        from qualify_hosted_s3 import CLI_LIMIT, Inventory, evidence_root

        assert args.placed and re.fullmatch(r"[0-9]{8}t[0-9]{6}z-[a-f0-9]{8}", args.hosted_run)
        credentials = sys.stdin.buffer.read(65_537)
        assert len(credentials) <= 65_536
        env = pilot.session_environment(json.loads(credentials), datetime.now(timezone.utc))
        prefix = evidence_root(args.hosted_run)
        Inventory(aws, env, time.monotonic() + 3 * CLI_LIMIT).verify_provisioned(prefix, root)
        try:
            receipt = exercise(root, api, seeder, aws, env, pilot.BUCKET, True, prefix,
                               native_provision=args.native_provision, worker=args.worker)
            save_receipt(root, receipt, args)
        finally:
            for path in root.glob("*.log"):
                contents = path.read_text(errors="replace")
                sanitized = pilot.redact(contents, env)
                if sanitized != contents:
                    path.write_text(sanitized)
        return
    minio = shutil.which("minio")
    assert minio
    with pilot.serve_minio(root, minio) as env:
        bucket, versioning = pilot.versioned_bucket(aws, env)
        assert versioning["Status"] == "Enabled"
        if args.placed:
            pilot.aws_call(aws, env, "create-bucket", "--bucket", ANALYTICAL_BUCKET)
            pilot.aws_call(aws, env, "put-bucket-versioning", "--bucket", ANALYTICAL_BUCKET,
                           "--versioning-configuration", "Status=Enabled")
            assert pilot.aws_call(aws, env, "get-bucket-versioning", "--bucket", ANALYTICAL_BUCKET)["Status"] == "Enabled"
        receipt = exercise(root, api, seeder, aws, env, bucket, placed=args.placed,
                           native_provision=args.native_provision, worker=args.worker)
    save_receipt(root, {**receipt, "versioning": versioning}, args)


def save_receipt(root, receipt, args):
    pilot.save(root / "receipt.json", {**receipt,
               "apiSha256": args.api_sha256, "seederSha256": args.seeder_sha256,
               "workerSha256": args.worker_sha256,
               "schedulerSha256": pilot.sha256(Path(pilot.__file__)),
               "harnessSha256": pilot.sha256(Path(__file__))})


if __name__ == "__main__":
    main()
