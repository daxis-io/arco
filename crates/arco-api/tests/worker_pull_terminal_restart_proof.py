"""Exercise keyed terminal replay across two packaged API processes on loopback S3."""

from contextlib import contextmanager
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess
import sys
from urllib.parse import quote

sys.dont_write_bytecode = True
import worker_pull_pilot_proof as pilot


KEY = "keyed-terminal-replay"
RUNS = pilot.BASE + "/runs"
ACTOR = "worker_pull_pilot_tests::selected_terminal::packaged_terminal_fixture_actor"
BUCKET = "arco-conformance"


@contextmanager
def api_process(root, binary, digest, origin, env, phase):
    with (root / f"api-{phase}.log").open("xb") as log:
        process = subprocess.Popen([str(binary)], env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            pilot.ready(origin, process)
            executable = Path(f"/proc/{process.pid}/exe")
            assert executable.resolve(strict=True) == binary
            assert pilot.sha256(executable) == digest
            yield process.pid
            assert process.poll() is None, f"API {phase} exited unexpectedly"
        finally:
            pilot.stop(process)
            assert process.poll() is not None


def keyed_terminal_replay_survives_packaged_api_restart(binary, digest, actor, root, prefix):
    endpoint = os.environ["AWS_ENDPOINT"]
    assert endpoint == "http://127.0.0.1:9000"
    aws = shutil.which("aws")
    assert aws
    aws_config = root / "aws-config"
    aws_config.write_text("[default]\ns3 =\n    addressing_style = path\n")
    storage_env = {
        "PATH": os.defpath, "AWS_ENDPOINT": endpoint, "AWS_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": os.environ["AWS_ACCESS_KEY_ID"],
        "AWS_SECRET_ACCESS_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
        "AWS_ALLOW_HTTP": "true", "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_CONFIG_FILE": str(aws_config), "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
    }

    def s3(action, *args):
        return pilot.s3_call(aws, storage_env, BUCKET, False, action, *args)

    lock_key = prefix + "/locks/orchestration.compaction.lock.json"

    def versions():
        data = s3("list-object-versions", "--no-paginate", "--prefix", prefix + "/")
        assert not data.get("IsTruncated")
        entries = []
        for kind in ("Versions", "DeleteMarkers"):
            for entry in data.get(kind, []):
                assert entry["Key"].startswith(prefix + "/")
                assert entry["VersionId"] not in ("", "null")
                if entry["Key"] != lock_key:
                    entries.append((kind, entry["Key"], entry["VersionId"],
                                    entry["IsLatest"], entry.get("ETag")))
        return sorted(entries)

    assert s3("get-bucket-versioning")["Status"] == "Enabled"
    assert versions() == [], "fixture prefix already in use"
    with socket.socket() as http, socket.socket() as grpc:
        http.bind(("127.0.0.1", 0))
        grpc.bind(("127.0.0.1", 0))
        http_port, grpc_port = http.getsockname()[1], grpc.getsockname()[1]
    origin = f"http://127.0.0.1:{http_port}"
    secret = secrets.token_hex(32)
    host = {
        "permits": 2, "callbackBaseUrl": origin + pilot.PULL,
        "claimKey": list(secrets.token_bytes(32)), "controlToken": secrets.token_hex(28),
        "sessions": {"left": secrets.token_hex(28)},
    }
    config = root / "pilot.json"
    pilot.save(config, {
        "tenant": pilot.TENANT, "workspace": pilot.WORKSPACE,
        "storagePrefix": prefix, "host": host,
    })
    config.chmod(0o600)
    env = {
        **storage_env, "ARCO_FLOW_WORKER_PULL_PILOT_PATH": str(config),
        "ARCO_BIND_IP": "127.0.0.1", "ARCO_ENVIRONMENT": "staging",
        "ARCO_API_PUBLIC": "false", "ARCO_DEBUG": "false", "ARCO_STORAGE_BUCKET": f"s3://{BUCKET}",
        "ARCO_HTTP_PORT": str(http_port), "ARCO_GRPC_PORT": str(grpc_port),
        "ARCO_JWT_SECRET": secret, "ARCO_JWT_ISSUER": "api-pilot", "ARCO_JWT_AUDIENCE": "arco-api",
        "ARCO_TASK_TOKEN_SECRET": secrets.token_hex(32), "ARCO_TASK_TOKEN_ISSUER": "api-pilot",
        "ARCO_TASK_TOKEN_AUDIENCE": "arco-worker", "ARCO_ORCH_TERMINAL_RUN_RETENTION_DAYS": "1",
    }

    def fixture(**extra):
        result = subprocess.run(
            [str(actor), "--ignored", "--exact", ACTOR], env={**env, **extra},
            capture_output=True, text=True, check=False, timeout=30,
        )
        assert result.returncode == 0 and "1 passed" in result.stdout, result.stdout + result.stderr

    user = pilot.jwt(secret)
    intent = {"selection": ["proof/alpha"]}

    def keyed(body, expected):
        return pilot.request(origin, RUNS, user, body, expected, idempotency_key=KEY)[0]

    fixture()
    with api_process(root, binary, digest, origin, env, "initial") as initial_pid:
        pilot.request(origin, pilot.BASE + "/manifests", user, pilot.manifest(), 201)
        created = keyed(intent, 201)
        assert created["created"] is True and created["createdAt"]
        run_id = created["runId"]
        run_path = f"{RUNS}/{run_id}"
        wake, _ = pilot.request(origin, pilot.WAKE, host["controlToken"], {})
        assert wake["advanced"] == 1
        claim, _ = pilot.request(origin, pilot.CLAIM, host["sessions"]["left"],
                                 {"requestId": "before-expiry"})
        assert claim["status"] == "granted"
        envelope = claim["grant"]["envelope"]
        assert envelope["runId"] == run_id
        callback = pilot.PULL + "/api/v1/tasks/" + quote(envelope["taskId"], safe="")
        worker = {"attempt": envelope["attempt"], "attemptId": envelope["attemptId"], "workerId": "left"}
        pilot.request(origin, callback + "/started", envelope["taskToken"], worker)
        completed, _ = pilot.request(origin, callback + "/completed", envelope["taskToken"],
                                     {**worker, "outcome": "SUCCEEDED"})
        assert completed["finalState"] == "SUCCEEDED"
        terminal, _ = pilot.request(origin, run_path, user)
        assert terminal["state"] == "SUCCEEDED" and len(terminal["tasks"]) == 1
        expected = {**created, "created": False, "state": "SUCCEEDED"}
        assert "stateUnavailable" not in expected
        assert keyed(intent, 200) == expected

        assert s3("head-object", "--key", lock_key)["VersionId"] not in ("", "null")
        fixture(ARCO_TERMINAL_FIXTURE_RUN_ID=run_id)
        pilot.request(origin, run_path, user, expected=404)
        durable = versions()
        pointer = (prefix + f"/tenant={pilot.TENANT}/workspace={pilot.WORKSPACE}/"
                   "state/orchestration/manifest.pointer.json")
        head = s3("head-object", "--key", pointer)
        assert ("Versions", pointer, head["VersionId"], True, head["ETag"]) in durable

    with api_process(root, binary, digest, origin, env, "replacement") as replacement_pid:
        assert replacement_pid != initial_pid
        pilot.request(origin, run_path, user, expected=404)
        assert versions() == durable, "replacement startup changed the fixture"
        assert keyed(intent, 200) == expected
        assert versions() == durable, "exact replay changed durable state"
        conflict = keyed({**intent, "labels": {"changed": "intent"}}, 409)
        assert conflict["details"]["conflictType"] == "RUN_KEY_FINGERPRINT_MISMATCH"
        assert conflict["details"]["existingRunId"] == run_id
        assert versions() == durable, "conflicting replay changed durable state"

    print(f"keyed_terminal_replay_survives_packaged_api_restart passed "
          f"(pids={initial_pid},{replacement_pid}, binary_sha256={digest}, "
          f"store={endpoint}/{BUCKET}/{prefix}, pointer_version={head['VersionId']})", flush=True)


if __name__ == "__main__":
    assert not sys.flags.optimize
    binary_arg, digest, actor_arg, root_arg, prefix = sys.argv[1:]
    assert re.fullmatch(r"conformance/s3/terminal-restart-[0-9]+-[0-9]+", prefix)
    binary = Path(binary_arg).resolve(strict=True)
    assert pilot.sha256(binary) == digest
    keyed_terminal_replay_survives_packaged_api_restart(
        binary, digest, Path(actor_arg).resolve(strict=True), Path(root_arg).resolve(strict=True), prefix,
    )
