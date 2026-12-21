"""Exercise keyed terminal replay across packaged API restarts on loopback S3."""

from contextlib import contextmanager
from hashlib import sha256
import json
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


def receipt(case, **details):
    print(json.dumps({"case": case, **details}, sort_keys=True), flush=True)


def assert_base_rewrite(before_path, before, after_path, after):
    before_id = before["base_snapshot"].get("snapshot_id")
    after_id = after["base_snapshot"].get("snapshot_id")
    assert after_path != before_path and after["previous_manifest_path"] == before_path
    assert after["revision_ulid"] != before["revision_ulid"]
    assert before["l0_count"] + 1 == before["l0_limits"]["max_count"]
    assert after["l0_count"] == 0 and after["l0_deltas"] == []
    assert after_id and after_id != before_id


def keyed_terminal_replay_survives_packaged_api_restart(binary, digest, actor, root, prefix,
                                                       rollback=None, direct_base=False):
    expiry_producer = {"kind": "rust-test-executable", "test": ACTOR}
    if direct_base:
        expected_actor_digest = os.environ["FIXTURE_ACTOR_SHA256"]
        actor_digest = pilot.sha256(actor)
        assert actor_digest == expected_actor_digest, (actor, expected_actor_digest, actor_digest)
        expiry_producer.update(sourceHead=os.environ["SOURCE_HEAD"], sha256=actor_digest)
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
    workspace = f"{prefix}/tenant={pilot.TENANT}/workspace={pilot.WORKSPACE}/"
    pointer = workspace + "state/orchestration/manifest.pointer.json"

    def read_selected(label, inventory, **details):
        def fetch(kind, key):
            [(version, etag)] = [(version, etag) for entry, obj, version, latest, etag in inventory
                                 if obj == key and latest and entry == "Versions"]
            path = root / f"{label}-{kind}.json"
            meta = s3("get-object", "--key", key, "--version-id", version, str(path))
            assert (meta["VersionId"], meta["ETag"]) == (version, etag)
            return pilot.read(path), {"version": version, "etag": etag, "sha256": pilot.sha256(path)}

        selected_pointer, pointer_id = fetch("pointer", pointer)
        path = selected_pointer["manifest_path"]
        assert re.fullmatch(r"state/orchestration/manifests/[0-9]{20}\.json", path)
        manifest, manifest_id = fetch("manifest", workspace + path)
        assert manifest["manifest_id"] == selected_pointer["manifest_id"]
        receipt(label, pointer=pointer_id, manifest=manifest_id, manifestPath=path,
                revision=manifest["revision_ulid"], schema=manifest["schema_version"],
                foldCapabilities=manifest.get("fold_capabilities", []), l0Count=manifest["l0_count"],
                l0Limit=manifest["l0_limits"]["max_count"],
                baseSnapshotId=manifest["base_snapshot"].get("snapshot_id"), **details)
        return path, manifest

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

    def keyed(body, expected, key=KEY):
        return pilot.request(origin, RUNS, user, body, expected, idempotency_key=key)[0]

    def fill_before_base_rewrite(phase, selected):
        count = selected["l0_count"]
        limit = selected["l0_limits"]["max_count"]
        assert 0 <= count < limit <= 10, (phase, count, limit)
        publications = {}
        for slot in range(count, limit - 1):
            new = keyed({"selection": ["proof/beta"]}, 201, key=f"{phase}-fill-{slot}")
            assert new["created"] is True and new["runId"] not in publications
            publications[new["runId"]] = new["planId"]
        return publications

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
        expiry_env = {"ARCO_TERMINAL_FIXTURE_RUN_ID": run_id}
        if direct_base:
            _, settled = read_selected("current-settled-before-fill", versions())
            current_fill = fill_before_base_rewrite("current", settled)
            pre_expiry_path, pre_expiry = read_selected("current-before-expiry", versions())
            expiry_env["ARCO_TERMINAL_FIXTURE_DIRECT_BASE"] = "1"
        fixture(**expiry_env)
        pilot.request(origin, run_path, user, expected=404)
        durable = versions()
        head = s3("head-object", "--key", pointer)
        assert ("Versions", pointer, head["VersionId"], True, head["ETag"]) in durable
        if rollback:
            expired_replay = keyed(intent, 200)
            assert expired_replay == expected
            assert versions() == durable, "current replay after expiry changed durable state"

    if rollback:
        before_path, before = read_selected("current-expiry", durable, producer=expiry_producer)
        if direct_base:
            assert_base_rewrite(pre_expiry_path, pre_expiry, before_path, before)
        authority = before["worker_pull"]
        identity = authority["accepted_runs"][run_id]
        assert (identity["plan_id"], identity["terminal"]) == (expected["planId"], 1)
        if direct_base:
            pre_identity = pre_expiry["worker_pull"]["accepted_runs"][run_id]
            assert "terminal" not in pre_identity and identity == {**pre_identity, "terminal": 1}
        assert authority["permits"] == [None, None]
        receipt("current-settled", pid=initial_pid, accept=created, replay=expired_replay,
                httpStatus=200, projectionStatus=404, selectedTerminal=identity["terminal"],
                attemptId=envelope["attemptId"], store=f"{endpoint}/{BUCKET}/{prefix}",
                binarySha256=digest, apiRole="settlement-and-replay",
                fillCount=len(current_fill) if direct_base else 0)

        old_binary, old_digest = rollback
        with api_process(root, old_binary, old_digest, origin, env, "rollback") as old_pid:
            assert old_pid != initial_pid
            pilot.request(origin, run_path, user, expected=404)
            assert versions() == durable, "old startup changed the fixture"
            fallback = keyed(intent, 200)
            assert fallback == {**expected, "state": "PENDING", "stateUnavailable": True}, fallback
            assert versions() == durable, "old exact replay changed durable state"
            receipt("old-exact-replay", pid=old_pid, binarySha256=old_digest, httpStatus=200,
                    projectionStatus=404, replay=fallback)
            conflict = keyed({**intent, "labels": {"changed": "intent"}}, 409)
            assert conflict["details"]["conflictType"] == "RUN_KEY_FINGERPRINT_MISMATCH"
            assert conflict["details"]["existingRunId"] == run_id
            assert versions() == durable, "old conflicting replay changed durable state"
            receipt("old-changed-intent", httpStatus=409, details=conflict["details"])

            parent_path, parent = before_path, before
            old_fill = {}
            if direct_base:
                old_fill = fill_before_base_rewrite("old", before)
                parent_path, parent = read_selected("old-before-rewrite", versions())
            fresh = keyed({"selection": ["proof/beta"]}, 201, key="rollback-independent-run")
            fresh_id = fresh["runId"]
            assert fresh["created"] is True and fresh_id not in authority["accepted_runs"]
            assert fresh_id not in old_fill
            assert fresh["planId"] != expected["planId"]
            visible, _ = pilot.request(origin, f"{RUNS}/{fresh_id}", user)
            assert (visible["runId"], visible["planId"]) == (fresh_id, fresh["planId"])
            pilot.request(origin, run_path, user, expected=404)
            receipt("old-independent-accept", httpStatus=201, accept=fresh, readbackStatus=200,
                    readbackRunId=visible["runId"], readbackPlanId=visible["planId"],
                    originalProjectionStatus=404, fillCount=len(old_fill))
            advanced = versions()
            assert any(kind == "Versions" and key == pointer and latest and version != head["VersionId"]
                       for kind, key, version, latest, _ in advanced), "old API did not advance the pointer"
            after_path, after = read_selected("old-publication", advanced, producer={
                "kind": "old-packaged-api", "pid": old_pid, "sha256": old_digest,
            })
            if direct_base:
                assert_base_rewrite(parent_path, parent, after_path, after)
                fixture(ARCO_TERMINAL_FIXTURE_RUN_ID=run_id,
                        ARCO_TERMINAL_FIXTURE_CHECK_REVISION=after["revision_ulid"])
                original_objects = {
                    workspace + "run_keys/" + sha256(KEY.encode()).hexdigest()[:40] + ".json",
                    workspace + f"accepted_plans/{expected['planId']}.json",
                }
                originals = [entry for entry in durable if entry[1] in original_objects]
                assert {key for kind, key, _, latest, _ in originals
                        if kind == "Versions" and latest} == original_objects
                assert [entry for entry in advanced if entry[1] in original_objects] == originals
            else:
                assert after_path != before_path and after["previous_manifest_path"] == before_path
                assert after["revision_ulid"] != before["revision_ulid"]
                assert after["l0_count"] == before["l0_count"] + 1
                assert after["base_snapshot"] == before["base_snapshot"]
            updated = after["worker_pull"]
            assert updated["config_id"] == authority["config_id"]
            assert updated["receipts"] == authority["receipts"]
            assert updated["permits"] == authority["permits"]
            assert updated["last_generation"] == authority["last_generation"]
            admissions = {**old_fill, fresh_id: fresh["planId"]}
            assert set(updated["accepted_runs"]) == set(authority["accepted_runs"]) | admissions.keys()
            for new_id, plan_id in admissions.items():
                assert updated["accepted_runs"][new_id]["plan_id"] == plan_id
            events = [(event["data"]["type"], event["data"]["run_id"])
                      for event in updated["events"]]
            assert events == [("run_triggered", fresh_id), ("plan_created", fresh_id)]
            preserved = updated["accepted_runs"].get(run_id)

        with api_process(root, binary, digest, origin, env, "restored") as restored_pid:
            assert restored_pid not in (initial_pid, old_pid)
            pilot.request(origin, run_path, user, expected=404)
            assert versions() == advanced, "current restart changed old selected state"
            restored = keyed(intent, 200)
            assert versions() == advanced, "restored exact replay changed durable state"
            assert preserved == identity and restored == expected, (
                f"old writer changed original terminal identity or replay: expected {expected}, "
                f"got {restored}; selected identity before={identity}, after={preserved}"
            )
            base_checks = ({"originalDispatchAbsent": True, "originalAcceptanceVersionsUnchanged": True}
                           if direct_base else {})
            receipt("old-authority", selectedTerminal=preserved["terminal"],
                    originalIdentityPreserved=True, originalClaimsUnchanged=True,
                    selectedEvents=events, directBaseRewrite=direct_base, **base_checks)
            receipt("current-restored", pid=restored_pid, binarySha256=digest,
                    httpStatus=200, replay=restored, projectionStatus=404,
                    durableInventoryUnchanged=True)
        return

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
    binary_arg, digest, actor_arg, root_arg, prefix, *rollback_args = sys.argv[1:]
    direct_base = rollback_args[-1:] == ["--direct-base"]
    scenario = "rollback" if rollback_args else "restart"
    if direct_base:
        rollback_args.pop()
        assert len(rollback_args) == 2
        scenario = "rollback-base"
    assert re.fullmatch(rf"conformance/s3/terminal-{scenario}-[0-9]+-[0-9]+", prefix)
    binary = Path(binary_arg).resolve(strict=True)
    assert pilot.sha256(binary) == digest
    rollback = None
    if rollback_args:
        old_arg, old_digest = rollback_args
        old_binary = Path(old_arg).resolve(strict=True)
        assert old_binary != binary and old_digest != digest
        assert pilot.sha256(old_binary) == old_digest
        rollback = old_binary, old_digest
    keyed_terminal_replay_survives_packaged_api_restart(
        binary, digest, Path(actor_arg).resolve(strict=True), Path(root_arg).resolve(strict=True), prefix,
        rollback, direct_base,
    )
