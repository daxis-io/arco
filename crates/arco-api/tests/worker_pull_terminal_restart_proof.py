"""Exercise keyed replay and accepted wakes across packaged API restarts on versioned S3.

This entry point runs on loopback S3. worker_pull_accepted_wake_s3_proof.py runs the accepted
wake delivery case with separate runner and observer sessions on the hosted fixture bucket.
"""

import base64
from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess
import sys
import threading
import time
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request

sys.dont_write_bytecode = True
import worker_pull_pilot_proof as pilot


KEY = "keyed-terminal-replay"
RUNS = pilot.BASE + "/runs"
ACTOR = "worker_pull_pilot_tests::selected_terminal::packaged_terminal_fixture_actor"
BUCKET = "arco-conformance"
WAKE_KEY = "keyed-accepted-wake"
WAKE_CAPABILITY = "worker_pull.immediate_wake.v1"
WAKES = pilot.PULL + "/wakes"
DELIVER = WAKES + "/deliver"
ACTIVATE = WAKES + "/activate"
ACKNOWLEDGEMENT_CAPABILITY = "worker_pull.wake_acknowledgement.v1"
DRIVER = (Path(__file__).resolve().parents[2]
          / "arco-flow/examples/operator_owned_worker_pull/deliver_accepted_wakes.py")


def child_environment(pid):
    """Return the environment a live child was started with."""
    limit = time.monotonic() + 5
    while time.monotonic() < limit:
        if raw := Path(f"/proc/{pid}/environ").read_bytes():
            return dict(entry.split("=", 1) for entry in raw.decode().rstrip("\0").split("\0"))
        time.sleep(0.01)
    raise AssertionError(f"process {pid} has no readable environment")


@contextmanager
def api_process(root, binary, digest, origin, env, phase, hosted=None):
    with (root / f"api-{phase}.log").open("xb") as log:
        process = subprocess.Popen([str(binary)], env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            pilot.ready(origin, process)
            executable = Path(f"/proc/{process.pid}/exe")
            assert executable.resolve(strict=True) == binary
            assert pilot.sha256(executable) == digest
            if hosted:
                observed = child_environment(process.pid)
                assert observed == env, "the API started with another environment"
                assert not hosted.observer_secrets & set(observed.values())
            yield process.pid
            assert process.poll() is None, f"API {phase} exited unexpectedly"
        finally:
            pilot.stop(process)
            assert process.poll() is not None


@contextmanager
def drop_first_delivery_reply(origin, on_drop):
    """Fault injection: forward every request, but close the connection instead of returning
    the first 200 from the delivery route. The API has already sent that complete reply."""
    exchanges = []

    class Relay(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def relay(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0))) or None
            headers = {name: self.headers[name] for name in ("Authorization", "Content-Type")}
            query = Request(origin + self.path, data=body, headers=headers, method=self.command)
            try:
                with pilot.OPENER.open(query, timeout=15) as response:
                    status, reply = response.status, response.read()
            except HTTPError as error:
                status, reply = error.code, error.read()
            dropped = (self.path == DELIVER and status == 200
                       and not any(entry["dropped"] for entry in exchanges))
            exchanges.append({"method": self.command, "path": self.path, "httpStatus": status,
                              "request": body, "reply": reply, "dropped": dropped})
            if dropped:
                on_drop()
                return
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        do_GET = do_POST = relay

    server = ThreadingHTTPServer(("127.0.0.1", 0), Relay)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", exchanges
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def receipt(case, **details):
    print(json.dumps({"case": case, **details}, sort_keys=True), flush=True)


def decode_pointer(raw):
    """Return the exact logical pointer bytes and the claim that wraps them, if any."""
    value = json.loads(raw)
    if "claim" not in value:
        return raw, None
    assert set(value) == {"envelope_version", "logical_pointer_base64", "claim"}
    assert value["envelope_version"] == 1
    assert set(value["claim"]) == {"lease_sequence", "acquisition_id"}
    return base64.b64decode(value["logical_pointer_base64"], validate=True), value["claim"]


def added_versions(before, after):
    """Return new version IDs by key, after proving that no earlier version was removed."""
    def identities(inventory):
        return {(kind, key, version, etag) for kind, key, version, _, etag in inventory}

    old, new = identities(before), identities(after)
    assert old <= new, f"object versions disappeared: {sorted(old - new)}"
    added = {}
    for kind, key, version, _ in new - old:
        assert kind == "Versions", f"unexpected delete marker on {key}"
        added.setdefault(key, set()).add(version)
    return added


def assert_frozen_acceptance(frozen, selected, event_ids, run_id, plan_id, digest):
    """Bind the archived events to the expected run and to their selected publication."""
    assert len(frozen) == len(selected) == 2
    for events in (frozen, selected):
        assert [event["event_id"] for event in events] == event_ids
        assert [event["data"]["type"] for event in events] == ["run_triggered", "plan_created"]
        for event in events:
            assert (event["data"]["run_id"], event["data"]["plan_id"]) == (run_id, plan_id), event["data"]
    # Publication adds only the digest label and the wake capability to the frozen events.
    published = json.loads(json.dumps(frozen))
    published[0]["data"].setdefault("labels", {})["arco.accepted_plan_sha256"] = digest
    for event in published:
        event["fold_capabilities"] = sorted({*event.get("fold_capabilities", []), WAKE_CAPABILITY})
    assert published == selected, "selected events differ from the frozen acceptance"


def assert_base_rewrite(before_path, before, after_path, after):
    before_id = before["base_snapshot"].get("snapshot_id")
    after_id = after["base_snapshot"].get("snapshot_id")
    assert after_path != before_path and after["previous_manifest_path"] == before_path
    assert after["revision_ulid"] != before["revision_ulid"]
    assert before["l0_count"] + 1 == before["l0_limits"]["max_count"]
    assert after["l0_count"] == 0 and after["l0_deltas"] == []
    assert after_id and after_id != before_id


def keyed_terminal_replay_survives_packaged_api_restart(binary, digest, actor, root, prefix,
                                                       rollback=None, direct_base=False,
                                                       accepted_wake=False, deliver_wake=False,
                                                       hosted=None):
    expiry_producer = {"kind": "rust-test-executable", "test": ACTOR}
    if hosted:
        assert deliver_wake and actor is None
        expiry_producer = hosted.provisioner
    elif direct_base or accepted_wake:
        expected_actor_digest = os.environ["FIXTURE_ACTOR_SHA256"]
        actor_digest = pilot.sha256(actor)
        assert actor_digest == expected_actor_digest, (actor, expected_actor_digest, actor_digest)
        expiry_producer.update(sourceHead=os.environ["SOURCE_HEAD"], sha256=actor_digest)
    aws = shutil.which("aws")
    assert aws
    if hosted:
        # The API gets the runner session. Every harness read uses the observer session.
        bucket, location = hosted.bucket, f"s3://{hosted.bucket}"
        storage_env, observer_env = hosted.runner_env, hosted.observer_env
    else:
        endpoint = os.environ["AWS_ENDPOINT"]
        assert endpoint == "http://127.0.0.1:9000"
        bucket, location = BUCKET, f"{endpoint}/{BUCKET}"
        aws_config = root / "aws-config"
        aws_config.write_text("[default]\ns3 =\n    addressing_style = path\n")
        storage_env = observer_env = {
            "PATH": os.defpath, "AWS_ENDPOINT": endpoint, "AWS_REGION": "us-east-1",
            "AWS_ACCESS_KEY_ID": os.environ["AWS_ACCESS_KEY_ID"],
            "AWS_SECRET_ACCESS_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
            "AWS_ALLOW_HTTP": "true", "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_CONFIG_FILE": str(aws_config), "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        }

    def s3(action, *args):
        return pilot.s3_call(aws, observer_env, bucket, bool(hosted), action, *args)

    lock_key = prefix + "/locks/orchestration.compaction.lock.json"
    workspace = f"{prefix}/tenant={pilot.TENANT}/workspace={pilot.WORKSPACE}/"
    pointer = workspace + "state/orchestration/manifest.pointer.json"

    def fetch_version(label, inventory, kind, key, wanted=None):
        [(version, etag)] = [(version, etag) for entry, obj, version, latest, etag in inventory
                             if obj == key and entry == "Versions"
                             and (latest if wanted is None else version == wanted)]
        path = root / f"{label}-{kind}.json"
        meta = s3("get-object", "--key", key, "--version-id", version, str(path))
        assert (meta["VersionId"], meta["ETag"]) == (version, etag)
        return path, {"version": version, "etag": etag, "sha256": pilot.sha256(path)}

    def read_selected(label, inventory, **details):
        def fetch(kind, key):
            path, identity = fetch_version(label, inventory, kind, key)
            return pilot.read(path), identity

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

    def versions(include_lock=False):
        data = s3("list-object-versions", "--no-paginate", "--prefix", prefix + "/")
        assert not data.get("IsTruncated")
        entries = []
        for kind in ("Versions", "DeleteMarkers"):
            for entry in data.get(kind, []):
                assert entry["Key"].startswith(prefix + "/")
                assert entry["VersionId"] not in ("", "null")
                if include_lock or entry["Key"] != lock_key:
                    entries.append((kind, entry["Key"], entry["VersionId"],
                                    entry["IsLatest"], entry.get("ETag")))
        return sorted(entries)

    assert s3("get-bucket-versioning")["Status"] == "Enabled"
    if hosted:
        hosted.assert_only_provisioned(versions(include_lock=True), workspace)
    else:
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
        **({"durableWakeDraft": True} if accepted_wake else {}),
    })
    config.chmod(0o600)
    env = {
        **storage_env, "ARCO_FLOW_WORKER_PULL_PILOT_PATH": str(config),
        "ARCO_BIND_IP": "127.0.0.1", "ARCO_ENVIRONMENT": "staging",
        "ARCO_API_PUBLIC": "false", "ARCO_DEBUG": "false", "ARCO_STORAGE_BUCKET": f"s3://{bucket}",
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

    def accepted_wake_restart():
        store = f"{location}/{prefix}"
        trace = []

        def call(pid, path, token, body=None, expected=200, **options):
            result, entry = pilot.request(origin, path, token, body, expected, **options)
            trace.append({"pid": pid, "method": "GET" if body is None else "POST", **entry})
            return result

        def selected(label, inventory):
            path, pointer_id = fetch_version(label, inventory, "pointer", pointer)
            logical, claim = decode_pointer(path.read_bytes())
            chosen = json.loads(logical)
            assert re.fullmatch(r"state/orchestration/manifests/[0-9]{20}\.json", chosen["manifest_path"])
            path, manifest_id = fetch_version(label, inventory, "manifest",
                                              workspace + chosen["manifest_path"])
            manifest = pilot.read(path)
            assert manifest["manifest_id"] == chosen["manifest_id"]
            assert manifest["epoch"] == chosen["epoch"]
            details = {
                "pointer": pointer_id, "manifest": manifest_id, "manifestPath": chosen["manifest_path"],
                "logicalPointerSha256": sha256(logical).hexdigest(), "claim": claim,
                "revision": manifest["revision_ulid"], "epoch": manifest["epoch"],
            }
            return logical, claim, chosen, manifest, details

        def assert_transaction(label, before, after, prior_logical, claim, publishes):
            """Account for each version one claimed transaction adds; return other new keys."""
            added = added_versions(before, after)
            # Acquisition and release each write one lock record under the pointer's claim.
            locks = [pilot.read(fetch_version(f"{label}-{index}", after, "lock", lock_key, version)[0])
                     for index, version in enumerate(sorted(added.pop(lock_key)))]
            assert len(locks) == 2, locks
            for lock in locks:
                assert lock["sequenceNumber"] == claim["lease_sequence"]
                assert lock["acquisitionId"] == claim["acquisition_id"]
            released = pilot.read(fetch_version(f"{label}-released", after, "lock", lock_key)[0])
            assert released in locks
            assert datetime.fromisoformat(released["expiresAt"]) < datetime.now(timezone.utc)
            [current] = [version for kind, key, version, latest, _ in after
                         if key == pointer and latest and kind == "Versions"]
            envelopes = added.pop(pointer)
            assert current in envelopes and len(envelopes) == (2 if publishes else 1), envelopes
            # A claim wraps the prior logical bytes. A publication then replaces that envelope.
            [claimed] = envelopes - {current} if publishes else envelopes
            path, _ = fetch_version(f"{label}-claimed", after, "pointer", pointer, claimed)
            assert decode_pointer(path.read_bytes()) == (prior_logical, claim)
            earlier = {key for _, key, *_ in before}
            assert not earlier & added.keys(), f"{label} rewrote {earlier & added.keys()}"
            assert all(len(ids) == 1 for ids in added.values()), added
            unchanged = {pointer, lock_key} | added.keys()
            assert ([entry for entry in after if entry[1] not in unchanged]
                    == [entry for entry in before if entry[1] not in unchanged])
            return sorted(added)

        with api_process(root, binary, digest, origin, env, "accepted", hosted) as initial_pid:
            call(initial_pid, pilot.BASE + "/manifests", user, pilot.manifest(), 201)
            deployed = versions(include_lock=True)
            path, _ = fetch_version("deployed", deployed, "pointer", pointer)
            bootstrap, unclaimed = decode_pointer(path.read_bytes())
            assert json.loads(bootstrap) == {"bootstrap": "pending-v1"} and unclaimed is None
            created = call(initial_pid, RUNS, user, intent, 201, idempotency_key=WAKE_KEY)
            assert set(created) == {"runId", "planId", "state", "created", "createdAt"}
            assert created["created"] is True and created["state"] == "PENDING"
            run_id, plan_id = created["runId"], created["planId"]

            barrier = versions(include_lock=True)
            logical, claim, chosen, accepted, details = selected("accepted", barrier)
            assert claim["lease_sequence"] == chosen["epoch"]
            staged = assert_transaction("acceptance", deployed, barrier, bootstrap, claim, True)
            reservation_key = workspace + "run_keys/" + sha256(WAKE_KEY.encode()).hexdigest()[:40] + ".json"
            plan_key = workspace + f"accepted_plans/{plan_id}.json"
            assert {reservation_key, plan_key, workspace + chosen["manifest_path"]} <= set(staged)
            path, _ = fetch_version("accepted", barrier, "reservation", reservation_key)
            reservation = pilot.read(path)
            assert reservation["runKey"] == WAKE_KEY
            assert (reservation["runId"], reservation["planId"]) == (run_id, plan_id)
            assert reservation["createdAt"] == created["createdAt"]
            path, frozen = fetch_version("accepted", barrier, "plan", plan_key)
            plan_digest = frozen["sha256"]
            assert reservation["acceptedPlanSha256"] == plan_digest
            event_ids = [reservation["eventId"], reservation["planEventId"]]
            frozen_events = pilot.read(path)["events"]

            authority = accepted["worker_pull"]
            assert set(authority["accepted_runs"]) == {run_id}
            identity = authority["accepted_runs"][run_id]
            assert (identity["plan_id"], identity["sha256"]) == (plan_id, plan_digest)
            assert identity["key"] == f"run:{WAKE_KEY}" and "terminal" not in identity
            assert identity["wake_marked"] is True
            wake = identity["wake"]
            assert re.fullmatch(r"[0-9a-f]{64}", wake["binding_mac"])
            assert wake == {
                "generation": 1, "delivery_id": f"wake:{run_id}:1", "pending": True,
                "acceptance_event_id": event_ids[0], "acceptance_revision": accepted["revision_ulid"],
                "binding_mac": wake["binding_mac"],
            }
            assert WAKE_CAPABILITY in accepted["fold_capabilities"]
            events = authority["events"]
            assert_frozen_acceptance(frozen_events, events, event_ids, run_id, plan_id, plan_digest)
            assert events[0]["data"]["run_key"] == WAKE_KEY
            assert authority["permits"] == [None, None] and authority["receipts"] == {}
            assert authority["last_generation"] == 0
            receipt("accepted-wake-barrier", pid=initial_pid, binarySha256=digest, httpStatus=201,
                    accept=created, planSha256=plan_digest, eventIds=event_ids, wake=wake,
                    frozenEvents=[{key: event["data"][key] for key in ("type", "run_id", "plan_id")}
                                  for event in frozen_events], provisioner=expiry_producer,
                    stagedKeys=staged, inventoryEntries=len(barrier), store=store, **details)
            if deliver_wake:
                expected_wake = {
                    "tenant": pilot.TENANT, "workspace": pilot.WORKSPACE, "runId": run_id,
                    "planId": plan_id, "deliveryId": wake["delivery_id"], "generation": 1,
                    "acceptanceRevision": accepted["revision_ulid"],
                }
                # The draft alone lists the wake but may neither activate nor deliver.
                assert call(initial_pid, WAKES, host["controlToken"]) == [expected_wake]
                for path, body in ((ACTIVATE, {}), (DELIVER, expected_wake)):
                    refused = call(initial_pid, path, host["controlToken"], body, 409)
                    assert refused == {"error": "wake delivery is not ready on this host"}

        assert not Path(f"/proc/{initial_pid}").exists(), "accepted API was not reaped"
        assert versions(include_lock=True) == barrier, "shutdown changed the accepted authority"
        receipt("accepted-api-reaped", pid=initial_pid, at=pilot.utc(), requests=len(trace))

        if deliver_wake:
            # The operator opts the existing draft workspace in for the replacement process.
            config.write_text(json.dumps({**pilot.read(config), "durableWakeDeliveryReady": True}))
        with api_process(root, binary, digest, origin, env, "accepted-replacement", hosted) as replacement_pid:
            assert replacement_pid != initial_pid
            assert versions(include_lock=True) == barrier, "replacement startup changed the fixture"
            receipt("replacement-started", pid=replacement_pid, binarySha256=digest,
                    at=pilot.utc(), inventoryUnchanged=True)

            run_path = f"{RUNS}/{run_id}"
            run = call(replacement_pid, run_path, user)
            assert (run["runId"], run["planId"], run["state"]) == (run_id, plan_id, "RUNNING")
            # The projection stores the acceptance time in milliseconds.
            accepted_at = datetime.fromisoformat(created["createdAt"])
            assert datetime.fromisoformat(run["createdAt"]) == accepted_at.replace(
                microsecond=accepted_at.microsecond // 1000 * 1000)
            assert run["labels"]["arco.accepted_plan_sha256"] == plan_digest
            [task] = run["tasks"]
            assert (task["state"], task["attempt"]) == ("QUEUED", 0) and "startedAt" not in task
            assert versions(include_lock=True) == barrier, "run read changed durable state"
            receipt("replacement-read", pid=replacement_pid, httpStatus=200, run=run,
                    inventoryUnchanged=True)

            if deliver_wake:
                def drive(endpoint):
                    """Run the operator driver in its own process with only its bearer."""
                    driver_env = {"PATH": os.defpath, "ARCO_PULL_BEARER": host["controlToken"]}
                    process = subprocess.Popen(
                        [sys.executable, "-B", str(DRIVER), "--endpoint", endpoint,
                         "--retry-delay-seconds", "0.5"],
                        env=driver_env,
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                    try:
                        if hosted:
                            assert child_environment(process.pid) == driver_env
                        output, errors = process.communicate(timeout=60)
                    finally:
                        process.kill()
                        process.wait()
                    assert process.returncode == 0, output + errors
                    return process.pid, [json.loads(line) for line in output.splitlines()]

                refused = call(replacement_pid, DELIVER, host["controlToken"], expected_wake, 409)
                assert refused == {"error": "wake acknowledgement capability is not active"}
                assert versions(include_lock=True) == barrier, "a refused delivery changed durable state"
                activation = call(replacement_pid, ACTIVATE, host["controlToken"], {})
                activated = versions(include_lock=True)
                active_logical, active_claim, active_chosen, active, details = selected(
                    "activated", activated)
                assert active_claim["lease_sequence"] == claim["lease_sequence"] + 1
                published = assert_transaction("activation", barrier, activated, logical, active_claim, True)
                assert published == [workspace + active_chosen["manifest_path"]], published
                assert activation == {"capability": ACKNOWLEDGEMENT_CAPABILITY,
                                      "observedRevision": active["revision_ulid"]}
                assert set(active["fold_capabilities"]) == {
                    *accepted["fold_capabilities"], ACKNOWLEDGEMENT_CAPABILITY}
                assert ACKNOWLEDGEMENT_CAPABILITY not in accepted["fold_capabilities"]
                assert active["worker_pull"]["accepted_runs"] == {run_id: identity}
                assert active["worker_pull"]["events"] == []
                receipt("wake-delivery-activated", apiPid=replacement_pid, activation=activation,
                        gatedDeliveryRefused=True, inactiveDeliveryRefused=True,
                        acceptedIdentityUnchanged=True, publishedKeys=published, **details)

                # Captured after the API's complete 200 and before the driver can retry.
                cuts = []
                with drop_first_delivery_reply(
                        origin, lambda: cuts.append(versions(include_lock=True))) as (relay, exchanges):
                    driver_pid, log = drive(relay)
                assert driver_pid not in (initial_pid, replacement_pid)
                assert [(entry["method"], entry["path"], entry["httpStatus"], entry["dropped"])
                        for entry in exchanges] == [
                    ("GET", WAKES, 200, False), ("POST", DELIVER, 200, True),
                    ("POST", DELIVER, 200, False),
                ], exchanges
                discovery, first, retry = exchanges
                assert json.loads(discovery["reply"]) == [expected_wake]
                assert first["request"] == retry["request"]
                assert json.loads(first["request"]) == expected_wake
                assert first["reply"] == retry["reply"], "the retry returned another outcome"
                outcome = json.loads(retry["reply"])
                assert [(entry["event"], entry.get("httpStatus")) for entry in log] == [
                    ("try", 200), ("discovered", None), ("try", None), ("try", 200),
                    ("acknowledged", None),
                ], log
                assert log[1]["wakes"] == [expected_wake] and log[-1]["result"] == outcome

                [delivered] = cuts
                next_logical, next_claim, next_chosen, successor, details = selected(
                    "delivered", delivered)
                assert (next_claim["lease_sequence"] == next_chosen["epoch"]
                        == active_claim["lease_sequence"] + 1)
                published = assert_transaction(
                    "delivery", activated, delivered, active_logical, next_claim, True)
                assert workspace + next_chosen["manifest_path"] in published
                assert successor["previous_manifest_path"] == active_chosen["manifest_path"]
                assert next_chosen["parent_pointer_hash"] == (
                    "sha256:" + sha256(active_logical).hexdigest())
                assert successor["fold_capabilities"] == active["fold_capabilities"]
                updated = successor["worker_pull"]
                # The one successor revision holds the only dispatch and the acknowledgement.
                [event] = updated["events"]
                dispatch = event["data"]
                assert (dispatch["type"], dispatch["run_id"], dispatch["task_key"], dispatch["attempt"]) == (
                    "dispatch_requested", run_id, task["taskKey"], 1)
                acknowledgement = {
                    "generation": wake["generation"], "acceptance_revision": wake["acceptance_revision"],
                    "dispatched": [dispatch["dispatch_id"]],
                    "acknowledged_at": outcome["acknowledgedAt"],
                }
                assert updated["accepted_runs"] == {run_id: {
                    **identity, "wake": {**wake, "pending": False, "acknowledgement": acknowledgement}}}
                assert outcome == {"wake": expected_wake, "dispatched": [dispatch["dispatch_id"]],
                                   "acknowledgedAt": acknowledgement["acknowledged_at"]}
                assert updated["config_id"] == authority["config_id"]
                assert updated["permits"] == [None, None] and updated["receipts"] == {}
                assert updated["last_generation"] == 0
                receipt("wake-delivery-selected", apiPid=replacement_pid, driverPid=driver_pid,
                        firstReplyDropped=True, dispatch=dispatch,
                        wake=updated["accepted_runs"][run_id]["wake"], publishedKeys=published, **details)

                def assert_unchanged(label, before, prior_claim):
                    """One claimed transaction ran, and it published nothing."""
                    after = versions(include_lock=True)
                    after_logical, after_claim, _, manifest, details = selected(label, after)
                    assert after_logical == next_logical and manifest == successor
                    assert after_claim["lease_sequence"] == prior_claim["lease_sequence"] + 1
                    assert assert_transaction(label, before, after, next_logical, after_claim, False) == []
                    return after, after_claim, details

                after, last_claim, details = assert_unchanged("redelivered", delivered, next_claim)
                receipt("wake-redelivery-replayed", driverPid=driver_pid, deliveryId=wake["delivery_id"],
                        reply=outcome, identicalReplyBytes=True, logicalPointerUnchanged=True,
                        manifestUnchanged=True, otherVersionsUnchanged=True, **details)

                stale = {
                    "stale-generation": {**expected_wake, "generation": 2,
                                         "deliveryId": f"wake:{run_id}:2"},
                    "stale-acceptance": {**expected_wake,
                                         "acceptanceRevision": successor["revision_ulid"]},
                    "other-workspace": {**expected_wake, "workspace": "other"},
                }
                for label, body in stale.items():
                    refused = call(replacement_pid, DELIVER, host["controlToken"], body, 409)
                    assert refused == {"error": "wake delivery does not match the selected acceptance"}
                    after, last_claim, _ = assert_unchanged(label, after, last_claim)
                call(replacement_pid, DELIVER, host["sessions"]["left"], expected_wake, 401)
                idle_pid, idle = drive(origin)
                assert idle[-1] == {"event": "discovered", "wakes": []}, idle
                run = call(replacement_pid, run_path, user)
                assert [(entry["taskKey"], entry["attempt"]) for entry in run["tasks"]] == [
                    (task["taskKey"], 1)]
                assert versions(include_lock=True) == after, "a read or refusal changed durable state"
                receipt("wake-delivery-fenced", refused=sorted(stale), idleDriverPid=idle_pid,
                        pendingWakes=0, run=run)

                # The proof sent no advance, claim or keyed resubmission to either process.
                assert [(entry["pid"], entry["method"], entry["path"], entry["httpStatus"])
                        for entry in trace] == [
                    (initial_pid, "POST", pilot.BASE + "/manifests", 201),
                    (initial_pid, "POST", RUNS, 201), (initial_pid, "GET", WAKES, 200),
                    (initial_pid, "POST", ACTIVATE, 409), (initial_pid, "POST", DELIVER, 409),
                    (replacement_pid, "GET", run_path, 200), (replacement_pid, "POST", DELIVER, 409),
                    (replacement_pid, "POST", ACTIVATE, 200),
                    *[(replacement_pid, "POST", DELIVER, 409)] * len(stale),
                    (replacement_pid, "POST", DELIVER, 401), (replacement_pid, "GET", run_path, 200),
                ]
                receipt("accepted-wake-delivery-http-order", requests=trace,
                        relayed=[{key: entry[key] for key in ("method", "path", "httpStatus", "dropped")}
                                 for entry in exchanges])
                print(f"accepted_wake_delivery_survives_packaged_api_restart passed "
                      f"(pids={initial_pid},{replacement_pid}, driver_pid={driver_pid}, "
                      f"binary_sha256={digest}, store={store}, delivery_id={wake['delivery_id']})",
                      flush=True)
                return after

            reply = call(replacement_pid, pilot.WAKE, host["controlToken"], {})
            assert (reply["advanced"], reply["immediateWork"], reply["nextDeadline"]) == (1, False, None)
            advanced = versions(include_lock=True)
            next_logical, next_claim, next_chosen, successor, details = selected("advanced", advanced)
            assert next_claim["lease_sequence"] == next_chosen["epoch"] == claim["lease_sequence"] + 1
            published = assert_transaction("advance", barrier, advanced, logical, next_claim, True)
            assert workspace + next_chosen["manifest_path"] in published
            assert reply["observedRevision"] == successor["revision_ulid"] != accepted["revision_ulid"]
            assert successor["previous_manifest_path"] == chosen["manifest_path"]
            assert next_chosen["parent_pointer_hash"] == "sha256:" + sha256(logical).hexdigest()
            updated = successor["worker_pull"]
            assert updated["config_id"] == authority["config_id"]
            assert updated["accepted_runs"] == {run_id: identity}
            assert updated["permits"] == [None, None] and updated["receipts"] == {}
            assert updated["last_generation"] == 0
            [event] = updated["events"]
            dispatch = event["data"]
            assert (dispatch["type"], dispatch["run_id"], dispatch["task_key"], dispatch["attempt"]) == (
                "dispatch_requested", run_id, task["taskKey"], 1)
            assert dispatch["attempt_id"] and dispatch["dispatch_id"]
            receipt("replacement-advance", pid=replacement_pid, httpStatus=200, reply=reply,
                    dispatch=dispatch, wake=updated["accepted_runs"][run_id]["wake"],
                    acceptedIdentityUnchanged=True, publishedKeys=published, **details)

            replay = call(replacement_pid, RUNS, user, intent, idempotency_key=WAKE_KEY)
            assert replay == {**created, "created": False, "state": "RUNNING"}, replay
            replayed = versions(include_lock=True)
            final_logical, final_claim, _, final, details = selected("replayed", replayed)
            assert final_logical == next_logical and final == successor
            assert final_claim["lease_sequence"] == next_claim["lease_sequence"] + 1
            assert assert_transaction("replay", advanced, replayed, next_logical, final_claim, False) == []
            receipt("replacement-replay", pid=replacement_pid, httpStatus=200, replay=replay,
                    logicalPointerUnchanged=True, manifestUnchanged=True,
                    otherVersionsUnchanged=True, **details)

        assert [(entry["pid"], entry["method"], entry["path"], entry["httpStatus"]) for entry in trace] == [
            (initial_pid, "POST", pilot.BASE + "/manifests", 201), (initial_pid, "POST", RUNS, 201),
            (replacement_pid, "GET", run_path, 200), (replacement_pid, "POST", pilot.WAKE, 200),
            (replacement_pid, "POST", RUNS, 200),
        ]
        receipt("accepted-wake-http-order", requests=trace)
        print(f"keyed_accepted_wake_survives_packaged_api_restart passed "
              f"(pids={initial_pid},{replacement_pid}, binary_sha256={digest}, store={store}, "
              f"claims={claim['lease_sequence']},{next_claim['lease_sequence']},"
              f"{final_claim['lease_sequence']})", flush=True)

    if not hosted:
        fixture()
    if accepted_wake:
        settled = accepted_wake_restart()
        if hosted:
            assert versions(include_lock=True) == settled, "shutdown changed the acknowledged authority"
            pilot.save(root / "inventory-final.json", settled)
            receipt("hosted-final-inventory", inventoryEntries=len(settled), unchangedByShutdown=True,
                    sha256=pilot.sha256(root / "inventory-final.json"))
        return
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
                attemptId=envelope["attemptId"], store=f"{location}/{prefix}",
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
          f"store={location}/{prefix}, pointer_version={head['VersionId']})", flush=True)


if __name__ == "__main__":
    assert not sys.flags.optimize
    binary_arg, digest, actor_arg, root_arg, prefix, *rollback_args = sys.argv[1:]
    deliver_wake = rollback_args == ["--accepted-wake-delivery"]
    accepted_wake = deliver_wake or rollback_args == ["--accepted-wake"]
    if accepted_wake:
        rollback_args.pop()
    direct_base = rollback_args[-1:] == ["--direct-base"]
    scenario = "rollback" if rollback_args else "restart"
    if direct_base:
        rollback_args.pop()
        assert len(rollback_args) == 2
        scenario = "rollback-base"
    elif accepted_wake:
        scenario = "accepted-wake-delivery" if deliver_wake else "accepted-wake"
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
        rollback, direct_base, accepted_wake, deliver_wake,
    )
