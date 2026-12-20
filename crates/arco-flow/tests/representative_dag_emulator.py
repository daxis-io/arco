"""Exercise G0 Definition A with the packaged SDK worker and Moto.

This entry point validates the fixture and process controls against the current
manual API. Planner selection and final qualification are held separately.

Run with the packaged SDK (Parquet extra), Moto and boto3 installed:
  python representative_dag_emulator.py <cargo-target>/debug <new-receipt-dir> --expect-commit <sha>
"""

import argparse
import hashlib
import importlib.metadata
import io
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import traceback
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import quote

from representative_callback_proxy import CallbackProxy, exchange

SOURCE = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(SOURCE / "scripts"))
import flow_dogfood_stack as dogfood  # noqa: E402

FIXTURE = Path(__file__).with_name("representative_dag_project")
DEFINITION = SOURCE / "crates/arco-api/tests/flow_engine_baseline_g0.rs"
SRC_A, SRC_B, JOINED, TOTALS = ("g0.src_a", "g0.src_b", "g0.joined", "g0.region_totals")
SOURCES = (SRC_A, SRC_B)
REGION_TOTALS = {"east": 11, "north": 5, "west": 25}
LEASE_GRACE = timedelta(seconds=30)  # RUNNING_TASK_STALENESS_GRACE in anti_entropy.rs
POLL_TIMEOUT = 60
ROLLOUT = {
    "ARCO_FLOW_LEASE_EXPIRY_FOLD_READY": "true",
    "ARCO_FLOW_PARTITION_MATERIALIZATION_ORDER_READY": "false",
}
LEASE_CAPABILITY = "lease_expiry.v1"
PARTITION_ORDER_CAPABILITY = "partition_status.materialization_order.v1"
CONTROLLER_TASK_TIMEOUT = "120"
COMPLETION = {
    "task_finished",
    "task_completion_recorded",
    "task_output_visibility_changed",
}


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def executable_digest(path):
    with path.open("rb") as binary:
        return hashlib.file_digest(binary, "sha256").hexdigest()


def git(*args):
    return subprocess.check_output(["git", "-C", str(SOURCE), *args], text=True).strip()


def sdk_identity():
    dist = importlib.metadata.distribution("arco-flow")
    sdk = SOURCE / "python/arco/src"
    paths = git("ls-files", "python/arco/src/arco_flow").splitlines()
    checksums = {}
    for file in paths:
        path = SOURCE / file
        if path.suffix == ".py":
            contents = path.read_bytes()
            relative = str(path.relative_to(sdk))
            assert dist.locate_file(relative).read_bytes() == contents, relative
            checksums[relative] = sha256(contents)
    assert checksums
    return {
        "version": dist.version,
        "trackedInstalledPythonFiles": len(checksums),
        "sourceSha256": sha256(json.dumps(checksums, sort_keys=True).encode()),
    }


def wait_for(description, observe):
    deadline = time.monotonic() + POLL_TIMEOUT
    while time.monotonic() < deadline:
        result = observe()
        if result:
            return result
        time.sleep(0.2)
    raise AssertionError(f"timed out waiting for {description}")


def task_path(envelope, suffix):
    return "/api/v1/tasks/" + quote(envelope["taskId"], safe="") + "/" + suffix


def output_path(envelope):
    return (
        f"outputs/{envelope['runId']}/{envelope['taskKey']}/"
        f"attempt-{envelope['attempt']}-{envelope['attemptId']}/part-00000.parquet"
    )


def events_of(events, task_key, kinds):
    return [
        event
        for event in events
        if event["data"].get("task_key") == task_key and event["data"]["type"] in kinds
    ]


def event_ids(events):
    return [event["event_id"] for event in events]


class HostControl(dogfood.Stack):
    """Use the existing process supervisor with caller-driven activations."""

    def _scope_env(self):
        return {**super()._scope_env(), **ROLLOUT}

    def _controller_env(self, port, compactor_url):
        env = super()._controller_env(port, compactor_url)
        env["ARCO_FLOW_CALLBACK_BASE_URL"] = self.config.worker_env["ARCO_FLOW_API_URL"]
        env["ARCO_FLOW_TASK_TIMEOUT_SECS"] = CONTROLLER_TASK_TIMEOUT
        return env


class Scenario:
    def __init__(self, stack, proxy, receipt):
        import boto3
        from botocore.config import Config

        self.stack, self.proxy, self.receipt = stack, proxy, receipt
        self.s3 = boto3.client(
            "s3",
            endpoint_url=stack.s3_url,
            region_name=stack.config.s3_region,
            aws_access_key_id=stack.config.s3_access_key_id,
            aws_secret_access_key=stack.config.s3_secret_access_key,
            config=Config(proxies={}),
        )
        self.prefix = (
            f"tenant={stack.config.tenant}/workspace={stack.config.workspace}/"
        )
        self.runs = f"/api/v1/workspaces/{stack.config.workspace}/runs"
        self.run_id = None

    def request(self, port, path, payload=None, token=None, expected=200):
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        status, _, body = exchange(
            port,
            "GET" if payload is None else "POST",
            path,
            headers,
            None if payload is None else json.dumps(payload).encode(),
        )
        assert status == expected, (path, status, body.decode(errors="replace")[:1000])
        return json.loads(body)

    def api(self, path, payload=None, token=None, expected=200):
        return self.request(
            self.stack.ports.api,
            path,
            payload,
            token or self.stack.user_token(),
            expected,
        )

    def tick(self, name):
        self.healthy()
        summary = self.request(getattr(self.stack.ports, name), "/run", {})
        assert not summary["errors"], (name, summary)
        return summary

    def healthy(self):
        assert not self.stack.exited(), self.stack.exited()

    def dispatch(self):
        self.tick("dispatcher")
        self.tick("dispatcher")

    def envelopes(self):
        envelopes = [
            json.loads(record["body"]) for record in self.stack.ingress.records()
        ]
        assert all(envelope["runId"] == self.run_id for envelope in envelopes)
        return envelopes

    def envelope(self, task_key, attempt=1):
        matches = [
            env
            for env in self.envelopes()
            if env["taskKey"] == task_key and env["attempt"] == attempt
        ]
        assert len(matches) <= 1, (task_key, attempt)
        return next(iter(matches), None)

    def run(self):
        self.healthy()
        return self.api(f"{self.runs}/{self.run_id}")

    def task(self, key):
        return next(task for task in self.run()["tasks"] if task["taskKey"] == key)

    def visible(self, key):
        return self.task(key).get("outputVisibilityState") == "VISIBLE"

    def read(self, path):
        with self.s3.get_object(
            Bucket=self.stack.config.s3_bucket, Key=self.prefix + path
        )["Body"] as body:
            return body.read()

    def raw_events(self, key, kinds):
        paths = self.s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.stack.config.s3_bucket,
            Prefix=self.prefix + "ledger/orchestration/",
        )
        events = []
        for page in paths:
            for entry in page.get("Contents", []):
                event = json.loads(self.read(entry["Key"].removeprefix(self.prefix)))
                if event["data"].get("run_id") == self.run_id:
                    events.append(event)
        return events_of(events, key, kinds)

    def raw_completion_ids(self, key):
        return sorted(event_ids(self.raw_events(key, COMPLETION)))

    def selected_manifest(self):
        pointer = json.loads(self.read("state/orchestration/manifest.pointer.json"))
        return pointer["manifest_path"], json.loads(self.read(pointer["manifest_path"]))

    def selected_events(self, snapshot=None, *, after=None):
        path, manifest = snapshot or self.selected_manifest()
        events = {}
        while path and path != after:
            for entry in manifest.get("publication_witness", {}).get("events", []):
                data = self.read(entry["path"])
                assert entry["checksum_sha256"] == "sha256:" + sha256(data), entry[
                    "path"
                ]
                event = json.loads(data)
                if event["data"].get("run_id") == self.run_id:
                    event["selection"] = {
                        "eventId": event["event_id"],
                        "manifestPath": path,
                        "manifestId": int(manifest["manifest_id"]),
                        "ledgerPath": entry["path"],
                        "checksumSha256": entry["checksum_sha256"],
                    }
                    events[event["event_id"]] = event
            path = manifest.get("previous_manifest_path")
            if path and path != after:
                manifest = json.loads(self.read(path))
        assert after is None or path == after, "checkpoint left the selected history"
        return [events[key] for key in sorted(events)]

    def verified(self, envelope):
        inspection = self.api(
            task_path(envelope, "publication"), token=envelope["taskToken"]
        )
        for key in ("runId", "taskKey", "attempt", "attemptId"):
            assert inspection[key] == envelope[key], key
        publication = inspection["publication"]
        assert publication["ownerEvidence"] is not None
        assert publication["objectPath"] == output_path(envelope)
        data = self.read(publication["objectPath"])
        assert (len(data), sha256(data)) == (
            publication["byteSize"],
            publication["checksumSha256"],
        )
        return publication, data

    def selected_completion(self, envelope, verified):
        selected = events_of(self.selected_events(), envelope["taskKey"], COMPLETION)
        completions = [
            event
            for event in selected
            if event["data"]["type"] == "task_completion_recorded"
        ]
        visibility = [
            event
            for event in selected
            if event["data"]["type"] == "task_output_visibility_changed"
        ]
        assert len(completions) == 1 and len(visibility) == 1, event_ids(selected)
        assert len(selected) == 2, event_ids(selected)
        completion, verdict = completions[0], visibility[0]
        assert (
            completion["selection"]["manifestId"] < verdict["selection"]["manifestId"]
        )
        for event in (completion, verdict):
            data = event["data"]
            assert (data["attempt"], data["attempt_id"]) == (
                envelope["attempt"],
                envelope["attemptId"],
            )
        assert completion["data"]["outcome"] == "succeeded"
        assert verdict["data"]["visibility_state"] == "visible"
        assert verdict["data"]["publication"] == verified[0]
        raw = self.raw_completion_ids(envelope["taskKey"])
        assert raw == event_ids(selected)
        return {
            "completionEventId": completion["event_id"],
            "visibilityEventId": verdict["event_id"],
            "rawEventIds": raw,
            "verified": verified[0],
        }

    def first_claim(self, envelope):
        assert self.proxy.arrived.wait(POLL_TIMEOUT), (
            "SDK completion did not reach the fault barrier"
        )
        claim = self.proxy.first
        body = json.loads(claim.body)
        assert claim.path == task_path(envelope, "completed")
        assert claim.headers["Authorization"] == "Bearer " + envelope["taskToken"]
        assert (body["attempt"], body["attemptId"]) == (1, envelope["attemptId"])
        assert body["outcome"] == "SUCCEEDED"
        assert body["output"]["publication"]["objectPath"] == output_path(envelope)
        return claim

    def retry_after_crash(self, first):
        claim = self.first_claim(first)
        assert self.task(SRC_A)["state"] == "RUNNING"
        assert self.visible(SRC_B)
        start = events_of(self.selected_events(), SRC_A, {"task_started"})
        assert len(start) == 1 and start[0]["data"]["attempt_id"] == first["attemptId"]
        assert not self.raw_completion_ids(SRC_A)
        first_data = self.read(output_path(first))
        assert (
            sha256(first_data)
            == json.loads(claim.body)["output"]["publication"]["checksumSha256"]
        )
        worker = self.stack.processes["worker"].popen
        worker.kill()
        worker.wait(timeout=5)
        exit_code = self.stack.stop_process("worker")
        assert exit_code == -signal.SIGKILL
        self.proxy.release.set()
        assert self.proxy.dropped.wait(POLL_TIMEOUT)

        task = self.task(SRC_A)
        assert not events_of(self.selected_events(), SRC_A, {"task_heartbeat"})
        expires = (
            datetime.fromisoformat(task["startedAt"])
            + timedelta(seconds=first["heartbeatTimeoutSec"])
            + LEASE_GRACE
        )
        early = self.tick("sweeper")
        self.dispatch()
        assert datetime.now(UTC) < expires, "early probe straddled the lease deadline"
        assert early["repairs_created"] == 0, early
        assert not events_of(self.selected_events(), SRC_A, {"task_lease_expired"})
        assert self.task(SRC_A)["state"] == "RUNNING"
        assert self.envelope(JOINED) is None and self.envelope(SRC_A, 2) is None
        self.receipt["crash"] = {
            "pid": worker.pid,
            "signal": "SIGKILL",
            "exit": exit_code,
            "attemptId": first["attemptId"],
            "startedEventId": start[0]["event_id"],
            "attemptOneUploadSha256": sha256(first_data),
            "completionBodySha256": sha256(claim.body),
            "earlyRepairs": early["repairs_created"],
            "leaseDeadline": expires.isoformat(),
        }

        # The packaged sweeper uses system time. Wait only to the observed lease boundary.
        while (remaining := (expires - datetime.now(UTC)).total_seconds()) >= 0:
            time.sleep(remaining + 0.02)
        due = self.tick("sweeper")
        assert due["repairs_created"] == 1, due
        checkpoint = self.selected_manifest()
        selected = self.selected_events(checkpoint)
        reaped = events_of(selected, SRC_A, {"task_lease_expired"})
        assert (
            len(reaped) == 1 and reaped[0]["data"]["attempt_id"] == first["attemptId"]
        )
        assert reaped[0]["data"]["attempt"] == 1
        assert datetime.fromisoformat(reaped[0]["timestamp"]) > expires
        assert LEASE_CAPABILITY in checkpoint[1]["fold_capabilities"]
        selected_dispatches = events_of(selected, SRC_A, {"dispatch_requested"})
        selected_attempts = [event["data"]["attempt"] for event in selected_dispatches]
        raw_attempts = [
            event["data"]["attempt"]
            for event in self.raw_events(SRC_A, {"dispatch_requested"})
        ]
        assert selected_attempts == raw_attempts == [1]
        assert not events_of(selected, JOINED, {"dispatch_requested"})
        envelopes = self.envelopes()
        assert all(env["taskKey"] != JOINED for env in envelopes)
        accepted_attempts = [
            env["attempt"] for env in envelopes if env["taskKey"] == SRC_A
        ]
        assert accepted_attempts == [1]
        row = self.task(SRC_A)
        assert (row["attempt"], row["state"]) == (
            1,
            "PENDING",
        )  # RETRY_WAIT in the API.
        assert not self.raw_completion_ids(SRC_A)
        self.receipt["crash"]["leaseExpiredEventId"] = reaped[0]["event_id"]
        self.receipt["crash"]["expiryCheckpoint"] = {
            "selectedManifestPath": checkpoint[0],
            "selectedManifestId": int(checkpoint[1]["manifest_id"]),
            "leaseExpiry": reaped[0]["selection"],
            "selectedDispatchAttempts": selected_attempts,
            "rawDispatchAttempts": raw_attempts,
            "ingressAttempts": accepted_attempts,
            "taskAttempt": row["attempt"],
            "taskState": row["state"],
        }

        # Let the real sweeper schedule the retry when its durable delay is due.
        self.stack.config.worker_env["G0_FIXTURE_WORKER"] = "replacement"
        self.stack.start_worker()

        def retry():
            self.tick("sweeper")
            self.dispatch()
            return self.envelope(SRC_A, 2)

        second = wait_for("the lease-expiry retry", retry)
        assert (
            first["attemptId"] != second["attemptId"]
            and first["taskId"] == second["taskId"]
        )
        # The retry must be witnessed after the exact checkpoint where attempt 1 expired.
        dispatches = events_of(
            self.selected_events(after=checkpoint[0]), SRC_A, {"dispatch_requested"}
        )
        assert len(dispatches) == 1, event_ids(dispatches)
        dispatch = dispatches[0]
        for ledger_key, envelope_key in (
            ("attempt", "attempt"),
            ("attempt_id", "attemptId"),
            ("dispatch_id", "dispatchId"),
        ):
            assert dispatch["data"][ledger_key] == second[envelope_key], ledger_key
        self.receipt["crash"]["retryDispatch"] = {
            **dispatch["selection"],
            "selectedAncestorManifestPath": checkpoint[0],
            "attempt": second["attempt"],
            "attemptId": second["attemptId"],
            "dispatchId": second["dispatchId"],
        }
        wait_for("replacement output visibility", lambda: self.visible(SRC_A))
        assert self.envelope(JOINED) is None
        before = self.verified(second)
        assert before[1] != first_data
        evidence = self.selected_completion(second, before)
        status, _, raw = exchange(
            self.stack.ports.api, "POST", claim.path, claim.headers, claim.body
        )
        error = json.loads(raw)
        assert status == 409 and error["reason"] == "attempt_superseded", (
            status,
            error,
        )
        after = self.verified(second)
        assert after == before and self.selected_completion(second, after) == evidence
        self.receipt["superseded"] = {
            "status": status,
            "reason": error["reason"],
            "attemptId": second["attemptId"],
            "beforeAndAfter": evidence,
            "replayedBodySha256": sha256(claim.body),
        }
        return second

    def drop_acknowledgment(self, first):
        claim = self.first_claim(first)
        assert self.proxy.first_status == 200
        assert self.proxy.first_response["acknowledged"] is True
        before = self.verified(first)
        evidence = self.selected_completion(first, before)
        self.proxy.release.set()
        assert self.proxy.dropped.wait(POLL_TIMEOUT) and self.proxy.replayed.wait(
            POLL_TIMEOUT
        )
        replay = self.proxy.replay
        assert (replay.path, replay.body) == (claim.path, claim.body)
        assert replay.headers["Authorization"] == claim.headers["Authorization"]
        assert (
            self.proxy.replay_status == 200
            and self.proxy.replay_response["acknowledged"] is True
        )
        wait_for(
            "the SDK dispatch response after completion replay",
            lambda: any(
                json.loads(record["body"])["dispatchId"] == first["dispatchId"]
                and record["state"] == "delivered"
                for record in self.stack.ingress.records()
            ),
        )
        drops, replays = self.proxy.fault_counts()
        assert (drops, replays) == (1, 1)
        after = self.verified(first)
        assert after == before and self.selected_completion(first, after) == evidence
        self.receipt["lostAcknowledgment"] = {
            "committedStatus": self.proxy.first_status,
            "responseDroppedAtSocket": True,
            "responsesDropped": drops,
            "sdkReplays": replays,
            "replayedStatus": self.proxy.replay_status,
            "completionBodySha256": sha256(claim.body),
            "beforeAndAfter": evidence,
        }

    def check_outputs(self, region, envelopes):
        import pyarrow.parquet as pq

        graph = {SRC_A: [], SRC_B: [], JOINED: list(SOURCES), TOTALS: [JOINED]}
        outputs = {key: self.verified(envelope) for key, envelope in envelopes.items()}
        input_hashes = {}
        for key, upstreams in graph.items():
            envelope = envelopes[key]
            assert envelope["requiresVisibleOutput"] is True
            bindings = envelope["inputs"]["bindings"]
            assert sorted((b["assetKey"], b["taskKey"]) for b in bindings) == [
                (u, u) for u in upstreams
            ]
            for binding in bindings:
                path = task_path(envelope, "inputs/" + quote(binding["name"], safe=""))
                received = self.proxy.inputs[path]
                assert received == [outputs[binding["assetKey"]][1]], (
                    key,
                    binding["name"],
                )
                input_hashes[f"{key} <- {binding['assetKey']}"] = sha256(received[0])

        keys = {
            "east": "region=s:ZWFzdA",
            "north": "region=s:bm9ydGg",
            "west": "region=s:d2VzdA",
        }
        assert envelopes[TOTALS]["partitionKey"] == keys[region]
        joined = pq.read_table(io.BytesIO(outputs[JOINED][1]))
        assert joined.to_pydict() == {
            "id": [1, 2, 3, 4, 5],
            "amount": [4, 5, 12, 7, 13],
            "region": ["east", "north", "west", "east", "west"],
        }, joined.to_pydict()
        table = pq.read_table(io.BytesIO(outputs[TOTALS][1]))
        schema = [(field.name, str(field.type)) for field in table.schema]
        assert schema == [("region", "string"), ("total", "int64")], schema
        assert table.to_pylist() == [
            {"region": region, "total": REGION_TOTALS[region]}
        ], table
        self.receipt["output"] = {
            "partitionKey": keys[region],
            "schema": schema,
            "rows": table.to_pylist(),
            "verified": {key: output[0] for key, output in outputs.items()},
            "inputSha256": input_hashes,
        }

    def trigger_manual_selection(self, region):
        run = self.api(
            self.runs,
            {
                "selection": [TOTALS],
                "includeUpstream": True,
                "includeDownstream": False,
                "partitions": [{"key": "region", "value": region}],
                "runKey": f"g0-{region}",
                "labels": {},
            },
            expected=201,
        )
        return run["runId"]

    def exercise(self, region, run_id):
        self.run_id = self.receipt["runId"] = run_id
        self.proxy.target_prefix = (
            f"outputs/{self.run_id}/{SRC_A}/attempt-1-" if self.proxy.fault else None
        )
        self.dispatch()
        sources = self.envelopes()
        assert sorted((env["taskKey"], env["attempt"]) for env in sources) == [
            (key, 1) for key in SOURCES
        ]
        first = self.envelope(SRC_A)
        wait_for("src_b visibility", lambda: self.visible(SRC_B))
        chosen = first
        if self.proxy.fault == "crash":
            chosen = self.retry_after_crash(first)
        elif self.proxy.fault == "drop":
            self.drop_acknowledgment(first)
        wait_for("src_a visibility", lambda: self.visible(SRC_A))

        self.dispatch()
        joined = self.envelope(JOINED)
        assert joined is not None, (
            "join was not dispatched after both source outputs became visible"
        )
        wait_for("join visibility", lambda: self.visible(JOINED))
        self.dispatch()
        totals = self.envelope(TOTALS)
        assert totals is not None, (
            "aggregate was not dispatched after join output became visible"
        )
        wait_for("run success", lambda: self.run()["state"] == "SUCCEEDED")
        self.check_outputs(
            region,
            {
                SRC_A: chosen,
                SRC_B: self.envelope(SRC_B),
                JOINED: joined,
                TOTALS: totals,
            },
        )

        selected = self.selected_events()
        for downstream, upstreams in ((JOINED, SOURCES), (TOTALS, (JOINED,))):
            dispatch = events_of(selected, downstream, {"dispatch_requested"})
            assert len(dispatch) == 1, event_ids(dispatch)
            for upstream in upstreams:
                visibility = events_of(
                    selected, upstream, {"task_output_visibility_changed"}
                )
                assert (
                    len(visibility) == 1
                    and visibility[0]["selection"]["manifestId"]
                    < dispatch[0]["selection"]["manifestId"]
                )
        self.receipt["dispatch"] = [
            {key: env[key] for key in ("taskKey", "attempt", "attemptId", "dispatchId")}
            for env in self.envelopes()
        ]
        assert sorted(
            (env["taskKey"], env["attempt"]) for env in self.envelopes()
        ) == sorted(
            [
                *((key, 1) for key in (SRC_A, SRC_B, JOINED, TOTALS)),
                *([(SRC_A, 2)] if region == "east" else []),
            ]
        )
        self.receipt["state"] = self.run()["state"]
        path, manifest = self.selected_manifest()
        capabilities = manifest["fold_capabilities"]
        assert PARTITION_ORDER_CAPABILITY not in capabilities
        self.receipt["rolloutEvidence"] = {
            "selectedManifestPath": path,
            "foldCapabilities": capabilities,
        }


def run_region(bin_dir, region, port, receipt):
    fault = {"north": None, "west": "drop", "east": "crash"}[region]
    with tempfile.TemporaryDirectory(prefix=f"arco-g0-{region}-") as scratch:
        root = Path(scratch)
        project = root / "project"
        shutil.copytree(FIXTURE, project, ignore=shutil.ignore_patterns("__pycache__"))
        with CallbackProxy(port, fault) as proxy:
            stack = HostControl(
                dogfood.StackConfig(
                    bin_dir=bin_dir,
                    state_dir=root / "stack",
                    project_dir=project,
                    port_base=port,
                    tenant="g0-tenant",
                    workspace="g0-workspace",
                    worker_env={
                        "ARCO_FLOW_API_URL": proxy.url,
                        "G0_FIXTURE_WORKER": "initial",
                    },
                )
            )
            handlers = {
                sig: signal.signal(sig, stack.interrupt)
                for sig in (signal.SIGINT, signal.SIGTERM)
            }
            try:
                receipt["stage"] = "start"
                stack.start(run_driver=False)
                receipt["stage"] = "deploy"
                stack.deploy()
                receipt["stage"] = "exercise"
                scenario = Scenario(stack, proxy, receipt)
                scenario.exercise(region, scenario.trigger_manual_selection(region))
                receipt["stage"] = "done"
            finally:
                proxy.release.set()
                stack.close()
                for sig, handler in handlers.items():
                    signal.signal(sig, handler)


def main():
    if sys.flags.optimize:
        raise SystemExit("proof requires unoptimized Python")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bin_dir", type=Path)
    parser.add_argument("receipt_dir", type=Path)
    parser.add_argument("--expect-commit", required=True)
    parser.add_argument("--port-base", default=5580, type=int)
    args = parser.parse_args()

    env = dogfood.clean_environment()
    os.environ.clear()
    os.environ.update(env)

    receipt = {
        "status": "failed",
        "purpose": "manual-api-host-control",
        "plannerDecision": "held",
        "plannerQualification": "not-run",
        "providerQualification": "not-run",
        "manualApiLimitation": "one selection per region; a single run cannot select all three keys",
        "scenarios": {},
        "runtime": {
            "storage": "isolated loopback Moto per scenario",
            "worker": "packaged SDK HTTP",
            "activations": "caller-driven HTTP",
            "rollout": ROLLOUT,
            "controllerTaskTimeoutSeconds": int(CONTROLLER_TASK_TIMEOUT),
            "loopbackIsolation": {
                name: env[name]
                for name in (
                    "AWS_CONFIG_FILE",
                    "AWS_SHARED_CREDENTIALS_FILE",
                    "BOTO_CONFIG",
                    "AWS_EC2_METADATA_DISABLED",
                    "NO_PROXY",
                )
            },
            "leaseGraceSeconds": 30,
        },
    }
    args.receipt_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    try:
        receipt["sourceCommit"] = git("rev-parse", "HEAD")
        receipt["sourceTree"] = git("rev-parse", "HEAD^{tree}")
        assert receipt["sourceCommit"] == args.expect_commit, receipt["sourceCommit"]
        assert not git("status", "--porcelain", "--untracked-files=no"), (
            "tracked source has changed"
        )
        bin_dir = args.bin_dir.resolve()
        receipt["invocation"] = [sys.executable, *sys.argv]
        receipt["binaries"] = {
            name: executable_digest(bin_dir / name) for name in dogfood.BINARIES
        }
        receipt["fixtures"] = {
            str(path.relative_to(SOURCE)): sha256(path.read_bytes())
            for path in (
                DEFINITION,
                Path(__file__).resolve(),
                Path(__file__).with_name("representative_callback_proxy.py"),
                FIXTURE / "assets/definition_a.py",
                SOURCE / "scripts/flow_dogfood_stack.py",
            )
        }
        git("ls-files", "--error-unmatch", *receipt["fixtures"])
        receipt["packages"] = {
            name: importlib.metadata.version(name)
            for name in ("moto", "boto3", "pyarrow", "httpx")
        }
        receipt["sdk"] = sdk_identity()
        for name in ("arco-flow", "moto_server"):
            receipt["binaries"][name] = sha256(
                Path(sys.executable).with_name(name).read_bytes()
            )
        receipt["python"] = {
            "version": sys.version,
            "sha256": executable_digest(Path(sys.executable)),
        }
        for index, region in enumerate(("north", "west", "east")):
            scenario = receipt["scenarios"][region] = {}
            try:
                run_region(bin_dir, region, args.port_base + index * 10, scenario)
            except Exception as error:  # noqa: BLE001 - preserve independent scenario results
                scenario["errorType"] = type(error).__name__
                print(
                    f"Host-control scenario {region} failed",
                    file=sys.stderr,
                    flush=True,
                )
                traceback.print_exc()
        if all(
            scenario["stage"] == "done" for scenario in receipt["scenarios"].values()
        ):
            assert (
                len({scenario["runId"] for scenario in receipt["scenarios"].values()})
                == 3
            )
            receipt["status"] = "passed"
    finally:
        (args.receipt_dir / "receipt.json").write_text(
            json.dumps(receipt, indent=2, sort_keys=True) + "\n"
        )
    return 0 if receipt["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
