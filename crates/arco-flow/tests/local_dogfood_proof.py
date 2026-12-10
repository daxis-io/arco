"""Local dogfood stack proof: the resident driver runs a two-step DAG.

LOCAL ONLY. The driver it exercises is not zero-idle and not a durable wake;
production wake-up belongs to the stage 2/3 activation design
(docs/runbooks/local-dogfood.md).

Starts the stack from ``scripts/flow_dogfood_stack.py`` with prebuilt
binaries: a loopback S3 emulator (Moto), the orchestration compactor,
``arco-api``, the automation reconciler, sweeper and dispatcher, the local
operator HTTP ingress, the Python SDK worker and the resident driver
(``scripts/flow_local_driver.py``). The SDK deploys the example DAG
``dogfood.events`` -> ``dogfood.summary`` and ``arco-flow run --wait``
triggers the downstream with its upstream.

The proof reads ``arco-api`` and Moto, and checks TCP listener placement.
Its API client counts and rejects controller requests. The resident driver
does all the ticking during the run. A separate post-run ``--once`` driver
invocation records its own request attempts.

Cases:
- ``drivenRunSucceeds``: the run reaches ``SUCCEEDED`` and ``run --wait``
  exits 0.
- ``driverRestartMidRun``: while the source is ``RUNNING`` the driver is
  stopped with ``SIGTERM`` and exits 0. The source still completes (its
  callbacks go to ``arco-api``), but no further task is dispatched while the
  driver is down. After a restart the run completes.
- ``dependencyOrder``: the downstream starts only after the source succeeded.
- ``verifiedOutputs``: both tasks carry owner-verified publications, and the
  stored Parquet objects match their descriptors and expected rows.
- ``driverOnceAgainstControllers``: ``flow_local_driver.py --once`` against
  the live controllers exits 0.
- ``stackListenerProbes``: all nine listeners accept loopback TCP connections
  and reject connections to a non-loopback address on this host, when available.
- ``driverRunLoggedNoErrors``: both resident driver lifetimes logged no errors.

The representative DAG (two sources, a join and a partitioned aggregate)
replaces this two-step DAG once SDK asset inputs and the publication gate merge.

Run with Moto/boto3 and the SDK installed with its Parquet extra:
  python local_dogfood_proof.py <cargo-target>/debug <new-receipt-dir>
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import socket
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast
from urllib.error import HTTPError
from urllib.parse import quote, urlparse
from urllib.request import HTTPHandler, ProxyHandler, Request, build_opener

import boto3  # type: ignore[import-untyped]
import pyarrow.parquet as pq
from botocore.config import Config  # type: ignore[import-untyped]

if TYPE_CHECKING:
    from collections.abc import Callable
    from http.client import HTTPResponse

if sys.flags.optimize:
    raise SystemExit("proof requires unoptimized Python for its evidence assertions")
_, *args = sys.argv
try:
    bin_dir, receipt_dir = args
except ValueError:
    raise SystemExit("usage: local_dogfood_proof.py <bin-dir> <receipt-dir>") from None

BIN = Path(bin_dir).resolve()
ROOT = Path(receipt_dir).resolve()
SOURCE = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(SOURCE / "scripts"))
import flow_dogfood_stack as dogfood  # noqa: E402 - stack is a repo-local script

PORT_BASE = 5480
DRIVER_INTERVAL = 1.0
DEADLINE_SECONDS = 180
STOPPED_WINDOW_SECONDS = 6 * DRIVER_INTERVAL
EXPECTED_DRIVER_STARTS = 2
ARCO_FLOW = str(Path(sys.executable).with_name("arco-flow"))
EXPECTED_ROWS = {
    "dogfood.events": {"user_id": [1, 2, 3, 1], "events": [10, 0, 7, 5]},
    "dogfood.summary": {"user_id": [1, 2, 3], "total_events": [15, 0, 7]},
}

cases: dict[str, str] = {}
receipt: dict[str, object] = {
    "status": "failed",
    "cases": cases,
    "labels": ["local-only", "not-zero-idle", "not-a-durable-wake"],
}
T = TypeVar("T")


class ProofHttp(HTTPHandler):
    """Allow only observational HTTP requests to the API and audit controller attempts."""

    controller_calls = 0
    api_reads = 0

    def http_open(self, req: Request) -> HTTPResponse:
        """Record and reject any attempt by the proof itself to call a controller."""
        target = urlparse(req.full_url)
        ports = dogfood.Ports.from_base(PORT_BASE)
        if target.port in (ports.automation, ports.sweeper, ports.dispatcher, ports.compactor):
            self.controller_calls += 1
            msg = "the proof must not call controllers"
            raise AssertionError(msg)
        assert req.get_method() == "GET" and target.hostname == "127.0.0.1", req.full_url
        assert target.port == ports.api and not target.path.rstrip("/").endswith("/run")
        self.api_reads += 1
        return super().http_open(req)


proof_http = ProofHttp()
urlopen = build_opener(ProxyHandler({}), dogfood._RejectRedirect(), proof_http).open


def api_get(stack: dogfood.Stack, path: str, token: str) -> dict[str, Any]:
    """GET an arco-api route through the audited client."""
    url = stack.api_url + path
    request = Request(url, headers={"Authorization": "Bearer " + token})  # noqa: S310
    try:
        with urlopen(request, timeout=30) as response:
            status, data = response.status, response.read()
    except HTTPError as error:
        with error:
            status, data = error.code, error.read()
    assert status == HTTPStatus.OK, (path, status, data.decode()[:2000])
    return cast("dict[str, Any]", json.loads(data))


def probe_listeners(ports: dogfood.Ports) -> dict[str, object]:
    """Observe loopback reachability and reject wildcard binds without parsing logs."""
    # A UDP connect to a documentation address picks our default local IPv4
    # address without sending packets. The actual TCP probes stay on this host.
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as route:
            route.connect(("192.0.2.1", 9))
            non_loopback = route.getsockname()[0]
    except OSError:
        non_loopback = None
    if non_loopback is not None and non_loopback.startswith("127."):
        non_loopback = None

    listeners = {}
    for name, port in vars(ports).items():
        with socket.create_connection(("127.0.0.1", port), timeout=2):
            pass
        outside = "not-tested (no non-loopback IPv4 route)"
        if non_loopback is not None:
            try:
                with socket.create_connection((non_loopback, port), timeout=2):
                    msg = f"{name}:{port} accepted non-loopback TCP on {non_loopback}"
                    raise AssertionError(msg)
            except ConnectionRefusedError:
                outside = "refused"
        listeners[name] = {"port": port, "loopback": "accepted", "nonLoopback": outside}
    return {"nonLoopbackAddress": non_loopback, "listeners": listeners}


def wait_for(
    what: str,
    predicate: Callable[[], T | None],
    timeout: float,
    stack: dogfood.Stack,
) -> T:
    """Poll an observation, failing early if a stack process exits."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        dead = stack.exited()
        assert not dead, f"{dead} exited while waiting for {what}: " + stack.log_tail(dead[0])
        value = predicate()
        if value:
            return value
        time.sleep(0.2)
    raise AssertionError("timed out waiting for " + what)


def tasks_by_key(run: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Index the API's task observations by the SDK asset key."""
    return {task["taskKey"]: task for task in run["tasks"]}


def envelope_for(stack: dogfood.Stack, task_key: str) -> dict[str, Any] | None:
    """Find the ingress observation for one asset."""
    for record in stack.ingress.records():
        envelope = json.loads(record["body"])
        if envelope["taskKey"] == task_key:
            return cast("dict[str, Any]", envelope)
    return None


def timestamp(value: str) -> datetime:
    """Parse an RFC 3339 UTC timestamp with up to nanosecond precision."""
    assert value and value.endswith("Z"), value
    whole, _, fraction = value[:-1].partition(".")
    parsed = datetime.fromisoformat(whole).replace(tzinfo=UTC)
    return parsed + timedelta(microseconds=int((fraction + "000000")[:6]))


stack_to_close = None
cli: subprocess.Popen[bytes] | None = None
ROOT.mkdir(mode=0o700, parents=True, exist_ok=False)
try:
    # The launcher logs ingress acceptance, delivery and process lifecycle.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=[
            logging.StreamHandler(sys.stderr),
            logging.FileHandler(ROOT / "launcher.log"),
        ],
    )
    receipt["binaries"] = {
        name: hashlib.sha256((BIN / name).read_bytes()).hexdigest() for name in dogfood.BINARIES
    }
    receipt["sourceCommit"] = subprocess.check_output(  # noqa: S603
        ["git", "-C", str(SOURCE), "rev-parse", "HEAD"],  # noqa: S607
        text=True,
    ).strip()
    receipt["sourceDiffSha256"] = hashlib.sha256(
        subprocess.check_output(  # noqa: S603
            ["git", "-C", str(SOURCE), "diff", "HEAD"],  # noqa: S607
        )
    ).hexdigest()

    release = ROOT / "release-source"
    stack = dogfood.Stack(
        dogfood.StackConfig(
            bin_dir=BIN,
            state_dir=ROOT / "stack",
            port_base=PORT_BASE,
            driver_interval=DRIVER_INTERVAL,
            worker_env={"ARCO_DOGFOOD_SOURCE_RELEASE_FILE": str(release)},
        )
    )
    stack_to_close = stack
    stack.start()
    assert stack.exited() == [], stack.exited()
    receipt["components"] = [*sorted(stack.processes), "ingress"]
    receipt["listenerProbes"] = probe_listeners(stack.ports)
    cases["stackListenerProbes"] = "passed"
    deployed = stack.deploy()
    receipt["deploy"] = deployed.strip().splitlines()[-1:]
    token = stack.user_token()
    project = stack.project_dir

    with (stack.log_dir / "cli-run.log").open("wb") as cli_log:
        cli = subprocess.Popen(  # noqa: S603 - invoke the installed SDK CLI
            [
                ARCO_FLOW,
                "run",
                "dogfood.summary",
                "--include-upstream",
                "--wait",
                "--timeout",
                str(DEADLINE_SECONDS),
            ],
            env=stack.sdk_env(),
            cwd=project,
            stdout=cli_log,
            stderr=subprocess.STDOUT,
        )

    # The driver dispatches the source; wait until the worker reports it RUNNING.
    source = wait_for(
        "the source dispatch", lambda: envelope_for(stack, "dogfood.events"), 60, stack
    )
    run_id = source["runId"]
    run_path = f"/api/v1/workspaces/{stack.config.workspace}/runs/{run_id}"
    wait_for(
        "the source to run",
        lambda: (
            tasks_by_key(api_get(stack, run_path, token))["dogfood.events"]["state"] == "RUNNING"
        ),
        60,
        stack,
    )

    # Stop the driver mid-run: a clean SIGTERM exit.
    driver_exit = stack.stop_process("driver")
    assert driver_exit == 0, driver_exit
    assert "driver stopped cleanly" in stack.log_tail("driver", 200), stack.log_tail("driver")

    # Callbacks still reach arco-api, so the source completes without the driver...
    assert tasks_by_key(api_get(stack, run_path, token))["dogfood.events"]["state"] == "RUNNING"
    release.touch()
    wait_for(
        "the source to succeed",
        lambda: (
            tasks_by_key(api_get(stack, run_path, token))["dogfood.events"]["state"] == "SUCCEEDED"
        ),
        60,
        stack,
    )
    # ...but nothing dispatches the downstream while the driver is down.
    time.sleep(STOPPED_WINDOW_SECONDS)
    stopped_run = api_get(stack, run_path, token)
    stopped_summary = tasks_by_key(stopped_run)["dogfood.summary"]
    assert len(stack.ingress.records()) == 1, stack.ingress.records()
    assert stopped_summary["state"] in ("PENDING", "QUEUED"), stopped_summary
    assert stopped_run["state"] == "RUNNING", stopped_run
    assert cli.poll() is None, "run --wait finished while the driver was stopped"
    receipt["whileDriverStopped"] = {
        "seconds": STOPPED_WINDOW_SECONDS,
        "ingressAccepted": 1,
        "downstreamState": stopped_summary["state"],
        "runState": stopped_run["state"],
    }

    # Restart the driver; it re-reads object-backed state and finishes the run.
    stack.start_driver()
    cli.wait(timeout=DEADLINE_SECONDS + 30)
    cli_output = (stack.log_dir / "cli-run.log").read_text()
    assert cli.returncode == 0, cli_output
    cases["driverRestartMidRun"] = "passed"

    run = api_get(stack, run_path, token)
    assert run["state"] == "SUCCEEDED", run
    tasks = tasks_by_key(run)
    assert set(tasks) == {"dogfood.events", "dogfood.summary"}, tasks
    for task in tasks.values():
        assert task["state"] == "SUCCEEDED" and task["requiresVisibleOutput"] is True, task
    cases["drivenRunSucceeds"] = "passed"

    wait_for(
        "both worker responses",
        lambda: all(record["state"] == "delivered" for record in stack.ingress.records()),
        10,
        stack,
    )
    records = stack.ingress.records()
    keys = [json.loads(record["body"])["taskKey"] for record in records]
    assert keys == ["dogfood.events", "dogfood.summary"], keys
    assert all(record["state"] == "delivered" for record in records), records
    assert timestamp(tasks["dogfood.summary"]["startedAt"]) >= timestamp(
        tasks["dogfood.events"]["completedAt"]
    ), tasks
    cases["dependencyOrder"] = "passed"

    s3 = boto3.client(
        "s3",
        endpoint_url=stack.s3_url,
        aws_access_key_id=stack.config.s3_access_key_id,
        aws_secret_access_key=stack.config.s3_secret_access_key,
        region_name=stack.config.s3_region,
        config=Config(proxies={}),
    )
    outputs = {}
    for record in records:
        envelope = json.loads(record["body"])
        task_id = quote(envelope["taskId"], safe="")
        inspected = api_get(stack, f"/api/v1/tasks/{task_id}/publication", envelope["taskToken"])
        publication = inspected["publication"]
        assert publication["ownerEvidence"] is not None, publication
        expected_key = (
            f"outputs/{envelope['runId']}/{envelope['taskKey']}/"
            f"attempt-{envelope['attempt']}-{envelope['attemptId']}/part-00000.parquet"
        )
        assert publication["objectPath"] == expected_key, publication
        stored = s3.get_object(
            Bucket=stack.config.s3_bucket,
            Key=f"tenant={stack.config.tenant}/workspace={stack.config.workspace}/{expected_key}",
        )["Body"].read()
        assert stored[:4] == b"PAR1" and stored[-4:] == b"PAR1"
        assert hashlib.sha256(stored).hexdigest() == publication["checksumSha256"], publication
        assert len(stored) == publication["byteSize"], publication
        rows = pq.read_table(io.BytesIO(stored)).to_pydict()
        assert rows == EXPECTED_ROWS[envelope["taskKey"]], envelope["taskKey"]
        outputs[envelope["taskKey"]] = {"objectPath": expected_key, "byteSize": len(stored)}
    receipt["outputs"] = outputs
    cases["verifiedOutputs"] = "passed"

    assert stack.stop_process("driver") == 0, stack.log_tail("driver")
    driver_log = (stack.log_dir / "driver.log").read_text()
    assert driver_log.count("starting driver") == EXPECTED_DRIVER_STARTS
    assert "not zero-idle" in driver_log
    errors = [line for line in driver_log.splitlines() if " ERROR flow-local-driver:" in line]
    receipt["driverErrorLines"] = len(errors)
    assert not errors, errors
    cases["driverRunLoggedNoErrors"] = "passed"

    once = subprocess.run(  # noqa: S603 - invoke the same driver entry point
        stack.driver_argv("--once", "--verbose"),
        env=dogfood.clean_environment(),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=120,
        check=False,
    )
    (stack.log_dir / "driver-once.log").write_text(once.stdout)
    attempts = [
        line.split(" POST ", 1)[1].split()[0]
        for line in once.stdout.splitlines()
        if " DEBUG flow-local-driver: POST " in line
    ]
    receipt["postRunDriverOnceCalls"] = len(attempts)
    assert once.returncode == 0, once.stdout
    assert "LOCAL ONLY" in once.stdout, once.stdout
    assert attempts == [
        stack.controller_url(name) + "/run" for name in ("automation", "sweeper", "dispatcher")
    ], attempts
    cases["driverOnceAgainstControllers"] = "passed"

    assert proof_http.api_reads > 0 and proof_http.controller_calls == 0
    receipt["driverStarts"] = EXPECTED_DRIVER_STARTS
    receipt["status"] = "passed"
finally:
    if cli is not None and cli.poll() is None:
        cli.kill()
        cli.wait()
    if stack_to_close is not None:
        try:
            stack_to_close.close()
        except Exception as error:
            logging.exception("stopping the stack failed")
            receipt["status"] = "failed"
            receipt["closeError"] = repr(error)
    receipt["testIssuedControllerCalls"] = proof_http.controller_calls
    receipt["testApiReads"] = proof_http.api_reads
    (ROOT / "receipt.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    print(json.dumps(receipt, indent=2, sort_keys=True))
if receipt["status"] != "passed":
    raise SystemExit(1)
