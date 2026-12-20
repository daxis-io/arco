"""Python SDK worker publication proof against packaged Arco processes.

Starts a loopback S3 emulator (Moto), the packaged ``arco-api`` and
``arco_flow_dispatcher`` binaries, a minimal operator HTTP ingress, and the
real ``arco-flow worker`` from ``python/arco``. The SDK deploys a project and
``arco-flow run --wait`` triggers each asset; this script only ticks the
dispatcher and drains the ingress, the way an external scheduler and queue
would.

Cases:
- ``tableOutputSucceeds``: an asset that returns a ``pyarrow.Table`` is
  uploaded through ``PUT /api/v1/tasks/{taskId}/output``, verified by Arco on
  completion, reported ``SUCCEEDED`` through the API, and ``run --wait``
  exits 0. The object lands under the server-chosen attempt key.
- ``taskLogReadable``: the existing user-authenticated run-log API returns
  the tail of stdout from the successful asset, including the truncation marker.
- ``missingOutputFails``: an asset that returns ``None`` for a task that
  requires a verified output is reported ``FAILED`` with an actionable error,
  and ``run --wait`` exits non-zero.
- ``oversizedOutputFails``: an output larger than the API's default upload
  cap (4 MiB) is refused with 413, and the task fails with an error that
  names the limit. Nothing is stored at the attempt key.
- ``joinReadsInputs``: two source assets publish tables, and a join asset
  that declares both as ``AssetIn[...]`` parameters reads them with
  ``.read()`` through ``GET /api/v1/tasks/{taskId}/inputs/{inputName}`` and
  publishes a table derived from them. The join's envelope binds both inputs,
  its published contents are the join of the sources, and the run reaches
  ``SUCCEEDED``.
- ``unreadableInputFails``: an asset that reads the input of an upstream
  that publishes no output (``publishes_output=False``) is refused with 422,
  and the task fails, not retryably, with an error that says why.

The worker never receives storage credentials.

Run with Moto/boto3 installed and the SDK installed with its Parquet extra:
  python sdk_worker_process_proof.py <cargo-target>/debug <new-receipt-dir>
"""

import base64
import hashlib
import hmac
import io
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from textwrap import dedent
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlparse
from urllib.request import ProxyHandler, Request, build_opener

if sys.flags.optimize:
    raise SystemExit('proof requires unoptimized Python for its evidence assertions')
if len(sys.argv) != 3:
    raise SystemExit('usage: sdk_worker_process_proof.py <bin-dir> <receipt-dir>')

BIN = Path(sys.argv[1]).resolve()
ROOT = Path(sys.argv[2]).resolve()
SOURCE = Path(__file__).resolve().parents[3]
API_PORT, DISPATCHER_PORT, S3_PORT, GRPC_PORT, INGRESS_PORT, WORKER_PORT = 5287, 5288, 5290, 5291, 5298, 5299
API = f'http://127.0.0.1:{API_PORT}'
DISPATCHER = f'http://127.0.0.1:{DISPATCHER_PORT}'
S3 = f'http://127.0.0.1:{S3_PORT}'
WORKER = f'http://127.0.0.1:{WORKER_PORT}'
BUCKET = 'arco-sdk-proof'
TENANT = 'pilot'
WORKSPACE = 'sdk'
JWT_SECRET = 'sdk-proof-api-secret-0000000000000000000000000000000'
TASK_SECRET = 'sdk-proof-task-secret-000000000000000000000000000000'
INGRESS_TOKEN = 'sdk-proof-ingress-token'
DISPATCH_SECRET = 'sdk-proof-dispatch-secret'
DEADLINE_SECONDS = 120
DEFAULT_UPLOAD_LIMIT = 4 * 1024 * 1024
# The SDK's installed console script, from the same environment as this interpreter.
ARCO_FLOW = str(Path(sys.executable).with_name('arco-flow'))

processes = []
logs = []
receipt = {'status': 'failed', 'cases': {}}
urlopen = build_opener(ProxyHandler({})).open


def jwt(secret, payload):
    def encode(value):
        return base64.urlsafe_b64encode(json.dumps(value, separators=(',', ':')).encode()).rstrip(b'=')
    message = encode({'alg': 'HS256', 'typ': 'JWT'}) + b'.' + encode(payload)
    signature = base64.urlsafe_b64encode(hmac.digest(secret.encode(), message, 'sha256')).rstrip(b'=')
    return (message + b'.' + signature).decode()


def user_token():
    now = int(time.time())
    return jwt(JWT_SECRET, {'sub': 'sdk-proof', 'tenant': TENANT, 'workspace': WORKSPACE,
                            'iss': 'sdk-proof', 'aud': 'arco-api', 'exp': now + 3600, 'iat': now})


def request(url, payload=None, token=None, expected=200):
    assert urlparse(url).hostname == '127.0.0.1', 'proof must stay on loopback'
    headers = {'Content-Type': 'application/json'}
    if token:
        headers['Authorization'] = 'Bearer ' + token
    req = Request(url, headers=headers, data=None if payload is None else json.dumps(payload).encode())
    try:
        with urlopen(req, timeout=30) as response:
            status, data = response.status, response.read()
    except HTTPError as error:
        status, data = error.code, error.read()
    assert status == expected, (url, status, data.decode()[:2000])
    return json.loads(data) if data else None


class Ingress(BaseHTTPRequestHandler):
    """Operator HTTP ingress: durably enough for one proof, accepts named tasks once."""

    tasks = {}
    pending = []
    lock = threading.Lock()

    def log_message(self, *_args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
        if self.path != '/accept' or self.headers.get('Authorization') != 'Bearer ' + INGRESS_TOKEN:
            self.send_response(403)
            self.end_headers()
            return
        task = json.loads(body)
        with Ingress.lock:
            if task['taskId'] in Ingress.tasks:
                status = 409
            else:
                Ingress.tasks[task['taskId']] = task
                Ingress.pending.append(task)
                status = 202
        self.send_response(status)
        self.end_headers()


def drain():
    """Deliver accepted tasks to the SDK worker; returns the delivered envelopes."""
    with Ingress.lock:
        batch, Ingress.pending[:] = list(Ingress.pending), []
    envelopes = []
    for task in batch:
        assert task['targetUrl'] == WORKER + '/dispatch', task['targetUrl']
        req = Request(task['targetUrl'], data=task['body'].encode(), method='POST',
                      headers={'Content-Type': 'application/json', **(task.get('headers') or {})})
        with urlopen(req, timeout=60) as response:
            assert response.status == 200, response.status
        envelopes.append(json.loads(task['body']))
    return envelopes


def start(name, command, environment, cwd=None):
    log = (ROOT / (name + '.log')).open('wb')
    logs.append(log)
    process = subprocess.Popen(command, env=environment, cwd=cwd, stdout=log, stderr=log)
    processes.append(process)
    return process


def ready(url):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        assert all(p.poll() is None for p in processes), 'process exited; inspect retained logs'
        try:
            with urlopen(url, timeout=1) as response:
                assert response.status == 200
            return
        except (URLError, TimeoutError, ConnectionError):
            time.sleep(0.1)
    raise AssertionError('readiness deadline: ' + url)


def run_asset(asset_key, sdk_env, project):
    """Run ``arco-flow run --wait`` for one asset; returns its single envelope."""
    code, envelopes, output = run_assets(asset_key, sdk_env, project)
    assert len(envelopes) == 1, (asset_key, envelopes, output)
    return code, envelopes[0], output


def run_assets(asset_key, sdk_env, project, *extra):
    """Run ``arco-flow run --wait`` while acting as scheduler and queue."""
    cli = subprocess.Popen(
        [ARCO_FLOW, 'run', asset_key, *extra, '--wait', '--timeout', str(DEADLINE_SECONDS)],
        env=sdk_env, cwd=project, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    envelopes = []
    deadline = time.monotonic() + DEADLINE_SECONDS
    while cli.poll() is None:
        assert time.monotonic() < deadline, 'run --wait did not finish'
        request(DISPATCHER + '/run', {})
        envelopes.extend(drain())
        time.sleep(0.5)
    output = cli.stdout.read()
    (ROOT / ('cli-' + asset_key + '.log')).write_text(output)
    return cli.returncode, envelopes, output


def stored_table(s3, publication):
    """Read a verified publication back from the emulator as a table."""
    import pyarrow.parquet as pq

    key = f"tenant={TENANT}/workspace={WORKSPACE}/{publication['objectPath']}"
    stored = s3.get_object(Bucket=BUCKET, Key=key)['Body'].read()
    assert hashlib.sha256(stored).hexdigest() == publication['checksumSha256']
    return pq.read_table(io.BytesIO(stored))


def write_project(project):
    (project / 'assets').mkdir(parents=True)
    (project / 'assets' / '__init__.py').write_text('')
    (project / 'assets' / 'daily.py').write_text(dedent('''
        import pyarrow as pa

        from arco_flow import asset
        from arco_flow.context import AssetContext


        @asset(namespace="analytics")
        def daily(ctx: AssetContext) -> pa.Table:
            """Return a table; the worker publishes it as Parquet."""
            print("sdk-proof-dropped-log-head")
            print("x" * (2 * 1024 * 1024))
            print("sdk-proof-task-log-marker")
            return pa.table({"user_id": [1, 2, 3], "events": [10, 0, 7]})


        @asset(namespace="analytics")
        def empty(ctx: AssetContext) -> None:
            """Return nothing for a task that requires a verified output."""
            return None


        @asset(namespace="analytics")
        def oversized(ctx: AssetContext) -> pa.Table:
            """Return about 6.4 MB of incompressible bytes, over the default cap."""
            import os

            return pa.table({"blob": pa.array([os.urandom(64) for _ in range(100_000)])})
    '''))
    (project / 'assets' / 'sales.py').write_text(dedent('''
        import pyarrow as pa

        from arco_flow import AssetContext, AssetIn, asset


        @asset(namespace="raw")
        def orders(ctx: AssetContext) -> pa.Table:
            return pa.table({"order_id": [1, 2, 3, 4], "customer_id": [10, 10, 20, 30],
                             "amount": [5.0, 7.5, 3.0, 1.0]})


        @asset(namespace="raw")
        def customers(ctx: AssetContext) -> pa.Table:
            return pa.table({"customer_id": [10, 20, 30], "region": ["eu", "us", "eu"]})


        @asset(namespace="raw", publishes_output=False)
        def audit(ctx: AssetContext) -> None:
            """A computation-only asset: it publishes no output."""
            return None


        @asset(namespace="mart")
        def revenue(
            ctx: AssetContext,
            orders: AssetIn["raw.orders"],
            customers: AssetIn["raw.customers"],
        ) -> pa.Table:
            """Join both sources and aggregate revenue by region."""
            joined = orders.read().join(customers.read(), keys="customer_id")
            return joined.group_by("region").aggregate([("amount", "sum")]).sort_by("region")


        @asset(namespace="mart")
        def audited(ctx: AssetContext, audit: AssetIn["raw.audit"]) -> pa.Table:
            """Read an upstream that has nothing to read."""
            return audit.read()
    '''))


try:
    for port in (API_PORT, DISPATCHER_PORT, S3_PORT, GRPC_PORT, INGRESS_PORT, WORKER_PORT):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', port))
    ROOT.mkdir(mode=0o700, parents=True, exist_ok=False)
    for name in ('arco-api', 'arco_flow_dispatcher', 'arco_flow_compactor'):
        receipt.setdefault('binaries', {})[name] = hashlib.sha256((BIN / name).read_bytes()).hexdigest()
    receipt['sourceCommit'] = subprocess.check_output(['git', '-C', str(SOURCE), 'rev-parse', 'HEAD'], text=True).strip()
    receipt['sourceDiffSha256'] = hashlib.sha256(subprocess.check_output(['git', '-C', str(SOURCE), 'diff', 'HEAD'])).hexdigest()

    # Inherit nothing provider- or Arco-specific from the caller.
    base_env = {k: v for k, v in os.environ.items()
                if not k.startswith(('ARCO_', 'AWS_', 'GOOGLE_', 'GCP_', 'AZURE_', 'CLOUDSDK_'))
                and k not in ('PORT', 'PYTHONOPTIMIZE')
                and k.lower() not in ('http_proxy', 'https_proxy', 'all_proxy')}
    storage_env = {'AWS_ACCESS_KEY_ID': 'local-test', 'AWS_SECRET_ACCESS_KEY': 'local-test',
                   'AWS_REGION': 'us-east-1', 'AWS_ENDPOINT': S3, 'AWS_ALLOW_HTTP': 'true',
                   'AWS_EC2_METADATA_DISABLED': 'true', 'ARCO_STORAGE_BUCKET': 's3://' + BUCKET}
    api_env = {**base_env, **storage_env,
               'ARCO_ENVIRONMENT': 'prod', 'ARCO_API_PUBLIC': 'false', 'ARCO_DEBUG': 'false',
               'ARCO_HTTP_PORT': str(API_PORT), 'ARCO_GRPC_PORT': str(GRPC_PORT),
               'ARCO_JWT_SECRET': JWT_SECRET, 'ARCO_JWT_ISSUER': 'sdk-proof', 'ARCO_JWT_AUDIENCE': 'arco-api',
               'ARCO_TASK_TOKEN_SECRET': TASK_SECRET, 'ARCO_TASK_TOKEN_ISSUER': 'sdk-proof',
               'ARCO_TASK_TOKEN_AUDIENCE': 'arco-worker', 'ARCO_TASK_TOKEN_TTL_SECS': '3600'}
    dispatcher_env = {**base_env, **storage_env,
                      'ARCO_TENANT_ID': TENANT, 'ARCO_WORKSPACE_ID': WORKSPACE,
                      'ARCO_FLOW_PORT': str(DISPATCHER_PORT),
                      'ARCO_FLOW_TASK_TOKEN_SECRET': TASK_SECRET, 'ARCO_FLOW_TASK_TOKEN_ISSUER': 'sdk-proof',
                      'ARCO_FLOW_TASK_TOKEN_AUDIENCE': 'arco-worker', 'ARCO_FLOW_TASK_TOKEN_TTL_SECS': '3600',
                      'ARCO_FLOW_WORKER_TRANSPORT': 'http',
                      'ARCO_FLOW_HTTP_INGRESS_URL': f'http://127.0.0.1:{INGRESS_PORT}/accept',
                      'ARCO_FLOW_HTTP_INGRESS_TOKEN': INGRESS_TOKEN,
                      'ARCO_FLOW_DISPATCH_TARGET_URL': WORKER + '/dispatch',
                      'ARCO_FLOW_WORKER_DISPATCH_SECRET': DISPATCH_SECRET,
                      'ARCO_FLOW_CALLBACK_BASE_URL': API}
    # The SDK processes get API coordinates and a user token only: no storage
    # credentials, endpoint or bucket.
    sdk_env = {**base_env, 'ARCO_FLOW_API_URL': API, 'ARCO_FLOW_API_KEY': user_token(),
               'ARCO_FLOW_TENANT_ID': TENANT, 'ARCO_FLOW_WORKSPACE_ID': WORKSPACE,
               'ARCO_FLOW_WORKER_DISPATCH_SECRET': DISPATCH_SECRET, 'ARCO_FLOW_DEBUG': 'false',
               'PYTHONUNBUFFERED': '1'}
    assert not any(k.startswith(('AWS_', 'GOOGLE_', 'AZURE_')) or k == 'ARCO_STORAGE_BUCKET' for k in sdk_env)

    import boto3
    from botocore.config import Config

    start('s3', [str(Path(sys.executable).with_name('moto_server')), '-H', '127.0.0.1', '-p', str(S3_PORT)], base_env)
    ready(S3)
    s3 = boto3.client('s3', endpoint_url=S3, aws_access_key_id='local-test', aws_secret_access_key='local-test',
                      region_name='us-east-1', config=Config(proxies={}))
    s3.create_bucket(Bucket=BUCKET)
    subprocess.run([str(BIN / 'arco_flow_compactor'), 'provision-workspace'],
                   env={**base_env, **storage_env, 'ARCO_TENANT_ID': TENANT,
                        'ARCO_WORKSPACE_ID': WORKSPACE}, check=True, timeout=30)

    ingress = ThreadingHTTPServer(('127.0.0.1', INGRESS_PORT), Ingress)
    threading.Thread(target=ingress.serve_forever, daemon=True).start()

    project = ROOT / 'project'
    write_project(project)
    start('api', [str(BIN / 'arco-api')], api_env)
    ready(API + '/health')
    start('dispatcher', [str(BIN / 'arco_flow_dispatcher')], dispatcher_env)
    ready(DISPATCHER + '/health')
    start('worker', [ARCO_FLOW, 'worker', '--host', '127.0.0.1', '--port', str(WORKER_PORT),
                     '--root', str(project)], sdk_env, cwd=project)
    ready(WORKER + '/health')

    deployed = subprocess.run([ARCO_FLOW, 'deploy'], env=sdk_env, cwd=project,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60)
    (ROOT / 'cli-deploy.log').write_text(deployed.stdout)
    assert deployed.returncode == 0, deployed.stdout

    # Success: a table is published through the attempt-bound upload route.
    code, envelope, output = run_asset('analytics.daily', sdk_env, project)
    assert code == 0, output
    assert envelope['requiresVisibleOutput'] is True, envelope
    run = request(f"{API}/api/v1/workspaces/{WORKSPACE}/runs/{envelope['runId']}", token=user_token())
    assert run['state'] == 'SUCCEEDED', run
    inspected = request(f"{API}/api/v1/tasks/{quote(envelope['taskId'], safe='')}/publication",
                        token=envelope['taskToken'])
    publication = inspected['publication']
    assert publication['ownerEvidence'] is not None, publication
    expected_key = (f"outputs/{envelope['runId']}/{envelope['taskKey']}/"
                    f"attempt-{envelope['attempt']}-{envelope['attemptId']}/part-00000.parquet")
    assert publication['objectPath'] == expected_key, publication
    stored = s3.get_object(Bucket=BUCKET, Key=f'tenant={TENANT}/workspace={WORKSPACE}/{expected_key}')['Body'].read()
    assert stored[:4] == b'PAR1' and stored[-4:] == b'PAR1'
    assert hashlib.sha256(stored).hexdigest() == publication['checksumSha256']
    assert len(stored) == publication['byteSize']
    log_url = f"{API}/api/v1/workspaces/{WORKSPACE}/runs/{envelope['runId']}/logs"
    log_request = Request(log_url, headers={'Authorization': 'Bearer ' + user_token()})
    with urlopen(log_request, timeout=30) as response:
        assert response.status == 200
        captured = response.read().decode()
        assert 'sdk-proof-task-log-marker' in captured
        assert '[... log truncated ...]' in captured
        assert 'sdk-proof-dropped-log-head' not in captured
    receipt['cases']['taskLogReadable'] = 'passed'
    receipt['cases']['tableOutputSucceeds'] = 'passed'

    # Failure: a required output that the asset did not produce.
    code, envelope, output = run_asset('analytics.empty', sdk_env, project)
    assert code != 0, output
    assert 'FAILED' in output, output
    run = request(f"{API}/api/v1/workspaces/{WORKSPACE}/runs/{envelope['runId']}", token=user_token())
    assert run['state'] == 'FAILED', run
    task = next(t for t in run['tasks'] if t['taskKey'] == 'analytics.empty')
    message = json.dumps(task)
    assert 'must return a pyarrow.Table or pyarrow.RecordBatch' in message, task
    receipt['cases']['missingOutputFails'] = 'passed'

    # Failure: the output is larger than the API's default upload cap.
    code, envelope, output = run_asset('analytics.oversized', sdk_env, project)
    assert code != 0, output
    run = request(f"{API}/api/v1/workspaces/{WORKSPACE}/runs/{envelope['runId']}", token=user_token())
    assert run['state'] == 'FAILED', run
    task = next(t for t in run['tasks'] if t['taskKey'] == 'analytics.oversized')
    assert f'output exceeds the upload limit {DEFAULT_UPLOAD_LIMIT} bytes' in json.dumps(task), task
    oversized_key = (f"tenant={TENANT}/workspace={WORKSPACE}/outputs/{envelope['runId']}/"
                     f"{envelope['taskKey']}/attempt-{envelope['attempt']}-{envelope['attemptId']}/"
                     "part-00000.parquet")
    assert s3.list_objects_v2(Bucket=BUCKET, Prefix=oversized_key).get('KeyCount') == 0
    receipt['cases']['oversizedOutputFails'] = 'passed'

    # Success: a join reads two verified inputs through the input route.
    code, envelopes, output = run_assets('mart.revenue', sdk_env, project, '--include-upstream')
    assert code == 0, output
    by_task = {envelope['taskKey']: envelope for envelope in envelopes}
    assert sorted(by_task) == ['mart.revenue', 'raw.customers', 'raw.orders'], sorted(by_task)
    joined = by_task['mart.revenue']
    assert joined['inputs'] == {'version': 1, 'bindings': [
        {'name': 'raw.customers', 'assetKey': 'raw.customers', 'taskKey': 'raw.customers'},
        {'name': 'raw.orders', 'assetKey': 'raw.orders', 'taskKey': 'raw.orders'},
    ]}, joined['inputs']
    assert by_task['raw.orders']['inputs'] == {'version': 1, 'bindings': []}
    run = request(f"{API}/api/v1/workspaces/{WORKSPACE}/runs/{joined['runId']}", token=user_token())
    assert run['state'] == 'SUCCEEDED', run
    inspected = request(f"{API}/api/v1/tasks/{quote(joined['taskId'], safe='')}/publication",
                        token=joined['taskToken'])
    table = stored_table(s3, inspected['publication'])
    assert table.column('region').to_pylist() == ['eu', 'us'], table
    assert table.column('amount_sum').to_pylist() == [13.5, 3.0], table
    receipt['cases']['joinReadsInputs'] = 'passed'

    # Failure: the input's upstream publishes no output.
    code, envelopes, output = run_assets('mart.audited', sdk_env, project, '--include-upstream')
    assert code != 0, output
    reader = next(envelope for envelope in envelopes if envelope['taskKey'] == 'mart.audited')
    assert reader['inputs']['bindings'][0]['name'] == 'raw.audit', reader['inputs']
    run = request(f"{API}/api/v1/workspaces/{WORKSPACE}/runs/{reader['runId']}", token=user_token())
    assert run['state'] == 'FAILED', run
    task = next(t for t in run['tasks'] if t['taskKey'] == 'mart.audited')
    message = json.dumps(task)
    assert 'Input raw.audit of asset mart.audited cannot be read' in message, task
    assert 'publishes_output=False' in message, task
    assert task['attempt'] == 1, task
    receipt['cases']['unreadableInputFails'] = 'passed'

    receipt['status'] = 'passed'
finally:
    for process in reversed(processes):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
    for log in logs:
        log.close()
    if ROOT.exists():
        shutil.rmtree(ROOT / 'project', ignore_errors=True)
        (ROOT / 'receipt.json').write_text(json.dumps(receipt, indent=2, sort_keys=True))
    print(json.dumps(receipt, sort_keys=True))
if receipt['status'] != 'passed':
    raise SystemExit(1)
