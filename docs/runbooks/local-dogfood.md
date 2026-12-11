# Local Flow dogfood stack

> **Local only. Not zero-idle. Not a durable wake.**
> The stack runs a resident driver that polls the Flow controllers. It is a
> developer tool for running DAGs on one machine. It is not a production wake
> adapter, a durable timer, or a deployment pattern. Production wake-up
> belongs to the stage 2 and 3 activation design: a bounded workspace
> activation that commits its next wake together with accepted state, a
> managed delivery adapter, and an independent repair sweep. That design is
> not implemented yet; stage 2 replaces this driver.

One command starts the components needed for the local DAG on loopback,
deploys the two-step example, and keeps a resident driver ticking the
controllers. The example needs neither timer ingest nor an external cron or
manual `/run` call.

## Start the stack

You need Rust 1.95+, `protoc` and [uv](https://docs.astral.sh/uv/). No Docker,
cloud account or credentials are required.

```bash
uv run scripts/flow_dogfood_stack.py
```

The managed emulator starts empty and the launcher provisions its Flow workspace before starting writers. For an existing external emulator, provision a newly allocated workspace first using the [Flow provisioning procedure](control-plane-repair-and-dark-launch.md#provisioning-a-flow-workspace).

This builds the packaged binaries with Cargo, starts the stack, deploys
`scripts/flow_dogfood/project`, prints the coordinates, and runs until
`Ctrl-C`. To also run the example DAG once after startup:

```bash
uv run scripts/flow_dogfood_stack.py --run-dag
```

To run the DAG yourself, use the commands the stack prints:

```bash
source target/flow-dogfood/<timestamp>/sdk.env
cd target/flow-dogfood/<timestamp>/project
arco-flow run dogfood.summary --include-upstream --wait
```

`arco-flow` here is the console script in the stack's uv environment; the
stack prints its full path. Any `arco-flow` built from `python/arco` works
too.

The stack serves a copy of `scripts/flow_dogfood/project` from the state
directory, so the SDK's local state (`.arco-flow/`) never lands in the source
tree. Edit and redeploy that copy, or pass `--project DIR` to serve and
deploy a project of your own in place.

Useful options:

| Option | Default | Purpose |
| --- | --- | --- |
| `--bin-dir DIR` | build with Cargo | Use prebuilt binaries from this checkout |
| `--state-dir DIR` | `target/flow-dogfood/<timestamp>` | Logs, ingress spool, `sdk.env`, `stack.json`; must not exist |
| `--port-base N` | `5380` | First of nine consecutive loopback ports |
| `--driver-interval S` | `2.0` | Seconds between driver passes |
| `--project DIR` | a copy of the example project | SDK project the worker serves and the stack deploys |
| `--s3-endpoint URL` | run Moto | Use an external S3-compatible emulator instead |
| `--no-deploy` | deploy | Skip `arco-flow deploy` |

## What runs

| Component | Port (default) | Notes |
| --- | --- | --- |
| `arco-api` | 5380 (gRPC 5387) | Bound to `127.0.0.1`; private posture; HS256 user tokens from a generated secret |
| `arco_flow_dispatcher` | 5381 | `ARCO_FLOW_WORKER_TRANSPORT=http` |
| `arco_flow_sweeper` | 5382 | Same queue settings as the dispatcher |
| `arco_flow_automation_reconciler` | 5383 | Schedules, sensors, backfills and run requests |
| `arco_flow_compactor` | 5384 | Every writer compacts through it |
| Operator HTTP ingress | 5385 | In the launcher process; see below |
| Python SDK worker (`arco-flow worker`) | 5386 | Serves the project; holds no storage credentials |
| S3 emulator (Moto) | 5388 | Bucket `arco-dogfood`; in memory |
| Resident driver | none | `scripts/flow_local_driver.py` |

The state directory holds a log per component under `logs/`, the ingress
spool under `ingress/`, the served `project/` copy, `sdk.env` (API URL, user
token, tenant and workspace; mode 0600) and `stack.json` (addresses and
process IDs, no secrets).

Ctrl-C cancels startup or stops a running stack. A second Ctrl-C does not
interrupt cleanup. If the launcher was forcibly killed, check the `pids`
map in `stack.json` (or the launcher's startup log if this file was not yet
written). Confirm each PID still belongs to this stack with
`ps -p <pid> -o pid=,command=`, then send `kill -TERM <pid>` to any matching
child still running. The ingress lives in the launcher and has no separate PID.

Every secret (API JWT secret, task-token secret, compactor internal-auth
secret, ingress token, worker dispatch secret) is generated at startup. The
generated tokens expire after seven days; restart the stack to renew them.
Child processes start from an environment cleared of `ARCO_*`, `AWS_*`,
`GOOGLE_*`, `GCP_*`, `AZURE_*`, `CLOUDSDK_*` and proxy variables, so no
ambient cloud credential reaches them.

### Authentication between components

Each component authenticates the way it does in a deployment, through its
existing configuration. There is no bypass.

- **Users and the SDK** call `arco-api` with an HS256 JWT signed by the
  generated `ARCO_JWT_SECRET`.
- **Workers** use the per-dispatch task token for callbacks and output
  uploads. The dispatcher signs those with the generated task-token secret,
  and the worker checks the generated dispatch secret on every delivery.
- **The compactor** enforces internal auth on `/compact`, `/export`, `/restore`, `/legacy/salvage-rebuild` and
  `/internal/reconcile`. The stack uses the explicit local-development posture
  `ARCO_INTERNAL_AUTH_ALLOW_HS256=true` with a generated secret, instead of a
  JWKS. Writers send a generated token through the compaction client's
  `http://bearer:<token>@host` URL form.
- **The ingress** accepts only the generated ingress token and delivers only
  to the configured worker URL.
- **The controllers' `POST /run` routes** have no application-level auth.
  A deployment must restrict those routes to authorized callers at its
  ingress. The stack uses loopback as its local boundary instead. The
  launcher binds all Flow listeners to `127.0.0.1` with `ARCO_FLOW_BIND_IP`,
  without changing the packaged binaries' default. The driver sends no
  credential and refuses non-loopback URLs. Run only on a trusted machine,
  since other local processes can reach the controllers.

## The resident driver

`scripts/flow_local_driver.py` calls `POST /run` on the automation
reconciler, the sweeper and the dispatcher, in that order, then waits
`--interval` seconds and repeats.

- **Retries.** Transport errors, `429` and `5xx` are retried with capped
  exponential backoff and jitter (`--max-attempts`, default 4;
  `--initial-backoff` 0.5 s; `--max-backoff` 5 s). Other `4xx` and non-JSON
  bodies are not retried. A failure is logged as an error with the status and
  body excerpt, and the next controller in the pass still runs. The next pass
  retries.
- **Logging.** It logs every non-idle controller summary at `INFO`, idle
  passes at `DEBUG` (`--verbose`), and a liveness line each minute. It never
  hides a failure.
- **Shutdown.** `SIGTERM` or `SIGINT` lets the current call finish, abandons
  pending retries, logs `driver stopped cleanly` and exits 0. A second signal
  exits immediately with status 1.
- **`--once`.** One pass, then exit: 0 if every controller call succeeded,
  1 otherwise. Use it in tests or to nudge a stack by hand.

It has no state. While it is stopped, in-flight tasks can still finish, but
no new controller pass dispatches, retries or fires scheduled work. After a
restart the controllers re-read object-backed state and run overdue work.

The compactor needs no tick: each append compacts its own events through it.
Orchestration repair (`POST /internal/reconcile`) stays an operator action,
as in a deployment; its resident repair loop is disabled by default.

### Run it on its own

Against any loopback controllers:

```bash
uv run scripts/flow_local_driver.py \
  --automation-url http://127.0.0.1:5383 \
  --sweeper-url http://127.0.0.1:5382 \
  --dispatcher-url http://127.0.0.1:5381 \
  --interval 2
```

It needs only the Python standard library, so `python3
scripts/flow_local_driver.py` works the same.

## The local operator ingress

The packaged dispatcher and sweeper in HTTP mode post each dispatch to an
operator ingress (see
[the operator-owned dispatcher runbook](operator-owned-flow-dispatcher.md)).
The stack's ingress follows that contract:

- It writes the named task to `ingress/pending/` with mode 0600 in a 0700
  directory, syncs the file and the directory, and only then answers `202`.
- A task ID it has already accepted gets `409`, and a full spool
  (1000 pending tasks) gets `429`.
- It refuses any `targetUrl` other than the worker's dispatch route, so it
  cannot relay elsewhere.

A pool of four delivery threads pushes each task to the worker. Connection
errors, `429`, `503` (the worker's retry-later answer) and other `5xx`
responses are retried up to 20 times with backoff capped at 30 seconds. A
task that exhausts its attempts, or that the worker refuses with another
`4xx`, moves to `ingress/dead/` and is logged as an error. Once the task has
been stuck in dispatch past the sweeper's threshold (minutes, not seconds),
the sweeper re-dispatches it under a new, repair-scoped task ID, which the
ingress accepts as a new task.

It is a local queue, not a qualified one. It recovers `pending/` tasks only
when it restarts on the same state directory, and the launcher always starts
a fresh one.

## The example DAG

`scripts/flow_dogfood/project/assets/pipeline.py` defines `dogfood.events`
(a source) and `dogfood.summary` (downstream). Both return a `pyarrow.Table`,
which the worker uploads through the attempt-bound output route, and both
require a verified output.

Today the SDK records a dependency only from an `AssetIn[...]` parameter, and
the worker does not yet run assets with inputs. Until SDK asset inputs land,
the example records the edge on the downstream definition, so Arco plans and
orders the two tasks, and the downstream recomputes from the same rows
instead of reading the upstream output.

The representative DAG (two sources, a join and a partitioned aggregate)
replaces this example once SDK asset inputs and the output publication gate
(downstream release only after an owner-verified upstream output) merge.

The restart proof holds the source in `RUNNING` until it has stopped the
driver, then releases the source so its callbacks can complete.

## Use another S3 emulator

The stack uses Moto by default, like the Flow process proofs. To use the
MinIO-compatible emulator from `docker-compose.yml` instead:

```bash
docker compose up -d --wait minio-init
uv run scripts/flow_dogfood_stack.py \
  --s3-endpoint http://127.0.0.1:9000 \
  --s3-access-key-id arco-emulator \
  --s3-secret-access-key arco-emulator-password
```

The endpoint must be loopback. The stack creates the `arco-dogfood` bucket if
it is missing. Unlike Moto, the data outlives the stack.

## Proof

`crates/arco-flow/tests/local_dogfood_proof.py` starts this stack with
prebuilt binaries and checks, with no `/run` call of its own:

- a `dogfood.events` → `dogfood.summary` run reaches `SUCCEEDED`, and
  `arco-flow run --wait` exits 0;
- the driver, stopped with `SIGTERM` while the source runs, exits 0; the
  source still completes, but nothing else is dispatched until the driver
  restarts, after which the run completes;
- the downstream starts only after the source succeeded;
- both tasks have owner-verified publications whose stored Parquet matches
  the descriptor and the expected rows;
- every stack listener accepts loopback TCP connections and refuses them
  on the host's non-loopback IPv4 address when one is available;
- neither resident driver process logs an error, and the separate post-run
  `flow_local_driver.py --once` makes exactly one call per controller and exits 0.

It runs in the `Independent Integration Profile` workflow. To run it locally:

```bash
cargo build --locked -p arco-api -p arco-flow --bin arco-api \
  --bin arco_flow_dispatcher --bin arco_flow_sweeper \
  --bin arco_flow_automation_reconciler --bin arco_flow_compactor
target_dir="$(cargo metadata --locked --no-deps --format-version 1 | \
  python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
uv run --no-project --python 3.11 --with-editable './python/arco[parquet]' \
  --with 'moto[server]==5.2.3' --with 'boto3==1.43.110' \
  python crates/arco-flow/tests/local_dogfood_proof.py "$target_dir/debug" "$(mktemp -d)/proof"
```

If you use a shared Cargo target helper, use it for both the build and
metadata commands.

The unit tests for the driver and the ingress run with the standard library:

```bash
python3 -m unittest discover -s scripts/tests -p 'test_flow_*.py'
```

## Troubleshooting

| Symptom | Check |
| --- | --- |
| A run stays queued | Is the driver running? `logs/driver.log` shows each pass and any failing controller. |
| Driver logs `HTTP 500` from the dispatcher | `logs/dispatcher.log` and the ingress lines in the launcher output; a full or failing ingress shows there. |
| A task is dispatched but never runs | `ingress/dead/` and the launcher's ingress errors; `logs/worker.log`. |
| Compaction errors with `401` | The generated internal token expired (seven days); restart the stack. |
| The launcher exits after startup | It stops the whole stack when any component exits and prints that component's last log lines. |
