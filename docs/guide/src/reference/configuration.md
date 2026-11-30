# Configuration Reference

This page summarizes the main runtime configuration surfaces. Environment-variable specifics live with each service implementation.

## API Service

Canonical config source:

- `crates/arco-api/src/config.rs`

Representative variables include:

- Core runtime: `ARCO_HTTP_PORT`, `ARCO_GRPC_PORT`, `ARCO_ENVIRONMENT`, `ARCO_API_PUBLIC`
- Auth/JWT: `ARCO_JWT_*`
- Storage and compaction wiring: `ARCO_STORAGE_BUCKET`, `ARCO_COMPACTOR_URL`, `ARCO_ORCH_COMPACTOR_URL`
- Catalog feature flags: `ARCO_ICEBERG_*`, `ARCO_UNITY_CATALOG_*`
- Lifecycle: `ARCO_SHUTDOWN_TIMEOUT_SECONDS`, `ARCO_METRICS_ADDR` (see [Service Lifecycle](#service-lifecycle))

## Flow Services

Dispatcher/sweeper/compactor binaries consume environment-driven configuration under:

- `crates/arco-flow/src/bin/arco_flow_dispatcher.rs`
- `crates/arco-flow/src/bin/arco_flow_sweeper.rs`
- `crates/arco-flow/src/bin/arco_flow_compactor.rs`

Common required values include tenant/workspace IDs, storage bucket, target URLs, and cloud queue settings.

## Service Lifecycle

Canonical config source:

- `crates/arco-core/src/lifecycle.rs`

These variables apply to every long-running service binary: `arco-api`,
`arco-compactor serve`, `arco_flow_dispatcher`, `arco_flow_sweeper`,
`arco_flow_timer_ingest`, `arco_flow_automation_reconciler`,
`arco_flow_compactor` and `arco_flow_worker`. Both are validated at startup;
an invalid value stops the process before any listener binds.

| Variable | Default | Meaning |
|---|---|---|
| `ARCO_SHUTDOWN_TIMEOUT_SECONDS` | `30` | Drain deadline after `SIGTERM` or `SIGINT`, in whole seconds from 1 to 3600. |
| `ARCO_METRICS_ADDR` | unset (off) | `IP:PORT` of the internal operations listener, for example `127.0.0.1:9464` or `[::1]:9464`. Host names are rejected. Port 0 binds an ephemeral port, which is logged as `ops_addr`. |

Shutdown sequence on `SIGTERM` or `SIGINT`:

1. One drain deadline starts when the signal arrives:
   `ARCO_SHUTDOWN_TIMEOUT_SECONDS` later. A signal during startup, for
   example while cloud credentials are being discovered, abandons the startup
   and the process exits 0 without serving.
2. The service listeners stop accepting connections, so new connections are
   refused. This covers the API's HTTP and gRPC listeners. Idle keep-alive
   connections close at once. Busy connections close after their in-flight
   requests finish, including in-flight gRPC calls.
3. Background loops start no new cycle, even when a tick is due at the same
   moment. A compaction cycle or repair pass that is already running, or a
   `POST /compact` cycle that was accepted, finishes first. New
   `POST /compact` and worker `/dispatch` requests get 503.
4. At the deadline, the connections, requests and background cycles still
   running are cancelled, and their clients see the connection close. Commit
   and publication paths use compare-and-swap and idempotent replay, so a
   cancelled request is safe to retry.
5. The process exits 0. A second signal exits immediately with status 1.

Set the drain deadline below your platform's grace period, which is the time
between `SIGTERM` and a forced kill. Otherwise the platform kills the process
before the drain finishes.

### Worker dispatches

`arco_flow_worker` splits a `/dispatch` into two phases:

- **Before the first durable write** (scope validation and the `started`
  callback), the dispatch may be abandoned. Once shutdown begins, new
  dispatches are refused with 503, so the dispatcher redelivers them. The
  drain deadline cancels a dispatch that has not reached its first write.
- **From the first data-file write through the completion callback**, the
  dispatch is a critical section. The drain deadline never cancels it, and its
  connection stays open, so the dispatcher still gets the response. Each API
  request inside it has a 60-second timeout, and the process exits as soon as
  the critical section ends.

A hard kill (`SIGKILL`, or the platform's grace period expiring) can still
interrupt a critical section. This hazard predates graceful shutdown. A
redelivered dispatch then fails at its `DoesNotExist` data write, and its
Delta commit would use a fresh idempotency key. Making redelivery resume the
interrupted dispatch is separate, tracked work.

### Control-store worker

`arco_control_store_worker` honours the same deadline. A run that finishes
before the deadline exits with its normal status. A run still going at the
deadline exits non-zero, so the scheduler records an incomplete run. This is
safe because the worker persists a maintenance job's identity under `locks/`
before it activates the job. The next run therefore resumes that exact job
first, or recovers it when it cannot resume directly, as it does after a kill
(`docs/runbooks/control-store-worker.md`). The job serves no listener and
ignores `ARCO_METRICS_ADDR`.

### Internal operations listener

When `ARCO_METRICS_ADDR` is set, each service also serves these routes on that
address:

- `GET /metrics`: Prometheus text. `arco-api` serves it in every posture,
  including `Posture::Public`, where the API listener keeps returning 404.
  Every service applies the `ARCO_METRICS_SECRET` gate when it is set, and
  accepts `X-Metrics-Secret: <secret>` or `Authorization: Bearer <secret>`.
  `arco-api` and the Flow binaries answer 401 without the secret, and
  `arco-compactor` keeps its existing 403.
- `GET /health`: liveness, always 200.
- `GET /ready`: the service's readiness check. It returns
  `503 {"ready":false,"message":"shutting down"}` once a shutdown signal has
  arrived. This listener keeps accepting until the main drain ends, so probes
  and scrapes keep working while the service drains. It shares the same drain
  deadline.

Bind it to an internal interface only: loopback, a pod or private network
address, or a port your ingress and load balancer do not expose. `/metrics` is
a high-cardinality, scrape-amplifiable surface. See
`docs/runbooks/metrics-access.md`.

The Flow service binaries also serve `GET /ready` on their main listener. It
returns 200 while serving and does not probe storage. During a drain the main
listener is closed, so readiness probes against it fail to connect. Point
readiness probes at the operations listener if they should see an explicit
`503 shutting down` for the whole drain.

### Container healthcheck

`arco-api` and `arco-compactor` include a `healthcheck` subcommand, so images
need no `curl`:

```bash
arco-api healthcheck [--ready] [--addr HOST:PORT | --port PORT] [--timeout-secs N]
arco-compactor healthcheck [--ready] [--addr HOST:PORT | --port PORT] [--timeout-secs N]
```

It probes `GET /health`, or `GET /ready` with `--ready`. With neither
`--addr` nor `--port`, it targets `127.0.0.1` at the service port:
`ARCO_HTTP_PORT` (default 8080) for the API and `ARCO_COMPACTOR_PORT`
(default 8081) for the compactor. `--addr` and `--port` are mutually
exclusive. The default timeout is 3 seconds and may be 1 to 60. It reads no
other configuration.

| Exit code | Meaning |
|---|---|
| 0 | The endpoint answered 2xx. |
| 1 | Any other status, an unreachable endpoint, or a probe timeout. |
| 2 | Invalid arguments, the same code `clap` uses. |

## CLI

Canonical config source:

- `crates/arco-cli/src/lib.rs`

Primary variables:

- `ARCO_API_URL`
- `ARCO_WORKSPACE_ID`
- `ARCO_API_TOKEN`

## Compactor

Canonical config source:

- `crates/arco-compactor/src/main.rs`

Service mode and one-shot mode both support environment-based defaults for tenant/workspace scope, storage, cadence, and health thresholds. Service mode also honours the [service lifecycle](#service-lifecycle) variables.

## Repository Automation

- `tools/xtask/src/main.rs` contains repository checks, ADR/parity validation, and hygiene gates.
