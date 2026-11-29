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
| `ARCO_SHUTDOWN_TIMEOUT_SECONDS` | `30` | Drain window after `SIGTERM` or `SIGINT`, in whole seconds from 1 to 3600. |
| `ARCO_METRICS_ADDR` | unset (off) | `IP:PORT` of the internal operations listener, for example `127.0.0.1:9464` or `[::1]:9464`. Port 0 and host names are rejected. |

Shutdown sequence on `SIGTERM` or `SIGINT`:

1. The service listeners stop accepting connections; new connections are
   refused. This covers the API's HTTP and gRPC listeners.
2. Background loops start no new cycle; the compactor's running compaction
   cycle and repair pass finish first.
3. In-flight requests and the running cycle get up to
   `ARCO_SHUTDOWN_TIMEOUT_SECONDS` to finish. Work still running after that
   is abandoned. Commit and publication paths use compare-and-swap and
   idempotent replay, so an abandoned request is safe to retry.
4. The process exits 0. A second signal exits immediately with status 1.

Set the drain window below your platform's grace period, which is the time
between `SIGTERM` and a forced kill. Otherwise the platform kills the process
before the drain finishes.

The `arco_control_store_worker` job honours the drain window too: a run that
finishes within it exits with its normal status. A run still going when the
window closes exits non-zero, and the next run resumes from the persisted job
identity. The job serves no listener and ignores `ARCO_METRICS_ADDR`.

### Internal operations listener

When `ARCO_METRICS_ADDR` is set, each service also serves these routes on that
address:

- `GET /metrics`: Prometheus text. `arco-api` serves it in every posture,
  including `Posture::Public`, where the API listener keeps returning 404.
  `arco-api` and `arco-compactor` apply their existing `ARCO_METRICS_SECRET`
  gate here as well.
- `GET /health`: liveness, always 200.
- `GET /ready`: the service's readiness check. It returns
  `503 {"ready":false,"message":"shutting down"}` once a shutdown signal has
  arrived. The listener stays up until the main drain ends, so probes and
  scrapes keep working while the service drains.

Bind it to an internal interface only: loopback, a pod or private network
address, or a port your ingress and load balancer do not expose. `/metrics` is
a high-cardinality, scrape-amplifiable surface. See
`docs/runbooks/metrics-access.md`.

The Flow service binaries also serve `GET /ready` on their main listener. It
returns 200 while serving and 503 once a shutdown signal has arrived. It does
not probe storage.

### Container healthcheck

`arco-api` and `arco-compactor` include a `healthcheck` subcommand, so images
need no `curl`:

```bash
arco-api healthcheck [--ready] [--addr HOST:PORT | --port PORT] [--timeout-secs N]
arco-compactor healthcheck [--ready] [--addr HOST:PORT | --port PORT] [--timeout-secs N]
```

It probes `GET /health`, or `GET /ready` with `--ready`, on `127.0.0.1` at
the service port: `ARCO_HTTP_PORT` (default 8080) for the API and
`ARCO_COMPACTOR_PORT` (default 8081) for the compactor. The default timeout
is 3 seconds and may be 1 to 60. It exits 0 on a 2xx response. It exits 1 on
any other status, when the endpoint is unreachable, when the probe times out,
or when an argument is invalid. It reads no other configuration.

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
