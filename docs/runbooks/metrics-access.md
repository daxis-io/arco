# Runbook: Metrics Access

## Scope

This runbook documents the metrics access strategy for:

- The Arco API service (`crates/arco-api/`)
- The Arco compactor service (`crates/arco-compactor/`)

It focuses on how `/metrics` is exposed (or intentionally not exposed) in different deployment postures, and what operators should do to collect metrics safely.

## Decision Summary

- API `/metrics` is intentionally unavailable on the API listener in `Posture::Public` (HTTP 404) to prevent exposing attacker-amplifiable, high-cardinality metrics surfaces on a public endpoint.
- API `/metrics` remains available in `Posture::Dev` and `Posture::Private` where the service is not publicly reachable. It is gated by `ARCO_METRICS_SECRET` when that is set.
- Every service binary can serve `/metrics`, `/health` and `/ready` on a separate internal operations listener (`ARCO_METRICS_ADDR`, off by default). In `Posture::Public` this is the scrape path for API metrics. See [Internal operations listener](#internal-operations-listener-arco_metrics_addr).
- Compactor `/metrics` is mounted with an optional auth gate in code, and is protected via infrastructure controls:
  - Internal-only ingress
  - Invoker access control on the hosting platform (restrict which principals can invoke the service)

Implementation references:

- API `/metrics` gating: `crates/arco-api/src/server.rs`
- API metrics exporter and `/metrics` handler: `crates/arco-api/src/metrics.rs`
- Compactor `/metrics` route: `crates/arco-compactor/src/main.rs`
- Deployment requirements: `docs/guide/src/operations/deploying.md`

## API: `/metrics` Behavior By Posture

Source: `crates/arco-api/src/server.rs` (handler and router wiring).

| Posture | Reachability intent | GET /metrics |
|---|---|---|
| Dev | local/CI, not internet-facing | 200 OK (Prometheus text) |
| Private | internal deployment, not internet-facing | 200 OK (Prometheus text) |
| Public | internet-facing | 404 Not Found |

Notes:

- The API currently exports Prometheus-formatted metrics via the `metrics_exporter_prometheus` recorder (`crates/arco-api/src/metrics.rs`).
- In `Posture::Public`, the API listener never serves `/metrics`. Enable the internal operations listener to scrape a public API.

## Compactor: `/metrics` Access Model

Source: `crates/arco-compactor/src/main.rs` (router wiring).

The compactor supports two layers of `/metrics` protection:

### Layer 1: Infrastructure Controls (Primary)

- Deploy the compactor with internal-only ingress, so only trusted networks can reach it.
- Use the hosting platform's invoker access control to restrict who can invoke the service (for example, scheduled triggers present OIDC tokens).

### Layer 2: Code-Level Secret Gate (Defense-in-Depth)

For environments where infrastructure controls are insufficient or as additional defense-in-depth, the compactor supports an optional shared-secret header gate:

```bash
# Enable metrics gate by setting the secret
export ARCO_METRICS_SECRET="your-shared-secret"
arco-compactor serve --port 8081
```

When `ARCO_METRICS_SECRET` is set to a non-empty value:
- Requests to `/metrics` must include the secret via either:
  - `X-Metrics-Secret: <secret>` header (custom header), or
  - `Authorization: Bearer <secret>` header (standard Bearer auth)
- Authorization header must use the `Bearer` prefix (case-sensitive)
- Requests without a valid header receive HTTP 403 Forbidden
- Empty/whitespace values are treated as unset, so `/metrics` behaves as before (open access)

Example scrape configuration with secret (Prometheus-native):

```yaml
# prometheus.yml - uses standard Authorization: Bearer header
scrape_configs:
  - job_name: 'arco-compactor'
    static_configs:
      - targets: ['compactor:8081']
    authorization:
      type: Bearer
      credentials: 'your-shared-secret'
```

Example scrape configuration with secret (OpenTelemetry Collector):

```yaml
receivers:
  prometheus:
    config:
      scrape_configs:
        - job_name: arco-compactor
          metrics_path: /metrics
          static_configs:
            - targets: ["arco-compactor:8081"]
          authorization:
            type: Bearer
            credentials: ${env:ARCO_METRICS_SECRET:-}
```

Or via curl (either header works):

```bash
# Using Authorization: Bearer (Prometheus-compatible)
curl -H "Authorization: Bearer your-shared-secret" http://compactor:8081/metrics

# Using X-Metrics-Secret (custom header)
curl -H "X-Metrics-Secret: your-shared-secret" http://compactor:8081/metrics
```

Operational implication:

- Where the platform provides internal-only ingress and invoker access control: rely primarily on those infrastructure controls
- Where it does not, or for defense-in-depth: set `ARCO_METRICS_SECRET` and configure collectors accordingly

## Residual Risk: Deployments Without Ingress Controls

If the compactor is deployed without internal-only ingress and invoker access control (or equivalent controls), `/metrics` may become reachable without authentication.

Residual risks include:

- Unauthenticated metrics exposure to untrusted networks
- Increased attack surface for resource exhaustion (scrape amplification)
- Information disclosure via metric names/labels

Required mitigations in those environments:

- Ensure the compactor listener is only reachable from a trusted network segment.
- Prefer an internal load balancer / ingress that enforces authentication and rate limits.
- If untrusted scrapes are possible, enforce an explicit scrape rate limit at the ingress/LB (treat `/metrics` as a DoS surface).
- Do not expose `/metrics` directly on a public interface.

## Internal operations listener (`ARCO_METRICS_ADDR`)

Source: `crates/arco-core/src/lifecycle.rs` (settings), with the per-service routers in `crates/arco-api/src/server.rs`, `crates/arco-compactor/src/main.rs` and `crates/arco-flow/src/service.rs`.

Setting `ARCO_METRICS_ADDR` to an `IP:PORT` literal starts a second listener on that address in `arco-api`, `arco-compactor serve`, every Flow service binary and `arco_flow_worker`. It serves:

| Route | Behavior |
|---|---|
| `GET /metrics` | Prometheus text, in every posture. When `ARCO_METRICS_SECRET` is set, every service requires it (`X-Metrics-Secret: <secret>` or `Authorization: Bearer <secret>`). `arco-api` and the Flow binaries answer 401 without the secret; `arco-compactor` keeps its existing 403. |
| `GET /health` | Liveness, always 200. |
| `GET /ready` | The service's readiness check, or `503 shutting down` once a shutdown signal has arrived. |

The listener is off by default. Startup fails if the address is invalid or cannot be bound. Port 0 binds an ephemeral port, logged as `ops_addr` in the startup line.

Network requirement: bind it to an internal interface only. Use loopback for a sidecar collector, or a pod or private network address that no ingress, load balancer or public port mapping exposes. Do not publish this port the way the API port is published. Treat it like the compactor's `/metrics`, a scrape-amplifiable surface. Setting `ARCO_METRICS_SECRET` adds a code-level gate as defense in depth.

The listener keeps accepting until the process exits. While the service drains, `/ready` returns 503 and `/metrics` stays scrapeable, so the drain itself is observable. The process exits when the drain completes, or at the drain deadline (`ARCO_SHUTDOWN_TIMEOUT_SECONDS` after the signal) after logging what was still in flight.

Example (public API, collector in the same private network):

```bash
export ARCO_API_PUBLIC=true
export ARCO_METRICS_ADDR=10.0.0.12:9464        # private interface, not exposed by the ingress
export ARCO_METRICS_SECRET="your-shared-secret"  # optional defense in depth
```

```yaml
scrape_configs:
  - job_name: arco-api
    static_configs:
      - targets: ['10.0.0.12:9464']
    authorization:
      type: Bearer
      credentials: 'your-shared-secret'
```

## Operational Guidance: Public Deployments

### What changes in Public posture

- API `/metrics` returns 404 on the API listener in `Posture::Public`. Scrape the internal operations listener (`ARCO_METRICS_ADDR`) instead.
- Compactor `/metrics` is intended to remain private (internal-only) and can still be scraped internally if the network path exists.

### Recommended collection strategy

For deployments that must run the API in `Posture::Public`, treat metrics collection as a push pipeline (OTLP) rather than direct Prometheus scraping of the public API.

Collector reference:

- Baseline collector config: `monitoring/otel-collector.yaml`

Important reality check:

- The checked-in `monitoring/otel-collector.yaml` configures both a Prometheus receiver and an OTLP receiver; the metrics pipeline accepts either.
- The API currently exports Prometheus metrics only (`crates/arco-api/src/metrics.rs`) and does not provide an OTLP metrics exporter.

As a result, collecting API metrics in `Posture::Public` requires one of the following operational approaches:

1. Preferred today: enable the internal operations listener (`ARCO_METRICS_ADDR`) on a private interface and scrape it from a trusted network. See above.
2. Future-facing: add OTLP metric export from services and configure the collector to receive OTLP.
3. Alternative (private-only): keep the API in `Posture::Private` (not internet-facing) so an internal collector can scrape `/metrics` on the API listener.

### OTLP push pipeline (operator steps)

This is the intended model for public deployments:

1. Run an OpenTelemetry Collector reachable only from trusted networks.
2. Configure services to export metrics via OTLP to that collector.
3. Export from the collector to the destination backend (any OTLP-compatible backend).

A minimal collector adjustment (example only) looks like:

```yaml
receivers:
  otlp:
    protocols:
      grpc:
      http:

service:
  pipelines:
    metrics:
      receivers: [otlp]
      exporters: [otlp]
```

Use `monitoring/otel-collector.yaml` as the baseline and extend it with an OTLP receiver and an OTLP-based metrics pipeline appropriate for your environment.

### Internal scraping for compactor

Even in public API deployments, you can typically keep scraping compactor metrics internally if:

- The compactor remains internal-only, and
- Only trusted principals can invoke it (the platform's invoker access control), and
- Your collector runs in the same private network context.

## Troubleshooting

- API in Public posture returns 404 for `/metrics`:
  - This is expected on the API listener. Do not treat it as an outage. Scrape `ARCO_METRICS_ADDR` instead.
- Internal operations listener unreachable:
  - Check that `ARCO_METRICS_ADDR` names an address the collector can route to. A loopback address is reachable only from the same host or pod. The startup log line `internal operations listener enabled` confirms the bind.
- Compactor metrics unexpectedly reachable from the internet:
  - Treat as a security incident. Verify the deployment's ingress settings, invoker access control and any external load balancers.
