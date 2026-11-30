# Runbook: Metrics Access

## Scope

This runbook documents the metrics access strategy for:

- The Arco API service (`crates/arco-api/`)
- The Arco compactor service (`crates/arco-compactor/`)

It focuses on how `/metrics` is exposed (or intentionally not exposed) in different deployment postures, and what operators should do to collect metrics safely.

## Decision Summary

- API `/metrics` is intentionally unavailable in `Posture::Public` (HTTP 404) to prevent exposing attacker-amplifiable, high-cardinality metrics surfaces on a public endpoint.
- API `/metrics` remains available (unauthenticated) in `Posture::Dev` and `Posture::Private` where the service is not publicly reachable.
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
- In `Posture::Public`, the API does not provide an alternate authenticated metrics endpoint; it is simply not available via HTTP.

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

## Operational Guidance: Public Deployments

### What changes in Public posture

- API `/metrics` returns 404 in `Posture::Public` and cannot be scraped, even from internal networks.
- Compactor `/metrics` is intended to remain private (internal-only) and can still be scraped internally if the network path exists.

### Recommended collection strategy

For deployments that must run the API in `Posture::Public`, treat metrics collection as a push pipeline (OTLP) rather than direct Prometheus scraping of the public API.

Collector reference:

- Baseline collector config: `monitoring/otel-collector.yaml`

Important reality check:

- The checked-in `monitoring/otel-collector.yaml` configures both a Prometheus receiver and an OTLP receiver; the metrics pipeline accepts either.
- The API currently exports Prometheus metrics only (`crates/arco-api/src/metrics.rs`) and does not provide an OTLP metrics exporter.

As a result, collecting API metrics in `Posture::Public` requires one of the following operational approaches:

1. Preferred (future-facing): Add OTLP metric export from services and configure the collector to receive OTLP.
2. Alternative (private-only): Keep API in `Posture::Private` (not internet-facing) so an internal collector can scrape `/metrics`.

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
  - This is expected. Do not treat it as an outage; use a public-safe metrics strategy instead.
- Compactor metrics unexpectedly reachable from the internet:
  - Treat as a security incident. Verify the deployment's ingress settings, invoker access control and any external load balancers.
