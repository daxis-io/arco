# Monitoring

Provider-neutral observability assets for Arco:

- `dashboard.json`: Grafana dashboard for API, compactor, GC, and storage metrics.
- `alerts.yaml`: Prometheus alert rules (PromQL). Each rule's `runbook_url`
  names a runbook under `docs/runbooks/`.
- `tests/*.test.yaml`: `promtool` drills for the alert rules.
- `otel-collector.yaml`: OpenTelemetry Collector config that scrapes the
  Prometheus endpoints, accepts OTLP metrics for push-based pipelines, and
  forwards both to an OTLP-compatible backend.

## Prometheus scrape targets

Expose metrics from:

- `arco-api`: `GET /metrics`
- `arco-compactor`: `GET /metrics`

Scrape each replica as its own target, so that its series carry a unique
`instance` label. The alert rules take `increase()` over counters, which reads
the drops of a series that alternates between replicas as counter resets and
its rises as increases: once any replica has refused,
`ArcoMetastoreLedgerHeadBlocked` then pages without a new refusal and does not
resolve. The static targets in `otel-collector.yaml` suit one
replica per service; with more, list each replica or use service discovery.

## OpenTelemetry Collector export

The collector scrapes the Prometheus endpoints above and forwards metrics with
its `otlp` exporter to any OTLP gRPC receiver, such as a managed observability
backend, another collector, or a local stack. It also accepts OTLP metrics for
push-based pipelines (useful when `/metrics` is unavailable). Set
`OTLP_EXPORT_ENDPOINT` to the receiver's `host:port` (used as
`${env:OTLP_EXPORT_ENDPOINT}` in `otel-collector.yaml`) and update the scrape
target addresses as needed. The exporter uses TLS by default. Backend-specific
settings, such as authentication headers or a vendor exporter, belong in your
own copy of the file; the scrape and receiver configuration stays the same.

If the compactor `/metrics` shared-secret gate is enabled, also set
`ARCO_METRICS_SECRET` so the collector can scrape it.

```bash
OTLP_EXPORT_ENDPOINT=otel-backend.example:4317 \
  otelcol --config monitoring/otel-collector.yaml
```

## Alert rule drills

```bash
promtool check rules --lint-fatal monitoring/alerts.yaml
promtool test rules monitoring/tests/*.test.yaml
```

Without `--lint-fatal`, `promtool check rules` reports duplicate rules but
still exits 0.

## Notes

- Storage inventory gauges (`arco_storage_*`) are updated during GC runs.
- The compaction lag gauge is a proxy based on time since the last successful
  compaction cycle until true backlog measurement is implemented.
