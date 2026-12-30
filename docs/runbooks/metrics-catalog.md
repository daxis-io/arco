# Arco Metrics Catalog

This document catalogs all metrics emitted by Arco services, organized by domain and criticality.

## Overview

Arco uses OpenTelemetry for metrics collection. All metrics use the `arco_` prefix.

### Metric Types

| Type | Description | Example |
|------|-------------|---------|
| Counter | Monotonically increasing value | `arco_events_written_total` |
| Gauge | Point-in-time value | `arco_backpressure_pending_lag` |
| Histogram | Distribution of values | `arco_cas_latency_seconds` |

### Common Labels

All metrics include these labels:

| Label | Description |
|-------|-------------|
| `tenant_id` | Tenant identifier |
| `workspace_id` | Workspace identifier |
| `domain` | Catalog domain (catalog, executions, lineage) |
| `service` | Service name (api, compactor) |

---

## Gate 2 Batch 3 Invariant Checks (2026-02-12)

These checks are the local/code-only closure checks for Gate 2 Batch 3.

### 1) Typed-path canonicalization (non-catalog flow/api/iceberg)

No hardcoded storage path literals should remain in scoped modules:

```bash
rg -n '"(ledger|state|events|_catalog|orchestration|manifests|locks|snapshots|commits|sequence|quarantine)/[^"\\n]*"' \
  crates/arco-flow/src/orchestration/ledger.rs \
  crates/arco-flow/src/outbox.rs \
  crates/arco-iceberg/src/pointer.rs \
  crates/arco-iceberg/src/events.rs \
  crates/arco-iceberg/src/idempotency.rs \
  crates/arco-api/src/paths.rs \
  crates/arco-api/src/routes/manifests.rs \
  crates/arco-api/src/routes/orchestration.rs
```

Expected result: no matches.

### 2) Deterministic/property invariants (out-of-order, duplicate, crash replay)

```bash
cargo test -p arco-flow --features test-utils --test property_tests compaction_is_out_of_order_and_duplicate_invariant -- --nocapture
cargo test -p arco-flow --features test-utils --test property_tests compaction_crash_replay_converges_to_single_pass_state -- --nocapture
```

Expected result: all tests pass.

### 3) Failure-injection checks (CAS race, partial writes, compaction replay)

```bash
cargo test -p arco-iceberg test_pointer_store_cas_race_has_single_winner -- --nocapture
cargo test -p arco-flow ledger_writer_recovers_after_partial_batch_write_failure -- --nocapture
cargo test -p arco-flow --test orchestration_correctness_tests test_compaction_replay_recovers_after_manifest_publish_failure -- --nocapture
```

Expected result: all tests pass.

### 4) Batch matrix evidence (release gate input)

Batch 3 command matrix output should be captured in CI artifacts for the run
that executes these commands.

- CI workflow source of truth: `.github/workflows/ci.yml`
- Evidence retention policy: `docs/guide/src/reference/evidence-policy.md`

---

## Gate 3 Batch 3 Local Checks (2026-02-12)

These checks cover local/code-only Gate 3 closure work completed in Batch 3.

### 1) Layer-2 projection durability across cold restart (`G3-001`)

```bash
cargo test -p arco-flow cold_restart_preserves_layer2_backfills_ticks_and_sensors -- --nocapture
```

Expected result: pass; schedule/sensor/backfill/run-key projection rows survive restart and remain queryable.

### 2) `RunRequested -> RunTriggered/PlanCreated` bridge convergence (`G3-003`)

```bash
cargo test -p arco-flow --test run_bridge_controller_tests run_bridge_duplicate_and_conflict_requests_converge_after_first_emit -- --nocapture
cargo test -p arco-flow --test run_bridge_controller_tests run_bridge_uses_matching_fingerprint_when_conflicts_exist -- --nocapture
```

Expected result: pass; first reconcile emits exactly one run, repeated reconcile converges to deterministic skip (`run_already_exists`), and bridge payload selection matches the canonical `request_fingerprint`.

### 3) Explicit runtime limits + SLO defaults (`G3-005`)

Runtime config vars (seconds):
- `ARCO_FLOW_ORCH_MAX_COMPACTION_LAG_SECS` (default `30`)
- `ARCO_FLOW_ORCH_SLO_P95_RUN_REQUESTED_TO_TRIGGERED_SECS` (default `10`)
- `ARCO_FLOW_ORCH_SLO_P95_COMPACTION_LAG_SECS` (default `30`)

```bash
cargo test -p arco-flow --test runtime_observability_tests runtime_config_uses_expected_defaults -- --nocapture
cargo test -p arco-flow --test runtime_observability_tests runtime_config_applies_env_overrides -- --nocapture
cargo test -p arco-flow --test runtime_observability_tests runtime_config_rejects_non_positive_values -- --nocapture
cargo test -p arco-flow --test runtime_observability_tests slo_snapshot_detects_compaction_lag_breach -- --nocapture
cargo test -p arco-flow --test runtime_observability_tests slo_snapshot_detects_run_requested_to_triggered_p95_breach -- --nocapture
```

Expected result: pass; runtime limits are enforced, SLO defaults/overrides are deterministic, invalid non-positive values are rejected, and SLO breach detection is enforced at runtime.

### 4) Operator metrics emission for backlog/lag/conflicts (`G3-006`)

```bash
rg -n "arco_orch_backlog_depth|arco_orch_compaction_lag_seconds|arco_orch_run_key_conflicts|arco_orch_controller_reconcile_seconds|arco_orch_slo_target_seconds|arco_orch_slo_observed_seconds|arco_orch_slo_breaches_total" \
  crates/arco-flow/src/metrics.rs \
  crates/arco-flow/src/bin/arco_flow_dispatcher.rs \
  crates/arco-flow/src/orchestration/controllers/
cargo test -p arco-flow --test runtime_observability_tests backlog_snapshot_reports_pending_counts_conflicts_and_lag -- --nocapture
cargo test -p arco-flow --test runtime_observability_tests backlog_snapshot_counts_only_actionable_dispatch_and_timer_rows -- --nocapture
```

Expected result: metric names are present in dispatcher/controller paths and backlog gauges count actionable pending rows only.

Dashboard + alert proof checks:

```bash
python3 - <<'PY'
import json
from pathlib import Path
dashboard = json.loads(Path("monitoring/dashboard.json").read_text())
required = [
    "arco_orch_backlog_depth",
    "arco_orch_compaction_lag_seconds",
    "arco_orch_run_key_conflicts",
    "arco_orch_controller_reconcile_seconds",
    "arco_orch_slo_target_seconds",
    "arco_orch_slo_observed_seconds",
    "arco_orch_slo_breaches_total",
]
exprs = [t.get("expr", "") for p in dashboard.get("panels", []) for t in p.get("targets", [])]
missing = [m for m in required if not any(m in e for e in exprs)]
assert not missing, f"missing dashboard metrics: {missing}"
print("dashboard covers all required G3-006 metrics")
PY

promtool check rules monitoring/alerts.yaml
promtool test rules monitoring/tests/observability_orch_alert_drill.test.yaml
```

Expected result: dashboard contains each required metric query, alert rules compile, and controlled-signal drill fires expected alerts.

### 5) Timer callback ingestion + OIDC validation (`G3-002`)

```bash
cargo test -p arco-flow --bin arco_flow_dispatcher -- --nocapture
cargo test -p arco-flow --all-features --bin arco_flow_dispatcher callback_auth_ -- --nocapture
```

Expected result: callback ingestion path emits `TimerFired` deterministically, missing/invalid auth is rejected, and valid OIDC claims are accepted.

---

## Gate 4 Staging SLO + Burn-Rate Threshold Checks (2026-02-14)

These checks document the thresholds currently enforced by
`monitoring/alerts.yaml` and provide a deterministic drill harness for
their behavior.

### Threshold Matrix (alerts.yaml contract)

| Alert | Threshold | Window | `for` | Notes |
|---|---|---|---|---|
| `ArcoApiErrorRateHigh` | `5xx / total > 0.01` | `rate(...[5m])` | `5m` | API error budget guardrail |
| `ArcoRateLimitHitsHigh` | `increase(rate_limit_hits_total[1m]) > 100` | `1m` | `1m` | Per-endpoint pressure signal |
| `ArcoCompactionLagHigh` | `compaction_lag_seconds > 600` | gauge | `5m` | Compactor lag threshold |
| `ArcoCasRetryRateHigh` | `increase(cas_retry_total[1m]) > 10` | `1m` | `5m` | CAS contention threshold |
| `ArcoOrchSloObservedAboveTarget` | `observed > target` | gauge | `5m` | Runtime SLO over-target condition |
| `ArcoOrchSloBreachesIncreasing` | `increase(arco_orch_slo_breaches_total[5m]) > 0` | `5m` | `1m` | Short-window burn-rate proxy |

### Controlled Drill (local rule test)

```bash
promtool check rules monitoring/alerts.yaml
promtool test rules \
  monitoring/tests/observability_gate4_alert_drill.test.yaml
```

Expected result: rule check passes and controlled series fire all threshold
alerts in the matrix.

---

## Gate 5 Critical Metrics

These metrics are essential for Gate 5 invariant monitoring.

### Storage Operations

#### `arco_storage_operations_total`
**Type:** Counter
**Labels:** `operation`, `prefix`, `result`

Counts all storage operations by type and prefix.

| Operation | Description |
|-----------|-------------|
| `get` | Object read |
| `put_ledger` | Ledger event write |
| `put_state` | State file write |
| `cas_manifest` | Manifest CAS update |
| `list` | Object listing |
| `head` | Object metadata fetch |

**Gate 5 Alert:** `api` service should NEVER increment `put_state` operations.

```promql
# Alert: API writing to state/ prefix
increase(arco_storage_operations_total{service="api", operation="put_state"}[5m]) > 0
```

#### `arco_cas_attempts_total`
**Type:** Counter
**Labels:** `domain`, `result`

Counts CAS attempts with results: `success`, `precondition_failed`, `error`.

#### `arco_cas_latency_seconds`
**Type:** Histogram
**Labels:** `domain`, `result`
**Buckets:** 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10

Latency distribution for CAS operations.

---

### Fencing and Permits

#### `arco_publish_permit_issued_total`
**Type:** Counter
**Labels:** `domain`, `issuer_resource`

Counts publish permits issued.

#### `arco_publish_permit_consumed_total`
**Type:** Counter
**Labels:** `domain`, `result`

Counts permit consumption: `success`, `stale_token`, `cas_failed`.

**Gate 5 Alert:** `stale_token` indicates potential split-brain attempt.

```promql
# Alert: Stale fencing token attempts
increase(arco_publish_permit_consumed_total{result="stale_token"}[5m]) > 0
```

#### `arco_fencing_token_value`
**Type:** Gauge
**Labels:** `domain`

Current fencing token value per domain. Used for monitoring token progression.

---

### Lock Management

#### `arco_lock_acquisitions_total`
**Type:** Counter
**Labels:** `resource`, `result`

Lock acquisition attempts: `acquired`, `contention`, `timeout`, `error`.

#### `arco_lock_held_seconds`
**Type:** Histogram
**Labels:** `resource`
**Buckets:** 0.1, 0.5, 1, 5, 10, 30, 60, 120

Duration locks are held.

#### `arco_lock_renewals_total`
**Type:** Counter
**Labels:** `resource`, `result`

Lock renewal attempts: `success`, `expired`, `error`.

---

### Backpressure

#### `arco_backpressure_pending_lag`
**Type:** Gauge
**Labels:** `domain`

Current pending lag (last_written_position - last_compacted_position).

#### `arco_backpressure_rejections_total`
**Type:** Counter
**Labels:** `domain`, `threshold`

Requests rejected due to backpressure: `soft`, `hard`.

```promql
# Alert: Hard backpressure active
arco_backpressure_pending_lag > 10000
```

---

### Compaction

#### `arco_compaction_runs_total`
**Type:** Counter
**Labels:** `domain`, `trigger`, `result`

Compaction runs by trigger: `sync_rpc`, `notification`, `anti_entropy`.

#### `arco_compaction_events_processed_total`
**Type:** Counter
**Labels:** `domain`

Total events folded during compaction.

#### `arco_compaction_latency_seconds`
**Type:** Histogram
**Labels:** `domain`, `trigger`
**Buckets:** 0.1, 0.5, 1, 5, 10, 30, 60

Compaction duration.

#### `arco_anti_entropy_gaps_found_total`
**Type:** Counter
**Labels:** `domain`

Missed events discovered by anti-entropy.

**Gate 5 Alert:** Gaps indicate potential notification loss.

```promql
# Alert: Anti-entropy finding gaps
increase(arco_anti_entropy_gaps_found_total[1h]) > 10
```

---

### Manifest Integrity

#### `arco_manifest_version`
**Type:** Gauge
**Labels:** `domain`, `manifest_type`

Current manifest version for monitoring progression.

#### `arco_manifest_succession_failures_total`
**Type:** Counter
**Labels:** `domain`, `reason`

Succession validation failures: `version_regression`, `hash_mismatch`, `ulid_regression`.

**Gate 5 Alert:** Any succession failure indicates potential rollback attempt.

```promql
# Alert: Manifest succession failure
increase(arco_manifest_succession_failures_total[5m]) > 0
```

#### `arco_snapshot_artifacts_verified_total`
**Type:** Counter
**Labels:** `domain`, `result`

Artifact verification before publish: `success`, `missing`, `size_mismatch`.

---

### Tier-1 Operations

#### `arco_tier1_operations_total`
**Type:** Counter
**Labels:** `operation`, `result`

DDL operations: `create_namespace`, `drop_namespace`, `create_table`, `drop_table`.

#### `arco_tier1_latency_seconds`
**Type:** Histogram
**Labels:** `operation`
**Buckets:** 0.1, 0.25, 0.5, 1, 2.5, 5, 10

End-to-end Tier-1 operation latency (including sync compaction).

---

### Signed URLs

#### `arco_signed_urls_issued_total`
**Type:** Counter
**Labels:** `operation`, `domain`

Signed URL issuance by operation type.

#### `arco_signed_url_expiry_seconds`
**Type:** Histogram
**Labels:** `operation`
**Buckets:** 60, 300, 600, 1800, 3600, 7200

Requested signed URL expiry times.

---

## Service Health Metrics

### API Service

#### `arco_api_requests_total`
**Type:** Counter
**Labels:** `method`, `endpoint`, `status_code`

HTTP request counts.

#### `arco_api_request_latency_seconds`
**Type:** Histogram
**Labels:** `method`, `endpoint`
**Buckets:** 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5

Request latency distribution.

### Compactor Service

#### `arco_compactor_queue_depth`
**Type:** Gauge
**Labels:** `domain`

Pending compaction work items.

### Flow Orchestration

#### `arco_orch_callbacks_total`
**Type:** Counter
**Labels:** `handler`, `result`

Worker callback outcomes by HTTP-style result code (`200`, `401`, `409`, `500`, ...).

#### `arco_orch_callback_errors_total`
**Type:** Counter
**Labels:** `handler`, `result`

Subset counter for non-2xx callback outcomes.

#### `arco_orch_callback_duration_seconds`
**Type:** Histogram
**Labels:** `handler`

End-to-end callback handler latency.

#### `arco_flow_dispatch_queue_depth`
**Type:** Gauge
**Labels:** `queue`

Dispatch queue depth from queue implementations that expose reliable depth.
Cloud Tasks backends no longer emit a sentinel `0` for unknown depth; use provider backlog metrics instead.

#### `arco_compactor_last_run_timestamp`
**Type:** Gauge
**Labels:** `domain`, `trigger`

Unix timestamp of last compaction run.

---

## Metastore Ledger Metrics

The API records these while it reads, settles and appends to a workspace's
metastore ledger head, and while the Unity Catalog routes resolve the compiled
permission view built from it. Unlike the common labels above, none of them
carries a tenant or workspace label; the API logs beside them name the tenant
and workspace. Runbook: [metastore-ledger-head.md](./metastore-ledger-head.md).
Alert rules: group `arco.metastore` in `monitoring/alerts.yaml`, drilled by
`monitoring/tests/metastore_ledger_alerts.test.yaml`.

### Ledger Head

#### `arco_metastore_ledger_rejections_total`
**Type:** Counter
**Labels:** `operation`, `reason`

Refusals by a workspace's metastore ledger head.

`operation="latest_watermark"` counts a read of the head that found it
unsettled and could not settle it. Every Unity Catalog and native Delta
authorization, storage-governance publication and credential vending decision
makes this read and denies closed when it is refused. A read that fails before
settlement starts is not counted: a watermark marker that cannot be read or
parsed, or a latest watermark that names a missing event. Only the Unity
Catalog routes count those, in `arco_authz_permission_view_unavailable_total`;
the native Delta and managed-root routes count them nowhere.

`arco_catalog::metrics::register_metrics`, which the API calls when it
starts, creates all eight `operation="latest_watermark"` series at 0. The
compactor calls it too, so its series stay at 0. Append series appear at
their first refusal.

| `reason` | Meaning | Alert |
|----------|---------|-------|
| `in_flight` | An append's event is absent and its slot has been idle for less than its abandonment bound: 60 s for the slot the pending watermark names, 300 s for a lower reserved slot. Normal at a low rate, whenever a read overlaps an append. | `ArcoMetastoreLedgerHeadSettlementStalled` (warning) |
| `settle_race` | A concurrent writer or settler changed a slot or a watermark marker during the read. The next read settles again. | `ArcoMetastoreLedgerHeadSettlementStalled` (warning) |
| `storage_error` | Storage failed during settlement, or while reading the protocol-activation record before settlement (an early-path refusal, which writes neither `metastore ledger head is blocked` nor `metastore ledger head could not be settled`; see the runbook's Early-path refusals). Settlement retries on the next read. | `ArcoMetastoreLedgerHeadSettlementStalled` (warning) |
| `slot_mismatch` | A reserved slot's event key holds an event for another slot, or bytes that do not parse. | `ArcoMetastoreLedgerHeadBlocked` (critical) |
| `age_unknown` | Storage reports no modification time for an absent slot, so the slot is never settled automatically. On a backend without modification times every absent slot reads this way, even an append still in flight. | `ArcoMetastoreLedgerHeadBlocked` (critical) |
| `settle_span_exceeded` | More than 1024 slots lie above the latest watermark, and a read settles at most 1024. | `ArcoMetastoreLedgerHeadBlocked` (critical) |
| `reservation_unresolved` | A reserved slot has neither a matching intent nor an event, so settlement stops and governance writes refuse with `ledger_reservation_unresolved`. Only the offline repair command resolves it. | `ArcoMetastoreLedgerHeadBlocked` (critical) |
| `integrity_error` | A ledger marker does not parse, the latest watermark conflicts with the settled ledger, or the protocol-activation record is invalid (an early-path refusal, see the runbook's Early-path refusals). | `ArcoMetastoreLedgerHeadBlocked` (critical) |

`ArcoMetastoreLedgerHeadBlocked` pages on one refusal with its reasons seen in
the last 90 minutes, because they do not clear until the ledger or storage
changes. Head reads are request-driven, so a wedged workspace that is read
rarely refuses rarely: the page stays firing while refusals recur less than
about 90 minutes apart and resolves about 90 minutes after the last one.
`ArcoMetastoreLedgerHeadSettlementStalled` warns when its reasons, which clear
on their own when occasional, continue for 15 minutes at most the 5-minute
window less one scrape interval apart (about 4 minutes at a 1-minute scrape);
sparser refusals never warn. Both sum by `reason` across workspaces and API
replicas. The page's expression:

```promql
sum by (reason) (
  increase(arco_metastore_ledger_rejections_total{operation="latest_watermark",reason=~"slot_mismatch|age_unknown|settle_span_exceeded|reservation_unresolved|integrity_error"}[90m])
) > 0
```

`increase()` cannot see the increment that creates a series, so the zero
series created at startup are what let a replica's first refusal page. A
refusal that no scrape records, before Prometheus first scrapes a replica or
after it last scrapes one (shutdown, crash or scale-in), is missed; the page
then fires on the next refusal that a scrape records. Scrape each API replica
as its own target, with a unique `instance` label: if one series alternates
between replicas, `increase()` reads its drops as counter resets and its rises
as increases, so once any replica has refused, the page fires with no new
refusal and does not resolve. The drill samples every minute, and its gap
figures follow Prometheus 3 range selectors, which exclude their left edge.
The runbook's "Confirming recovery" section gives the query that shows
a repaired head while the page still fires.

`operation="append"` counts a governance write that the head refused; the
request fails. No alert uses these reasons.

| `reason` | Meaning |
|----------|---------|
| `sequence_reserved` | Another append reserved the sequence first (409 `metastore replay sequence N is already reserved`), as concurrent governance writes do. A writer that collides with a reservation above the pending watermark that has been idle for 300 s aborts it, and its retry succeeds. |
| `event_conflict` | The append's event key holds different content, such as an event that reused the event ID. |
| `append_aborted` | The append's slot holds the no-op `append_aborted` event: the writer aborted it after its own storage error, or settlement aborted it first. The sequence is consumed and a retry takes the next one. |
| `watermark_pending` | The append's event landed, but an unsettled lower slot kept the latest watermark from covering it. The request fails, yet a later read rolls the event forward once that slot settles. |
| `storage_error` | A storage call failed before the append could decide its own slot. |

#### `arco_metastore_ledger_repairs_total`
**Type:** Counter
**Labels:** `action`, `trigger`

Settlement steps on a workspace's metastore ledger head.

| Label | Value | Meaning |
|-------|-------|---------|
| `action` | `rolled_forward` | A slot whose event had landed was taken into the latest watermark. Normal at a low rate: a read that overlaps an append's last write does it. A writer's own slot is not counted. With `operator`, the landed event can also be the no-op of an earlier repair. |
| `action` | `aborted` | An abandoned slot was fenced with the no-op `append_aborted` event. |
| `action` | `reservation_restored` | The pending watermark's sequence reservation, deleted by an older binary, was restored. |
| `action` | `adopted` | An absent event was appended from its slot's intent, byte for byte. |
| `action` | `filled` | The offline repair command filled an unresolved slot with a no-op event. The same repair can then also count that slot as `rolled_forward`. |
| `trigger` | `reader` | A read of the head (`latest_watermark`). |
| `trigger` | `writer` | An append settling up to its own slot, or the slot that took its sequence. |
| `trigger` | `operator` | `MetastoreLedger::repair_slots`, used by the offline repair command, or `MetastoreLedger::repair_head`, which no route calls yet. |

No alert uses this counter. After a slot is rolled forward or aborted by
settlement, the latest watermark can be past the published storage-governance
projection, and vending, managed Delta allocation and governed table-location
checks deny as stale until the projection is republished (runbook section
"Republish after settlement").

### Authorization

#### `arco_authz_permission_view_unavailable_total`
**Type:** Counter
**Labels:** `surface`, `reason`

Requests denied closed because their compiled permission view could not be
resolved. Most are answered with 403 and reason `permissions_unavailable`,
which the API 5xx error rate does not count. The API logs `compiled permission
view unavailable; denying closed` with `reason`, `tenant`, `workspace` and
`request_id`.

| Label | Value | Meaning |
|-------|-------|---------|
| `surface` | `uc` | A Unity Catalog route. The native routes deny closed without counting here: Delta stage, commit and managed table creation log `Delta write permissions unavailable`, and the managed-root routes log `storage governance permissions unavailable`. Both logs carry `request_id` but not the tenant or workspace. |
| `reason` | `invariant_violation` | The ledger head is unsettled (in flight or blocked), or its latest watermark names a missing event or conflicts with the settled ledger. |
| `reason` | `storage` | A storage call failed while the view's ledger was read or settled. |
| `reason` | `serialization` | A watermark marker or a ledger event does not parse. |
| `reason` | `denied` | The permission source refused the request with HTTP 403. |
| `reason` | `other` | Any other failure, such as a settlement race or a compile refusal. |

**Alert:** `ArcoAuthzPermissionViewUnavailable` (warning) when denials
continue for 15 minutes at most the 5-minute window less one scrape interval
apart, summed by `surface` and `reason` across workspaces and API replicas.
These series appear at a replica's first denial, which `increase()` cannot
see, so that denial does not start the hold. Every blocked or in-flight head
also shows here as `invariant_violation`, so the alert alone does not say
whether settlement failed: search the API logs for `metastore ledger head is
blocked` or `metastore ledger head could not be settled` in the workspace that
the denial log names. An early-path refusal (`storage_error` or `integrity_error` from the
activation record) writes neither ledger warning, so check the counter and the
runbook's Early-path refusals first. This alert is the only one that sees the
uncounted head-read failures (a marker read or parse, or a latest watermark that
names a missing event), and it covers them only on Unity Catalog routes,
only at warning severity and only while the denials continue at that rate. A
rarely read workspace with such a failure raises no alert, even when the
failure never clears, such as a watermark marker that does not parse
(`serialization`).

---

## Dashboard Queries

### Gate 5 Compliance Dashboard

```promql
# Sole Writer Verification
sum(increase(arco_storage_operations_total{operation="put_state"}[5m])) by (service)

# Fencing Token Progression
arco_fencing_token_value

# Backpressure Status
arco_backpressure_pending_lag

# Manifest Version Progression
arco_manifest_version

# CAS Success Rate
sum(rate(arco_cas_attempts_total{result="success"}[5m])) / sum(rate(arco_cas_attempts_total[5m]))
```

### Operational Health Dashboard

```promql
# API Latency P99
histogram_quantile(0.99, sum(rate(arco_api_request_latency_seconds_bucket[5m])) by (le, endpoint))

# Compaction Throughput
sum(rate(arco_compaction_events_processed_total[5m])) by (domain)

# Lock Contention Rate
sum(rate(arco_lock_acquisitions_total{result="contention"}[5m])) / sum(rate(arco_lock_acquisitions_total[5m]))
```

---

## Alert Definitions

See [monitoring/alerts.yaml](../../monitoring/alerts.yaml) for the active alert rules.
The local [prometheus-alerts.yaml](./prometheus-alerts.yaml) file is only a historical pointer.

### Critical Alerts (Page Immediately)

| Alert | Condition | Description |
|-------|-----------|-------------|
| `ArcoApiWritingState` | API service writes to state/ | Gate 5 violation |
| `ArcoStaleFencingToken` | Stale token publish attempts | Potential split-brain |
| `ArcoManifestSuccessionFailure` | Rollback/regression detected | Data integrity risk |
| `ArcoHardBackpressure` | Hard threshold exceeded | Service degradation |
| `ArcoMetastoreLedgerHeadBlocked` | A ledger head read refused with `slot_mismatch`, `age_unknown`, `settle_span_exceeded`, `reservation_unresolved` or `integrity_error` in the last 90 minutes | Workspace authorization denies closed until escalated |

### Warning Alerts (Investigate During Business Hours)

| Alert | Condition | Description |
|-------|-----------|-------------|
| `ArcoAntiEntropyGaps` | Gaps found in ledger | Notification reliability issue |
| `ArcoHighCASContention` | CAS failure rate > 10% | Performance degradation |
| `ArcoLongHeldLock` | Lock held > 60s | Potential deadlock |
| `ArcoCompactionBacklog` | Pending lag > soft threshold | Compactor falling behind |
| `ArcoMetastoreLedgerHeadSettlementStalled` | Ledger head reads refused with `in_flight`, `settle_race` or `storage_error` for 15 minutes, at most about 4 minutes apart | Ledger head not settling |
| `ArcoAuthzPermissionViewUnavailable` | Unity Catalog permission views unavailable for 15 minutes, at most about 4 minutes apart | Unity Catalog requests denying closed |
