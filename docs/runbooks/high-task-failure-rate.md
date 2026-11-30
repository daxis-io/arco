# Runbook: High Task Failure Rate

## Alert

**Alert Name:** `ArcoFlowHighTaskFailureRate`
**Severity:** Warning / Critical
**Condition:**
- Warning: `rate(arco_flow_tasks_total{to_state="failed"}[5m]) / rate(arco_flow_tasks_total{to_state=~"succeeded|failed"}[5m]) > 0.1` (>10%)
- Critical: `rate(arco_flow_tasks_total{to_state="failed"}[5m]) / rate(arco_flow_tasks_total{to_state=~"succeeded|failed"}[5m]) > 0.5` (>50%)

## Symptoms

- Increased `arco_flow_tasks_total{to_state="failed"}` counter
- Increased `arco_flow_retries_total` counter
- Runs failing to complete
- Data freshness degraded

## Impact

- Pipeline SLAs at risk
- Data consumers receiving stale data
- Resource waste due to retries
- Potential cascading failures in dependent pipelines

## Common Causes

### 1. Upstream Data Issues

- Source data schema changed
- Source data quality degraded
- Source system returning errors

### 2. Resource Exhaustion

- OOM kills in workers
- CPU throttling
- Disk space exhaustion

### 3. Infrastructure Issues

- Database connection failures
- Cloud storage errors
- Network timeouts

### 4. Code Bugs

- Recent deployment introduced regression
- Edge case in data handling
- Dependency version conflict

### 5. Configuration Drift

- Credentials expired
- Environment variable missing
- Service account permissions changed

## Investigation Steps

### 1. Identify Failure Pattern

```sql
-- Get failure distribution by asset
SELECT
    asset_key,
    COUNT(*) AS failure_count,
    COUNT(DISTINCT run_id) AS affected_runs
FROM task_executions
WHERE state = 'Failed'
  AND last_transition_at > NOW() - INTERVAL '1 hour'
GROUP BY asset_key
ORDER BY failure_count DESC
LIMIT 20;
```

```sql
-- Get recent failure reasons
SELECT
    task_id,
    asset_key,
    last_transition_reason,
    error_message,
    last_transition_at
FROM task_executions
WHERE state = 'Failed'
  AND last_transition_at > NOW() - INTERVAL '1 hour'
ORDER BY last_transition_at DESC
LIMIT 50;
```

### 2. Check for Resource Issues

- Compare each worker instance's memory usage with its limit.
- Look for out-of-memory kills in the process supervisor's or orchestrator's events.
- Check the hosts for resource pressure (memory, disk, CPU).

### 3. Check Worker Logs

- Search the worker instances' logs from the last 30 minutes for `error`,
  `exception` and `panic`.
- Filter the same logs by `<task_id>` for a specific task.

### 4. Check Upstream Data Source

If failures correlate with a specific asset, check its source with that
system's own tools: confirm the source schema still matches what the asset
expects, and that recent data has arrived.

### 5. Check Recent Deployments

List the recent worker deployments and compare their timing with the failure
spike.

### 6. Check Credentials and Permissions

- Verify the identity the workers run as.
- From a worker instance, confirm that identity can still reach each upstream
  source and list the object-storage prefixes the failing tasks read.

## Resolution Steps

### Immediate Mitigation

#### 1. Pause Affected Pipelines

If failures are cascading, pause the affected pipelines:

```sql
-- Cancel running runs for a specific tenant
UPDATE runs
SET state = 'Cancelled', cancel_reason = 'high_failure_rate_investigation'
WHERE tenant_id = 'affected_tenant'
  AND state IN ('Running', 'Pending');
```

#### 2. Rollback Recent Deployment

If failure correlates with a deployment, roll the workers back to the previous
release with your deployment tooling and wait until the rollback completes.

#### 3. Increase Resource Limits

If OOM is the cause, raise the workers' memory limit (for example to 4 GiB) in
their deployment configuration.

### Root Cause Fixes

#### Schema Migration Issues

1. Update asset definition to handle new schema
2. Add backward-compatible parsing
3. Coordinate with upstream on schema versioning

#### Credential Expiry

1. Rotate credentials
2. Update the secret the workers read them from
3. Restart the affected worker instances so they load the new credentials

#### Resource Limits

1. Profile memory usage of failing tasks
2. Adjust ResourceRequirements in task specs
3. Consider splitting large tasks

### Retry Failed Tasks

After fixing the root cause:

```sql
-- Reset failed tasks for retry
UPDATE task_executions
SET
    state = 'Ready',
    attempt = attempt + 1,
    last_transition_reason = 'manual_retry_after_fix',
    last_transition_at = NOW()
WHERE state = 'Failed'
  AND run_id IN (SELECT run_id FROM runs WHERE state = 'Running')
  AND attempt < max_attempts;
```

## Prevention

### 1. Circuit Breakers

Implement circuit breakers that pause scheduling when failure rate exceeds threshold:

```yaml
# Scheduler config
circuit_breaker:
  enabled: true
  failure_threshold: 0.3  # 30% failure rate
  reset_timeout: 5m
```

### 2. Canary Deployments

Deploy to a subset of workers first, for example by limiting a rolling update
to a quarter of the worker instances at a time.

### 3. Pre-flight Checks

Add validation before task execution:
- Schema validation
- Credential validation
- Resource availability check

### 4. Improved Observability

- Add structured error classification
- Implement distributed tracing
- Create dashboards per asset type

## Related Metrics

| Metric | Threshold | Alert |
|--------|-----------|-------|
| `arco_flow_tasks_total{to_state="failed"}` rate | > 10/min | High failures |
| `arco_flow_retries_total` rate | > 50/min | Retry storm |
| `arco_flow_task_duration_seconds{state="failed"}` p50 | < 5s | Fast failures (likely config) |
| `arco_flow_task_duration_seconds{state="failed"}` p50 | > 300s | Timeout failures |

## Failure Classification

| Error Type | Typical Cause | Action |
|------------|---------------|--------|
| Fast failure (<5s) | Configuration, auth | Check credentials, config |
| Timeout failure | Resource exhaustion, slow source | Increase limits, check source |
| Intermittent | Network, rate limiting | Retry with backoff |
| 100% failure rate | Breaking change | Rollback, investigate |

## Escalation

1. **>10% failure rate for 15 min:** Page on-call
2. **>50% failure rate:** Incident channel, consider pausing pipelines
3. **Data freshness SLA breach:** Notify downstream consumers

## Post-Incident

1. Update runbook with new failure mode
2. Add detection for this failure type
3. Consider adding automated mitigation
