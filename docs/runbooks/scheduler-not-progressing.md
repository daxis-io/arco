# Runbook: Scheduler Not Making Progress

## Alert

**Alert Name:** `ArcoFlowSchedulerStalled`
**Severity:** Critical
**Condition:** `arco_flow_scheduler_tick_duration_seconds_count` has not increased for > 5 minutes

## Symptoms

- Tasks remain in `Ready` state indefinitely
- `arco_flow_active_runs` gauge is non-zero but stable
- No new `arco_flow_tasks_total` transitions observed
- Worker pools report idle capacity

## Impact

- Pipeline SLAs at risk
- Data freshness degraded
- Downstream consumers blocked on stale data

## Investigation Steps

### 1. Check Scheduler Leader Status

Query the scheduler leader lease in the leader-election store (for a
database-backed store):

```sql
SELECT * FROM scheduler_leader WHERE lock_key = 'scheduler';
```

**Expected:** One row with `holder_id` matching an active scheduler instance and `expires_at` in the future.

**If lease expired:** The scheduler failed to renew its lease. Check the scheduler instances' logs.

### 2. Check Scheduler Instance Health

- List the scheduler instances in your process supervisor or orchestrator.
- Search the last few hundred log lines of each instance for `error`, `panic` and `warn`.

**Common issues:**
- OOM kills: Check each instance's memory usage against its limit
- Crash loops: Check each instance's restart count
- Network partition: Check connectivity to the store backend and the task transport

### 3. Check Task Queue Backpressure

```bash
# Query task queue depth
curl -s http://scheduler:9090/metrics | grep arco_flow_dispatch_queue_depth
```

**If queue depth is high:**
- The task transport queue (for example Cloud Tasks, when the deployment uses that transport) may be rate-limited
- Worker pool may be saturated
- Check the task transport's queue health

### 4. Check Database Connection Pool

For a PostgreSQL-backed store, check active connections:

```sql
SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'arco%';
```

**If connections exhausted:** Increase pool size or investigate connection leaks.

### 5. Check for Deadlocks

For a PostgreSQL-backed store, check for blocking queries:

```sql
SELECT blocked_locks.pid AS blocked_pid,
       blocked_activity.usename AS blocked_user,
       blocking_locks.pid AS blocking_pid,
       blocking_activity.usename AS blocking_user,
       blocked_activity.query AS blocked_statement
FROM pg_catalog.pg_locks blocked_locks
JOIN pg_catalog.pg_stat_activity blocked_activity ON blocked_activity.pid = blocked_locks.pid
JOIN pg_catalog.pg_locks blocking_locks ON blocking_locks.locktype = blocked_locks.locktype
JOIN pg_catalog.pg_stat_activity blocking_activity ON blocking_activity.pid = blocking_locks.pid
WHERE NOT blocked_locks.granted AND blocked_locks.pid != blocking_locks.pid;
```

## Resolution Steps

### Force Leader Re-election

If the current leader is unhealthy but still holding the lease:

1. Stop the leader's scheduler instance so the supervisor or orchestrator replaces it.
2. Verify a new leader acquired the lease with the query from step 1.

### Restart Scheduler Deployment

Restart every scheduler instance through your orchestrator and wait until each
reports healthy.

### Scale Scheduler Replicas

If a single scheduler is overwhelmed, run more replicas (for example three).
Only one scheduler is active at a time (leader election), so scaling provides
faster failover but not more throughput.

### Clear Stuck Tasks

If tasks are stuck due to corrupted state (last resort):

```sql
-- Identify stuck tasks
SELECT task_id, state, last_transition_at
FROM task_executions
WHERE state IN ('Ready', 'Dispatched')
  AND last_transition_at < NOW() - INTERVAL '30 minutes';

-- Reset to Pending (allows re-scheduling)
UPDATE task_executions
SET state = 'Pending', last_transition_reason = 'manual_reset'
WHERE state IN ('Ready', 'Dispatched')
  AND last_transition_at < NOW() - INTERVAL '30 minutes';
```

## Prevention

1. **Monitoring:** Set up alerts on scheduler tick duration
2. **Capacity Planning:** Monitor queue depth and worker utilization
3. **Health Checks:** Ensure liveness/readiness probes are configured
4. **Connection Pooling:** Use PgBouncer for connection management

## Related Metrics

| Metric | Threshold | Alert |
|--------|-----------|-------|
| `arco_flow_scheduler_tick_duration_seconds_count` rate | < 0.1/s for 5m | Stalled |
| `arco_flow_scheduler_tick_duration_seconds_p99` | > 10s | Slow |
| `arco_flow_active_runs` | > 100 | Backlog |

## Escalation

If unable to resolve within 30 minutes:
1. Page on-call engineer
2. Open incident channel
3. Consider pausing upstream data ingestion
