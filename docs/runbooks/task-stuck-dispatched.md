# Runbook: Task Stuck in Dispatched State

## Alert

**Alert Name:** `ArcoFlowTaskDispatchedTooLong`
**Severity:** Warning
**Condition:** Tasks in `Dispatched` state for > 5 minutes without heartbeat

## Symptoms

- Tasks remain in `Dispatched` state beyond the dispatch-ack timeout (default: 30s)
- Scheduler reports zombie tasks but cannot recover them
- Worker logs show no record of receiving the task

## Impact

- Individual tasks delayed
- Downstream dependencies blocked
- Pipeline latency increased

## Root Causes

### 1. Worker Failed to Receive Task (Most Common)

The task was enqueued to the task transport (the operator-owned HTTP
dispatcher, or Cloud Tasks when the deployment uses that transport) but the
worker never received it:
- Transport delivery failure
- Worker instance crashed between dispatch and ack
- Network partition between the transport and the worker

### 2. Worker Processing Silently

The worker is processing but not sending heartbeats:
- Heartbeat mechanism failed
- Worker stuck in blocking operation
- Worker overloaded (heartbeat thread starved)

### 3. Duplicate Dispatch Conflict

Multiple schedulers attempted to dispatch the same task:
- Leader election race condition
- Idempotency key collision

## Investigation Steps

### 1. Identify Stuck Tasks

```sql
SELECT
    t.task_id,
    t.run_id,
    t.state,
    t.dispatched_at,
    t.last_heartbeat,
    t.attempt,
    EXTRACT(EPOCH FROM (NOW() - t.dispatched_at)) AS age_seconds
FROM task_executions t
WHERE t.state = 'Dispatched'
  AND t.dispatched_at < NOW() - INTERVAL '5 minutes'
ORDER BY t.dispatched_at ASC;
```

### 2. Check the Task Transport Queue

Inspect the queued task in the configured transport, using the queue the
dispatcher is configured with.

**Look for:**
- Task status (PENDING, RUNNING, FAILED)
- Last attempt time
- Dispatch count
- Response code from last attempt

### 3. Check Worker Logs

- Search the worker instances' logs from the last 30 minutes for `<task_id>` to
  find which worker should have received the task.
- Search the same logs for `error` and `panic` during task receipt.

### 4. Check Scheduler Dispatch Logs

Search the scheduler's logs from the last 30 minutes for `<task_id>` to verify
it dispatched the task.

### 5. Check Network Connectivity

From a worker instance, verify that the transport endpoint resolves in DNS and
accepts connections.

## Resolution Steps

### Force Task Recovery (Scheduler Handles This)

The scheduler should automatically detect zombie tasks via `dispatch_ack_timeout`. Verify this is
working by searching the scheduler's logs from the last 10 minutes for `zombie`.

If the scheduler is not recovering zombie tasks:

1. **Check timeout configuration:** review the scheduler's configured timeouts.
2. **Force a scheduler tick:** restart the scheduler to force an immediate zombie check.

### Manual Task Reset (Emergency Only)

If automatic recovery is not working:

```sql
-- Reset task to Ready state for re-dispatch
UPDATE task_executions
SET
    state = 'Ready',
    dispatched_at = NULL,
    last_heartbeat = NULL,
    attempt = attempt + 1,
    last_transition_reason = 'manual_zombie_recovery',
    last_transition_at = NOW()
WHERE task_id = '<stuck_task_id>'
  AND state = 'Dispatched';
```

### Delete the Stuck Transport Task

If the transport-side task itself is stuck, delete it with the transport's
tools. The scheduler re-dispatches it on the next tick.

### Increase Dispatch Ack Timeout

If tasks legitimately take longer to start, raise `dispatch_ack_timeout` in the
scheduler's configuration, for example from the 30s default to `120s`.

## Prevention

1. **Worker Health Checks:**
   - Ensure workers have `/health` endpoint
   - Keep at least one warm worker instance to avoid cold starts

2. **Heartbeat Reliability:**
   - Use dedicated heartbeat thread
   - Set heartbeat interval < timeout / 3

3. **Monitoring:**
   - Alert on `Dispatched` state duration
   - Track the task transport's delivery latency

4. **Idempotency:**
   - Ensure workers are idempotent
   - Use `task_id + attempt` as deduplication key

## Related Metrics

| Metric | Threshold | Alert |
|--------|-----------|-------|
| `arco_flow_tasks_total{from_state="dispatched", to_state="running"}` rate | < 1/min per worker | Ack slow |
| `arco_flow_task_duration_seconds{state="dispatched"}` p95 | > 60s | Dispatch lag |
| Task transport dispatch-attempt count | Increasing while tasks stuck | Retry storm |

## Two-Timeout Model

The scheduler uses two timeouts to detect stuck tasks:

1. **Dispatch-Ack Timeout (30s default):**
   - Time for worker to acknowledge task receipt
   - If exceeded: Task is considered zombie, re-queued

2. **Heartbeat Timeout (60s default):**
   - Time between heartbeats during execution
   - If exceeded: Task is considered zombie, may be retried

```
Dispatched ──(30s)──> Zombie (dispatch-ack timeout)
                      └──> Re-queue for dispatch

Running ──(60s)──> Zombie (heartbeat timeout)
                   └──> Increment attempt, re-dispatch
```

## Escalation

If stuck tasks are blocking critical pipelines:
1. Page on-call
2. Consider marking run as failed to unblock downstream
3. Investigate root cause post-incident
