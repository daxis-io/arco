# Runbook: Soak Test

## Status
Deferred (requires staging environment)

## Overview
Validate stability under sustained load (memory growth, error rates, compaction health).

## Preconditions
- Staging environment with production-like data volume
- Traffic generator capable of a 24h run
- Monitoring dashboards and alerts enabled

## Procedure
1. Start steady-state traffic for catalog reads, writes, and query endpoints.
2. Maintain load for 24 hours.
3. Monitor error rate, latency, CPU, memory, and storage growth.
4. Capture any alerts and investigate regressions.

## Evidence to capture
- Start/end metrics export
- Error logs and alert timeline
- Storage growth summary

## Rollback
If errors exceed thresholds, stop traffic and restore the prior release.

## Long-running state-store qualification

This 24-hour procedure does not qualify the state store's 168-hour Gate 7 contract. The Gate 7
tooling (`scripts/gate7_qualification.py`, `scripts/gate7_provider.py` and the
`arco-state-store-qualification` binary) documents its own commands; the operations for Arco's
own pilot hosts are maintained in the private operations repository.
