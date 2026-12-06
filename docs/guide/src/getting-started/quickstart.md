# Quick Start

This quickstart validates the repository, then runs the main quality gates used by contributors.

## 1. Build and Test

```bash
cargo check --workspace --all-features
cargo test --workspace --all-features --exclude arco-flow --exclude arco-api
```

## 2. Run Local Pipeline UAT

```bash
bash scripts/run_local_pipeline_uat.sh
```

This no-cloud UAT writes sample Parquet data, registers and reads catalog
metadata, stages and commits a Delta table log, deploys a manifest, dispatches
a task, completes the callback, and verifies the final run and task state. It
does not execute SQL or use GCP, Cloud Run, Cloud Scheduler, Cloud Tasks, or
GCS. SQL execution belongs in a client-supplied engine.

To run the same no-cloud UAT inside a Linux container:

```bash
bash scripts/run_local_pipeline_uat_container.sh
```

This requires a running Docker daemon.

## 3. Run a Flow DAG Locally (Dogfood Stack)

```bash
uv run scripts/flow_dogfood_stack.py --run-dag
```

This starts a Moto S3 emulator, the orchestration compactor, `arco-api`, the
Flow automation reconciler, sweeper and dispatcher, a local operator HTTP
ingress, the Python SDK worker and a resident local driver. It then deploys
and runs an example two-step DAG with no external cron. The driver is
**local only, not zero-idle and not a durable wake**: it polls the controllers
while it runs. Production wake-up belongs to the stage 2 and 3 activation
design (durable wake obligations, managed delivery and an independent repair
sweep), not to this driver. See
the [local dogfood runbook](../../../runbooks/local-dogfood.md).

## 4. Run Repository Gates

```bash
cargo xtask adr-check
cargo xtask parity-matrix-check
cargo xtask repo-hygiene-check
```

## 5. Build Documentation

```bash
cd docs/guide
mdbook build
```

## 6. Inspect API Contract

The OpenAPI contract is tracked at:

- `crates/arco-api/openapi.json`

Use this file as the canonical REST contract snapshot in review and CI workflows.
