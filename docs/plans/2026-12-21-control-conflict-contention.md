# Contention refusals on `control/v1`: signal and budget

Status: proposal for owner review. No code changes are proposed in this document.

## What was measured

Four API processes created namespaces at the same moment against one `control/v1` workspace, on a
c7g.2xlarge in us-east-2 next to the bucket, with an optimized build of main at `055dd4b7`. Three
trials, three rounds each, plain mode (no enrollment validation). Source: arco-ops
`docs/reports/2026-12-20-in-region-architecture-comparison.md` and
`docs/reports/2026-12-21-control-retry-attempts.md`.

| Per round of four | Latency | Attempts |
| --- | --- | --- |
| 1 create succeeds, no retry record | 0.63-0.89 s | 1 (inferred from no record) |
| 1 create succeeds after a conflict | 1.54-1.93 s | 2 (9 of 9 records) |
| 2 creates refused | 1.59-2.09 s | 2 (18 of 18 records) |

Safety held in every trial: readers agreed, no refused create was visible. Legacy, measured the same
way, queued all four and refused none (last at 8.3-8.4 s).

So two of four simultaneous writers are refused, every time, after exactly two attempts. The
attempt count comes from the log lines added in #763. A refused create lost its compare-and-set
twice and found the 1.5 s budget (`RETRY_BUDGET`,
`crates/arco-catalog/src/catalog_authority.rs`) spent, so a third attempt never began.

## What the caller sees today

`CatalogError::CasFailed` maps to `409 CONFLICT` with `Retry-After: 1`
(`crates/arco-api/src/error.rs`). The trial responses confirm both:
`{"code":"CONFLICT","message":"control catalog conflict retry budget exhausted after 1.5 seconds"}`
with `retry-after: 1`. Iceberg and Unity Catalog map `CasFailed` to their commit-conflict errors.

Two problems:

1. **The signal is ambiguous.** `CasFailed` is produced at more than a dozen production sites besides
   these four exhaustion points (retention coordination, restore, metastore ledger, state-store
   reads, compaction publish and others). A caller sees `CONFLICT` for "your request conflicts with
   current state" and for "the catalog was busy and I gave up" and can tell them apart only by
   matching message text. The first needs the caller to re-read and decide; the second is safe to
   repeat unchanged. #742 fixed the same ambiguity for the legacy lock by giving it its own error and
   `503 CATALOG_WRITE_BUSY`.
2. **The budget is fixed and invisible.** It cannot be tuned per deployment, and until #763 nothing
   recorded how many attempts fit.

## Options

### 1. A distinct signal for budget exhaustion

Add a variant produced only at the four exhaustion sites, and map it like `LockContended`:
`503` with a stable code and `Retry-After`, Iceberg and Unity Catalog to their retryable-unavailable
errors. Do not remap `CasFailed` as a whole, because of the other sources above (listed by a search of `crates/`, not exhaustively audited).

- Blast radius: `control/v1` is opt-in per root (unlisted roots default to legacy), so only
  deployments that already enabled it see the status change.
- Touches: the new variant, four mapping sites (`catalog`, API, Iceberg, UC), the exact-message API
  unit test, and the arco-ops harness matcher, which accepts only the 409 text.
- Open: reuse `CATALOG_WRITE_BUSY` so clients handle one busy signal, or add a distinct code so
  operators can tell lock contention from compare-and-set contention.

### 2. A configurable budget

Keep the default at 1.5 s, accept an override within a bounded range, and measure before anyone is
asked to change a default. The measurement plan, with the success criterion fixed before running:

- Same in-region harness and shape, attempt logging on, budgets of 1.5, 3 and 5 s, with 4 writers
  and then 8.
- Question answered: at what budget do all simultaneous writers succeed, and what does it cost in
  tail latency? A caller can now wait up to the budget plus one attempt (observed overshoot: up to
  about 0.55 s).
- Not answerable from existing data: whether a longer budget lets all four succeed. The data is
  consistent with it but does not show it.

### Not proposed

- Raising the default or retrying until success: trades refusals for unbounded tail latency and is a
  product decision.
- Group commit, where concurrent writers share one compare-and-set: the real route to parallelism
  on a single head, and large enough for its own ADR.

## Recommended order

1. Option 1, which mirrors #742 and changes no timing.
2. Option 2 with the measurement above, only after option 1 so the refusal is distinguishable while
   the budget is varied.

## Questions for the owner

- Should budget exhaustion share `CATALOG_WRITE_BUSY` or have its own code?
- Is a bounded configurable budget wanted, and where does it live (binding configuration or
  environment)?
- Is any existing `control/v1` deployment matching on `409` for these refusals?
- Is retrying with the same `Idempotency-Key` after a refusal safe and supported? Nothing is applied
  for a refused create, so it should be, but it was not tested.

## Limits of the evidence

Plain mode only: enrolled serving refuses `control/v1`, so there is no enrolled result. Four
writers, simultaneous arrival, one host shared by servers and harness. Three `control/v1` trials.
