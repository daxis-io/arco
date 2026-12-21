# Compatible catalog allocation improvements on main

This change ports the owned-state commit and streaming replay checksum from the
performance stack onto main, without experimental indexed layouts, token changes,
capture APIs or routing. The paired release diagnostic is retained as an ignored
test, and the existing main CI exercises normal checksum compatibility tests.

After selected-state verification and preconditions pass, commit consumes its
request-local ReplayState and transaction-reference vector. Capture the child
age anchor from the unchanged parent before moving those fields. Candidate
failures discard owned state before any publication; selected state is never
mutated in a shared reader. Required replay and checksums remain in place.

Checksum calculation borrows source keys/values/outbox records and serializes
the existing format-9 representation through a 64 KiB buffer into SHA-256.
Field/key ordering, binary arrays, tombstones, expiry omission, provenance and
error handling preserve the existing digest. Generic hash and full-state work
counters retain the same meaning. Compatibility tests compare exact JSON and
hash against the original owned encoding; allocation tests exclude fixture
construction and bound checksum scratch at 100 and 10,000 rows.

Earlier performance-stack measurements are evidence for that pinned source,
not a performance qualification of current main. A paired local release fixture
showed less checksum time; separate complete-command runs showed substantially
less allocation but did not establish controlled command latency. Keep those
claims distinct. Run the ignored diagnostic without test-utils to avoid biased
work-counter overhead:

```sh
ARCO_CHECKSUM_CPU_REPORT=/tmp/checksum-cpu.json cargo test --locked --release \
  -p arco-catalog --lib \
  state_store::control_mvp::replay_checksum::tests::paired_checksum_cpu \
  -- --ignored --exact --nocapture
```

Both changes reduce overhead while the format-9 command still reconstructs,
serializes and hashes unrelated state. The next architectural milestone remains
indexed retained-root protection and reader admission, then selective full
CatalogAuthority commands with existing authorization, receipts and intents.
Dependency inventories must be bound to source evidence inside retention
coordination, not turned into a full-catalog foreground validation step.
