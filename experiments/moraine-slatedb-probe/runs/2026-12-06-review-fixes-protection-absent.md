# Receipt: review fixes fail with each protection removed

Each row removes one protection from `src/oracle.rs` or `src/projection.rs`,
reruns the named test target, and restores the sources. After the runs both
files hashed the same as before. The sources were byte-identical to this
receipt's commit. Toolchain: `rustc 1.88.0 (6b00bc388 2025-06-23)`, debug
test profile, run 2026-12-06 03:24-03:32 UTC.

Command per row, from the repository root:

```sh
cargo shared test --locked --no-fail-fast \
  --manifest-path experiments/moraine-slatedb-probe/Cargo.toml <target>
```

| Protection removed | Target | Failing tests |
| --- | --- | --- |
| P1: `RevisionAdvance` fields made `pub` (documented, so the crate still builds) | `--doc` | all 3 `compile_fail` doctests (forge, substitute `pre`, drop a touched name) now compile and fail as tests; the 1 compiling doctest still passes |
| P1b: a rename issues only its new name | `--test rename_read` | 7: `{btreemap,slatedb}_issued_renames_are_complete_and_never_silently_negative`, `{btreemap,slatedb}_frozen_projection_falls_back_then_catches_up`, `{btreemap,slatedb}_unavailable_projection_falls_back_to_exact_arco`, `slatedb_flushed_reopen_keeps_index_and_watermark_coherent` |
| P2a: fixture skips the expected-head and expected-pre checks | `--test rename_read` | 3: `{btreemap,slatedb}_substituted_pre_maintenance_token_is_refused`, `writes_outside_the_fixture_stop_further_issuance` (since renamed `outside_write_visible_at_the_pre_pin_stops_issuance`, body unchanged) |
| P2b: apply compares only the pre's sequence, not its manifest id | `--test rename_read` | 3: `{btreemap,slatedb}_substituted_pre_maintenance_token_is_refused`, `layout_maintenance_republish_is_a_lineage_change_not_an_advance` |
| P3a: a projection read failure escapes as an error before the Arco read (the previous behaviour) | `--test rename_read` | 3: `{btreemap,slatedb}_unavailable_projection_falls_back_to_exact_arco`, `arco_failures_propagate_through_every_fallback` |
| P3b: an Arco fallback error is masked as an empty answer | `--test rename_read` | 2: `arco_failures_propagate_through_every_fallback`, `foreign_scope_and_uncovered_schema_never_hit` |

These results are as recorded on 2026-12-06. A later documentation fix
renamed one test (noted in its row) and narrowed the fixture's claim. The
expected-head check covers only outside drift already visible when `pre` is
pinned; see the README's "Single-writer assumption".

Two notes on method:

- A first P1 attempt with undocumented `pub` fields did not reach the
  doctests, because the crate denies `missing_docs`. The row above is the
  corrected run.
- Rustdoc on stable did not enforce an error code on a `compile_fail` block
  (a deliberately wrong code still passed), so the doctests carry none. They
  are shown to be focused by P1: with public fields the same snippets
  compile.
