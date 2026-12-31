# Indexed catalog state

This crate stores the state of one catalog as ordered pages below a single
conditionally written object, `indexed/head`. The stored format is specified in
[`docs/spec/indexed-catalog-format-v1.md`](../../docs/spec/indexed-catalog-format-v1.md).
A different version or publication mode is refused by every reader, writer,
maintenance step and report.

| Module | Content |
|---|---|
| `format`, `tree` | Encodings, checks and page size rules. No I/O |
| `points` | Transactions with one or more commands |
| `publish` | Uploads, the HEAD write, and settling a lost reply |
| `witness` | What this process saw of HEAD, so that it never goes back |
| `maintain` | Packing, checkpoints and consolidation |
| `read_token` | Signed tokens for clients |
| `capture` | Frozen revisions and the objects that they need |
| `retention` | A report of objects that nothing selects. It deletes nothing |
| `fixture` | Bulk loading and a small schema command for tests |

The crate does not authorize requests, does not write catalog records of its own,
and does not trim history or delete objects.

`vectors/format-v1.json` is made and checked by an independent Python program:

```sh
python3 experiments/incremental-catalog-probe/vectors/check_format_v1.py
cargo test --locked -p arco-indexed-state --lib
```

`ARCO_WARM_CREATE_REPORT=/absolute/path.json` keeps the measured requests and bytes
of 160 creates with their maintenance.
