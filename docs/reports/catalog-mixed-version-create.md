# Rolling a keyed catalog create across a format change

This loopback experiment calls `ControlCatalogAuthority::create_catalog` twice with the same UUIDv7 key and input. The first call can return an ambiguous outcome after its conditional HEAD write has applied. A new process running the same command recovers the original catalog from the selected receipt. The retained reader independently matches its ID, request digest and manifest to the row, receipt and single keyed projection intent.

The stock executable comes from an unmodified checkout of `6ea0c6aafed6c18865a3dd011be42f9672956b37`. Both executables are the repository's qualification actor linked to their respective catalog library and S3 adapter. The stock create and point-read commands call the ordinary format-9 authority. The service HTTP handler uses the same control authority's metadata-aware create. This trace measures the authority and loopback storage HTTP. The native API mapping in `crates/arco-api/src/error.rs` gives `UnsupportedAuthorityFormat` HTTP 503 and code `CATALOG_AUTHORITY_UNSUPPORTED_FORMAT`.

## Publication and recovery

The upgraded actor opts in with `ARCO_QUALIFY_ROLLING_CREATE=1` on an `inline-proof-rolling-*` loopback workspace. Each operation pins the provider HEAD and hydrates the authenticated catalog closure into a private store. The ordinary authority checks its actual authorization marker, resolves the caller, opens the transaction, checks the keyed receipt and stages the row and intent. The unbound service actor in this trial produces a version-1 receipt. The initial call validates the rendered size before issuing either provider write.

1. A conditional replacement of the selected format-9 HEAD installs an empty format-9001 envelope around the same pointer. Its ETag is the one-use publication right for this call.
2. The winner conditionally replaces that envelope with the new pointer and four inline artifacts. Only a successful provider write allows the authority to notify and return the created catalog. The fixture pauses delivery.
3. A fresh call pins the current HEAD. The ordinary receipt check returns the recorded result. After activation, an absent receipt gives `AmbiguousAuthorityOutcome` before staging a new command. Losing or dropping the activation acknowledgement can therefore strand the scope until an operator reconciles it. The experiment implements one activation and one create per root.

The authorization marker is stock-compatible and grants no fence against a format-9 writer. The conditional replacements of the same provider object determine which mutation publishes. Even a successor that materializes the four inline objects keeps the incompatible outer version. Re-enabling a stock writer by changing that version back would lose the fence.

| Observed scope on a one-create stock seed | HEAD | GET | PUT |
| --- | ---: | ---: | ---: |
| Normal call through activation ACK, including marker check, pin and hydration | 3 | 6 | 1 |
| Remainder of that call through create ACK | 0 | 0 | 1 |
| Fresh normal retry after the create applied | 3 | 5 | 0 |
| Fresh normal retry while the original create is pending | 3 | 6 | 0 |

The first normal call costs **two provider PUTs** including activation. The phase split is at the first conditional response. The initial phase includes the reads used to render the candidate. All object-store requests from each process are counted, including adapter readback on a miss. Setup, independent readers, stale attempts and reciprocal-race requests have separate entries in `counts.json`.

## Controls and compatibility boundary

- The stock process reads the installed marker, writes four create-only immutables and parks at its format-9 HEAD PUT. The upgrade activates and publishes using the same key. On release, the stock PUT receives 412. The adapter reads back the winning ETag, the epoch diagnostic pins HEAD, and the next transaction pins it again and returns `UnsupportedAuthorityFormat`. There is one stock HEAD PUT. Fresh stock reader and writer processes also reject 9001. The upgraded point reader sees the acknowledged row before any materialization.
- Stock's automatic conflict retry has a **1.5-second budget**. The normal race synchronizes startup before that clock runs. A separate control holds the stale PUT beyond the budget. The same process then returns `CasFailed` with the budget-exhausted diagnosis. The next independently submitted stock create explicitly rejects the format. Universal explicit rejection on the original call would require changing or upgrading the stock diagnostic before activation. A deployment requiring uninterrupted reads would also need capable readers serving those requests before activation.
- In the reciprocal race, a stock create wins and the attempted activation receives 412. A fresh upgraded call pins the new format-9 winner, activates from that exact ETag and publishes. The retained reader verifies both winners.
- Dropping the final response after application gives the initial caller `AmbiguousAuthorityOutcome`. Parking the same conditional request before application leaves the receipt absent. A normal retry returns ambiguity with zero PUTs. The fixture then evaluates the original If-Match, applies it and verifies read-only recovery. Dropping the response to activation itself also gives ambiguity and leaves its receipt-absent retry read-only.
- Changed input under the original key returns `PreconditionFailed`. A matching stock receipt and an over-cap candidate both leave format 9 selected. The upgraded executable with default settings writes five stock objects. The opted-in writer refuses a missing authorization marker.

## Reproduce

Use Python 3.10 or newer and a clean checkout of this branch. Supply an unmodified stock worktree pinned to the commit above. The runner checks both Git trees, issues two narrow locked Cargo builds with separate empty target directories, and retains both binaries. A shared-target trial produced identical executable hashes despite different compiler-artifact source paths. The isolated builds must report a freshly compiled example under the requested target. Incremental compilation is disabled for these retained targets. It records the compiler artifact, tree, lockfile digest, toolchain and executable hash, plus the actors' arguments, PIDs, results and HTTP traces. Use a new private output directory. Keep those environment-specific receipts outside the PR.

```sh
df -h .
python3 -B scripts/tests/catalog_mixed_version_create.py \
  --stock-source ../catalog-stock-format-contract \
  --output "$(mktemp -d)/mixed-version"
```

The patch is based directly on main at `6ea0c6aa`. It reuses main's #579 and #584 actor, codec, stale-CAS and exact-cut checks. #594 at `d8dcbade` is stacked on `c3a64b2c`, with common ancestor `1e683586` against this base. Its lost-response and parked-write scenarios informed the controls here. Its commits, S3 runs, retention work and replay command are outside this patch. Coverage is limited to the uncompacted three-revision fixture and the local conditional-write model.
