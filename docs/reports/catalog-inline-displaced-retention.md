# Gate 2 · Retaining a displaced inline catalog revision

The proposed contract for this experiment gives an exact revision 30 days of
protection **from displacement**. Token admission and GC use the same inclusive
one-hour skew margin. A fresh process may open the immediate parent through day
30 plus one hour. One second later the reader rejects the token, even if the
manifest is still present. Reachability protects shared dependencies regardless
of age.

## Durable evidence

The qualification actor accepts `inline-retention-first` on a dedicated
`inline-proof-retention-*` loopback workspace. A stock seed is revision 1.
Revision 2 uses an inline slot. Its one successor is revision 3 with an inline
or canonical layout. In this protocol each published HEAD is written once at
its sequence. Format 9002 distinguishes this experiment from the #584 fixture.

The successor validates that its rendered manifest commits to the pinned
predecessor's ID and digest before spilling or attempting a CAS. The successful
CAS both displaces that predecessor and publishes its new protection. The
backend's Last-Modified on **that version of HEAD** supplies the time of
application, including a delay of any length before CAS. There is no separate
retention PUT or timestamp read on the writer. A reader pins HEAD between
matching metadata observations, verifies the selected manifest and derives
the immediate parent ticket from that manifest. It checks the deadline before
loading the parent's canonical bytes.

The collector authenticates the selected closure and, during the protected
interval, the canonical closure of the parent. It marks the canonical addresses
of slot bytes even when the slot supplies the bytes locally. The seed manifest
is a permanent fixture root. At sequence 2 the collector also defers every
unpublished `inline-*` object, since another render can be waiting to CAS its
canonical bytes. This can retain failed renders indefinitely if no successor
wins. At sequence 3 the two-create protocol admits no further commits.

The collector reads a bounded catalog inventory, verifies the presence of
required live canonical objects, validates candidate versions, sizes and times
against HEAD requests and rechecks the selected catalog HEAD before issuing
DELETEs. Unreachable manifests must also clear a 30-day object-age floor plus
one hour. Other unreachable immutable objects must clear seven days plus one
hour. A missing timestamp, unavailable protected manifest or LIST omission of a
required live object stops the plan before the first deletion.

## Fixture and results

Each of four independent SQLite roots stores object bytes, ETags, per-object
provider timestamps and the provider clock. Each operation runs the Rust actor
in a fresh process through the S3 adapter over numeric loopback. The provider
applies each PUT or DELETE in a database transaction. The harness closes and
reopens the database after killing the first spill process.

1. A stock writer prewrites its four objects and waits at CAS. The inline
   first create wins. The stock writer loses its CAS and refuses format 9002.
   Another process spills the exact inline bytes and dies with all four PUTs
   applied, before submitting a CAS. Both sets of objects have the same age.
2. Forty days later the successor tries four create-only PUTs, receives four
   precondition failures and compares all four stored bodies. Their original
   timestamps survive. A reader pins revision 2. The fixture holds the
   successor's final CAS and advances another 40 days, including for its four
   unpublished canonical objects in that layout.
3. In the concurrent schedule, the collector physically deletes the four
   stock orphans during that hold. The selected inline cut stays readable.
   The successor publishes and a separate process verifies its three catalogs,
   keyed receipts and outbox intents. In the other schedule the collector
   deletes the same-age stock controls after publication, while protecting
   the 80-day-old displaced bytes. Both layouts run both schedules.
4. A reader spanning the CAS and collection returns the original rows, receipts
   and intents. Fresh processes read the displaced closure at 30 days and at
   the inclusive skew boundary, and replay the prior keyed receipt with zero
   writes. At the next second the token fails while its manifest still exists.
   GC deletes exactly that manifest. Its transaction, Arrow segment and index
   survive, the successor exact read passes, and a repeat collection is empty.
5. With the parent still protected, the fixture suppresses HEAD's Last-Modified,
   refuses reads of the parent manifest, or omits it from LIST. The first two
   faults stop both an exact parent read and GC. The omission stops GC. All
   five faulted operations issue zero writes, including in the schedule with
   four eligible old orphans.

### Provider request accounting

Counts include refused writes and readback. LIST is an HTTP GET shown in its
own column. GC rows include planning, final validation and collection.

| Operation | HEAD | Object GET | LIST | PUT | DELETE |
| --- | ---: | ---: | ---: | ---: | ---: |
| Activate revision 2 | 2 | 5 | 0 | 1 | 0 |
| Interrupted spill | 2 | 4 | 0 | 4 | 0 |
| Publish inline successor with aged reuse | 6 | 8 | 0 | 5 | 0 |
| Publish canonical successor with aged reuse | 6 | 8 | 0 | 9 | 0 |
| Concurrent GC before CAS, four stock orphans | 7 | 4 | 1 | 0 | 4 |
| Protected GC after CAS, four stock orphans, inline / canonical | 7 | 14 / 18 | 1 | 0 | 4 |
| Protected GC after CAS, empty, inline / canonical | 3 | 14 / 18 | 1 | 0 | 0 |
| Fresh protected prior exact read, inline / canonical | 2 | 14 / 18 | 0 | 0 | 0 |
| Expired GC, inline / canonical | 4 | 7 / 11 | 1 | 0 | 1 |

Compared with #584's uncontended fresh spill, reuse adds four HEADs from the
failed preconditions and four verification GETs. Retention publication costs
zero additional HTTP attempts because its evidence is in the existing
successor CAS and its provider metadata. The full summary counts every phase,
including preparation, faults, replay, verification and repeated collection.

### Retained run

Base commit `1e6835867114f8ca0932f1c199ceaaef090e50e2` is the #584 merge.
The gate ran 94 actor processes and 1,304 HTTP attempts across four roots.
Inline took 296 attempts with concurrent GC and 292 with post-CAS GC only.
Canonical took 360 and 356. A read-only query against each final SQLite
database confirmed absence of all four stock orphan paths and the displaced
manifest and presence of its three shared dependency paths.

The #584 successor regression passed all 12 three-arm blocks (255 actor
phases, 3,841 attempts). The stock boundary passed (30 phases, 564 attempts),
and the Moraine fixture passed (29 phases, 162 attempts). The intentional
stock one-PUT assertion exited 1 on the four immutable families and HEAD.

| Local artifact | SHA-256 |
| --- | --- |
| Qualification actor | `1bd26422c448e378910caee6906b08ab5a6887a954755fb47082cceea6ea1c64` |
| Retention summary | `82418e661e472a4490a91c35bc25589641ea5b400f60cbb04a5f0f0d2afd58e4` |
| Successor regression trace | `2eea9f8f3cc6faf18698f6dbfc1077b9885bdee2236d3ce92206b77ab87710b9` |
| Stock boundary trace | `df4456f76f6dc9c914b3c335be4559725dc4efb1114a48932db142cf89bc8ca7` |
| Moraine trace | `70a2700757fb0aadcce685e70cab9c39ad7973df88b0cda5dda49bb8a6e53862` |

## Boundaries

The experiment trusts stable provider timestamps, content ETags, complete
scoped inventory of this fresh fixture, create-only immutables, and the two
allowed publications. Snapshot reads copy authenticated Arco bytes into the
existing private reader. The renderer uses one fixed hour to exclude stock
age-anchor links. Provider age and GC time advance separately from rendering.
The one-hour allowance applies to the difference between the fixture's
provider and checking clock. The test uses whole-second timestamps.

The final HEAD recheck and DELETE are separate requests. In the only allowed
concurrent transition, every address a successor could adopt is protected
while the collector plans on revision 2. Sequence 3 is terminal. General
multi-writer reclamation, further HEAD rewrites, provider versioned deletes,
external pins, readers outliving the admitted interval, compaction, age-anchor
retention, restore, and projection delivery require further work. The CLI
accepts collection only on the experiment format. Production format selection
and production GC have no changes. These are local correctness results.

## Reproduction

Use a fresh output directory and Python assertions. Retain a private copy of
the binary so other shared-target builds cannot replace it during the run.

```sh
df -h .
cargo shared build --locked --offline -j1 -p arco-storage-s3 --features qualification --example moraine_one_put
target_dir=$(cargo shared metadata --offline --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
out=$(mktemp -d)
actor="$out/gate2-actor"
cp "$target_dir/debug/examples/moraine_one_put" "$actor"
python3 -B scripts/tests/catalog_inline_retention.py "$actor" --output "$out/retention"
python3 -B scripts/tests/catalog_inline_successor.py "$actor" --samples 12 --output "$out/successor"
python3 -B scripts/tests/catalog_one_put_boundary.py "$actor" --trace "$out/stock.json"
python3 -B scripts/tests/moraine_one_put_loopback.py "$actor" --trace "$out/moraine.json"
# This control must exit 1 on transactions, segments, indexes, manifests and head.
python3 -B scripts/tests/catalog_one_put_boundary.py "$actor" --red-stock-one-put
cargo shared clippy --locked --offline -j1 -p arco-storage-s3 --features qualification --example moraine_one_put -- -D warnings
cargo fmt --all -- --check
uvx --offline ruff check scripts/tests/catalog_inline_retention.py scripts/tests/moraine_one_put_loopback.py
uvx --offline ruff format --check scripts/tests/catalog_inline_retention.py scripts/tests/moraine_one_put_loopback.py
```

The retention directory contains a SQLite database, an actor process ledger and
an HTTP trace per schedule, plus `summary.json` with paths, exact revisions and
request counts. The successor runner retains its trace, process ledger and
paired samples separately.
