# Gate 2 · Retaining a displaced inline catalog revision

The proposed contract for this experiment gives an exact revision 30 days of
protection **from displacement**. Token admission and GC's retention of the
historical read closure use the same inclusive one-hour skew margin. A fresh
process may open the immediate parent through day 30 plus one hour. One second
later the reader rejects the token. That expiry does not make the parent
manifest unreachable while the selected manifest still links to its ID and
digest.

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
interval, the canonical closure of the parent. After expiry it reads just the
immediate linked manifest, checks its digest and the same retention manifest
format gate, and marks its path live. It does not reopen the expired historical
cut or walk its ancestry. Shared transactions, segments and indexes stay live
through the selected closure. The collector marks slot addresses even when the
slot supplies the bytes locally. The seed manifest remains an explicit fixture
root.

The collector requires a single catalog inventory page without a cursor. It
requests 64 entries, and even exactly 64 returns a cursor and aborts before
any DELETE. Within that bound it verifies the presence of required live
canonical objects, validates candidate versions, sizes and times against HEAD
requests and rechecks the selected catalog HEAD before issuing DELETEs.
Unreachable manifests must clear a 30-day object-age floor plus one hour.
Other unreachable immutable objects must clear seven days plus one hour.
A missing timestamp, unavailable linked manifest or LIST omission of a required
live object stops the plan before the first deletion.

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
4. Just before the winner publishes, a distinct canonical writer prewrites
   four objects and is killed at its unapplied CAS. Its transaction, Arrow
   segment and index are collected at the skew boundary. Its manifest is
   exactly at the age floor and must remain until the next second.
5. A reader spanning the CAS and collection returns the original rows, receipts
   and intents. Fresh processes read the displaced closure at 30 days and at
   the inclusive skew boundary, and replay the prior keyed receipt with zero
   writes. At the next second the token fails. GC deletes the abandoned
   render's manifest. The selected manifest's parent ID and digest still match
   the surviving predecessor bytes. Its transaction, Arrow segment and index
   survive, the successor exact read passes, and repeat collection is empty.
6. With the parent still protected, the fixture suppresses HEAD's Last-Modified,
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
| Concurrent GC before CAS, four stock orphans | 7 | 5 | 1 | 0 | 4 |
| Protected GC after CAS, four stock orphans, inline / canonical | 7 | 14 / 18 | 1 | 0 | 4 |
| Protected GC after CAS, empty, inline / canonical | 3 | 14 / 18 | 1 | 0 | 0 |
| Protected GC at skew boundary, inline / canonical, three unrelated objects | 6 | 14 / 18 | 1 | 0 | 3 |
| Fresh protected prior exact read, inline / canonical | 2 | 14 / 18 | 0 | 0 | 0 |
| Expired GC, inline / canonical, one unrelated manifest | 4 | 8 / 12 | 1 | 0 | 1 |

Compared with #584's uncontended fresh spill, reuse adds four HEADs from the
failed preconditions and four verification GETs. Retention publication costs
zero additional HTTP attempts because its evidence is in the existing
successor CAS and its provider metadata. The full summary counts every phase,
including preparation, faults, replay, verification and repeated collection.

### Review regression

The revised fixture failed on actor `663f506d9301651230ac0b0dfe582dad219feafb`.
That actor deleted both manifests at the expiry boundary. The corrected
collector adds one bounded GET of the still-linked manifest after expiry.

## Boundaries

The experiment trusts stable provider timestamps, content ETags, complete
scoped inventory of this fresh fixture, create-only immutables, and the two
allowed publications. Snapshot reads copy authenticated Arco bytes into the
existing private reader. The renderer uses one fixed hour to exclude stock
age-anchor links. Provider age and GC time advance separately from rendering.
The one-hour allowance applies to the difference between the fixture's
provider and checking clock. The test uses whole-second timestamps.

The final HEAD recheck and DELETE are separate requests. While the collector
plans on revision 2 it defers all candidate `inline-*` names. These are disjoint
from stock orphan names, and every unpublished successor object has that
prefix. This can retain failed renders indefinitely if no successor wins.
Sequence 3 is terminal. The fixture demonstrates no arbitrary-chain GC or
provider qualification. General multi-writer reclamation, further HEAD
rewrites, provider versioned deletes,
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
