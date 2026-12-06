# One-PUT catalog experiment

A warm keyed create took **1 conditional PUT out of 4 HTTP requests** in the
experiment and **5 conditional PUTs out of 27 requests** through stock
`ControlCatalogAuthority`. Both used `S3StorageBackend`, the same local HTTP
fixture, and a fresh process with one previously seeded catalog in a separate
workspace for each path. The stock PUTs were for the transaction, L0 segment,
index, manifest, and current HEAD. The stock measurement uses the normal
authority constructor, with an inert projection notifier so delivery is outside
both measurements.

## Run it

From the repository root, using the repository toolchain and Python 3:

```sh
cargo shared build --locked --offline -j 2 -p arco-storage-s3 --features qualification --example moraine_one_put
proof_target="$(cargo shared metadata --locked --offline --no-deps --format-version 1 |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')"
python3 -B scripts/tests/moraine_one_put_loopback.py "$proof_target/debug/examples/moraine_one_put"
```

Drop `--offline` if the locked dependencies need to be fetched. The runner
prints each actor's PID, outcome, HTTP counts by method and response, applied
PUT count, and PUT paths. Add `--trace NEW_FILE.json` to retain every object
request, including response status or drop, conditions, byte counts, and
application outcome. All actors get only synthetic credentials and a numeric
loopback endpoint. The fixture uses a separate port per actor to attribute
concurrent requests while keeping a shared object image.

## Observed requests

These are transport counts from the loopback run, not estimates from call
sites. An applied PUT is counted even if its response never reached the actor.
There is no finalization PUT. Readback, verification, and accounting for the
stock cold seed are separate from the matched create.

| Phase | HEAD | GET | PUT sent | PUT applied | Result |
|---|---:|---:|---:|---:|---|
| Experiment bootstrap (`one`, `lost`, `pending`, `race`, each) | 0 | 0 | 1 | 1 | Create empty cell with `If-None-Match: *` |
| Experiment seed | 2 | 1 | 1 | 1 | Set up matched warm comparison |
| Experiment matched create | 2 | 1 | 1 | 1 | Publish catalog, receipt, and intent together |
| Lost response after application | 2 | 1 | 1 | 1 | Actor exits unresolved after the dropped response |
| Earlier result, fresh replay | 2 | 1 | 0 | 0 | Original result |
| Unavailable readback | 2 | 2 | 0 | 0 | GET 503, one retry gets 403, then adapter fallback HEAD. Unresolved |
| Byte refusal | 2 | 1 | 0 | 0 | State unchanged |
| Later metadata edit | 2 | 1 | 1 | 1 | Change the same catalog description |
| Count refusal | 2 | 1 | 0 | 0 | State unchanged |
| Replay after edit | 2 | 1 | 0 | 0 | Original result, not current description |
| Same key, different digest | 2 | 1 | 0 | 0 | Rejected |
| Pending original attempt | 2 | 1 | 1 | 1 | Dropped response, then application after absent-receipt observation |
| Absent receipt while original pending | 2 | 1 | 0 | 0 | Unresolved, no resend |
| Replay after pending application | 2 | 1 | 0 | 0 | Original result |
| Concurrent race winner | 2 | 1 | 1 | 1 | Publish against the pinned ETag |
| Concurrent race loser | 3 | 1 | 1 | 0 | PUT 412, then adapter HEAD, no application retry |
| Writer during read observation | 2 | 1 | 1 | 1 | Move image between the observer's HEADs |
| Torn read observation | 2 | 1 | 0 | 0 | Differing version tokens, unresolved |
| Stock cold seed | 1 | 0 | 5 | 5 | Missing HEAD (404), first create includes initialization |
| Stock matched create | 16 | 6 | 5 | 5 | Four create-only artifacts and HEAD CAS |
| Stock keyed replay | 12 | 7 | 0 | 0 | Same result |
| Stock outbox check | 20 | 10 | 0 | 0 | Two durable intents after two creates and replay |
| **Total across 25 actors** | **84** | **41** | **22** | **21** | **147 HTTP requests** |

Successful reads are HEAD 200 and ranged GET 206. Except for the two dropped
responses and the lost race (412), PUTs return 200. The bootstrap row describes
four separate phases, not four requests per phase.

## What it proves

The experiment keeps the visible catalog row, SHA-256 digest of the operation
and inputs, original result, and projection intent in one bounded object. A
writer pins HEAD → bounded range GET → HEAD and requires matching opaque
versions and lengths. The monotonically increasing image sequence and the
fixture's content ETags prevent ABA within the experiment's writer rules.
The only publication is a PUT with `If-Match` against the observed version.
Explicit bootstrap is create-only. The persisted image is capped at 4 KiB and
two retained receipt/intent pairs. Over-capacity writes refuse without eviction
or partial publication.

Recovery is a read-only command for an earlier ambiguous attempt. The runner
waits for the original process to exit before launching it. The first injected
loss applies the PUT and closes the connection without a response. A fresh
actor recovers the original result both before and after an edit to that same
catalog. The fixture checks one logical row and one create intent, including
their exact digest and result. The pending variant keeps the fully received
original request and drops its response before applying it. An absent receipt
does not settle the attempt or trigger another PUT. The fixture later applies
that same request against its original condition and a fresh actor can replay
the result.

## Limits

The in-memory HTTP fixture survives client processes, not a fixture or storage
crash. Its ETags, conditional evaluation, and failure timing are synthetic.
This is an HTTP request comparison for one small mutation, not equivalent
implementations or a latency, throughput, or provider qualification result.
The experiment does not replace the stock transaction, history, secondary
indexes, lifecycle, or recovery machinery. It proves no provider consistency,
multi-root behavior, indefinite retention, downstream delivery or delivery
deduplication, or production readiness. The caller must know to use read-only
recovery after ambiguity. There is no durable client attempt journal or
automatic resolution when the original never lands.
