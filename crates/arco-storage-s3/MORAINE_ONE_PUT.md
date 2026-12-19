# One-PUT catalog experiment

A warm keyed create took **1 conditional PUT out of 4 HTTP requests** in the
experiment and **5 conditional PUTs out of 27 requests** through stock
`ControlCatalogAuthority`. Both used `S3StorageBackend`, the same local HTTP
fixture, and a fresh process per measured create, including stock. Each path
had a separate workspace with one seeded catalog. The experiment was already
bootstrapped with one receipt/intent slot and byte capacity remaining. The stock
PUTs were for the transaction, L0 segment, index, manifest, and current HEAD.
The stock measurement uses the normal authority constructor with an inert
projection notifier, so delivery is outside both measurements.

## Run it

Run these from the repository root with the repository toolchain and Python 3.

```sh
cargo build --locked -j 2 -p arco-storage-s3 --features qualification --example moraine_one_put
proof_target="$(cargo metadata --locked --no-deps --format-version 1 |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')"
python3 -B scripts/tests/moraine_one_put_loopback.py "$proof_target/debug/examples/moraine_one_put"
```

Locally, use `cargo shared build` and `cargo shared metadata` in place of the
standard commands if you have the shared-target helper. Add `--offline` if the
locked dependencies are cached. The runner prints each actor's PID, outcome,
HTTP counts by method and response, applied PUT count, and PUT paths. Add `--trace NEW_FILE.json` to retain every object
request, including response status or drop, conditions, byte counts, and
application outcome. All actors get only synthetic credentials and a numeric
loopback endpoint. The fixture uses a separate port per actor to attribute
concurrent requests while keeping a shared object image.

## Observed requests

These are transport counts from the loopback run, not estimates from call
sites. Stock HEAD and GET counts are observations, not test assertions. An
applied PUT is counted even if its response never reached the actor.
There is no finalization PUT. Readback, verification, and accounting for the
stock cold seed are separate from the matched create.

| Phase | HEAD | GET | PUT sent | PUT applied | Result |
|---|---:|---:|---:|---:|---|
| Experiment bootstrap (`one`, `lost`, `pending`, `race`, `equal-size`, each) | 0 | 0 | 1 | 1 | Create empty cell with `If-None-Match: *` |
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
| Torn read observation | 2 | 1 | 0 | 0 | Differing versions and lengths, unresolved |
| Equal-size seed | 2 | 1 | 1 | 1 | Seed a catalog with a long description |
| Equal-size winning edit | 2 | 1 | 1 | 1 | Change the version while keeping the same object length |
| Equal-size torn create | 2 | 1 | 0 | 0 | Stale GET between equal-length HEADs, unresolved |
| Stock cold seed | 1 | 0 | 5 | 5 | Missing HEAD (404), first create includes initialization |
| Stock matched create | 16 | 6 | 5 | 5 | Four create-only artifacts and HEAD CAS |
| Stock keyed replay | 12 | 7 | 0 | 0 | Same result |
| Stock outbox check | 20 | 10 | 0 | 0 | Two durable intents after two creates and replay |
| **Total across 29 actors** | **90** | **44** | **25** | **24** | **159 HTTP requests** |

Successful reads are HEAD 200 and ranged GET 206. Except for the two dropped
responses and the lost race (412), PUTs return 200. The bootstrap row describes
five separate phases, not five requests per phase.

## What it proves

The experiment keeps the visible catalog row, SHA-256 digest of the operation
and inputs, original result, and projection intent in one bounded object. A
writer pins HEAD → bounded range GET → HEAD and requires matching opaque
versions and lengths. The equal-size race parks a competing create at its GET.
An edit changes the object and its ETag without growing or shrinking it. Both
HEADs and the stale GET reported 858 bytes in this run. The test compares
the observed lengths, not a fixed byte count. The create returns unresolved
without a PUT, preserving the winning image exactly. Disabling only the
version comparison made the torn create send a PUT that the fixture accepted,
failing the check with both size comparisons still in place. The monotonically
increasing sequence and content ETags prevent ABA within the fixture's writer
rules.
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
This is a loopback HTTP comparison for one small mutation, not evidence of S3
durability, equivalent implementations, latency, throughput, or provider
qualification.
The experiment does not replace the stock transaction, history, secondary
indexes, lifecycle, or recovery machinery. It proves no provider consistency,
multi-root behavior, indefinite retention, downstream delivery or delivery
deduplication, or production readiness. The caller must know to use read-only
recovery after ambiguity. There is no durable client attempt journal or
automatic resolution when the original never lands.

## Matched staging S3 run

Run from the checkout to test, with Python 3.11+, Cargo and AWS CLI v2.
The staging example and loopback example call the same mutation functions.
The runner builds into an isolated target under its evidence directory unless
`CARGO_TARGET_DIR` is explicit. Actors emit their compiled source-build identity
before provider work; the runner and replay require it to match the manifest.
Set `ARCO_QUALIFICATION_PROFILE=release` for performance runs on the benchmark
host. The default is `dev`; the retained build command records the selected
profile. Reuse an explicitly owned `CARGO_TARGET_DIR` for repeated builds.
Historical traces without this marker require their original verifier.
Rehearse with synthetic credentials on a numeric loopback listener first:

```sh
python3 -B scripts/tests/moraine_one_put_staging.py --rehearse --pairs 2 --evidence /private/new-local-run
```

For AWS, supply a private target JSON with `profile`, `region`, `role_arn`,
`bucket`, `prefix` and `session_policy`. The latter names the admitted JSON
policy file relative to the target file. Use a dedicated staging bucket and a
new reservation ending in `moraine-one-put-<unique-id>/`. The runner compares
the policy with the expected GetBucketLocation, prefix-limited ListBucket and
object Get/Put grants. The profile issues a 900-second role session. The runner
checks the STS identity, checks the reserved prefix is empty and passes only
scoped temporary credentials to actors. Optional `client_env` entries support
`AWS_SERVER_SIDE_ENCRYPTION`, `AWS_SSE_KMS_KEY_ID`, `AWS_SSE_BUCKET_KEY_ENABLED`
and `AWS_REQUEST_PAYER`. Bucket-default encryption requires no extra settings.

```sh
python3 -B scripts/tests/moraine_one_put_staging.py --target /private/target.json --pairs 40 --evidence /private/new-aws-run
```

Each arm gets one seeded catalog in a fresh workspace for each pair. Both seeds
finish before measurement. The first measured arm alternates each pair. Both
use a fresh process, the same bucket, region, credentials, options and adapter
construction. The actor starts a monotonic timer **after** constructing the S3
backend and scoped storage, immediately before calling the shared operation.
It stops when that operation returns the acknowledged catalog result. This
includes authority construction, lazy connection/TLS setup, signing, reads,
conditional writes, HTTP observation and any object_store retries. Process
startup, client construction, fixture seeding, final result serialization,
inspection, and downstream delivery are outside the timer. Quantiles are
empirical nearest-rank p50 and p95 over 40–100 complete, balanced pairs.
The fixed workload measures a fresh client against seeded state.

The feature-gated observer checks the destination and scoped key before each
HTTP attempt, then records method, retry index and returned status (or transport
error). The actor disables redirects and reqwest-internal retries. The ordinary
object_store read retry policy and the adapter's single-attempt conditional
write policy apply. The local rehearsal cross-checks counts against the server
and injects one retriable GET failure.

The loss actor exits after reqwest receives a successful conditional PUT
response and before object_store returns it to Arco. This injects a lost
acknowledgement at the client boundary. Fresh processes run the read-only
`recover-create` operation before and after an edit. The runner checks both
original results, zero recovery PUTs, the live row, receipts and outbox. In the
race, two processes with distinct keys and descriptions target the same name.
Both pin the original object through the second HEAD before either CAS proceeds.
The loser must see a rejected CAS, fail to recover a receipt and fail to create
the same name again. A final read checks the exact winning receipt and intent.

The runner creates a new mode-0700 evidence directory and keeps the executed
binary, source and binary hashes, selected commit, private target and scoped
session identities, raw per-process JSONL, and each phase's input and result.
Only a complete run produces quantiles. A failed run retains its traces; use
a newly admitted prefix and evidence directory for the next attempt. S3 objects
and versions remain in staging for inspection.

### Warm first and successor on the bounded inline layout

The current inline reader pins its HEAD with one bounded GET whose response
binds the bytes and CAS metadata, replacing HEAD/range-GET/HEAD. The shared
adapter still validates the body length and cap, and the writer still publishes
with If-Match. Historical request tables and staging timings below retain their
original source identity. Re-run the corrected runner before assigning provider
timings to this change. See the [Moraine performance qualification contract](../../docs/spec/moraine-performance-qualification.md).

`catalog_inline_warm_s3.py` uses the staging admission and HTTP observer above.
Each block gives all three arms the same three fresh keyed creates in separate
equal-length workspaces. One current-thread actor constructs one S3 backend,
then seeds the stock catalog. The seed exercises the ordinary read client and
the conditional write client. Each timer surrounds one subsequent create with
a new catalog authority, including construction, inline rendering where
applicable, response handling and synchronous HTTP observation. Stock and both
inline layouts begin their provider work with the same scoped write-format gate.
The fixture requires one logical HEAD of an absent format marker per create
and counts any HTTP retries separately. The inline renderer still performs
its internal marker check in memory. The marker check is matched at the
provider boundary, while payload and validation/immutable-chain reads differ
by design. Measured actors do not dispatch LIST requests.
The pair sample sums its two timers. Process startup, seed and readback are
outside both timers. Report nearest-rank p50 and p95 over samples per arm.
The matched delta is the median of stock pair minus experimental pair within
each block, in milliseconds. A full hosted run executes all six orders six times.

The experimental arm validates and renders a small authenticated format-9 cut
in memory, then publishes format 9002. Both successors spill the four
displaced objects. The canonical successor also writes its four new objects.
Retention validates the parent at publication and uses the successful HEAD's
provider modification time. The writer needs no separate retention read or
write. A fresh read-only actor checks both cuts against the returned catalogs,
keyed receipts and outbox intents, and checks the final slot's canonical
addresses for absence. Replay derives the outstanding PUT count from the
ACK slot addresses checked against the successor writes and final readback.
This exercises two commits at a fixed render time, with
projection delivery disabled.

Run from a clean commit and use a fresh private evidence directory. Offline
verification checks the retained executable hash and the recorded source
inventory against the pinned Git commit. For hosted runs,
supply the operator target and exact session policy for a new empty sibling
prefix inside the previously qualified staging scope. Raw traces, identities,
object addresses, session receipts and the retained executable stay private.

```sh
python3 -B scripts/tests/catalog_inline_warm_s3.py --rehearse --blocks 6 --evidence "$local_evidence"
python3 -B scripts/tests/catalog_inline_warm_s3.py --target "$private_target" --blocks 36 --evidence "$hosted_evidence"
python3 -B scripts/tests/catalog_inline_warm_s3.py --verify --expect-head "$run_head" --evidence "$hosted_evidence"
```

The staging results from `c3a64b2c2775065b483f31a23b15597d63fa2a59` are
historical. Stock alone paid an S3 marker HEAD and reused an authority built
outside the timers. Those numbers do not measure the corrected comparison or
matched production APIs. Verify that evidence using the original runner.
New hosted measurements are deferred until the stack is integrated.

The older fresh-client study measured a single create against its original
one-object experiment. A cold versus warm comparison on the same format-9002
writer would require a separate matched experiment.

### Combined lost acknowledgement, successor and collection

Use Python 3.11 or newer. Each run uses a new private evidence directory. The
versioned staging target uses a fresh sibling of the previously admitted prefix
and the same session policy as the warm runner, with one additional Allow statement.
Its only action is `s3:DeleteObject` on the exact object
`<run-prefix>/tenant=moraine/workspace=inline-proof-retention-combined/control/v1/domains/catalog/indexes/qualification-orphan.idx`.
The actor creates that object with a create-only PUT. Only the collector may
send DELETE, and the HTTP observer checks the exact destination before dispatch.
For both inline writers it also refuses a HEAD PUT without If-Match.

```sh
python3 -B scripts/tests/catalog_inline_combined_s3.py --rehearse --evidence "$local_evidence"
python3 -B scripts/tests/catalog_inline_combined_s3.py --target "$private_target" --evidence "$hosted_evidence"
python3 -B scripts/tests/catalog_inline_combined_s3.py --verify --evidence "$hosted_evidence"
```

The inline writers check the provider format marker before rendering, as in the
warm benchmark. The first writer exits at the HTTP response boundary after its
one conditional HEAD PUT succeeds. A separate actor reads the applied ticket.
An inline successor displaces it. Collection first runs at the successor HEAD's
provider timestamp, then eight logical days later. The collector compares
ETag, size and timestamp across LIST and HEAD. Eligible candidates require a
non-null VersionId and matching direct HEAD observations, one after LIST and
one immediately before DELETE. This narrows the race window without making the
unconditioned DELETE atomic with HEAD.

The verifier requires the deleted key to be absent from inventory and return
404 to a fresh direct HEAD. The original exact read after deletion must match
its pre-displacement row, receipt and intent. A boolean records whether the
DELETE 204 and HEAD 404 carried the S3 delete-marker flag. The loopback fixture
models that marker and retains the hidden payload. This qualifies current-key
visibility, not historical-version deletion or reclamation, real elapsed
retention or projection delivery. Verify archived runs with their recorded
source. Offline verification reads local receipts and checks the retained
executable and source hashes.

### Native create recovery after a definite rejection

The local format-9001 actor has a separate `serve-durable-rejection` mode for
authenticated `POST /api/v1/catalogs`. Run the fault cases against the normal
native handler and S3 adapter with synthetic credentials and a loopback object
store.

```sh
cargo shared build --locked -j 2 -p arco-storage-s3 --features qualification --example moraine_one_put -p arco-api --features test-utils --example native_inline_catalog_retry
proof_target="$(cargo shared metadata --locked --no-deps --format-version 1 |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')"
python3 -B scripts/tests/catalog_native_rejection_recovery.py \
  "$proof_target/debug/examples/moraine_one_put" \
  "$proof_target/debug/examples/native_inline_catalog_retry" /private/new-local-run
```

The actor recognizes the simulated HTTP 409 only when a well-formed S3
`Error` envelope has one direct `Code` equal to `ConditionalRequestConflict`.
It verifies both the adapter's readback version and a fresh pin of the exact
activation image before attempting the witness CAS. The bounded witness
records a SHA-256 digest of the canonical pointer alongside the workspace,
authenticated caller, operation, receipt key, and request digest. The witness
CAS leaves the catalog revision unchanged.

The next matching request renders privately and CASes the witness to spent.
Only the caller that receives the spend acknowledgement sends the create CAS
against that spent version. Publication replaces the witness with the new
revision, receipt, and intent atomically. Each witness permits one successful
spend and at most one retry create PUT. Several contenders may attempt spend
PUTs, including after an unacknowledged spend that leaves the witness ready.

| Durable native outcome | HTTP response | Conditional HEAD PUTs |
|---|---|---:|
| Normal create from a seeded format-9 revision | 201 | 1 activation and 1 create |
| Rejected or unacknowledged activation | 503 | 1 activation attempt |
| Definite create rejection with an acknowledged ready witness | 409 with retry guidance | After activation, 1 rejected create and 1 witness PUT |
| Arbitrary 409 or 412, or malformed, duplicate, nested, or unrelated XML | 503 | After activation, 1 create attempt and 0 witness PUTs |
| Definite rejection with a changed adapter readback version or a changed re-pin | 503 | After activation, 1 rejected create and 0 witness PUTs |
| Witness CAS lost or acknowledgement missing | 503 | After activation, 1 rejected create and 1 witness attempt |
| Acknowledged spend and successful retry create | 201 | 1 spend and 1 create |
| Spend CAS lost or acknowledgement missing | 503 | 1 spend attempt and 0 creates |
| Retry create rejected or unacknowledged after an acknowledged spend | 503 | 1 spend and 1 create attempt |
| Fresh request with a pending create, missing witness, spent witness, or mismatched binding and no matching receipt | 503 | 0 |
| Committed receipt replay | 201 | 0 |

The 503 cases use `CATALOG_AUTHORITY_UNKNOWN_OUTCOME` and the native API's
usual retry guidance. An activation that never applied leaves the stock
revision available for a later activation. An applied activation with a lost
acknowledgement leaves an empty experimental envelope and no retry witness.

A definite rejection can remain unresolved if another revision wins before
the adapter readback or the publisher's re-pin, if the witness CAS loses, or
if the process exits before the witness lands. If the witness landed and its
acknowledgement was lost, a fresh request can use it after pinning the exact
witness version.

Every durable retry record carries the pinned pointer digest, the original
create binding, and a `generation` that advances on each transition. A spend
keeps both bindings. A bare `{"state":"spent"}` record has no binding, parses
as closed, and never grants a permit. The loopback operator moves a bound
spent record to a `fenced` record with a one-shot `decision`, and then that
exact fenced record to one `ready` permit. Each step is a conditional write on
the HEAD bytes and version read together. A stale version loses with 412. A
current version that fails validation is refused with no PUT. The fixture
never reuses an earlier version token, because the generation advances on each
step.

After a lost spend acknowledgement, a fresh request can try the spend if the
ready witness is still selected. An applied spend can permanently exhaust the
retry if its acknowledgement is lost, the claimant exits before the create
PUT, or the retry create is definitely rejected. Without a matching receipt
or a usable witness, later requests return 503 with zero PUTs. If a pending
create later commits, a matching request can replay its receipt. The
process-local `serve` mode retains its existing response and retry behavior.

The local fixture preserves objects across API process restarts. The
experiment leaves unchanged-HEAD 409 on real S3, storage-process restart,
and deployment unverified.
