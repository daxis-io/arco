# Catalog performance work inventory

Scope: catalog reads, mutation preparation, publication, maintenance and qualification for the format-9 production path and experimental indexed V3 path. Initial source pin: 9067b350. A status of fixed means demonstrated in the experiment, not merged or enabled in production. This is a working inventory of 20 known costs and evidence gaps, not an exhaustive audit of query engines or every Arco service. Preserve correctness checks until an equivalent authority, authorization and retention proof replaces them.

Track each change by ID. Update the evidence and state when a fix is measured, including failures and total maintenance work. A local work count is not provider latency or sustained throughput. Sources and evidence anchors follow the table.

| ID | Area | Current state | Evidence | Next action |
| --- | --- | --- | --- | --- |
| P01 | Production authority setup and replay | open; experiment avoids it | External historical diagnostic H1: 90.12% setup/selective reads plus replay; approximately 118 immutable probes/mutation. Current commit still materializes. | Selective production command integration with equivalent liveness/policy/retention checks |
| P02 | Production full-state clone and checksum | open; structural | control_mvp.rs:6756 clones base state; :6827 computes full candidate checksum; :8624 builds complete digest serialization. CPU dominance unmeasured. | Incremental authenticated commitment integration; measure CPU scaling |
| P03 | Production immutable cache-hit metadata probes | partly deduplicated; publication probes remain | read_cache.rs cache_version/cache_version_matches issue HEAD; commit resets preparation observations. | Per-phase request ledger and retention-safe reuse, never disable checks without replacement proof |
| P04 | Production five PUT publication stages | open by default; opt-in parallel publication | Stock publishes transaction/segment/index/manifest/HEAD. Parallel experiment reduces stages not PUT count. Indexed experiment uses one foreground PUT. | Qualify integrated small-mutation publication with production semantics |
| E01 | Repeated active-marker reads | fixed experimentally | Shared admitted active marker context removes HEAD+GET; pre-marker reload remains. | Track in production integration; does not cache policy decisions |
| E02 | Post-pack page/directory misses | fixed for warmed authority within cache budget | Regional baseline four/five range reads became zero. Independent cold authorities still miss. | Cold-cardinality and eviction workload qualification |
| E03 | Repeated warm authority GET | removed for eligible continuations | S3 verifies PUT-only continuations; conflicts/replay/errors/packing require fresh preparation. | Account for refresh/conflict frequency in realistic workloads |
| E04 | Value arrays plus inline page hex | fixed in experimental V3 | External historical comparison H2: S3 median bodies 148 KB to 52 KB; foreground+packing bytes down 61.5%; median latency gains modest. | Preserve format separation and qualify larger workloads |
| E05 | Retained tail rewritten per commit | still structural | Whole bounded HEAD inline payload plus historical roots is serialized/replaced. V3 shrinks it but does not remove retransmission. | Measure byte-based pack policy; compare only after history/visibility contracts |
| E06 | Packing frequency and four-pack cap | bounded consolidation locally and on S3 verified; larger checkpoint open | Local retained-history tests and external H4: four fixtures each complete twelve writes, six packs and two routine merges. Fresh exact reads and validated pack selections survive stale publication and interrupted maintenance delivery. Existing per-pack root/byte and four-selected-pack caps remain. | Indexed historical checkpoint/archive for larger retained history; maintained sustained qualification remains open |
| E07 | Pending page decode/re-encode/hash and ancestor churn | verified repeated work; CPU impact unprofiled | index::decode hashes, parses, reserializes/reference-hashes; four independent COW updates generate superseded ancestors. | Profile before batching/shared-node representation; retain external-data authentication |
| E08 | Clear-all immutable cache eviction | open risk; bounded behavior intentional | Cache::reserve clears all pages/directories on budget overflow. Charged bytes are not RSS. | Measure hit-rate/latency under many roots and scopes; change policy only with evidence |
| E09 | Logical key hex and production envelope internals | residual byte overhead | Indexed bridge hex-encodes KV keys; audit/receipt internals unchanged by V3. | Byte ledger preserving ordering and shared codecs; not blindly strip receipts/intents |
| T01 | Conditional replacement wait | observed; mechanism unresolved | External historical comparison H3: paired-key CAS slower in 18/18 blocks; 4/64/256 KiB medians 36.6/38.4/40.5 ms. | Connection/upload/service tracing; don't call universal provider floor |
| T02 | Conflict metadata read then repin | verified in adapter; contention impact unmeasured | precondition_failed does metadata HEAD; indexed caller subsequently repins coherent authority. | Rejected-work ledger; inspect callers before changing version-return contract |
| T03 | Ambiguous/rejected work lost from result counters | open instrumentation debt | prepare_successor fallback discards speculative Work; error results omit some Work. HTTP/backend counters remain authoritative. | Full attempted-work/error phase accounting before throughput claims |
| Q01 | Proof recording inside ACK timer | known fixture overhead | Bridge retains read/write copies; diagnostic clones records inside timer; command freezing happens before timer. | Report engine and end-to-end command timing with proof bookkeeping separately |
| Q02 | Unmatched native obligations | qualification gap | Native Moraine fixture lacks identical caller-bound receipts/audit intents; graceful close precedes fresh readback. | Match obligations and provider kill-after-ACK recovery tests |
| Q03 | Sustained concurrency/backlog/cold hypertenancy | untested | Six- and twelve-write serial bounded cases do not establish throughput, p99, CAS amplification or idle first-write cost. | Long maintained runs, cold/warm cardinalities, conflict sweeps and drained work |
| Q04 | Production rollout contracts | unimplemented for new layout | Live policy/revocation, public StateToken admission, delivery/ACK/trim, checkpoint history and retention/GC still gated. | Integration owner and invariants before activation |

## Source and evidence anchors

- Production: `crates/arco-catalog/src/state_store/control_mvp.rs` (commit materialization/clone/checksum); `control_mvp/lazy.rs` (selected manifest and replay); `control_mvp/read_cache.rs` (version/liveness probes).
- Storage: `crates/arco-storage-object-store/src/lib.rs` (`put`, `precondition_failed`); `crates/arco-storage-s3/src/lib.rs` (normal versus single-attempt conditional client).
- Indexed experiment: `experiments/incremental-catalog-probe/src/{lib,index,points,byte_string}.rs`; shared command fixture `examples/support/{production,commit}.rs`; actor `examples/s3_diagnostic.rs`.
- Generic reproducible proof: experiment tests, independent vectors and localhost HTTP runner. Provider source/binary/raw receipts remain in private qualification evidence.
- [Indexed state experiment #646](https://github.com/daxis-io/arco/pull/646), [production interpreter #656](https://github.com/daxis-io/arco/pull/656), [bridge #657](https://github.com/daxis-io/arco/pull/657), [complete records #658](https://github.com/daxis-io/arco/pull/658), [cache/continuation #660](https://github.com/daxis-io/arco/pull/660), [sealed WAL candidate #666](https://github.com/daxis-io/arco/pull/666), [paired transport #670](https://github.com/daxis-io/arco/pull/670), [compact V3 #674](https://github.com/daxis-io/arco/pull/674), [bounded consolidation #678](https://github.com/daxis-io/arco/pull/678), [consolidation qualification #680](https://github.com/daxis-io/arco/pull/680). These identify workstreams, not merged/production status.
- Acceptance contract: [Moraine performance qualification](moraine-performance-qualification.md). Warm serial latency, sustained throughput, tails, visibility and maintenance are separate gates. The tested native Moraine fixture has fewer receipt/audit obligations.

## Priority and investigation boundaries

1. **Production small-mutation integration (P01-P04/Q04):** largest practical product opportunity; the tested fast path has not replaced the current production path.
2. **Maintenance progress (E05/E06):** bounded adjacent-pack consolidation first; larger history requires an indexed checkpoint/archive and explicit retention policy. No implicit historical-root dropping or raised unbounded limit.
3. **Failed/contended work accounting (T02/T03/Q01):** prerequisite for useful sustained concurrency results.
4. **Measured remaining wait (T01):** transport experiments isolate client/key/size effects, but do not prove a universal S3 floor. WAL changes add a separate correctness and lifecycle bill.
5. **CPU/cache follow-ups (E07-E09):** target only measured scaling or contention; a small serial residual cannot explain the full observed network wait.

Missing coverage: cold S3 cardinality sweep, post-eviction working sets, independent writer contention/cancellation, process death immediately after durable publication, remote restore/retention/reclamation behavior and policy freshness under warm authority reuse. Do not mark these as passed from a clean serial run.



## External measured evidence identities

Environment-specific raw receipts remain private. The archive keys and hashes below identify the immutable inputs behind quantitative rows without publishing infrastructure or fixtures. The public examples/tests provide generic reproduction, not byte-identical historical provider receipts.

- **H1, external historical evidence:** private qualification archive `20261212-schema-baseline/comparison.json`, SHA-256 `0c26f9a1e2269a194c94b869e4c493e2ee33be5db95879119ad79a6584fcacbc`, measured source `62b00e1d432f3af90a5c600cf538acd616e676d2`. These archived numbers were not remeasured for this consolidation change.
- **H2, external historical evidence:** private qualification archive `20261218-compact-v3-s3/comparison.json`, SHA-256 `f91adbb6e82a6dd6090dea0296a2660bb7ef60dfed86e99c57117f40282ec3d7`, measured source `9067b350727dbc4b72bb7deac6c679d078a5d112`. These archived numbers were not remeasured for this consolidation change.
- **H3, external historical evidence:** private qualification archive `20261218-paired-put/comparison.json`, SHA-256 `070f215054a61666e453fff6a65dc238e9eb2ace672330d771a14dcdc52caf75`, measured source `365186808d9b00114e2d450cd0fef42abf7b3542`. These archived numbers were not remeasured for this consolidation change.

Local reproduction for E06: `cargo shared test --locked --manifest-path experiments/incremental-catalog-probe/Cargo.toml --test indexed_schema consolidation`; complete-record/retry coverage: use `--test commit_records consolidation`. Actual S3-adapter request shape is exercised by the documented localhost runner. These are local checks, not provider latency.

- **H4, external bounded consolidation evidence:** private qualification archive `20261218-consolidation-s3/comparison.json`, SHA-256 `80ae3fae3628518a32cd541ab0527f8605378795f6db5dc47ca14a169411410f`, measured source `902751eed31ceeb0e23ebb9411bf61a8db44386d`. Four independent serial fixtures; twelve creates, six packs and two routine consolidations each. Fresh token reads plus separate validated HEAD inventories follow deterministic stale publication and process exit after confirmed maintenance PUT response headers. This is bounded progress/recovery evidence, not unknown in-flight outcome, sustained throughput, production policy or indefinite history qualification.
