# Production schema commit phase diagnostic

Measure the real format-9 `ControlCatalogAuthority::create_schema` entry point
before choosing another performance change. The standalone existing
`control_mvp_gate --schema-commits` benchmark uses synthetic production-codec
schema rows over MemoryBackend. The fixture activates the format marker and
supplies an explicitly synthetic caller for bound receipts. It does not invoke
the HTTP authorizer, connect to a provider, or deliver projection intents.

The first bounded run seeds 100, 1,000 and 10,000 unrelated schemas through
ordinary control transactions, pads setup to 16 commits at every size, then
requires successful existing durable layout maintenance.
Setup is reported separately. Both lane backends receive byte-identical seed
objects (new backend versions); this is a test fixture copy, not restore proof.
One lane constructs a fresh authority for each of three creates. The other
warms two schema lookups and reuses one authority for three creates. Tail length
increases during both lanes; pair the same ordinal when comparing them. Warm
means this explicit working set, not a promise of full cache residency.

For each create, report wall time, cumulative allocation requests and bytes,
existing phase-partitioned replay/checksum/decoder counters, object classes,
storage calls and transferred bytes. Optional thread-local transition timing
partitions existing cost phases exclusively. `request` includes setup/selective
reads, residual unlabelled work and suspension. Replay, candidate rendering,
immutable publication and HEAD selection have existing named boundaries.
Nested phases do not double-count. Only this driver enables timing on a
current-thread runtime; finish it after each operation. Instrumentation and
backend bookkeeping are included in observed times. These are diagnostic wall
times, not CPU hardware counters or uninstrumented service latency.

Fresh authority readback and idempotent original-result replay follow each
sample and after drained layout maintenance. Both must match the committed
result and submit zero PUTs. Their reads are reported separately. The final maintenance probe records whether
a job was selected; three measured creates may remain below its threshold, and
a no-op probe is not a compaction result. The quiet
notifier preserves the durable projection intent but intentionally pauses its
delivery. Layout work is charged; projection/GC drain is not claimed. Three
samples are useful operation traces, not p99 or sustained-throughput evidence.

Run off-host in release with the repository toolchain and test-utils:

```sh
cargo bench --locked -p arco-catalog --features test-utils \
  --bench control_mvp_gate -- --schema-commits
```

The hosted workflow resolves the benchmark artifact using cargo metadata,
records source/compiler/CPU/binary identity, checks strict benchmark Clippy and
retains the JSON. Standard catalog units, integration, parallel-publication,
indexed semantic and localhost checks remain the accompanying correctness gate.
The timing sampler has a focused nested/cancellation/reset test. No storage
algorithm, authorization freshness, integrity commitment or admission changes.

Choose the next optimization from phase time and work together. Full-state
replay/checksum scaling warrants selective production integration; a high call
count warrants equivalent-observation reuse. Repeated serialization alone does
not establish the overall bottleneck. A follow-up S3 experiment must measure
network waits and all provider attempts separately; MemoryBackend results cannot
be combined numerically with historical S3 medians. 100,000-schema cold history,
provider contention/recovery and complete indexed production admission remain
separate qualification gates.
