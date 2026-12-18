# Lakekeeper catalog adaptation spike

Arco is pinned to `e3f652430d4393741ea2ac1171fcdddeadf9726c` with Rust 1.95.0. Lakekeeper v0.15.3 is pinned to `b347211addeb40ff50755776f79ab45e48bc8210` with nightly-2026-06-28.

The harness mounts Lakekeeper's public `tables::router` and implements its `TablesService` for one synthetic Iceberg v2 table. The GET handler parses the path and invokes the adapter. The adapter sends the load and original bearer header over loopback to Arco's existing Iceberg server mount. Arco verifies the JWT in its private posture and resolves the catalog, metadata pointer and metadata JSON from one scoped memory backend. Lakekeeper serializes the upstream load result and ETag. The test checks the fixture's generated UUID and metadata location, verifies missing and invalid JWTs return 401 without table metadata, and checks that a POST fails closed with 501. The fixture config has writes and credential vending disabled. No Lakekeeper catalog store, authorizer, SQL service or provider is started.

## Single-table write gate

The public Lakekeeper service trait dispatches the parsed commit request directly to the implementation. The default implementation enters `commit_tables_with_authz` only after that dispatch. At the Arco pin, `routes/tables.rs` constructs `UpdateSource::IcebergRest` with `principal: None`. Supplying a principal directly to `CommitService::commit_table` would still leave replay unbound. The marker has no caller field, and the committed branch returns the stored response after checking table UUID, idempotency-key hash and request hash. The implementation uses `source` later for pointer and receipt provenance. Arco's control/v1 catalog pilot rejects table commits.

A principal-bound admission and replay contract in Arco's Iceberg commit authority is required before wiring this POST. A second replay cache or a caller-derived idempotency key would change the experiment's replay contract. The spike leaves the mutation disabled and has no lost-response, pointer-CAS or publication result. [Lakekeeper router](https://github.com/lakekeeper/lakekeeper/blob/b347211addeb40ff50755776f79ab45e48bc8210/crates/lakekeeper/src/api/iceberg/v1/tables.rs#L397-L467), [Lakekeeper default commit](https://github.com/lakekeeper/lakekeeper/blob/b347211addeb40ff50755776f79ab45e48bc8210/crates/lakekeeper/src/server/tables.rs#L744-L777), [Arco route](https://github.com/daxis-io/arco/blob/e3f652430d4393741ea2ac1171fcdddeadf9726c/crates/arco-iceberg/src/routes/tables.rs#L779-L802), [Arco replay decision](https://github.com/daxis-io/arco/blob/e3f652430d4393741ea2ac1171fcdddeadf9726c/crates/arco-iceberg/src/commit.rs#L492-L510).

## Reproduce

Run on Linux with Git, rustup, a C/C++ toolchain, CMake and protoc. Use a scratch volume with room for two Cargo targets. From the draft branch:

```bash
SPIKE_SCRATCH=/mnt/lakekeeper-spike \
  experiments/lakekeeper-arco-rest/run.sh /tmp/lakekeeper-arco-receipts
```

Append `--prepare-only` to verify source staging and record both lockfile hashes without compiling. The script uses an Arco archive and a depth-one Lakekeeper checkout. It adds test sources only to the temporary trees, builds with their respective lockfiles and toolchains, and keeps Lakekeeper's LICENSE and NOTICE with the receipts. The dedicated branch workflow uploads build, lint and test outputs. The ephemeral readiness file contains a synthetic local bearer and stays in scratch.

Production qualification still needs an Arco-owned replay gate, multi-table atomic publication and recovery, the production authz and audit path, credential and client interoperability, and a dependency path that meets Arco's source and advisory policies. The scratch Lakekeeper graph still consumes upstream's Git forks and a separate Iceberg package.

The adapter supports the single unconditional load shape in the test. It bridges the bearer header into Arco and maps the response body and ETag into Lakekeeper's typed result. Arbitrary response headers and raw request bodies would need a separate boundary if required by a later operation. Conditional loads, delegated credentials, alternate table identifiers and table writes are outside this experiment.
