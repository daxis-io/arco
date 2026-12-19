# Lakekeeper catalog adaptation spike

Arco is pinned to `e3f652430d4393741ea2ac1171fcdddeadf9726c` with Rust 1.95.0. Lakekeeper v0.15.3 is pinned to `b347211addeb40ff50755776f79ab45e48bc8210` with nightly-2026-06-28.

The harness mounts Lakekeeper's public `tables::router` and uses `TablesService` to forward the requested table name and original bearer header to Arco over loopback. It uses a synthetic fixture with two Iceberg v2 tables, `sales.orders` and `sales.returns`, in one scoped memory backend. No Lakekeeper authorizer, catalog store, SQL service or provider is started. [Lakekeeper router](https://github.com/lakekeeper/lakekeeper/blob/b347211addeb40ff50755776f79ab45e48bc8210/crates/lakekeeper/src/api/iceberg/v1/tables.rs#L397-L467).

The fixture uses Arco's `Server::test_router()`, which calls the shared router builder with no credential provider. The builder layers `iceberg_auth_middleware` on the `/iceberg` mount. With private posture and debug mode disabled, the middleware verifies JWT signature, issuer and audience and derives the request scope from claims. The fixture disables writes and credential vending, and keeps the pinned defaults that disable namespace and table CRUD and multi-table transactions. Both successful loads use the same synthetic tenant and workspace. Issuer, audience, expiry, and cross-scope denial still need direct tests. Production table authorization and audit qualification remain open. [Arco test router](https://github.com/daxis-io/arco/blob/e3f652430d4393741ea2ac1171fcdddeadf9726c/crates/arco-api/src/server.rs#L1644-L1657), [Iceberg mount](https://github.com/daxis-io/arco/blob/e3f652430d4393741ea2ac1171fcdddeadf9726c/crates/arco-api/src/server.rs#L1152-L1160), [JWT verification](https://github.com/daxis-io/arco/blob/e3f652430d4393741ea2ac1171fcdddeadf9726c/crates/arco-api/src/context.rs#L161-L199), [fixture defaults](https://github.com/daxis-io/arco/blob/e3f652430d4393741ea2ac1171fcdddeadf9726c/crates/arco-api/src/config.rs#L626-L638).

The test checks each table's distinct UUID and metadata location, compares both Lakekeeper ETag headers to direct Arco responses, and compares the unknown table's 404 code, type and message to Arco's. It checks that successful loads expose no storage credentials, signing settings or credential configuration. Missing, malformed and well-formed wrong-signature JWTs return 401 without either table's metadata or an ETag.

## Read-only boundary

The harness intentionally returns 501 for POST. ADR-045 §7.2 excludes Iceberg single-table commits from caller-bound replay and specifies Iceberg requirements and pointer CAS for this operation. Adding caller binding requires an explicit scope and policy decision. Single-table and multi-table publication and replay remain outside the spike. [ADR-045 §7.2](https://github.com/daxis-io/arco/blob/e3f652430d4393741ea2ac1171fcdddeadf9726c/docs/adr/adr-045-catalog-authorization-enforcement.md#L802-L815).

## Reproduce

Run on Linux with Git, rustup, a C/C++ toolchain, CMake and protoc. Use a scratch volume with room for two Cargo targets. From the draft branch:

```bash
SPIKE_SCRATCH=/mnt/lakekeeper-spike \
  experiments/lakekeeper-arco-rest/run.sh /tmp/lakekeeper-arco-receipts
```

Append `--prepare-only` to verify source staging and record both lockfile hashes without compiling. The script uses an Arco archive and a depth-one Lakekeeper checkout. It adds test sources only to the temporary trees, builds with their respective lockfiles and toolchains, and keeps Lakekeeper's LICENSE and NOTICE with the receipts. The dedicated branch workflow uploads build, lint and test outputs. The ephemeral readiness file contains two synthetic test bearers and stays in scratch. Clippy runs with `--no-deps` for the Arco fixture example and the Lakekeeper integration test target. The initial run reported advisory warnings for the long timestamp literal and the fixture function's length. The fixture now separates table seeding from startup and formats the literal with separators. The hosted Clippy logs record the current diagnostics.

Further qualification covers the production authorization and audit path, conditional loads, credential and client interoperability, multi-table atomic publication and recovery, and a dependency path that meets Arco's source and advisory policies. The scratch Lakekeeper graph still consumes upstream's Git forks and a separate Iceberg package.

The adapter supports unconditional loads in one prefix and namespace, with ASCII letters, digits, underscores and hyphens in table names. It maps the response body and ETag into Lakekeeper's typed result. Arbitrary response headers and raw request bodies remain outside the proof.
