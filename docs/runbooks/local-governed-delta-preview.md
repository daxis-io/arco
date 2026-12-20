# Local governed Delta preview

The actor serves the Axum `Router` returned by `ServerBuilder::new().config(config).storage_backend(backend).build().test_router()` on IPv4 loopback, with a fresh versioned MinIO bucket through Arco's S3 adapter. `Server::test_router` calls `create_router(state, None)` with credential vending disabled. The fixture sets private posture, disables debug, enables table reads and admits one table. That branch nests `governed_catalog_read_router` under `/api/2.1/unity-catalog` with `unity_catalog_auth_middleware`. The middleware verifies the RS256 bearer and supplies the request context, and the router uses the metastore-backed permission source. The preview prepare succeeds over HTTP and the ordinary Delta stage path returns 404 on that listener. [Loopback actor](https://github.com/daxis-io/arco/blob/3b530174551a7518e3df92c0892b3960028cea40/crates/arco-api/tests/support/local_governed_delta_preview.rs#L474-L505) · [Test router](https://github.com/daxis-io/arco/blob/dbd357094e4c387f9b076c290b5dd7e0a1f3d8e2/crates/arco-api/src/server.rs#L1647-L1660) · [Governed mount and middleware](https://github.com/daxis-io/arco/blob/dbd357094e4c387f9b076c290b5dd7e0a1f3d8e2/crates/arco-api/src/server.rs#L952-L1023)

The catalog writer registers the managed table and the fixture publishes storage-governance authority in the unique Workspace. A separate in-process test router without the governed profile dispatches the ordinary native stage, commit and SELECT administration handlers. The helper asserts HTTP 200 for stage and commit and checks the returned Delta version. The native success response supplies the finalized version and log path. [Commit assertions](https://github.com/daxis-io/arco/blob/3b530174551a7518e3df92c0892b3960028cea40/crates/arco-api/tests/unity_catalog_table_read_production.rs#L3277-L3311) · [Native commit handler](https://github.com/daxis-io/arco/blob/dbd357094e4c387f9b076c290b5dd7e0a1f3d8e2/crates/arco-api/src/routes/delta.rs#L447-L464)

## Build and run

Run from an Arco checkout containing the HTTP adapter merged in #690. You need Rust, Python 3, OpenSSL, MinIO, curl with SigV4 support, and an Axon clone that has commit `268c909468cf3e594097d32f063495a4d57db15f`. The runner uses Git blobs from that commit, so the Axon checkout can stay on its current branch.

```sh
build_receipt=$(mktemp /tmp/arco-preview-build.XXXXXXXX)
cargo shared test --locked -p arco-api --features aws \
  --test unity_catalog_table_read_production --no-run --message-format=json > "$build_receipt"
actor=$(python3 -c 'import json, sys; print(next(r["executable"] for r in map(json.loads, sys.stdin) if r.get("executable") and r["target"]["name"] == "unity_catalog_table_read_production"))' < "$build_receipt")
python3 -I -W error crates/arco-api/tests/local_governed_delta_preview.py run \
  --actor "$actor" --axon /absolute/axon-clone --serve
```

Omit `--serve` for the proof run, including the replacement controls on the fresh bucket. That run stops both children and writes no bearer files. In serve mode the replacement controls are skipped so the current objects stay usable for the next caller. For MinIO 507 on a nearly full volume, pass `--storage-parent /absolute/local-mount` on a local filesystem with headroom. The runner creates a fresh private data directory, takes no external endpoints, and lets both servers bind ephemeral ports on IPv4 loopback. It verifies versioning is enabled only on the new bucket and anonymous listing returns 403 before seeding the table.

Use the control socket to stop a serving fixture. The launcher also handles SIGINT and SIGTERM and terminates only its own children. It gives each child 10 seconds after TERM, then sends KILL and waits up to 5 more seconds. Owner qualification has a 120-second readiness deadline. The serving actor ends at credential expiry and the launcher also bounds its wait to the readiness allowance plus one hour. Killing the launcher itself with SIGKILL prevents its child supervision and credential-file removal. Data, source copies, receipts and logs are retained, including when the owner exits after a failed check.

## Local orders fixture

Use the verified synthetic orders v0 packet retained by the Turntable trial. Pass its Delta directory with `--orders-fixture` in place of `--axon`. The launcher copies the two fixed members with bounded reads. The actor checks the pins before seeding data and passes the exact log bytes through the same native stage and commit handlers.

| Member | Bytes | SHA-256 |
| --- | ---: | --- |
| `orders-0.parquet` | 1374 | `41d79b628ad469567b33b3188d4361f25526cd5228b3799b63320b170c48ba94` |
| `_delta_log/00000000000000000000.json` | 885 | `c1daaf607a4e042c725ff0bb49509dbc948020c7d9a3aa552a3cb6cf75890a9b` |

The Parquet bytes are the Git blob at `628d6ac717efa0aad9a475e67a984bf45023dd99:qualification/axon-browser/negative_paid.parquet` in Turntable. The actor checks the uncompressed Parquet and Delta schema against the five non-null fields `order_id string`, `day date`, `status string`, `currency string` and `amount_cents long`. The two paid USD orders on 2026-01-01 sum to 800 cents. The pinned log uses reader version 1, writer version 2 and an unpartitioned Add with the Parquet content hash.

```sh
python3 -I -W error crates/arco-api/tests/local_governed_delta_preview.py run \
  --actor "$actor" --orders-fixture /absolute/verified/delta --serve
```

Use the serving receipt for the joined orders trial. It has `fixture_profile: "orders"` and `full_name: "preview.analytics.orders"`. Read the per-run `turntable_arco` and `input_identity` fields for the actual table, workspace and snapshot. `manifest` binds the two served members. `parquet.delta_schema` and `log_sha256` record the checked schema and the input, staged, committed and served digests. The Turntable trial supplies its own dataset, promotion and query definition.

## Turntable handoff

Start with `--serve` and wait for the launcher to print the path to `receipt.json`. Use these values with the pinned Turntable #82 (`628d6ac717efa0aad9a475e67a984bf45023dd99`) and #88 (`35bb69355b40ca2c36ad178d320c4b7f2bf79f53`) configurations.

| Receipt field | Use |
| --- | --- |
| `owner_origin`, `owner_config` | Loopback origin and path to the active owner profile and public issuer settings. The per-run RSA public key is in `issuer.pub.pem`. |
| `turntable_arco` | `endpoint`, `tenant`, `workspace`, `table_id` and `delta_versions` for the QueryService dataset's `arco` entry. The endpoint includes `/api/2.1/unity-catalog`. |
| `input_identity` | Use its `table_id`, `delta_version` and `snapshot_id` for the promoted selection and `pinned_table_preview.expected_snapshot_id`. Use the complete identity for any promotion evidence. |
| `full_name` | Browser logical name `preview.analytics.snappy` for Snappy or `preview.analytics.orders` for orders. |
| `readers.a`, `readers.b` | Map each approved synthetic Turntable caller's exact issuer, subject, backend ID and backend version to the corresponding Arco `principal` and a distinct `credential_ref`. Set `arco_credentials[credential_ref]` to `{"token_file": "<absolute token_file path>"}`. |
| `token_expires_at_epoch_seconds`, `control_socket` | Reader lifetime and private fixture control. Each token file is mode 0600 with one RS256 bearer and a trailing newline. Keep the files and run directory local. |

Use the separate SELECT-only `activation` principal and token for the QueryService dataset's activation credential. #82 requires its principal and credential ref to differ from both delegated subject mappings. Supply the Workspace, Surface, backend registration and QueryService secret from the joined trial setup. The fixture starts with SELECT for A and no SELECT for B. Use a fresh preparation from A after the joined trial is running. Arco preparations expire after 60 seconds and live in the owner process. The test issuer uses a new signing key per run. The reader JWTs expire one hour after issuance. In serve mode the launcher removes only the three files it created for these bearer handoffs after the actor stops. The receipt and public key remain available.

From another terminal, control the running fixture with its `control_socket` value:

```sh
python3 -I crates/arco-api/tests/local_governed_delta_preview.py control /absolute/control.sock revoke
python3 -I crates/arco-api/tests/local_governed_delta_preview.py control /absolute/control.sock count
python3 -I crates/arco-api/tests/local_governed_delta_preview.py control /absolute/control.sock restore
python3 -I crates/arco-api/tests/local_governed_delta_preview.py control /absolute/control.sock stop
```

Revoke and restore return 204 after the durable SELECT update and projection complete. `count` returns the cumulative analytical S3 attempt count. For a denial check, compare counts immediately before and after a single request with other traffic paused.

## Evidence

`source.json` records the Arco base, checkout state, actor binary digest, Axon oracle commit, MinIO origin, isolated data path and versioning check. `receipt.json` records the actual stage and commit statuses and committed log path. It distinguishes the source Axon log hash from the staged and served hashes. The Parquet bytes come from the same checked-in Snappy oracle. The actor independently reads four flat rows with Arrow and checks grouped totals `alpha=7` and `beta=10`. The committed Add action drops `stats` and includes the required content SHA-256 tag.

The owner returns the snapshot identity, manifest SHA-256 and per-member content SHA-256. Its range response also returns `object_version_sha256`, which the actor compares to the digest of the S3 adapter's version token. The token contains the S3 ETag and a non-null MinIO version ID, both observed separately through a HEAD and recorded as provider evidence. The owner HTTP response carries no ETag header. Successful range calls return exact half-open slices and cause one observed If-Match GET and one MinIO 206. The actor independently HEADs the object after restoration and compares the actual owner range evidence, bytes, manifest and provider metadata before and after on the original preparation.

The proof-only run replaces the new fixture's Parquet twice after the restore check. A same-byte replacement has the same S3 ETag and a different version ID. MinIO returns 206, then the adapter rejects the new version and the owner returns typed 409. A changed-byte replacement has a different ETag and version ID. MinIO rejects the old If-Match with 412 and the owner again returns typed 409. The versioned proof bucket retains all three versions. Always use a separate serving run for the Turntable handoff.

Each denial checks the actual typed response and records its own zero analytical S3 attempt delta. The untrusted signature returns 401. B's prepare without SELECT and A's range after SELECT DELETE both return 403 `FORBIDDEN` with `credential_scope_denied:authz_absence_of_allow`. The operation and authorization history distinguish the cases. B starts without a grant. A successfully reads through its preparation, loses SELECT, and reads again through the same preparation after SELECT PUT. B's attempt to reuse A's preparation returns the distinct binding reason `delta_read_binding_scope_denied` with 403 `FORBIDDEN`.

### Compile and loopback verification

The loopback module is gated by `cfg(all(feature = "aws", unix))`. The #690 base already declares `arco-storage-object-store` as an `arco-api` dev dependency and defines `WritePrecondition::None` as an unconditional write. The proof uses it only for replacement writes to its fresh synthetic bucket. [Module gate](https://github.com/daxis-io/arco/blob/3b530174551a7518e3df92c0892b3960028cea40/crates/arco-api/tests/unity_catalog_table_read_production.rs#L52-L56) · [Existing dev dependency](https://github.com/daxis-io/arco/blob/dbd357094e4c387f9b076c290b5dd7e0a1f3d8e2/crates/arco-api/Cargo.toml#L114-L122) · [Write preconditions](https://github.com/daxis-io/arco/blob/dbd357094e4c387f9b076c290b5dd7e0a1f3d8e2/crates/arco-core/src/storage.rs#L31-L45)

Independent review at `3b530174551a7518e3df92c0892b3960028cea40` ran `cargo shared test --locked -p arco-api --features aws --test unity_catalog_table_read_production -- --format terse`. It compiled the gated module and reported 51 passed and 15 ignored on Unix. The launcher separately passed the ignored `local_governed_delta_preview::local_governed_delta_preview_minio` case at that same source pin, once in proof mode with both replacements and once in serve mode. The proof and serving receipts retain their original source and executable identities.

### Turntable consumer check

Run with the serving receipt and a Turntable clone containing both reviewed commits. The probe reads source blobs from Git and leaves the clone as it found it.

```sh
python3 -I -W error crates/arco-api/tests/local_governed_delta_preview_consumer.py \
  --receipt /absolute/receipt.json --turntable /absolute/turntable-clone
```

This drives the real #82 adapter and `ArcoClient` over HTTP. It compares the adapter's observed identity, member digest, version digest and exact bytes with the owner receipt. It calls #88's range renderer with a local Worker bridge substitute backed by that same adapter, records the actual 206 headers, and checks their stability across SELECT restoration. The BFF content ETag is the quoted manifest member SHA-256. The S3 ETag and version ID remain separate provider evidence. The probe writes a separate consumer receipt with both source pins and omits token values.

The joined Worker, promoted Workspace selection and browser publication are separate trial steps.
