# Local governed Delta preview

This fixture runs the private Arco #690 router against a fresh, versioned loopback MinIO bucket. The actor uses `ServerBuilder` and the same router composition as the server with private posture, debug disabled, table reads enabled, and one explicitly admitted table. It exercises the RS256 middleware, durable metastore SELECT projection, managed Delta commit coordinator and Arco S3 adapter. The catalog writer registers the managed table and the fixture publishes storage-governance authority in the unique Workspace. The ordinary native staging and commit handlers and the SELECT administration handlers run in-process. On the loopback HTTP listener, the ordinary stage path returns 404 and the governed preview paths serve the admitted table.

## Build and run

Run from the stacked Arco checkout. You need Rust, Python 3, OpenSSL, MinIO, curl with SigV4 support, and an Axon clone that has commit `268c909468cf3e594097d32f063495a4d57db15f`. The runner uses Git blobs from that commit, so the Axon checkout can stay on its current branch.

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

## Turntable handoff

Start with `--serve` and wait for the launcher to print the path to `receipt.json`. Use these values with the pinned Turntable #82 (`628d6ac717efa0aad9a475e67a984bf45023dd99`) and #88 (`35bb69355b40ca2c36ad178d320c4b7f2bf79f53`) configurations.

| Receipt field | Use |
| --- | --- |
| `owner_origin`, `owner_config` | Loopback origin and path to the active owner profile and public issuer settings. The per-run RSA public key is in `issuer.pub.pem`. |
| `turntable_arco` | `endpoint`, `tenant`, `workspace`, `table_id` and `delta_versions` for the QueryService dataset's `arco` entry. The endpoint includes `/api/2.1/unity-catalog`. |
| `input_identity` | Use its `table_id`, `delta_version` and `snapshot_id` for the promoted selection and `pinned_table_preview.expected_snapshot_id`. Use the complete identity for any promotion evidence. |
| `full_name` | Browser logical name `preview.analytics.snappy`. |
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

Each denial is checked against the owner's actual typed response and has its own zero analytical S3 attempt delta. The untrusted signature returns 401. B's verified JWT on prepare returns `FORBIDDEN` with `credential_scope_denied:authz_absence_of_allow`. Reusing A's preparation as B returns `FORBIDDEN` with `delta_read_binding_scope_denied`. A's same range request works before the SELECT DELETE, returns the missing-allow reason after DELETE, and works again after PUT. Those transitions distinguish withdrawal from B's initial missing SELECT.

### Turntable consumer check

Run with the serving receipt and a Turntable clone containing both reviewed commits. The probe reads source blobs from Git and leaves the clone as it found it.

```sh
python3 -I -W error crates/arco-api/tests/local_governed_delta_preview_consumer.py \
  --receipt /absolute/receipt.json --turntable /absolute/turntable-clone
```

This drives the real #82 adapter and `ArcoClient` over HTTP. It compares the adapter's observed identity, member digest, version digest and exact bytes with the owner receipt. It calls #88's range renderer with a local Worker bridge substitute backed by that same adapter, records the actual 206 headers, and checks their stability across SELECT restoration. The BFF content ETag is the quoted manifest member SHA-256. The S3 ETag and version ID remain separate provider evidence. The probe writes a separate consumer receipt with both source pins and omits token values.

The joined Worker, promoted Workspace selection and browser publication are separate trial steps.
