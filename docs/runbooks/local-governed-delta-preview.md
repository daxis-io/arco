# Local governed Delta preview

This fixture runs the private Arco #690 router against a fresh loopback MinIO bucket. It prepares the synthetic Delta v0 table for the joined Turntable #82 and #88 browser trial. The actor uses the production RS256 verifier, durable metastore SELECT projection, managed Delta commit coordinator and Arco S3 adapter. The staging, commit and SELECT administration handlers run in-process. The private preview calls travel over HTTP.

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

Omit `--serve` to stop both child processes after qualification. For a MinIO 507 on a nearly full volume, pass `--storage-parent /absolute/local-mount` on a local filesystem with headroom. The runner creates a fresh private data directory on that filesystem. It retains data, receipts and logs after shutdown. The launcher takes no external endpoints, assigns both listeners through port zero, and rejects anonymous bucket listing before seeding the table.

## Turntable handoff

Wait for the launcher to print the path to `receipt.json`. Use these values with the pinned Turntable #82 (`628d6ac717efa0aad9a475e67a984bf45023dd99`) and #88 (`35bb69355b40ca2c36ad178d320c4b7f2bf79f53`) configurations.

| Receipt field | Use |
| --- | --- |
| `owner_origin`, `owner_config` | Loopback origin and path to the active owner profile and public issuer settings. The per-run RSA public key is in `issuer.pub.pem`. |
| `turntable_arco` | `endpoint`, `tenant`, `workspace`, `table_id` and `delta_versions` for the QueryService dataset's `arco` entry. The endpoint includes `/api/2.1/unity-catalog`. |
| `input_identity` | Use its `table_id`, `delta_version` and `snapshot_id` for the promoted selection and `pinned_table_preview.expected_snapshot_id`. Use the complete identity for any promotion evidence. |
| `full_name` | Browser logical name `preview.analytics.snappy`. |
| `readers.a`, `readers.b` | Map each approved synthetic Turntable caller's exact issuer, subject, backend ID and backend version to the corresponding Arco `principal` and a distinct `credential_ref`. Set `arco_credentials[credential_ref]` to `{"token_file": "<absolute token_file path>"}`. |
| `token_expires_at_epoch_seconds`, `control_socket` | Reader lifetime and private fixture control. Each token file is mode 0600 with one RS256 bearer and a trailing newline. Keep the files and run directory local. |

Use the separate SELECT-only `activation` principal and token for the QueryService dataset's activation credential. #82 requires its principal and credential ref to differ from both delegated subject mappings. Supply the Workspace, Surface, backend registration and QueryService secret from the joined trial setup. The fixture starts with SELECT for A and no SELECT for B. Use a fresh preparation from A after the joined trial is running. Arco preparations expire after 60 seconds and live in the owner process. The runner's one-hour reader credentials and listener end together.

From another terminal, control the running fixture with its `control_socket` value:

```sh
python3 -I crates/arco-api/tests/local_governed_delta_preview.py control /absolute/control.sock revoke
python3 -I crates/arco-api/tests/local_governed_delta_preview.py control /absolute/control.sock count
python3 -I crates/arco-api/tests/local_governed_delta_preview.py control /absolute/control.sock restore
python3 -I crates/arco-api/tests/local_governed_delta_preview.py control /absolute/control.sock stop
```

Revoke and restore return 204 after the durable SELECT update and projection complete. `count` returns the cumulative analytical S3 attempt count. For a denial check, compare counts immediately before and after a single request with other traffic paused.

## Evidence

`source.json` records the Arco base, checkout state, actor binary digest, Axon oracle commit, MinIO origin and data path. `receipt.json` records the committed manifest, exact range digests, provider version digest, quoted content ETag used by the BFF, and the permission transition on the original preparation. The actor independently reads the checked-in Snappy Parquet with Arrow and checks four flat rows with grouped totals `alpha=7` and `beta=10`. It commits the same Parquet bytes with an Arco-compatible v0 log. The Add action drops `stats` and includes the required content SHA-256 tag.

Both log and Parquet reads match their source intervals. The storage observer verifies one conditional GET and one MinIO 206 per successful object range. A JWT signed by an untrusted key, B's valid JWT without SELECT, B's attempt to reuse A's preparation and A's request after revoke each perform zero analytical S3 attempts. Restoring SELECT yields identical bytes and validators on A's original preparation before it expires.

The receipt covers local owner authority and storage. The joined Worker, promoted Workspace selection and browser publication are separate trial steps.
