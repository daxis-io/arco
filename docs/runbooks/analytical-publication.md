# Local analytical publication v1

An authorized host can retain a bounded pair of analytical tables from one
PostgreSQL export using the Arco catalog binary. This profile stores its own
copy of the input bytes together with their descriptor. It has no dependency
on worker lifetime or the continued availability of a source table.

Use a dedicated, private directory on a local filesystem supporting advisory
file locks, atomic same-directory rename and file and directory sync. Ensure the
directory itself is durable before first use. Every process for the same scope
must use that directory. Never expose stdin directly to tenants or agents.
A caller with access to the directory or the CLI has full authority over all
local publications there. The caller authenticates and authorizes every
operation, establishes the PostgreSQL snapshot and attests its digest.

```sh
cargo build --locked -p arco-publication-cli --bin arco_publication
target/debug/arco_publication --root "$PRIVATE_PUBLICATION_DIR"
```

The protocol is one UTF-8 JSON object per line in each direction, up to 3 MiB
per input. The schema is closed. All digests are 64 lowercase hex characters.
Hash canonical JSON with SHA-256 using compact UTF-8, sorted keys, integer
numbers and no final newline. Hash file bytes directly.

| Request | Required fields alongside `op` | Success |
| --- | --- | --- |
| `publish` | `publication`, `objects` | `ok=true`, `publication_sha256`, `publication`, `objects` |
| `open` | `scope`, `branch`, `publication_sha256` | Same shape as successful publish |
| `release` | `scope`, `branch` | `{"ok":true}` |

The publication contains `version=1`, `scope`, `branch`, `cut_sha256`,
`expires_ms` (UTC Unix milliseconds), and `tables`. Scope and branch are
digests of stable identities, including the branch incarnation. `tables` and
`objects` each have exactly two keys, `orders` and `refunds`. Each table has
`name` matching its key, `table_id` equal to the digest of
`[scope,branch,name]`, the same `cut_sha256`, `schema` equal to
`amount_cents:int64:required:v1`, `rows`, `bytes` and file `sha256`.
Each object holds standard padded base64 of one Parquet file. Each file must
contain one row group, a single required int64 column named `amount_cents`,
1–4,096 rows, at most 1 MiB of file bytes and at most 4 MiB of uncompressed
column data. `publication_sha256` covers the entire canonical publication.

Arco validates both files before publishing and again on exact read. A single
create-only conditional write selects the scope's branch bundle. Successful
creation and collision both require a read-back of the requested digest.
Competing publications cannot replace a selected version. Release conditionally
replaces that version with a terminal fence, or creates the fence first if
the branch has no publication. Release is safe to retry. Never remove the
fence, reuse an incarnation or infer absence by listing. Only a fresh branch
identity can select a different version. An open that linearized before release
can already have returned bytes. Recheck current authorization, branch state
and deadline before serving or committing a result.

Failures return `ok=false` and one `error` string.

| Code | Operator action |
| --- | --- |
| `NOT_FOUND` | No selected record. Reconcile the same authorized publication intent. |
| `CONFLICT` | Different live selection or terminal fence. Stop and reconcile the branch. |
| `EXPIRED` | The publication is past its deadline. Issue release to reclaim retained bytes. |
| `INTEGRITY` | Invalid request, digest, data or stored structure. Fail closed and investigate. |
| `LIMIT` | Reduce object or request size. |
| `UNAVAILABLE` | Storage outcome uncertain. Retry the identical operation with bounded backoff. |

Expiry denies opens using the local system clock. The host must issue release
for reclamation. No autonomous expiry sweep, cloud CAS qualification, generic
catalog revision cut, native Delta pin, or PostgreSQL transaction is provided
by this profile. Trusted export code and a reliable clock are required.
The local adapter syncs a per-key staging file and atomically renames it under
a stable sibling lock. A crash can leave one unselected staging file at a key.
A subsequent write at that key overwrites it. Process tests do not establish
power-loss behavior on a particular filesystem.

The Unix process-loss test pre-fills the CLI's response pipe and waits for
another process to verify the selected record. It kills the original process
before the host can receive a single reply byte. It exercises both publication
and terminal release. A separate test models the pre-rename layout with a
complete staged file and verifies that only the selected path can be opened.

To run the contract and concurrency suite, install PyArrow in the test
environment and supply the built executable.

```sh
ARCO_PUBLICATION="$PWD/target/debug/arco_publication" \
  python3 -B crates/arco-catalog/tests/analytical_publication.py
```
