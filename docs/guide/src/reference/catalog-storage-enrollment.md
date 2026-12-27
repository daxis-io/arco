# Catalog Storage Enrollment

The on-demand `arco-api provision-catalog CONFIG` command owns initial catalog
allocation. It retains the expected identity in a separate object-storage bucket.
`arco-api serve-enrolled CONFIG` verifies that identity and refuses to recreate a
catalog after its entire prefix disappears. These commands support one legacy
tenant/workspace catalog root. They are not a replacement or restore tool.

## Deployment prerequisites

Retain the registry outside the failure boundary being protected. For whole-bucket
loss, another prefix in that same bucket is insufficient. The commands reject
obvious bucket aliases but cannot prove independence of provider endpoints or
credentials. The deployment owns that proof and registry backup/recovery.

Use separate provisioner and runtime roles. The provisioner needs exact-key reads
and conditional writes in the registry and the catalog initialization permissions
listed in the [storage-access contract](storage-access-contract.md). Runtime must
have only read access to the registry and local identity claim. It retains normal
catalog permissions elsewhere. Enrollment issues no registry LIST requests, but
provider permission requirements still apply. On Amazon S3 the provisioner needs
`s3:ListBucket` on the registry bucket for a missing record's HEAD to return 404;
without it S3 returns 403 and provisioning refuses. Runtime needs no registry
listing permission. See [S3 HeadObject permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html).
The serving backend also refuses runtime writes to the identity and completion markers.

Close serving, compaction, maintenance, and restore writers while provisioning or
enrolling. The command does not establish this deployment fence. Keep other
unprotected writers stopped after enrollment. This initial server mode requires
in-process compaction and refuses external compactor URLs, control-v1 bindings,
operator endpoints, and worker-pull pilots. It does not qualify separate Flow,
metastore, identity, or table-data services.

## Configuration and commands

Create and retain a non-secret configuration file outside the catalog backend:

```json
{
  "registry_bucket": "s3://independent-allocation-registry",
  "allocation": {
    "tenant": "acme",
    "workspace": "production",
    "storage_bucket": "s3://catalog-data",
    "operation_id": "24b20f13-932e-42d0-929a-4c6fe585c87c",
    "adopt_existing": false
  }
}
```

Use your own bucket references and generate a new UUID once per allocation; the
UUID above is illustrative. Preserve the complete file and reuse it on retries.
Never generate a new operation ID in response to a timeout or recovery error.
Standard provider credentials are used; no credentials belong in this file.

With the exclusive fence held and the provisioner role:

```sh
arco-api provision-catalog allocation.json
```

For an existing valid catalog, set `adopt_existing` to `true` before the first
attempt. Enrollment validates the existing manifests. Reusing a completed
operation validates state without reinitializing it. A pending adoption retry
also requires the original catalog to remain valid; it cannot recreate lost state.
Changing the operation or
adoption mode after reservation is a conflict. Missing registry plus a surviving
identity claim is a recovery error, not permission to reserve again.

After successful provisioning, start every serving replica with its runtime role:

```sh
export ARCO_STORAGE_BUCKET=s3://catalog-data
arco-api serve-enrolled allocation.json
```

The bucket must exactly match the configured allocation. Missing/malformed config,
missing or pending registry state, a mismatched claim, and missing required catalog
state prevent startup. Every backend operation rechecks allocation evidence, so a
running server also refuses after prefix loss. A request for another scope fails;
this command does not provide a multi-scope registry resolver. There is one exception:
before a change of the permission ledger the server requests the metadata of
`tenant=T/metastore=W/indexed/head` in the catalog bucket, where `W` is the workspace
ID. If the key exists, the change is refused with 409. If the request fails, the change
fails too. The runtime role needs
[read access to that key](catalog-authorization-operations.md). An indexed root in
another bucket is not seen, and does not need to be: it uses only the permission ledger
in its own bucket. Existing authentication
and authorization configuration still applies.

Pin this command and file in deployment configuration. Starting plain `arco-api`
selects the legacy server; the deployment must prevent that downgrade for an
enrolled scope. Library embedders use `CatalogStorageProvisioner::open` and give
the returned checked backend to every catalog consumer, not raw operator clients.

## Diagnosing a refusal

Provisioning and startup errors identify the failed stage and retain the underlying
error as a source. For example, `validate_existing_catalog` is validation before
reservation, `read_identity_claim` is the claim read after reservation, and
`initialize_catalog` covers initialization, including its lock acquisition.
`validate_ready_catalog` means a completed allocation could not validate its
catalog. The offline command prints the cause chain; preserve the complete output
alongside the unchanged allocation configuration.

A stage identifies where the command stopped, not whether an earlier write
committed. A failure at `reserve_allocation`, `write_identity_claim`, or
`publish_ready_allocation` may be a lost response after a successful write. Resolve
the underlying problem, retain the exclusive writer fence, and retry the same
configuration. Do not generate a new operation ID or edit allocation evidence.

## Same-allocation restore

Before advancing, upgrade all readers of the registry to versions that understand
record version 4. Older binaries cannot serve a stamped allocation. Keep the
independent allocation registry outside the catalog backup and restore set.

1. **Drain.** Close serving, compaction and maintenance, and fence other writers
   and restore operators. Before restoring, wait for already-authorized and
   in-flight storage calls to settle or ensure they can no longer complete.
   The registry advance cannot cancel those calls. Retain the fence until the
   approved restore is confirmed.
2. **Restore.** Restore the selected cut into the same allocation, including its
   original permanent identity claim. The restore owner selects and verifies the
   recovery point and its contents.
3. **Confirm the advance.** Use the offline provisioner role and original allocation
   configuration. Record one fresh restore UUID and the expected predecessor before
   the first attempt. Use predecessor `0` for an unstamped version-1 record.
   Every subsequent physical restore requires a fresh UUID and an explicit
   predecessor equal to the current confirmed generation. Reusing the previous
   UUID and predecessor is a retry and produces no new invalidation.

   ```sh
   arco-api advance-catalog-authorization allocation.json \
     --operation-id 2669f299-7182-44c5-a94d-52540aaa1c9f --from-generation 0
   ```

   The command validates the ready allocation, permanent claim, bootstrap and
   required manifests and confirms the new generation from the registry. On
   timeout, conflict or uncertain authority, keep the scope closed. Retry with
   the same UUID and predecessor. A superseded retry fails. Never guess a
   predecessor, change the UUID to resolve an error, or edit registry evidence.
4. **Reopen.** Start fresh `serve-enrolled` replicas only after the advance is
   confirmed. Each fresh backend pins the new record. Backends opened before the
   advance refuse new checked storage operations at their next registry check.

The workspace registry record advances by version match using the existing
provisioner grant. The local version-1 claim stays create-only and is retained
permanently. Version-1 allocations remain usable for enrolled serving and have no
retained-answer authority. Saved-row disclosure remains closed after an advance.
An external or manual restore that skips the advance can retain the same claim
and registry identity and goes undetected. The command cannot establish the drain,
prove history freshness or select a recovery point. Already-issued signed URLs
retain their normal expiration. Replacement and retirement remain outside this
workflow. [ADR-048](../../../adr/adr-048-independent-catalog-storage-identity.md)

Allocation checks add metadata reads to each storage operation and require the
registry to be available. Snapshot-capable adapters, including S3, read each
allocation/claim record with one bounded response carrying its version metadata.
Other adapters retain the HEAD/GET/HEAD validation path. Permission and transport
errors do not trigger that fallback, and neither path caches allocation evidence.
After a valid fresh registry read, the local claim, bootstrap marker, and root
existence reads run concurrently. Every read must finish and every check must pass
before the requested operation is forwarded. Errors retain claim, bootstrap, then
root precedence; a slow local read can therefore delay a refusal from another
check. Cancelling validation drops its pending reads without detached work.
Successful operations issue the same number of validation reads. Failed local
checks can now issue the other local metadata reads too, but cannot delegate the
requested operation. This does not make the separate objects an atomic snapshot
or remove the deployment's writer-fencing requirement.
Memory-backend tests are not provider, latency, or
deployment qualification; qualify both independently configured stores and their
role separation before production use.

The generic request trace exercises namespace creation and listing on matching
memory backends and separates fresh validation reads from delegated catalog work:

```sh
cargo shared test --locked -p arco-catalog --all-features --test storage_allocation_io \
  namespace_trace_separates_guard_reads_from_catalog_operations -- --nocapture
```

CI captures the same trace. Its counts describe backend method calls, not provider
requests, request prices, or latency. Provider qualification remains separate.

The HTTP-router trace covers two namespace creates and their listings after a seed
namespace. Both arms provision the same legacy layout; only the enrolled arm wraps
the runtime backend. Setup, opening the backend, and the seed request are excluded.
Each create sample waits for its asynchronous decision-audit PUT before closing,
including the seed, so audit work cannot drift into a later sample.
Listing responses must preserve the complete namespace identities returned by the
creates. The test subtracts fresh enrollment checks and requires the remaining
method/path counts to match the unguarded arm on every measured request:

```sh
cargo shared test --locked -p arco-api --all-features --test storage_allocation_http_io -- --nocapture
```

The completed-authority fast path produces the same counts for both measured creates
and both listings:

| API operation | Unguarded calls | Enrolled calls | Fresh guards | Added validation reads |
| --- | ---: | ---: | ---: | ---: |
| Create namespace, including asynchronous audit | 65 | 325 | 65 | 260 |
| List namespaces | 7 | 35 | 7 | 28 |

Before the completed-authority fast path, the same trace reported 72 unguarded
and 360 enrolled calls per create. The reduction removes three initialization-lock
PUTs, three lock reads, and one bootstrap HEAD. The native, Unity Catalog, and
Iceberg legacy authority constructor now reads the completion marker and validates
all required manifests without taking the initialization lock when the marker is
initialized. It caches no evidence. Missing or incomplete markers still enter the
locked initialization path; malformed markers and unavailable or missing required
state refuse. Cold or incomplete authority opens add one bootstrap read before
the locked fallback. Explicit provisioning retains its existing lock behavior. Mutation
locks, publication checks, and the deployment fence are still required.

The create trace includes five reads of the selected catalog manifest, three each
of the root, execution, lineage and search manifests, fourteen snapshot reads,
and one decision-audit PUT. Listing includes one format-marker HEAD, the catalog
pointer and selected manifest reads, and four snapshot reads. These paths identify
where to investigate repeated work; they do not establish which reads can safely
be reused across authority checks or concurrent writes.

API/Flow CI retains this trace. Fixed manifest paths are reported individually;
generated object names are grouped by directory. The fixture counts calls to a
snapshot-capable memory backend through the in-process HTTP router. It does not
measure wire requests, retries, network latency, hosted authentication, or S3
billing. Differences from the direct-library trace include API authority and
format checks and the seeded workspace; compare like-for-like phases before
attributing an increase to one layer. Neither trace permits caching enrollment
evidence or omitting freshness checks.

## Metastore-root library provisioning

`CatalogStorageProvisioner::new_metastore` binds the existing provisioning owner
and checked backend to the exact tenant/metastore root in a `ControlPlaneScope`.
Supply independent registry and data clients, the scope, the configured bucket
reference and a non-recycled UUID. A different workspace context for the same
tenant/metastore may retry that operation without changing allocation identity.
Serving, maintenance and restore writers must be fenced during provisioning.
Runtime credentials must independently deny registry and identity-claim mutation.
Separate handles do not prove independent physical storage.

The entry point provisions fresh roots only. It rejects initialized state rather
than adopting it. Ready allocations are validated, never recreated. Pending
retries retain their original claim and operation. Checked backends reject keys
belonging to another tenant, metastore or workspace root.

Metastore records use version 2 with an allocation `metastore` field instead of
`workspace`. Version-1 workspace encoding is preserved. Workspace-only binaries
reject the new records; retain capable readers while those allocations exist.
Changing a record version or copying it between root families is not migration.

This is a library entry point; existing CLI configuration remains workspace-only.
Bootstrap still uses the existing Tier-1 writer. This does not activate an indexed
layout or issue indexed tokens. It supplies the allocation boundary for the
subsequent new-metastore indexed admission work.

## Opt-in indexed metastore bootstrap

With `experimental-indexed-capture`, library embedders may explicitly select
`CatalogStorageProvisioner::new_indexed_metastore`. It uses the same fenced
provisioning operation, independent registry and immutable identity claim. The
version-3 allocation binds `layout: "indexed_framed_v3"`; workspace and Tier-1
metastore constructors cannot open it. Binaries without the feature refuse it.
Version-1 and version-2 records retain their encoding.

Only unused roots qualify. Existing Tier-1 bootstrap/root state, the catalog
control-v1 HEAD, or an indexed HEAD prevent reservation. Under the provisioning
fence, an empty authenticated root is published inline in one create-only framed
journal HEAD write. The fence must also cover the permission ledger of the
workspace, including repairs and appends in flight, until this HEAD exists. The
ledger checks before each write whether there is an indexed root. A writer that
is between the check and its write would still add its entry and report it,
although HEAD does not name it. Retries keep that original HEAD. A ready allocation with a
missing or invalid HEAD requires recovery; it cannot recreate empty state.

The checked backend verifies allocation, claim and selected indexed state before
each operation. It refuses legacy mutations and accepts indexed writes only in
the journal, retention and lock namespaces. These fresh validation reads remain
part of request cost. One engine publication PUT does not imply one total storage
request or a qualified latency improvement through this wrapper.

For a bounded read of the indexed HEAD itself, the wrapper returns the original
bytes and version it used to authenticate the selected root. This removes the
second HEAD body GET. The per-operation registry, claim and layout checks still
run, and a later conditional write uses the exact version returned by the read.

The opt-in indexed schema writer can reuse the verified HEAD version for the
publication CAS when that HEAD carried the authenticated current root inline.
It checks the registry, identity claim and conflicting layout markers again
before writing. A changed HEAD loses the exact-version CAS. A root stored in a
pack or checkpoint still receives fresh root verification before publication.
The three independent layout probes run concurrently before the HEAD check.

This is opt-in library bootstrap, not catalog serving admission. Existing CLI,
API command dispatch, production tokens, authorization, retention and GC still
need reviewed indexed composition. Existing metastores are not migrated, and no
deployed metastore permission grant is introduced.
