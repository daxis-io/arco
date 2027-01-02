# Offline metastore bootstrap

`arco-api bootstrap-metastore` writes the initial administrator's metastore
`MANAGE` and `CREATE_CATALOG` grants. It is an offline command, not an HTTP
endpoint. Use the separate bootstrap storage role for the named root in the
[storage access contract](./storage-access-contract.md). `OPERATOR` is an audit
label, not an authentication credential.

## Before the ledger-slot protocol is active

No released command activates that protocol yet, so on a workspace today use:

```sh
arco-api grant-first-admin TENANT WORKSPACE OPERATOR --principal PRINCIPAL_ID
```

It reads `ARCO_STORAGE_BUCKET` and uses the same offline storage role. It
registers the principal if needed and grants it `MANAGE` on the metastore. The
principal ID is the value of the token claim that the server uses as the user
(`ARCO_JWT_USER_CLAIM`). That principal can then create the first catalog and
schema on any route.

The command uses the server's own rule for who is an administrator: an active
principal that holds `MANAGE` on the metastore or owns it. It refuses a
workspace that already has one, has an indexed metastore, or has the ledger-slot
protocol active. It also refuses a principal that is not active or is an
external subject, because the server ignores grants to those.

If the workspace has published storage governance, the command publishes it
again. The server answers `503` while that projection is behind the ledger.
Repeating the command for the same principal grants nothing new and finishes an
interrupted run.

Each run that gets as far as a decision writes an attempt and its outcome to the
durable audit, with `OPERATOR` as the principal. If the attempt cannot be
written, nothing changes. An attempt without an outcome was interrupted, or
stopped on an error after which the ledger may have changed. Repeat the command.

## Tables that share files

Table grants follow the table ID, so two tables over the same files would let
the readers of one read the other. The catalog refuses to register such a
table. Tables registered by an earlier release keep working. To list them:

```sh
arco-api list-overlapping-tables TENANT WORKSPACE
```

It reads `ARCO_STORAGE_BUCKET` and the server's catalog authority settings, and
changes nothing. The output is JSON:

- `tables`: the number of tables.
- `overlapping`: pairs of tables that share files, each with its `id`,
  `schema_id`, `name` and `location`. For each pair, compare who may read the
  two tables, then drop or re-register one of them. Dropping a table leaves its
  files in place.
- `irregular`: tables whose location or path property would be refused now,
  with the `reason`. They keep working. To move one to the plain form, drop it
  and register it again.

### The form of a location

A new location is `scheme://bucket/folder` or a path in the workspace. The
schemes are `s3`, `s3a`, `s3n`, `gs`, `gcs`, `abfs`, `abfss`, `wasb`, `wasbs`,
`hdfs` and `file`, and `memory` for tests. Escape only what a path cannot hold
as it is, such as `%20` for a space. A name cannot contain `?` or `#`, or have a
space at either end, escaped or not.

An Iceberg commit can change a `write.*.path` property only to the table's
stored location or to that exact text followed by `/` and a folder. For example,
a table at `s3://lake/raw/a` can use `s3://lake/raw/a/files`, but not
`s3a://lake/raw/a/files`.

### What this does not cover

These rules cover the location of a table and its path properties. The catalog
does not check the file paths inside Iceberg metadata, such as manifest lists.
The isolation of data files depends on storage credentials that are limited to
one table.

### Cost

There is no index of locations. A registration, and a change of a table's
format, reads every table of the workspace:

- The legacy catalog does this while it holds the catalog lock, which expires
  after 30 seconds. On a development machine with storage in memory, the
  comparison took 1.4 ms with 1,000 tables and 14 ms with 10,000. The whole
  registration took 18 ms and 145 ms. Real storage adds its own latency.
- The versioned catalog reads the tables in the transaction. A concurrent change
  of any table in the workspace makes the registration retry.
- The bounded format, which no server uses yet, can read 16 blocks in one
  transaction. Above that it refuses the registration and says that the
  workspace has too many tables.

An index of claimed paths is planned with the indexed catalog.

## After it is active

The ledger-slot protocol must already be active. Bootstrap does not activate
or retire it. Every run must name the identity configuration that the
administrators sign in with: the token issuer and the claim that holds the
principal ID.

- **The scope has its format marker.** The first bootstrap requires an empty
  ledger. It binds each administrator to that issuer and claim in the same
  batch as its grants. This is the path for a new root.
- **The scope has no format marker.** The identity is recorded in the receipt
  only, and the administrator stays unbound until the ADR-045 cutover binds
  it. Enforcing authorization refuses the whole scope until then. A receipt
  started here cannot continue after the marker appears.

The workspace compatibility pilot can create principals. For a metastore root, name an existing active tenant principal and
an authenticated identity manifest and sequence from its current ancestry.
The principal must be active both at the named cut and now. Bootstrap has no
tenant identity write grant.

```sh
arco-api bootstrap-metastore TENANT WORKSPACE OPERATOR --principal PRINCIPAL_ID \
  --issuer ISSUER --principal-claim CLAIM

arco-api bootstrap-metastore TENANT WORKSPACE OPERATOR \
  --metastore METASTORE_ID --principal PRINCIPAL_ID \
  --issuer ISSUER --principal-claim CLAIM \
  --identity-manifest MANIFEST_ID --identity-sequence LOGICAL_SEQUENCE
```

A JSON file supplied with `--config FILE` can name break-glass administrators,
probe principals, and explicit starter grants. The last two are optional.
Probes receive no admin grants. A starter grant names one declared principal,
the stable ID of an active native catalog or schema, and one of
`USE_CATALOG`, `CREATE_SCHEMA`, `USE_SCHEMA`, or `CREATE_TABLE`, on the
corresponding securable type. It does not imply parent usage or create
catalog objects. Today's routes do not read `CREATE_SCHEMA`, and read the others
only when the ledger also has an active record of the object with the same type
and ID. No route or command writes such a record for a catalog or schema yet, so
a starter grant is recorded but has no effect on them. Do not put credentials or
tokens in the file.

```json
{
  "tenant": "fixture-tenant",
  "workspace": "fixture-workspace",
  "operator": "fixture-operator",
  "bootstrap": {
    "principal": "fixture-admin",
    "break_glass": ["fixture-break-glass"],
    "probe_principals": ["fixture-probe"],
    "binding": {"issuer": "https://fixture.invalid", "principal_claim": "sub"}
  }
}
```

For an indexed metastore, set `ARCO_INDEXED_CATALOG` for `bootstrap-metastore` and
`metastore-ledger-repair` as for its server. Each command then also publishes the
permissions in the indexed HEAD before it reports success. Without the setting it
refuses and changes nothing, but only while HEAD exists. **If HEAD is missing, a command
without the setting takes the metastore for one that is not indexed, and can change its
ledger.** A repair could then fill the slot of a published revoke, and the revoke would
be gone once HEAD is restored. So never run these commands on an indexed metastore
without the setting. If HEAD is missing, restore it first.

If a command reports that publication could not be confirmed, the new permissions may or
may not be in effect, because the write can succeed and its answer get lost. Run
bootstrap again with `--recover` until it reports success. For the repair, see below. Do
not rely on a grant or a revoke before that. `--metastore`, orphan recovery and
`--reconcile-table-securables` are not available for an indexed metastore.

Before you repair an indexed metastore, stop its servers and every writer and publisher
of it, including `bootstrap-metastore` and other repairs. Keep them stopped until you
have verified the repair or the restoration, also after a failed repair. Repair refuses
to fill a slot that is covered by the HEAD it reads before the fill, and reads HEAD again
after it. This does not serialize the fill with publication: a publisher that still runs
can move HEAD over the slot between the two reads, which repair reports, or after the
second one, which it cannot see.

Repair succeeds only if HEAD covers every slot that it repaired. With the setting, it
fills nothing while HEAD is missing or unusable. If it fails, keep its output, because a
new run does not know what an earlier one repaired:

- **Publication could not be confirmed.** The message names slots and events. Check that
  the ledger still has the reservation, intent and event of each of them, and that HEAD
  exists. Then run the repair again. If one is gone or differs, stop: the next run could
  succeed without it.
- **Stop and restore.** Do this if HEAD covers a slot that lost its intent and event, if
  a filler was or may have been written to a slot that HEAD covers, if HEAD is missing or
  unusable, or if the ledger was replaced during the repair. Restore the original
  objects. Do not repair again before that, because a second run can take a filler for
  the original entry and report success.

The first publication or an upgrade of a long prefix without a checkpoint can
read the whole ledger. A cold server checks bootstrap evidence, the selected
checkpoint and its anchor, then up to eight later entries. Short prefixes use
the first entry as the anchor. If required evidence is missing or inconsistent,
the server refuses access. It never scans a longer prefix to work around an error.

A checkpoint certifies the earlier entries. Neither a successful publication
nor a restart verifies the continued presence of every historical object.
Keep all ledger and checkpoint objects, including those needed by older HEADs.

Storage access for this differs by command:

- **Every writer of the permission ledger, also where no metastore is indexed,**
  reads the metadata of `tenant=T/metastore=M/indexed/head`. The storage must answer
  "not found" for a missing key. S3 answers 403 instead if the caller has
  `s3:GetObject` but no `s3:ListBucket` for that prefix, and then every change of
  the ledger fails. This access needs no write permission. Test the exact policy
  before you deploy it: request the metadata of a key that does not exist there with
  the credentials of the writer, and expect 404. A HEAD request carries no `prefix`
  parameter, so an `s3:ListBucket` grant that is limited by an `s3:prefix` condition
  may still give 403. AWS does not document this case.
- **A reader that settles an unfinished append** needs the same access. This applies to
  the existing routes, which read the newest permissions. If the request is denied or
  fails, the read fails. Earlier versions ignored this and served the settled position,
  so a deployment without this access can start to fail when an append was interrupted.
- **A server that runs as `serve-enrolled`** makes the same request. It is the only
  key outside its workspace root that it asks for, and only for its metadata.
- **A command with `ARCO_INDEXED_CATALOG`** also reads the allocation record in the
  registry bucket, the identity claim and the indexed objects, and writes
  `indexed/head` and, if HEAD is full, new objects below `indexed/`.
- **The indexed server and permission publisher** need read access to
  `tenant=T/workspace=W/ledger/permission-checkpoints/v1/{digest}.json`.
  The publisher also needs conditional create access there. It reads the
  object back to verify its contents when the write result is uncertain
  or the backend cannot verify the uploaded body.

Keep `metastore-ledger-repair` and every other offline writer stopped from the
start of a bootstrap until its receipt is `committed`. An event they append can
stop a binding run for good. If a run fails on an unresolved slot, stop the
bootstrap before you repair, and do not run both at once.

Keep the inputs fixed on retry. The scoped receipt advances from `prepared`
through `events_committed` to `committed`. If publication fails after the
event batch lands, rerun the same command to finish publishing the projection.
An inactive principal, a different input, or an unresolved ledger slot stops
the run.

`--recover` resumes the existing receipt with exactly the same inputs. It
never starts a run. A different principal, issuer or claim is refused, even
after the administrator is disabled or the deployment moves to another
issuer. No command replaces an administrator yet.

On a scope with its format marker, each bootstrap event must directly follow
the previous one. If another writer appends an event during the run, the run
stops with `bootstrap_interrupted_by_another_writer`, and every retry stops
too. Running the command again cannot finish it. Stop that writer, then create
and bootstrap a new root. A new binding run is safe on a serving scope: while
it is unfinished, no route accepts permissions from that ledger, so its new
administrator cannot append events.

A receipt from an older command can lack an identity configuration. It is
refused with `bootstrap_receipt_without_identity` and gives no access. Create
a new root.

## Enforcing authorization

The server can build an enforcing authorizer from this ledger. Only the
[experimental indexed catalog server](./configuration.md#experimental-indexed-catalog-server)
uses it. A route that
uses it refuses the request unless the scope has its format marker, a
committed bootstrap receipt, and an active principal bound to the caller's
verified issuer and claim. It also proves every ledger slot up to the
watermark against its reservation and intent, and that each event is for this
tenant, workspace and metastore. A missing, malformed or changed event refuses
the whole scope. Only slots inside the legacy boundary of the protocol
activation may lack an intent.

Other routes change in one way. On a scope with its format marker, they
refuse while a started bootstrap is unfinished, including the one inside orphan
recovery. A scope without a marker keeps its behaviour, but does not cache or
share permissions between requests until the bootstrap is finished.

The API role needs read access to exactly two keys:
`admin/metastore-bootstrap/initial.json` and
`admin/metastore-bootstrap/orphan-recovery.json`. On a scope with a marker,
other routes refuse when they cannot read them. On Amazon S3 the role also
needs `s3:ListBucket` for these keys. Without it, S3 returns 403 instead of 404
for a receipt that does not exist, and a healthy scope is refused. The server
log then names the key and this permission.

The caller's identity always comes from a signed token, in debug mode too.
The server needs both `ARCO_JWT_ISSUER` and `ARCO_JWT_AUDIENCE`. For local use,
sign a test token. The metastore ID must equal the workspace ID.

## Grants recorded on a catalog or schema name

Releases before ADR-054 looked up catalog and schema grants by name: `lake` for a
catalog and `lake.sales` for a schema. They applied to whatever had the name.
Grants are now looked up by the stable ID only. Rows on a name match nothing, and
they are not converted: a name does not show which object a grant was meant for.
Metastore grants and table grants are not affected.

After the upgrade, a principal that had access through such a row is refused
until the access is granted again:

1. Before the upgrade, list the active grants in the metastore ledger whose type
   is `CATALOG` or `SCHEMA` and whose object ID is a name.
2. For each one, choose between two different decisions, and record which one you
   made and why:
   - **Recover the old grant.** You have evidence of the object that had the name
     when the grant was made, such as its ID and creation time in a catalog
     snapshot or audit record from that time. Use that ID. If that object was
     dropped since, there is nothing to recover.
   - **Make a new grant.** Without such evidence, someone with the authority to
     grant access decides that the principal should have it on an object that
     exists today. Use the ID of that object.

   Looking up today's name does not show which object an old grant was about:
   another object may have taken the name since. So it can support a new grant, but
   it is no evidence for recovering an old one. For a new grant, the native
   `GET /api/v1/catalogs` and `GET /api/v1/catalogs/{catalog}/schemas` return the
   ID as `id`.
3. Record the object and the grant in the ledger again under that ID, in the way
   that the old rows were recorded. Arco has no route for it.
4. Revoke the old rows. They have no effect, so this is for tidiness.

Until then a principal with `MANAGE` on the metastore can do the work.

The following also changes:

- Only a metastore administrator can use a catalog or schema name that leads to no
  object. That includes `default` in a workspace whose legacy catalog has schemas
  but no catalog record yet.
- On the `control/v1` authority, a create, update, rename or delete that succeeded
  and is sent again by the same principal with the same `Idempotency-Key` is
  answered from its receipt, whatever its names lead to now. The answer shows the
  object only to a caller who may read it now, and is otherwise
  `{"status": "committed", "replayed": true}`. A delete needs the right to manage
  the recorded object.
  Only receipts written after the scope's format marker, and for deletes by this
  release or later, can do this. An older receipt does not say who made the change,
  or which object was deleted, so it answers only a metastore administrator. Anyone
  else who sends such a request again is refused, also right after it succeeded in a
  scope without the marker. Publish the marker before clients depend on keyed
  retries.
- A retry of an update, rename or delete of a table is authorized on the schema that
  held the table, not on a schema that has its name now.
- The Iceberg creates, registrations and property updates, and the native and
  Iceberg creates of a namespace, are authorized like a new request. A retry of an
  Iceberg create or registration also needs read access to the object that it made,
  and is refused with `403` and `completed_read_access_required` without it, whether
  or not the object still exists. A retry of the native create of a namespace is then
  answered with the status only, or with `409` on the legacy authority.
- The key of an Iceberg registration covers the table name, the
  `metadata-location`, and the table location and properties in that metadata file.
  It does not cover the rest of the file, or `overwrite`, which a retry may change.
  - If the file cannot be read for a moment, the retry of the recorded caller gets
    `503`. Send it again with the same key to finish the table.
  - If the file was removed after the registration, the server cannot repeat it. The
    retry is then treated as a new request: it gets `AlreadyExistsException` while
    the table exists, or `400` with `overwrite`. Keep the file until the registration
    has succeeded.
- On the legacy authority, a native create of a schema or table is refused with `412`
  when its catalog or schema was replaced during the request. The refusal is recorded
  for its `Idempotency-Key`, like every other `4xx`. A retry with that key gets the
  same `412`, so it cannot create the object in the replacement. Use a new key for a
  create that is meant for the replacement.
- A transaction claim from the last releases before the upgrade recorded the
  catalog and schema names without their IDs. Only a metastore administrator can
  read the outcome of such a transaction or retry it.

### Rolling back

On the `control/v1` authority, a release from before this change cannot read the
receipts that this release writes for a delete of a catalog, schema or table in a
scope with its format marker. After a rollback, a retry of such a delete with its
`Idempotency-Key`, and every tool of the older release that decodes that receipt,
fails. The delete itself stays done. The catalog loads, and other requests and
receipts are not affected. Go back to this release to retry or inspect those deletes.

An older release also looks up grants by name again, so grants on an ID have no
effect there, and rows on a name that were not revoked do.

## Forward-only orphan exception

Use the exception only when a reserved next slot has no event, no intent and
no backward-readable replay-neutral filler. Use ordinary ledger repair for
repairable slots. This command does not drain writers, close endpoints, or
publish deployment controls.

The deployment authority supplies the current scope evidence at the exact
scope-relative key `admin/metastore-bootstrap-scope.json`. The bootstrap storage
role must only read this key. The issuer and principal claim are the deployment's
current configuration. For orphan recovery, the deployment authority must also
verify that the scope is fenced from serving, every privileged API and other
offline writer is stopped, and every scope writer has drained. It holds those
fences through recovery and subsequent cutover. A failed run does not lift
the fences. A missing or mismatched record stops the command.

Example shape of that separate deployment record:

```json
{
  "version": 1,
  "evidence_id": "fixture-fence",
  "scope": {
    "tenantId": "fixture-tenant",
    "root": {"kind": "workspace", "workspaceId": "fixture-workspace"}
  },
  "deployment_id": "fixture-deployment",
  "activation_id": "CURRENT_ACTIVATION_ID",
  "binding": {"issuer": "https://fixture.invalid", "principal_claim": "sub"},
  "scope_closed": true,
  "privileged_apis_closed": true,
  "attested_by": "fixture-deployment-controller",
  "drain_statement": "All writers for this exact scope are stopped",
  "drained_at_ms": 0
}
```

For a metastore scope use a root of kind `metastore` with its `metastoreId`.
The deployment authority records the actual epoch milliseconds of the drain,
not zero, and changes the evidence identity when its controls change. The
command rejects future attestations, attestations before the active protocol
deployment, and attestations older than one hour. An expired or changed
attestation does not authorize continuing a prepared run.

Include the exact current `bootstrap.binding` and this additional object in
the command's configuration:

```json
{
  "orphan_recovery": {
    "deployment_id": "fixture-deployment",
    "activation_id": "CURRENT_ACTIVATION_ID",
    "evidence_id": "fixture-fence"
  }
}
```


```sh
arco-api bootstrap-metastore --config FILE \
  --recover-orphaned-slot --accept-forward-only
```

The command checks the existing recovery receipt before inspecting the slot.
It acknowledges each class A attempt before publishing the recovery marker,
the dedicated filler, the committed and projected bootstrap, and the current
admin binding, in that order. A restart with the same inputs adopts only the
expected effects. Publishing the marker is the point after which rolling back
below release 1 is unsupported. The command reports success only after checking
the exact effects, the resolved watermark, current admin binding, and
projection. Success does not open the scope, reparent namespaces or perform
migration or release-2 verification.

## Offline migration plan

`arco-api authz-migrate --plan` is the read-only portion of ADR-045 §12.
Run it against an offline copy or a quiescent scope with read-only storage
credentials. Choose the authority configured for the exact root, not whichever
projection happens to exist. If both pointers exist, the explicit choice
selects exactly one. The other is never a fallback or a history source. An
absent selected pointer is incomplete even when older objects remain. Only a
selected, authenticated genesis establishes an empty authority. A workspace
root uses its workspace ID as the metastore alias. For a metastore root, specify `--metastore METASTORE_ID`.
That form also reads the same tenant's authenticated principal head. It does
not take a lock, settle a ledger slot, acquire write credentials, publish a
marker, or change permissions before or after the format marker.

```sh
arco-api authz-migrate --plan TENANT WORKSPACE --authority legacy \
  --clock-skew-ms 60000 --identity-binding binding.json > plan.json

arco-api authz-migrate --plan TENANT WORKSPACE --authority control-v1 \
  --metastore METASTORE_ID --approved-mappings approvals.json > plan.json
```

The output is JSON. Exit 0 means the modeled comparison is complete and the
report has no blockers or duplicate destination evidence. Exit 2 means JSON
was produced with blockers, duplicate destination evidence, or an incomplete
comparison. Exit 1 means no plan was produced. Neither
success nor the presence of a plan ID is a readiness decision. A moving cut,
an invalid selected snapshot, or an unsettled next slot refuses planning.
Individual invalid identity pins appear as unresolved rows.
Repair or reconcile separately, then rerun planning. The command never repairs
as a side effect. Treat the report as sensitive authorization inventory.

### Evidence and approvals

`plan_id` is the SHA-256 of the RFC 8785 canonical JSON of the inner `plan`
(version 2). Report integers must be exactly representable in the safe JSON
integer range. The legacy row digest still uses the existing ledger digest
routine, not the plan encoder. For the same cut and inputs the report bytes
are deterministic. Pre-state includes
the metastore watermark and replay and event digests, the selected catalog
manifest and object digest, and marker and protocol witnesses. Each mapping
contains the exact legacy row, effective admission event and destination tuple
pre-state, including any existing destination rows. The report is not an
apply artifact for this binary. There is no apply, verify, receipt, binding,
reparenting or cutover command in this feature.

Regenerate a saved report when the selected cut changes, an input changes
(for example approvals, identity binding, or the clock bound), or a planner
upgrade changes the evidence or dispositions for that scope. In particular,
rerun reports from before the direct-ID admission check if they contain
direct grants, and reports that treated known unbound-principal losses as
conditional. The v2 schema remains readable, but frozen preflight requires
the entire report to match a fresh plan with the expected options. A
different proof or impact classification changes the plan ID and needs a new
review under ADR-045 §14.4.

Set `--clock-skew-ms` only when you can bound cross-authority timestamp
uncertainty for the source history, including timestamp precision, clock
offset and the delay between a catalog revision's stamp and publication. The
value in the example is illustrative. The option has no default, and
historical catalog, schema and table proofs require a positive bound, including
proofs for direct IDs. Without an adequate bound, omit the option. Supply
exact approvals for eligible name-keyed rows and reconcile unproven direct
addresses separately. The proof window includes both the effective grant
event's timestamp and the storage-reported timestamp when its bytes landed. A copy often resets
object Last-Modified times. Use historical inference only when the backend
observations preserve the original timestamps, or you can substantiate a
bound that covers their error. Otherwise omit `--clock-skew-ms` even if the
copied objects have timestamps. Never substitute export or import time as the
original landing time. A reactivation or
tuple change starts a new window. A metadata-only update does not. The
planner uses the legacy selected manifest chain and checksummed identity
files, or authenticated `control/v1` manifests and object/name-index rows.
Checksum-free legacy snapshots may be readable by normal clients, but they
cannot provide authorization inventory here. Unauthenticated older material
truncates the proof. A missing or inconsistent selected file refuses the
report. The planner does not use audit projections, wall-clock time of the
plan, or a name's current resolution to infer a destination ID. Each historical
mapping needs a continuous selected lineage through its own admission window.
For `control/v1` manifest format 9, commits clamp their clock to the pinned
parent's timestamp. Maintenance uses the later of the job's preparation stamp
and the publication parent's stamp for both layout consolidation and
retention-horizon changes. The planner authenticates the base below the window
and its predecessor edge before relying on that ordering. Authenticated genesis
and restore boundaries end the walk. A window that crosses a restore
cannot be proved on that branch.

Legacy writers record wall-clock stamps. A legacy base can bound earlier
history when its immutable manifest landing time, plus the supplied skew
bound, is strictly before the window and the predecessor edge checks out.
Both legacy publishers select the visible parent before writing the successor
manifest, so earlier publications precede that manifest's landing. Use this
bound only with preserved original storage timestamps and a margin that covers
writer and storage clock offsets and timestamp precision. Equality with the
window's lower bound is insufficient for early stopping. A completed
authenticated walk through positive genesis provides an alternative when a
landing witness cannot close the window.

A timestamp regression ends the authenticated prefix at the last valid child.
The rejected predecessor is excluded from proof evidence. Control/v1 refuses
all time-based historical mappings after an observed regression because its
monotone-writer premise no longer holds. A legacy row can still map if its
version-checked landing witness and immediate predecessor edge close the
window inside the authenticated prefix.

The walk reads at most 128 manifests, with a 64 MiB metadata budget for
`control/v1`. The report records two independent limits in `pre_state`.
`catalog_history_chronology_boundary` gives the chronology reason and the
last authenticated manifest at that stop, when known. This can be a budget,
a missing predecessor, a rejected timestamp edge, a restore, or an invalid
legacy genesis declaration. For an invalid legacy genesis the witness names
its last valid child. `catalog_history_rows_unavailable_at` identifies
the first authenticated revision whose snapshot rows could not be loaded.
The summary `catalog_history_boundary` prefers the chronology reason if both
are present.

A window wholly before the chronology boundary reports that chronology
reason even if a newer snapshot could not load. For a window the walk
reaches, `retained_catalog_rows_unavailable` identifies snapshot data needed
for the comparison or its base. A predecessor used only to authenticate a
timestamp edge requires no snapshot rows. If the required rows are available
and chronology cannot close the window, the row reports the chronology
reason. Control/v1 timestamp regression takes precedence for every
time-based mapping. An older gap can leave a recent catalog address provable.

A grant on a schema with a dot in its name or its catalog's always needs an exact
approval. The object ID that such a grant had, such as
`a~~b~1c` for schema `b.c` of catalog `a`, can also be the name of a namespace from before catalogs had IDs, and
no history tells which one the grant meant. The planner reports
`ambiguous_historical_name` for every schema grant whose ID contains `~~` and no
dot, and for every table grant whose name starts with such a schema.

An exact approval supplies the destination and clears that reason, but not
`legacy_baseline_target_ambiguous`. If the name matches one schema or table
today, the report keeps that blocker and exits 2 with the approval in place. A
table grant that names a catalog with `~~` in its name is treated the same way.

A direct address must name a live ID and be unambiguous at effective
admission. Catalogs, schemas and tables use the retained catalog window.
External locations, managed roots and storage credentials use the settled
metastore ledger immediately before the grant, independently of
`--clock-skew-ms`. A competing historical name or an object created after
admission leaves the address unresolved even if the ID is live today. Missing proof
leaves the grant in `unresolved_grants`. Exact approvals retain their own
pre-state rules. Missing or unverifiable metastore events suppress proposals
and the comparison. No schema or parent is invented. Opaque names
indistinguishable from stable IDs are not inferred.

A grant targeting the synthetic `METASTORE` root reports
`direct_id_kind_unsupported`. The workspace alias or native metastore ID
selects the scope, and the ledger scope and principal identity pin authenticate
event placement and grantee admission. The selected catalog history contains
no historical root address record. The ledger reuses the same grant payload
for legacy rows and native bootstrap grants, so a matching scope ID or a
principal pin cannot identify a verified typed target at admission. Supporting
these rows as direct grants would require an authenticated target witness and
a contract for recognizing it in planning.

Keep the scope at its current release while the grant is unresolved. Review
the exact grant and its legacy effect with the authority owner. If the effect
must survive, establish independently authorized replacement access through
the grant service where it is available, and verify that a bound administrator
can authenticate before retiring any old admin grant. Use the separate
bootstrap recovery procedure if admin access has been lost. An authorized
cleanup or adjudication under ADR-045 §12.3 must address the legacy row itself.
A larger clock bound, an exact name-mapping approval, or a replacement grant
alone cannot clear the finding. Rerun planning after the authorized
disposition, and keep the scope out of release 2 if the row remains unresolved.

Review the exact legacy row, its effective admission, and the destination
before supplying an approval. Copy `legacy_row_sha256` and `admission_event_id`
from `unresolved_grants`, not from a later metadata event. For a metastore scope use `{"kind":"metastore","metastoreId":"ID"}`.
A file for another tenant or root, duplicated entry, changed row/admission, or
wrong-type or missing destination refuses the run. `approved_by` is an
operator assertion carried into the report, not an authenticated actor, a
signature, or a credential. Verify and retain the file's provenance out of band
through your approval process. Storage credentials authorize reads only and
do not authenticate `approved_by`. The operator must have read access to the
selected scope and, for a metastore, to that tenant's principal authority.
Example approval file:

```json
{
  "version": 1,
  "scope": {
    "tenantId": "fixture-tenant",
    "root": {"kind": "workspace", "workspaceId": "fixture-workspace"}
  },
  "mappings": [{
    "grant_id": "fixture-legacy-grant",
    "legacy_row_sha256": "sha256:<canonical-row-digest>",
    "effective_admission_event_id": "fixture-effective-event",
    "target_type": "TABLE",
    "target_id": "01952b8d-0000-7000-8000-000000000012",
    "approved_by": "fixture-operator"
  }]
}
```

### Reading the impact

The report compares two policy models over the selected current objects.
`legacy_baseline_by_grant_id` distinguishes direct immutable IDs from an
explicit current-name model of effective legacy behavior, and records missing
and ambiguous targets. A current name can model a legacy effect in this report
only. Migration identity requires its own evidence.

Legacy owner rows come from the active records in the settled ledger. An
active `METASTORE` record for the scope ID supplies the legacy root owner.
The release-2 model gives the synthetic metastore root no owner because the
selected catalog authority has no typed root owner record. It reads catalog,
schema and table owners from the authenticated records' `owner_principal_id`.
For external locations, managed roots and storage credentials the typed
chain uses the active ledger record's `owner` field. The legacy owner model
includes external locations and managed roots. It has no storage-credential
owner row. The shared typed chain rule allows a storage securable's owner to
hold `MANAGE`, and requires an explicit applicable grant for `READ_FILES`,
`WRITE_FILES` and `CREDENTIAL_MINT`. Ownership differences in this preview
are modeled effects for operator reconciliation. The planner makes zero
authorization or policy changes.

`impact.status` is incomplete when a comparison input is missing or unmodeled.
`incomplete` identifies the affected grant IDs, principals or objects where
known. The ordinary `additions` and `removals` each reflect a modeled allow
on one side and a modeled deny on the other for the affected principal and
object. A known legacy allow for an unbound principal is a definitive
`removals` entry at the selected cut. The new evaluator denies that principal
before it evaluates grants, even if a separate target proof is unresolved
and the overall comparison is incomplete. `conditional_additions` and
`conditional_removals` compare known inputs where a gap could change the
delta. In these four lists, `legacy_matching_grant_ids` are known
baseline rows that match the capability, and `release2_chain_grant_ids` are
typed inputs considered on the chain, including possible usage gates. Owner
fields record ownership on each side. These lists show evidence, without
assigning sole causal credit to any row.

`potential_removals` lists candidate-only legacy effects when a plausible
current object matches an ambiguous baseline or a grant has unresolved
identity evidence. Each entry lists its `possible_legacy_rows` with source
IDs and reasons. Those rows could have supplied the capability under the
legacy model. They carry neither an established legacy allow nor a migration
destination. A capability already supplied by a known legacy or release-2
path is excluded from this list. `unquantifiable_legacy_rows` identifies rows
that lack a credible object or a modeled legacy effect, with the reason.
An unavailable current catalog or incomplete ledger can prevent all delta
evaluation. An empty delta list in an incomplete report establishes no
absence of impact. Review all three loss lists and the unresolved findings
before accepting the impact report for the shadow-review attestation in
ADR-045 §14.4. The CLI exit status reports plan completeness and blockers.
Acceptance of modeled access losses is an operator decision.

`duplicate_destination_evidence` lists sorted distinct source row IDs for
each scoped target, principal and canonical privilege reached by multiple
active dispositions, including direct immutable-ID grants alongside historical
and approved mappings. A row that also appears in destination pre-state is
counted once. It blocks an exit-0 result and records evidence for operator
reconciliation under ADR-045 §12.5. Every disposition stays in the report,
and impact is evaluated against the same privileges.

The comparison covers modeled privileges, usage and visibility. It does not
simulate group expansion, placement, profile allowlists, request-specific
admission, live identity verification, or every storage-governance route. A
missing parent is not replaced by a guessed catalog. Direct immutable-ID rows
are reported separately from approved and historical mappings, inert rows and
unresolved blockers. Active schema/table `BROWSE` rows need a separate
disposition. The planner does not convert them to catalog `BROWSE` because
that would also expose siblings.

For grants in a native metastore scope, the principal admission pin must
name the exact same-tenant manifest and sequence in authenticated retained
ancestry, and the grantee
must have been eligible at that cut with the recorded membership revision.
A later metadata-only update cannot substitute a pin. A legitimate older
pin can prove admission without equaling the current head. Current
eligibility and current membership are evaluated at the pinned current
principal head, so past eligibility cannot override a subsequent disable.
Group expansion remains outside this preview. Supply the target identity
configuration as `{"issuer":"https://fixture.invalid","principal_claim":"sub"}`
in the `--identity-binding` file. Unbound principals are reported. A known
unbound or mismatched principal cannot enter the new evaluator, and missing
configuration for a bound principal makes the comparison incomplete.
