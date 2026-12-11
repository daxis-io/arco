# Offline metastore bootstrap

`arco-api bootstrap-metastore` writes the initial administrator's metastore
`MANAGE` and `CREATE_CATALOG` grants. It is an offline command, not an HTTP
endpoint. Use the separate bootstrap storage role for the named root in the
[storage access contract](./storage-access-contract.md). `OPERATOR` is an audit
label, not an authentication credential.

The ledger-slot protocol must already be active. Bootstrap does not activate
or retire it. It uses the released event shape without an identity binding
before the format marker. The workspace compatibility pilot can create
principals. For a metastore root, name an existing active tenant principal and
an authenticated identity manifest and sequence from its current ancestry.
The principal must be active both at the named cut and now. Bootstrap has no
tenant identity write grant.

```sh
arco-api bootstrap-metastore TENANT WORKSPACE OPERATOR --principal PRINCIPAL_ID

arco-api bootstrap-metastore TENANT WORKSPACE OPERATOR \
  --metastore METASTORE_ID --principal PRINCIPAL_ID \
  --identity-manifest MANIFEST_ID --identity-sequence LOGICAL_SEQUENCE
```

A JSON file supplied with `--config FILE` can name break-glass administrators,
probe principals, and explicit starter grants. The last two are optional.
Probes receive no admin grants. A starter grant names one declared principal,
the stable ID of an active native catalog or schema, and one of
`USE_CATALOG`, `CREATE_SCHEMA`, `USE_SCHEMA`, or `CREATE_TABLE`, on the
corresponding securable type. It does not imply parent usage or create
catalog objects. Do not put credentials or tokens in the file.

```json
{
  "tenant": "fixture-tenant",
  "workspace": "fixture-workspace",
  "operator": "fixture-operator",
  "bootstrap": {
    "principal": "fixture-admin",
    "break_glass": ["fixture-break-glass"],
    "probe_principals": ["fixture-probe"]
  }
}
```

Keep the inputs fixed on retry. The scoped receipt advances from `prepared`
through `events_committed` to `committed`. If publication fails after the
event batch lands, rerun the same command to finish publishing the projection.
An inactive principal, a different input, or an unresolved ledger slot stops
the run. `--recover --principal P2` is explicit replacement of a recorded
principal that is disabled, deleted, no longer bound to the current identity
configuration, or no longer has effective metastore `MANAGE`. Supply the
current `--issuer` and `--principal-claim` or the file's `bootstrap.binding`.
The command compares those values with the current deployment evidence below.
It does not accept a different replacement issuer or claim as proof that the
existing admin is ineligible. A pre-marker incumbent is unbound by design.
An active incumbent with effective metastore `MANAGE` is eligible before
the marker. After the marker, a binding mismatch requires a recorded
binding and the independently owned current configuration. A missing binding
alone does not prove loss, because the binding step may not have run.
Recovery creates a successor receipt and does not re-enable the old principal.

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
report has no blockers. Exit 2 means JSON was produced with blockers or an
incomplete comparison. Exit 1 means no plan was produced. Neither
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

Set `--clock-skew-ms` only when you can bound cross-authority timestamp
uncertainty for the source history, including timestamp precision, clock
offset and the delay between a catalog revision's stamp and publication. The
value in the example is illustrative, not a deployment default. Without an
adequate bound, omit the option and supply exact approvals for name-keyed
rows. The proof window includes both the effective grant event's timestamp
and the storage-reported timestamp when its bytes landed. A copy often resets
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
plan, or a name's current resolution to infer a destination ID. It reads at most 128 catalog revisions. Missing
or untrusted history, inaccessible ancestry, a crossed restore, or a name or
parent change in the proof window can leave a row unresolved. Missing or
unverifiable metastore events suppress mapping proposals and the comparison.
No schema or parent is invented. Opaque names indistinguishable from stable
IDs are not inferred.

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
and ambiguous targets. That model can show a loss on the object a name refers
to today. It is never migration identity evidence. Legacy ownership comes
from the settled ledger where the legacy permission compiler sees it. Typed
catalog ownership comes from the authenticated catalog records. A legacy
ledger owner is not automatically an owner of the typed catalog object.

`impact.status` is incomplete when required comparison evidence is missing or
unmodeled. `incomplete` identifies affected grant IDs, principals or objects
when known. Deltas affected by those gaps appear only in
`conditional_additions` or `conditional_removals`. An unavailable current
catalog or incomplete ledger can omit the comparison entirely. The ordinary
addition and removal lists contain only deltas proven within the two stated
models for the affected principal and object. They are not live access
decisions. Change entries list all matching legacy grant inputs and the typed
chain's grant inputs, including possible usage gates, plus owner evidence.
Those lists do not assign causal credit to one row. An overlapping grant can
preserve access after another grant moves.

The comparison covers modeled privileges, usage and visibility. It does not
simulate group expansion, placement, profile allowlists, request-specific
admission, live identity verification, or every storage-governance route. A
missing parent is not replaced by a guessed catalog. Direct immutable-ID rows
are reported separately from approved and historical mappings, inert rows and
unresolved blockers. Active schema/table `BROWSE` rows need a separate
disposition. The planner does not convert them to catalog `BROWSE` because
that would also expose siblings.

For metastore grants, the admission pin must name the exact same-tenant
manifest and sequence in authenticated retained ancestry, and the grantee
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
