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
