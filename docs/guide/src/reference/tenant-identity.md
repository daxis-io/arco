# Indexed tenant identity administration

Use a build of `arco-api` with `experimental-indexed-catalog` and the storage
provider for your deployment. The offline command runs once and exits. Keep
provisioning credentials with the operator. Tenant administrators cannot run
these commands through the catalog HTTP API.

## Prepare a tenant

Use a new tenant identity root. Keep legacy identity writers, concurrent setup
and bucket restore stopped during provisioning. The registry and data buckets
need independent storage and retention. Use the same bucket names on every
retry. The command rejects obvious aliases but cannot verify independent
administration or retention.

| Setting | Value |
|---|---|
| `ARCO_STORAGE_BUCKET` | Data bucket for the tenant and its indexed metastores |
| `ARCO_IDENTITY_REGISTRY_BUCKET` | Independent registry bucket, required before a catalog binding exists |
| `ARCO_INDEXED_CATALOG` | Optional for initial setup. When supplied, its tenant must match the request and its registry bucket must agree with any explicit registry setting |
| `ARCO_JWT_ISSUER` | Exact issuer used for the tenant's verified logins |
| `ARCO_JWT_USER_CLAIM` | Name of the claim providing the sign-in value, default `sub` |

The operator needs conditional create access to the tenant's allocation
record in the registry, conditional update access to mark it ready, and
read access to that record. In the data bucket the operator needs to check
the root layout, create the identity claim and immutable indexed objects,
read and conditionally publish `tenant=T/identity/indexed/head`, and create
and verify audit attempts under `tenant=T/identity/decision-audit/v1/attempts/`.
Keep the setup receipt, audit history, allocation evidence and indexed history.

Write one JSON request of at most 16 KiB in a protected file. Replace the
example key with a fresh UUIDv7. Supply the stable principal ID in `id` and
the exact verified claim value in `subject`. The operator label identifies
the person or system invoking the command. Omit the `operator:` prefix.
Keep tokens, keys for signing and storage credentials out of the file.

```json
{
  "tenant": "acme",
  "operator": "provisioner",
  "issuer": "https://login.example.org",
  "claim": "sub",
  "key": "019b2dcd-7c00-7000-8000-0000000000aa",
  "command": {
    "action": "setup",
    "id": "alice",
    "kind": "user",
    "subject": "alice-verified-subject"
  }
}
```

```sh
arco-api tenant-identity --config request.json
```

A successful result identifies the tenant, permanent `setup_key`, operation
`key`, command family, target and selected revision. It also reports whether
the receipt was replayed and whether the selected change is pending. The
setup key is also the identity allocation ID. Provisioning an empty root
alone cannot open the tenant. Setup must commit at revision one.

## Change identity

For each new command replace `command` in the same envelope and generate a
new UUIDv7. Principal IDs use 1–64 ASCII letters, digits, dots, underscores or
hyphens. Sign-in reservations are permanent. Use a new principal for a
different subject. Issuer or claim changes require a separate migration
procedure. These commands require an active administrator bound to the
configured issuer and claim.

| Action | Fields besides `action` | Effect |
|---|---|---|
| `setup` | `id`, `kind`, `subject` | Bind the first tenant administrator, a `user` or `service_principal` |
| `onboard` | `id`, `kind`, `subject` | Reserve a new user, service principal or `workload` without grants |
| `administrator_add` | `id` | Add an active user or service principal to the tenant administrators |
| `administrator_remove` | `id` | Remove tenant administration |
| `disable` | `id` | Disable login, remove tenant administration and select a pending change |
| `advance_disable` | `id`, `revision` | Fence up to one registered metastore and record progress |
| `enable` | `id` | After disable completion, enable login without restoring tenant administration |
| `register_metastore` | `id`, `operation_id` | Register a provisioned, fresh metastore with the exact allocation named by `ARCO_INDEXED_CATALOG` |

At least one of up to eight tenant administrators must remain active and
bound to the configured issuer and claim. Set up a second administrator
before disabling the first. A disable can leave a metastore with no active
administrator. Identity-aware serving then closes for that metastore. The
offline operator can still finish the disable.

## Finish a disable

Upgrade all tenant command runners before starting. Older binaries could
enable a principal without checking completion. Stop them and keep legacy
and external writers stopped for these scopes. The operator needs to read the
registered allocation, bootstrap and permission evidence for each metastore,
conditionally update its indexed HEAD and create immutable packs and checkpoints.

1. Run `disable` and save its result. If the principal is already disabled
   with a pending change, use the original result. New admissions are
   blocked immediately. An earlier catalog write can still commit during the walk.
2. Replace the request's `command` with the example below, substituting the
   principal and the **original disable revision**. Generate a fresh UUIDv7
   for this step and run `arco-api tenant-identity --config request.json`.

   ```json
   {"action":"advance_disable","id":"alice","revision":42}
   ```

3. While a confirmed step returns `pending: true`, repeat with a new key,
   keeping `revision` fixed at 42 in this example. On uncertainty, retry
   the identical step and key. Keep each request and its result. A replay
   reports that step's original progress, even after another step finished.
4. Stop at `pending: false`. A new step after completion is refused. Until
   completion, both `enable` and a second `disable` for this principal fail.
   Enabling can restore access through existing metastore grants.

Even with no registered metastores, one step must confirm exhaustion.
Membership comes from the tenant revision that selected the disable.
The deployment's registry and data buckets must cover every registration.
`ARCO_INDEXED_CATALOG` does not restrict the walk to a single metastore.
There is no background runner.

An interrupted bootstrap needs the exact tenant-bound receipt and registration.
If registration succeeded before the first receipt was written, stop the
old bootstrap process and confirm the original allocation, absence of a
receipt and an empty ledger. Run initial bootstrap on that same allocation
with an eligible active administrator. If a receipt exists, its original
configuration is fixed. Resume that bootstrap with its exact inputs.
Reconcile any inconsistent evidence before retrying the step.

Never skip a registration or edit the cursor. Table or
format-owner evidence also blocks progress. Completion covers indexed
catalog publication only. It cannot settle an outstanding Delta reservation,
invalidate an Iceberg pointer or withdraw storage credentials.

## Retry and recovery

Every attempt must receive a durable audit acknowledgement before any setup
reservation or mutation. A lost acknowledgement can leave an attempt record
without an effect. The authoritative outcome is the receipt and audit row
in the same indexed commit as the change. On a lost response, rerun the
**identical file with the original key**. Never generate a replacement key
to resolve an uncertain result.

A new request key may be at most 23 hours old or five minutes ahead of the
server. A matching reserved setup can resume at any age and its setup receipt
is permanent. If an ordinary key has no available outcome and its window has
elapsed, reconcile the original operation before issuing a new command.

## Connect a fresh metastore

Set up tenant identity first. Provision a fresh indexed metastore and use
the same `ARCO_INDEXED_CATALOG` and `ARCO_STORAGE_BUCKET` for bootstrap and
serving. Set `ARCO_INDEXED_TENANT_IDENTITY=true` for both. This setting is
unnecessary for the offline tenant command. Configure the server's verified
JWT issuer, audience and user claim. Use the same issuer and claim in the
[metastore bootstrap binding](catalog-authorization-operations.md). Bootstrap
registers the metastore allocation and checks the active administrator before
activation. Tenant administration and metastore grants are separate.

Start each replica with the same registry and data buckets. A server requires
an active metastore administrator whose principal kind, credentials and
identity binding agree with tenant identity. If the last such administrator
is disabled, the scope closes. Finish the disable before re-enabling a
matching administrator to resume serving. Removing the environment flag does
not grant access to a metastore bootstrapped with tenant identity.

The claim is a **subject**, which can differ from the stable principal ID.
For example, a reservation mapping `external-login` to `alice` requires the
verified token claim to contain `external-login`. Use `alice` in the
metastore bootstrap. The owner, receipt and audit record use `alice`.
