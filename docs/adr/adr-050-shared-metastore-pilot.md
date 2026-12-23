# ADR-050: Shared Metastore Pilot

## Status

Proposed

This ADR asks the owner to decide how several Workspaces may share one
metastore in a synthetic pilot that is off by default. Nothing in it is
implemented, and no decision below is taken until the owner accepts it.

Code citations are against `main` at `936df4f6`.

### Relationship to other ADRs

- [ADR-049](adr-049-indexed-catalog-authority.md), itself proposed, gives each
  Workspace its own metastore for now (section 1). This ADR proposes a pilot
  exception. It also departs from section 8 on the source of identity (decision
  2) and needs one more field in the audit row (decision 1).
- [ADR-044](adr-044-tenant-level-identity-authority.md) puts grants and bindings
  at the metastore root and principals at the tenant. The pilot temporarily
  departs from both.
- [ADR-045](adr-045-catalog-authorization-enforcement.md) defines the decision
  rule. The pilot adds a check before it and does not change it.

## Context

The pilot has one tenant, one region, one new metastore and four Workspaces:
three sources and one reporting Workspace. All data is synthetic. The need comes
from the portfolio analytics handoff of 2026-12-23, which is not in this
repository.

### What blocks sharing today

| Place | Behavior |
|---|---|
| `crates/arco-api/src/server.rs:969` | The indexed server refuses to start unless the metastore ID equals the Workspace ID. |
| `crates/arco-api/src/context.rs:199` | A caller must come from the one configured Workspace. |
| `crates/arco-uc/src/permissions.rs:398` | The enforcing permission source refuses different IDs, then reads the ledger at the Workspace root. |
| `crates/arco-uc/src/permissions.rs:266` | The cache key is tenant and Workspace. It leaves out the metastore, which is safe only because of the check above. |
| `crates/arco-catalog/src/authz/enforce.rs:831` | Caller and permission view must have the same tenant, Workspace and metastore. |
| `crates/arco-catalog/src/metastore/ledger/bootstrap.rs:679,694` | Enforcing replay accepts only events that name the Workspace of the storage handle that opened the ledger. |

### What exists already

- Storage allocation is keyed by tenant and metastore
  (`crates/arco-catalog/src/storage_allocation.rs:299`). Only library callers can
  allocate an indexed metastore. `provision-catalog` uses the Workspace
  constructor (`crates/arco-api/src/catalog_storage.rs:69`).
- A one-to-one indexed root is bootstrapped and served in tests
  (`crates/arco-api/tests/indexed_catalog_http.rs:329`). Its ledger is at the
  Workspace root and has the same ID as the metastore.
- `WorkspaceBinding` is in the protocol and in ledger replay, but no production
  code writes it. `StorageGovernanceState` rejects a binding whose target is not
  an external location or a managed root
  (`crates/arco-catalog/src/storage_governance/mod.rs:545`).

### What is missing

- **Bootstrap at a metastore root cannot work in production.** It requires an
  initialized tenant identity authority
  (`crates/arco-catalog/src/metastore/ledger/bootstrap.rs:591`), and
  `PrincipalIdentityStore::commit` exists only with the `test-utils` feature
  (`crates/arco-catalog/src/state_store/principal_authority.rs:353`). It also
  stamps an identity cut on each grant (`bootstrap.rs:797`), and the permission
  source refuses a view with such an active grant
  (`crates/arco-uc/src/permissions.rs:482`).
- No production command activates the ledger protocol or writes the format marker.
  Both functions need the `format-marker-admin` feature.
- Bootstrap binds only administrators to an issuer and claim (`bootstrap.rs:742`).
  The enforcing rule refuses any other principal, so no viewer can be admitted.
- Production selects no permission prefix. Genesis writes `None`
  (`crates/arco-indexed-state/src/format.rs:618`), although the format can carry
  one. The server uses the latest ledger position.
- A grant has no generation, and its ID can become active again
  (`crates/arco-catalog/src/metastore/events.rs:100`). Grants are not expanded
  through groups. No record says which accounts a viewer is assigned to.

## Decision

The owner is asked to decide points 1 to 5 and to confirm points 6 and 7.

### 1. Where bindings are authoritative

| Option | What it needs beyond the shared work |
|---|---|
| A. Ledger at the metastore root | Either a production tenant identity writer and a permission source that accepts its grants, or a separately gated synthetic bootstrap. Also exact replay and a permission source for this root. Final location under ADR-044. |
| B. Ledger at a Workspace root with a reserved ID (recommended) | A reserved ID that every server refuses as a real Workspace, and provenance outside the ledger event. Bootstrap, exact replay and the permission source keep their present root and scope. |
| C. `binding/<ID>` in the records tree | New records and commands. It is the final place in the [format](../spec/indexed-catalog-format-v1.md), but grants still need A or B. |
| D. Static configuration | No position, audit record or acknowledgment for a withdrawal, and replicas can disagree. Grants still need A or B. |

All options need the binding check, generations, the HEAD publisher and operator
setup.

**Recommendation: B.** It is the smallest path that boots and serves. A changes
three security checks to reach a better location, and the pilot gains little from
that because its ledger is deleted at the end.

- **Home ID.** The metastore ID is also the home ID, with the reserved prefix
  `metastore-home-`. The ledger is at `tenant={tenant}/workspace={home}/` and the
  indexed root at `tenant={tenant}/metastore={home}/`.
- **Refusal.** Every HTTP, gRPC, table-protocol and Flow entry point refuses a
  request Workspace with this prefix before storage access. Workspace provisioning
  refuses it, and a binding may not name it. Older binaries do not know the rule,
  so the pilot has its own bucket, which no other server can reach.
- **Scope.** All ledger events have the one scope tenant, home, home. After the
  binding check, the server evaluates the verified caller in this scope and keeps
  the requesting Workspace beside it.
- **Provenance.** The audit row of a catalog write gets a field for the requesting
  Workspace, because its format has none. An offline ledger change records its
  operator, operation ID and event in a durable audit record.
- A binding names one Workspace, object type `METASTORE` and the home ID.
  Storage-governance readers skip exactly that target.

**Consequences.** The reserved prefix outlives the pilot in every request parser.
Lasting use still needs option A or C.

### 2. Which identity the pilot uses

| Option | For | Against |
|---|---|---|
| A. Principals in the home ledger (recommended) | Works with decision 1B and today's enforcing rule. | Not the authority that ADR-044 and ADR-049 name. |
| B. Wait for the tenant identity authority | Final design, with a tenant-wide disable. | No production writer, server reader or freshness check exists. |

**Recommendation: A**, for synthetic principals only.

**Exception to ADR-049 section 8.** There, principals and the first administrator
come from the tenant authority, and grants and decisions record its revision. In
the pilot they come from the home ledger, and the identity position is the
permission position. **Binding, principal and grant are always read from the one
prefix that the pinned HEAD selects.** Two prefixes are never combined, and there
is no separate identity read. Everything else in section 8 applies.

**Consequences.** A disable reaches this metastore only. Groups and real users are
excluded. Pilot principals are not migrated.

### 3. What identifies a generation

| Option | For | Against |
|---|---|---|
| A. Record ID with the sequence and event ID of its activating event (recommended) | Derived from immutable events. Writers cannot forget it. | Replay and any checkpoint must carry it. |
| B. Explicit counter | Easy to read. | New field that every writer must raise correctly. |

**Recommendation: A**, for grants, bindings and principals. An event starts a new
generation when the record was absent, disabled or deleted, or when it changes:

- for a grant: principal, object, privilege or grant option;
- for a binding: Workspace or target;
- for a principal: kind, issuer or claim.

Other updates keep it. Generations are compared for equality only.

A **contribution** records the generations of the source grant, which lets the
reporting side use the source, and of the source binding. A **result** records
everything that decision 5 compares. Losing and regaining access has this effect:

| What was withdrawn and restored | Results in flight or cached | Contributions |
|---|---|---|
| Source grant or source binding | Invalid | **Invalid. The source must publish again** |
| Reporting binding, viewer grant or assignment | Invalid | Kept |
| Principal, by disable and re-enable | Invalid | Kept |

A contribution stands for the source's consent, which only its grant and binding
express. Disabling a principal says who may act or see, not that the source
withdrew its data. To withdraw contributions, revoke the source grant or binding.

**Consequences.** After a regrant without new data the account is missing and a
complete total is unavailable. Catalog get does not return generations, so
Turntable needs an interface that is still to be decided.

### 4. Who owns viewer-to-account assignments

| Option | For | Against |
|---|---|---|
| A. Turntable supplies them, and they only narrow (recommended for the pilot) | No new authority in Arco. A wrong assignment cannot exceed an Arco grant. | Arco can neither audit nor revoke an assignment. |
| B. Indexed relationships in Arco | One authority and one revocation point. | Needs a new record, writer, index and lifecycle. |

**Recommendation: A.** This departs from the handoff, which prefers indexed
relationships in Arco.

- The eligible set is what Arco allows, intersected with the assignment.
- Arco decides for the viewer's own principal. With only a shared reporting
  principal, the assignment would be the sole viewer check.
- Each assignment has a version that changes also when it is restored. A missing,
  stale or unreadable assignment gives no accounts.

**Consequences.** Each viewer needs direct grants in Arco. Turntable owns the
audit and withdrawal time of assignments. Decide again before real users.

### 5. Read order and final check

**Recommendation: the order of ADR-049 section 8**, with the exception in
decision 2.

1. Verify the credentials and compare the tenant exactly.
2. Pin HEAD and load exactly the permission prefix that it selects.
3. Check the binding, the principal and the grant in that prefix. Keep their
   generations with the attempt.
4. Read from the pinned HEAD. A write publishes only on the exact HEAD it was
   admitted on. If HEAD or its prefix advances first, pin and authorize again.
5. After the data is resolved or the outcome of the write is known, and directly
   before the answer, pin current HEAD again. Check current permission, visibility
   and the guard of the object to disclose.
6. **Compare the evidence, not only the verdict.** The generations of the grant,
   the source and reporting bindings and the principal must equal those kept with
   the result. This covers every grant that the decision used. If access came from
   ownership, the guard must be unchanged. For a reporting result it covers every
   contained source and the current assignment version. Cached results get the same
   check.
7. On any difference, discard the result and compute it again from step 2, or
   withhold it. If evidence cannot be read, release nothing.

A catalog request has one binding, that of its own Workspace. A replayed receipt
is authorized again and is not a cached result.

**A final refusal can follow a committed write.** The write stays. If the check
refuses, the caller gets the usual refusal. If it cannot finish, the outcome is
reported as unknown. The same key can recover the receipt after authorization.

The alternative is the handoff's order of identity, policy, identity. It is sound
when identity revisions only rise, because a disable and re-enable changes the
revision. ADR-049 is preferred because it covers that case with one identity read
when an earlier observation is still current, orders every check after a HEAD pin,
and gives all catalog operations one rule. With a single prefix the pilot has no
second authority to order.

**Consequences.** A binding, principal or grant change is acknowledged only after
HEAD covers it. A check that starts later must see it. A response that has already
started may finish.

### 6. Isolation invariants

Each line needs a test before the mode that it concerns is switched on.

**Catalog-only shared mode**

- The tenant matches exactly in token, configuration, allocation, ledger and view.
  A second tenant with identical names sees nothing.
- A missing, disabled or deleted binding denies. Two active bindings of one
  Workspace also deny. There is no implicit binding.
- A token that names the home ID is refused on every entry point.
- For an unbound Workspace, get answers like an absent catalog and create like any
  forbidden create, in status, code and body. Timing is not covered.
- Unreadable evidence gives every caller the same retryable error.
- **A binding is necessary and never sufficient.** Only grants separate two bound
  Workspaces, so source principals get no grant on another source's catalog.
- Only the pilot operator may create catalogs, because a creator learns that a
  hidden name is taken.
- A cached view belongs to one tenant, home ID and prefix. The binding is checked
  for every request.
- A read is paused after it resolves its data. Its grant, binding or principal is
  withdrawn and restored. The old result is not released.
- A prefix advance before publication forces a new authorization. A revoke after
  publication withholds the answer and keeps the write.
- One-to-one deployments give the same answers as before and need no binding.

**Reporting pilot**

- The paused-read case also runs for the source binding, the reporting binding and
  the assignment. Every case runs again with a cached result.
- With Acme 3, Bravo 2 and an unassigned Contoso 80, the total is **5**. After Acme
  is withdrawn it is **2**. After a regrant without new data, complete mode is
  **incomplete** without a total. After Acme publishes 1 it is **3**. Contoso never
  affects an answer or an error.
- Losing binding, principal, grant, generation or assignment evidence before
  delivery releases nothing, also from a cache.

One ledger cannot show that a Workspace is also bound to another metastore. The
pilot operator must prevent this.

### 7. Limits, exit and implementation

**Limits.** Arco offers catalog create and get only, on one new metastore, behind
the existing build feature. There are two separate settings, both off by default:

- **Arco catalog-only shared mode** needs rows 1 to 7. It proves sharing of the
  catalog and says nothing about reporting.
- **Reporting pilot enabled** needs that mode and rows 8 to 10.

No production cutover and no real data are permitted.

**Non-goals.** Tables, credentials, sharing with recipients, groups, access across
tenants or regions, more than one metastore for a Workspace, conversion of a
one-to-one deployment, strict delivery, and any performance claim.

**One-to-one deployments** keep their Workspace ledger and the permission path in
`crates/arco-uc/src/permissions.rs:394`, without a binding. The default server does
not change. A one-to-one indexed server uses the prefix in HEAD once row 2 exists,
as ADR-049 requires.

**Exit.** The pilot ends by deleting its metastore, home ledger and contributions.
Nothing is migrated. A later decision for lasting use chooses the final ledger
root, moves bindings to the records tree and identity to the tenant authority. Two
places are never authoritative at once.

**Implementation.** One PR for each row. None starts before this ADR is accepted.

| Row | Content | Depends on |
|---|---|---|
| 1. Home ID | Reserved prefix and its refusal everywhere. Storage-governance readers skip the metastore binding. | - |
| 2. HEAD publisher | Verifies and selects a settled prefix, acknowledges changes and recovers interrupted ones. | #864, #867 |
| 3. Operator setup | Commands for the indexed allocation, format markers of both roots, ledger activation, bootstrap and the first verified prefix. Separate storage credentials for provisioner, operator and server. | 1, 2 |
| 4. Evidence | Binding evaluation and generations. | 1 |
| 5. Offline changes | Commands for bindings, principals with issuer and claim, and grants. Row 2 acknowledges and recovers each change. | 2, 3, 4 |
| 6. Admission and final check | Caller mapping to the home scope, all steps of decision 5 and the audit field. | 2, 4 |
| 7. Catalog-only shared mode | Setting, routes and its tests. | 3, 5, 6 |
| 8. Generation interface | How Turntable reads current generations. Needs its own decision. | 4, 6 |
| 9. Turntable integration | Contributions, assignments and the check at delivery, in the Turntable repository. | 7, 8 |
| 10. Reporting pilot | Setting and its tests with three sources and one reporting Workspace. | 9 |

ADR-049 needs row 2 anyway. If its owner delivers it, this split only depends on
it. The server credential can read the registry and the home ledger and can write
only the indexed root.

## Consequences

- Arco can test isolation between Workspaces before the final ledger root and
  tenant identity exist.
- Operator setup and the HEAD publisher are most of the cost and come first.
- All bound Workspaces compete for one HEAD and one ledger. A failure of either
  affects all four.
- Accepting this ADR does not accept ADR-049 and does not qualify any deployment.
