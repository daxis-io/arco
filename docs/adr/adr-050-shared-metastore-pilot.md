# ADR-050: Shared Metastore Pilot

## Status

Proposed

This ADR asks the owner to decide how several Workspaces may share one
metastore in a synthetic pilot that is off by default. Nothing in it is
implemented, and no decision below is taken until the owner accepts it.

Code citations are against `main` at `936df4f6`.

### Relationship to other ADRs

- [ADR-049](adr-049-indexed-catalog-authority.md) section 1 gives each Workspace
  its own metastore for now and allows more Workspaces to bind to one metastore
  later. This ADR proposes a pilot exception to "for now". It changes no format
  rule. ADR-049 is itself proposed. If its section 8 changes, decision 5 must be
  checked again.
- [ADR-044](adr-044-tenant-level-identity-authority.md) assigns grants and
  Workspace bindings to the metastore root and principals to the tenant. The
  pilot follows the first and temporarily departs from the second.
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
  (`crates/arco-catalog/src/storage_allocation.rs:299`).
- The ledger can be rooted at a metastore. Offline bootstrap accepts
  `--metastore` (`crates/arco-api/src/bootstrap.rs:168`), and a test appends
  events from two Workspaces to one such ledger
  (`crates/arco-catalog/tests/metastore_replay_publication.rs:425`). The server
  does not read that root, and enforcing replay would refuse those mixed events.
- `WorkspaceBinding` is in the protocol and in ledger replay. No production code
  writes the event. A separate `control/v1` binding writer
  (`crates/arco-catalog/src/state_store/workspace_binding_metadata.rs:17`) has no
  production caller.
- `StorageGovernanceState` rejects a binding whose target is not an external
  location or a managed root
  (`crates/arco-catalog/src/storage_governance/mod.rs:545`). One metastore
  binding would make every operation that builds this state from that ledger fail.

### What is missing

- A grant has no generation, and a grant ID can become active again
  (`crates/arco-catalog/src/metastore/events.rs:100`).
- The tenant identity store can commit only in test builds
  (`crates/arco-catalog/src/state_store/principal_authority.rs:353`), and the
  server does not read it. Grants are not expanded through groups.
- Bootstrap binds only administrators to an issuer and claim
  (`crates/arco-catalog/src/metastore/ledger/bootstrap.rs:742`). The enforcing
  rule refuses a principal without that binding, so no ordinary viewer can be
  admitted today.
- Only bootstrap can write grants at a metastore root. The one route that writes
  grants covers table `SELECT` at the Workspace root
  (`crates/arco-uc/src/routes/permissions.rs:167`).
- HEAD has a field for the permission position, but nothing sets it. The server
  takes the latest ledger position instead.
- No record in Arco says which accounts a viewer is assigned to.

## Decision

The owner is asked to decide points 1 to 5 and to confirm points 6 and 7.

### 1. Where bindings are authoritative

| Option | For | Against |
|---|---|---|
| A. Ledger events at the metastore root (recommended) | Binding, principal and grant come from one ordered prefix. The root is typed, so it can never be a real Workspace. Matches ADR-044. | Enforcing replay and the permission source must learn this root. |
| B. Ledger events at a Workspace root with a reserved ID | Enforcing replay works unchanged. | The ID must stay reserved forever, and a token that names it looks like a real Workspace. The ledger has to move later. |
| C. `binding/<ID>` in the records tree | This is the place that the [format](../spec/indexed-catalog-format-v1.md) names. | Needs new records and commands on top of PR #867 before the pilot can start. |
| D. Static configuration | Least code. | Replicas can disagree. A withdrawal has no position, no audit record and no acknowledgment. |

**Recommendation: A.** The home ledger is
`tenant={tenant}/metastore={metastore}/ledger/`. The starting proposal was B.
The code already supports a typed metastore root, so the reserved name and its
risks are not needed. B is the fallback if A proves larger than expected.

- A binding names one Workspace, object type `METASTORE` and the exact metastore
  ID. Only an offline operator command writes it.
- The event's Workspace is provenance. For a metastore root, enforcing replay
  compares tenant and metastore exactly. Workspace roots keep today's check.
- Storage-governance readers skip a binding of the ledger's own metastore and
  still reject every other unknown target.

**Consequences.** One permission position covers bindings and grants. The storage
rules of deployed components give no access to a metastore root (ADR-048), so
this works only where the pilot supplies that access.

### 2. Which identity the pilot uses

| Option | For | Against |
|---|---|---|
| A. Principals in the home ledger (recommended) | Uses the enforcing rule as it is. Identity and policy share one prefix. | Compatibility data, not the authority that ADR-044 names. |
| B. Wait for the tenant identity authority | Final design, with a tenant-wide disable. | Its writer, server reader and freshness rules do not exist yet. |

**Recommendation: A**, for synthetic principals only. An offline operator command
must add ordinary principals with their issuer and claim, because bootstrap does
that only for administrators. Every grant names a principal directly.

**Consequences.** A disable reaches this metastore only. No group can be used.
Real users stay excluded until option B exists, and pilot principals are not
migrated.

### 3. What identifies a grant generation

| Option | For | Against |
|---|---|---|
| A. Grant ID with the sequence and event ID of its activating event (recommended) | Derived from immutable events. Writers cannot forget it. No record change. | Replay and any checkpoint must carry it. |
| B. Explicit counter in the grant | Easy to read. | New field, and every writer must read and raise it correctly. |

**Recommendation: A.**

- An event activates a grant when the grant was absent, disabled or deleted, or
  when its principal, object, privilege or grant option changes. An update of
  other metadata keeps the generation. Migration code already separates these
  cases in a similar way (`crates/arco-catalog/src/authz/migration.rs:945`).
- Generations are compared for equality only.
- A contribution records the generation it was published under. It is eligible
  only while that exact generation is active. **A new grant never revives an
  older contribution.** The source publishes again.
- Bindings follow the same rule, so unbinding and binding a source again does not
  revive its contributions either.

**Consequences.** After a regrant without new data, the account is missing and a
complete total is unavailable. This ADR defines the value. How Turntable reads it
needs an interface decision, because catalog get does not return it.

### 4. Who owns viewer-to-account assignments

| Option | For | Against |
|---|---|---|
| A. Turntable supplies them, and they only narrow (recommended for the pilot) | No new authority in Arco. A wrong assignment cannot exceed an Arco grant. | Arco can neither audit nor revoke an assignment. |
| B. Indexed relationships in Arco | One authority and one revocation point. | Needs a new record, writer, index and lifecycle. |

**Recommendation: A.** This departs from the handoff, which prefers to consult
indexed relationships in Arco.

- The eligible set is what Arco allows, intersected with the assignment.
- Arco decides for the viewer's own principal. If it decided only for a shared
  reporting service, the assignment would be the sole viewer check and would no
  longer narrow anything.
- A missing, stale or unreadable assignment gives no accounts. Turntable reads it
  again before delivery, also for a cached result.

**Consequences.** Each viewer needs direct grants in Arco. Turntable owns the
audit and the withdrawal time of assignments. Option B should be decided again
before real users.

### 5. Read order and final check

The handoff reads identity, then policy, then identity again. ADR-049 section 8
pins HEAD first and reads tenant identity after it. **Recommendation: follow
ADR-049.**

1. Verify the credentials and compare the tenant exactly.
2. Pin HEAD. Load exactly the permission prefix that it selects.
3. From that prefix, check the Workspace binding, then the principal, then the
   grant. In the pilot this is also the identity read.
4. Resolve the data from the pinned HEAD, or publish the write on it.
5. Directly before the answer, and after the outcome of a write is known, pin
   current HEAD again. Repeat steps 2 and 3 for this caller.
6. If the repeated check denies access, withhold the result with the usual
   refusal. If it cannot be completed, a read fails and a write reports an
   unknown outcome.

An early permission check may still turn a caller away before HEAD is read. It
never admits one. When tenant identity arrives, it is read after each pin by the
sequence rule of ADR-049. The alternative, the handoff's order, does not show
that HEAD was still current at the identity read, so a revoke followed by a
re-enable could pass.

**Consequences.** A grant or binding change is acknowledged only after HEAD covers
it. A final check that starts later must see it. A response that has already
started may finish. Today a create makes no check after publication and HEAD
selects no prefix. **The pilot cannot be switched on before both exist.**

### 6. Isolation invariants

Each line needs a test before the pilot is switched on.

- The tenant matches exactly in token, configuration, allocation, ledger events
  and permission view. A second tenant with identical Workspace, metastore,
  principal and catalog names sees nothing.
- A missing, disabled or deleted binding denies. Two active bindings of one
  Workspace to the metastore also deny, even if they agree.
- Unreadable binding evidence never admits. It gives every caller the same
  retryable error as other unreadable permission storage.
- For an unbound Workspace, get answers exactly like an absent catalog and create
  like any forbidden create. This covers status, code and body, not timing.
- **A binding is necessary and never sufficient.** It does not separate two bound
  Workspaces from each other. Only grants do, so source principals get no grant
  on another source's catalog.
- Only the pilot operator may create catalogs. Names are unique in the metastore,
  so a caller with that privilege learns that a hidden name is taken.
- Permission caches are keyed by tenant and metastore. The binding is checked for
  the caller's Workspace on every request.
- In shared mode there is no implicit binding, also not for a Workspace whose ID
  equals the metastore ID.
- One-to-one deployments keep their Workspace-root ledger, need no binding and
  give the same answers as before.

One ledger cannot show that a Workspace is also bound to another metastore. The
pilot operator must prevent this.

### 7. Limits, exit and implementation

**Limits.** The pilot offers catalog create and get only, on one new metastore,
behind the existing build feature and a separate setting that is off by default.
It permits no production cutover and no real data.

**Non-goals.** Tables, credentials, sharing with recipients, groups, access across
tenants or regions, more than one metastore for a Workspace, conversion of a
one-to-one deployment, strict delivery, and any performance claim.

**Exit.** The pilot ends by deleting its metastore. Nothing is migrated. For
lasting use, a later decision moves bindings to the records tree and identity to
the tenant authority. Grants stay in a ledger selected by HEAD. Bindings switch in
one step, and the two places are never both authoritative. Contributions are then
published again, because their generations do not carry over.

**Implementation.** One PR for each row. None starts before this ADR is accepted.

| PR | Content | Depends on |
|---|---|---|
| 1 | Enforcing replay at a metastore root. Storage-governance readers skip its metastore bindings. | - |
| 2 | Binding evaluation and derived generations. | 1 |
| 3 | Offline commands for bindings, ordinary principals and grants. | 1, 2 |
| 4 | Permission source, cache and view for a metastore, with the binding check. | 2, #867 |
| 5 | Permission position in HEAD, acknowledgment, and the final check. | #864, #867 |
| 6 | Shared setting, routes and all tests of section 6, with three sources and one reporting Workspace. | 3, 4, 5 |

PR #867 contains #864 and changes the permission source, `enforce.rs` and the
indexed routes. PR 5 is work that ADR-049 needs anyway. If its owner delivers it,
this split only depends on it. Assignments and contributions belong to Turntable
and need the generation interface from decision 3.

## Consequences

- Arco can test isolation between Workspaces in one metastore before the final
  format and tenant identity are complete.
- The pilot adds a second supported ledger location. One-to-one deployments and
  the pilot must both be tested until one of them ends.
- All bound Workspaces compete for one HEAD and one permission ledger. A failure
  of either affects all four.
- Accepting this ADR does not accept ADR-049 and does not qualify any deployment.
