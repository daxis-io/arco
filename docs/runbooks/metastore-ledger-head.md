# Runbook: Metastore Ledger Head Settlement

The native metastore ledger holds a workspace's governance state: principals,
grants, catalog objects, storage credentials, external locations, managed
roots and workspace bindings. The Unity Catalog governance routes and the
native managed-root routes append to it, and every Unity Catalog and native
Delta authorization, every storage-governance projection publication and every
credential vending decision reads its head.

A legacy append has four conditional writes:

1. reserve the sequence: create `ledger/metastore-sequences/{sequence:020}.event_id`;
2. raise the pending watermark: compare-and-swap `ledger/metastore-latest/pending.json`;
3. write the event: create `ledger/metastore/{event_id}.json`;
4. advance the latest watermark: compare-and-swap `ledger/metastore-latest/watermark.json`.

A storage error, a lost response or a dropped request can stop an append
between any two steps. The ledger settles such an append instead of leaving
the head unsettled. Settlement never deletes a reservation and never rewinds
the pending watermark once the pending watermark may cover a slot.

## What ships in ADR-045 P3a

P3a ships the ledger protocol APIs and the offline repair command below. A
fresh deployment stays on legacy settlement. Repair on an inactive scope
returns `ledger_protocol_not_active`. This repair command does not activate
or retire the protocol and cannot cross the pre-marker orphan boundary.
Keep that scope closed and preserve the ledger and audit evidence.

The subsequent **P3d cutover** command owns activation and pre-marker
retirement (ADR-045 §14.3). **P3b bootstrap** owns the audited, forward-only
orphan recovery transition (§5.5). Do not create, retire or replace the
activation record by hand.

## Offline repair in an already active scope

An activated scope records exact event bytes under `ledger/metastore-intents/`
before reserving a sequence. Each governance write inspects the next slot,
even when no pending watermark exists. It adopts a valid intent immediately.
A reservation without a matching intent or event stops governance writes with
`ledger_reservation_unresolved`. Run the offline command with operator storage
credentials and the deployment's `ARCO_STORAGE_BUCKET`:

```sh
arco-api metastore-ledger-repair TENANT WORKSPACE OPERATOR
arco-api metastore-ledger-repair TENANT WORKSPACE OPERATOR --metastore METASTORE_ID
```

The first form targets the workspace root. The second targets the named
metastore root and uses the workspace for execution context. The operator
label is self-declared and recorded in the audit trail. The scoped storage
credentials authorize the operation. The command needs read access to the
activation record, format marker, watermarks, reservations, intents and
events, list on reservations, create on intents, reservations and events,
conditional write on watermarks, and read/create on the scope's decision-audit
attempts and outcomes. It acknowledges the class A attempt before any repair
write. An unconfirmed outcome write is reported on stderr. If the outcome did
not land, the audit result remains unknown and the ledger decision stays
durable.

The JSON report contains the head before and after repair, actions, and an
outcome. Exit zero means the head was resolved. For `blocked`, inspect the
reported sequence and reason. For `orphaned`, keep the scope closed until
the [offline recovery-only transition](../guide/src/reference/catalog-authorization-operations.md)
in ADR-045 §5.5 passes its exit check.
Republish the projection after advancing the watermark as described below.

Before the format marker, a filler reasserts an existing production record
and its name indexes without changing either. After the marker, the filler
uses the dedicated no-op with a scope-bound format permit. Repair claims the
same create-only intent key that an owned append uses. The winner fixes the
exact bytes settlement can publish at the reserved event key.

## Ordering for the future P3d cutover

Before activation, stop admission and verify that every process that can
write the scope has drained, including outstanding storage requests, offline
repair, and API readers that settle on `latest_watermark` (native Delta
authorization, Unity Catalog permissions, and storage-governance projection
checks). Include P3a processes already serving in legacy mode and legacy
append failure paths. Prevent all writers that need reservation-delete
permission from restarting. Withdraw that permission only after verifying
the drain and preventing restart. Keep admission closed through activation.
The activation record cannot fence an old binary or an issued PUT.

Activation requires quiescence. An unresolved head can survive it, including
the orphan described by §5.5. The normal format-marker step later requires a
resolved head (§14.3). An activated deployment must keep runtime identities
off the activation key.

The admin API can opt into a version 2 record at first activation when the
legacy head is clean and settled. The default remains version 1. Same-drain retries
return the stored record, so retrying version 1 through the opt-in path does not
upgrade it or add a boundary. Before enabling version 2, upgrade every
activation-aware reader, including bootstrap recovery receipt readers. The
pinned version 1 reader rejects the `legacyBoundary` field. Keep any legacy
rollback binary subject to the release qualification in ADR-045 §14.3.

For a pre-marker rollback, close the scope again, drain owned writers,
settling readers and repair, and reconcile outstanding intents, reservations
and pending writes before retirement. Intent keys are per sequence and
survive deployment generations. A new activation cannot discard an old
intent at the next slot. After retirement, restore scoped reservation-delete
access **only to the old writer role** if its release uses delete-on-error,
before restarting it. On re-upgrade, verify another full drain and prevent
restart before withdrawing the legacy delete grant. Then activate the new
deployment with a fresh attestation. Reactivation uses version 1 and never
takes another legacy cut. Exact settlement then requires intents throughout
the prefix and may be unavailable if the first activation admitted legacy
history. D12 still requires the owner's decision on release 0. The format marker
remains the forward-only boundary unless the owner selects a qualifying rollback
floor.

## Legacy settlement

The time-based fencing rules below apply in scopes that have never activated
slot ownership or have retired their activation.

## Symptoms

While a slot above the latest watermark is unsettled:

- Unity Catalog routes that authorize return 403 with reason
  `permissions_unavailable`, and the API logs
  `compiled permission view unavailable; denying closed` with
  `reason=invariant_violation` and the request's tenant and workspace.
- Native Delta stage and commit return 403 with their missing-privilege
  reason, such as `delta_modify_required`, because the permission source fails
  closed.
- Storage-governance publication fails with 503, and credential vending,
  managed Delta allocation and governed table-location checks deny closed.
- Governance writes at the reserved sequence return 409
  `metastore replay sequence N is already reserved`.

After a slot settles, vending, managed Delta allocation and governed
table-location checks can keep returning 503
`storage_governance_projection_stale` (`credential_scope_unavailable` on the
vending routes) until the projection is republished. See
[Republish after settlement](#republish-after-settlement).

## Signals

| Metric | Labels | Meaning |
|---|---|---|
| `arco_metastore_ledger_rejections_total` | `operation`, `reason` | a ledger head refusal |
| `arco_metastore_ledger_repairs_total` | `action`, `trigger` | a settlement step |
| `arco_authz_permission_view_unavailable_total` | `surface`, `reason` | a Unity Catalog request denied because its compiled permission view could not be resolved |

`operation` is `latest_watermark` (a read of the head) or `append`.

- Read reasons: `in_flight`, `age_unknown`, `slot_mismatch`,
  `settle_span_exceeded`, `storage_error`, `settle_race`, `integrity_error`.
- Append reasons: `sequence_reserved`, `event_conflict`, `append_aborted`,
  `watermark_pending`, `storage_error`.

`action` is `rolled_forward`, `aborted` or `reservation_restored`; `trigger` is
`reader`, `writer` or `operator`.

`in_flight` and `rolled_forward` are normal at a low rate. They appear
whenever a read overlaps the short window between an append's pending
watermark write and its latest watermark write. Investigate them when they are
sustained for one workspace. `settle_race` means a concurrent writer or
settler changed the head while a read settled it, and the next read settles
again. The other read reasons do not clear without a change to the ledger or
to storage.

Logs carry `tenant`, `workspace`, `authority`, `sequence`, `reason` and
`idle_seconds`:

- `metastore ledger head is blocked` (warn): settlement stopped at a slot for
  a reason other than an in-flight append.
- `metastore ledger head is waiting for an in-flight append` (debug).
- `metastore ledger settled an abandoned append` (warn): an abort was written
  or a reservation was restored.
- `metastore append failed before its event landed; its slot is aborted`
  (warn): a writer fenced its own slot after a storage error.

## Automatic settlement

The event key decides each slot. A late write of the original event and the
no-op `append_aborted` event that settlement writes are both create-if-absent
on the same key, so exactly one of them lands.

| State left behind | What happens |
|---|---|
| The event landed but the latest watermark did not advance | The next read rolls the event into the latest watermark immediately. |
| A writer's own storage call failed after it reserved its sequence | The writer decides its slot at once: it commits if its byte-identical event landed, and otherwise writes the no-op abort, which consumes the sequence. The request fails, and its retry takes the next sequence. A failed read of the writer's own event key is retried once first, so an event key that already holds another slot's event is rejected before the pending watermark moves. |
| The pending watermark names a slot whose event never landed | Reads deny closed until the slot has been idle for 60 s (`PENDING_APPEND_ABANDON_AFTER`), measured from the later of its reservation and the pending watermark. The next read after that writes the abort and advances the latest watermark. |
| A reserved slot below the one the pending watermark names, with no event | Reads deny closed until the slot's reservation has been idle for 300 s (`RESERVED_APPEND_ABANDON_AFTER`), because its writer may not have raised the pending watermark yet. Only writers that choose sequences ahead of the head leave such a slot: the Unity Catalog and native managed-root routes always append at the next sequence. |
| A reservation above the pending watermark, with no event | Only writers at that sequence are rejected. After 300 s (`RESERVED_APPEND_ABANDON_AFTER`) the next writer that collides with it writes the abort. That writer still gets 409 once, and its retry succeeds. |
| An older binary deleted the reservation that the pending watermark names | Settlement restores the reservation, then settles the slot as above: it rolls a landed event forward, and measures an absent event's idle time from the pending watermark. |

Idle time is measured from the object store's modification time of the
reservation and the pending watermark, against the API host's clock. Keep host
clocks synchronized: clock skew shortens or lengthens these bounds. A backend
that reports no modification time never settles an absent event automatically
(`age_unknown`).

A writer that resumes after its slot was fenced fails with
`metastore append was aborted before its event landed` (409 through the Unity
Catalog routes). It was never acknowledged, and its event never takes effect.

A read settles at most 1024 slots above the latest watermark per call
(`settle_span_exceeded` beyond that). A ledger without
`ledger/metastore-latest/watermark.json` is walked from its first slot without
that limit. The Unity Catalog and native managed-root routes always append at
the next sequence, so only writers that choose sequences far ahead of the head
can reach the limit.

## Republish after settlement

The storage-governance projection must match the latest watermark exactly.
When settlement rolls an event forward or writes an abort, the latest watermark
moves past the published projection, so vending, managed Delta allocation and
governed table-location checks keep denying with
`storage_governance_projection_stale` until the projection is republished.

- The next successful governance write republishes the projection before it
  validates its own change.
- Otherwise, once authorization works again, a principal with `MANAGE` on the
  workspace's `METASTORE` securable republishes it:
  - with the Unity Catalog facade enabled, by calling
    `POST {mount}/storage-governance/projection/republish`, where `{mount}` is
    `ARCO_UNITY_CATALOG_MOUNT_PREFIX` (default `/api/2.1/unity-catalog`);
  - on a managed Delta deployment without the facade, by replaying
    `PUT /api/v1/workspaces/{workspace}/storage-governance/managed-roots/{root_id}`
    for the workspace's active managed root. The route republishes the
    projection before it validates the request, and an identical replay
    returns 200 without appending to the ledger.

## Blocked states that need escalation

| Reason | Meaning | Action |
|---|---|---|
| `slot_mismatch` | The reserving append's event key holds an event for another slot, or bytes that do not parse, usually because an event ID was reused | Escalate with the logged tenant, workspace and sequence. Settlement never overwrites the object. |
| `age_unknown` | Storage reports no modification time for the slot | Escalate. Check the storage adapter's metadata. |
| `settle_span_exceeded` | More than 1024 slots lie above the latest watermark | Escalate. An append by a writer that chose that sequence settles the span. |
| `storage_error` | Storage failed during settlement | Check storage health and the API's access to the prefixes below. Settlement retries on the next read. |
| `settle_race` | A concurrent writer or settler changed a slot or a watermark marker while a read settled the head | None while it is occasional: the next read settles again. Escalate only if it is sustained for one workspace. |
| `integrity_error` | A ledger marker does not parse, or the latest watermark conflicts with the settled ledger | Escalate. Do not edit the markers. |
| `in_flight`, sustained past the bound | The bound has not elapsed by the API host's clock | Check host clock synchronization. |

`MetastoreLedger::inspect_head` reports reserved slots above the latest
watermark and how settlement treats them. `MetastoreLedger::repair_head`
performs ordinary settlement. Shorter abandonment bounds can fence a legacy
append sooner. With slot ownership active, ordinary settlement can adopt an
intent and only audited offline repair can create a filler.

## Do not edit ledger objects by hand

Never delete or rewrite objects under `ledger/metastore/`,
`ledger/metastore-sequences/` or `ledger/metastore-latest/`. Deleting a
reservation or rewinding a watermark lets a delayed write land at a reused
sequence, below the latest watermark or beside another event at the same
sequence. Neither reads nor appends can detect that afterwards.

## Storage access

A read of the ledger head can write while settling. Legacy reads can create
abort events and active reads can publish exact intent bytes in
`ledger/metastore/`. Both can restore reservations in
`ledger/metastore-sequences/` and advance watermarks in
`ledger/metastore-latest/` by compare-and-swap. Wherever Unity Catalog or managed Delta is enabled, the
API needs create on `ledger/metastore/` and `ledger/metastore-sequences/`,
create on `ledger/metastore-intents/`, and create and overwrite by version
match on the watermark and pending keys in `ledger/metastore-latest/`
(`docs/guide/src/reference/storage-access-contract.md`). Without overwrite on
`ledger/metastore-latest/`, neither appends nor settlement can advance the
watermarks. Exclude `ledger/metastore-latest/protocol-activation.json` from runtime write grants, including broader `ledger/` grants. The offline P3d cutover role owns creation and replacement.

Wherever Unity Catalog or managed Delta is enabled, keep the existing API
`delete` grant on `ledger/metastore-sequences/` for compatibility while legacy
writers that need it can still run or restart. P3a retains this grant. Owned
writers never delete reservations. Withdrawal belongs to P3d, only after
verifying the drain and preventing all writers that require the grant from
restarting. See [Ordering for the future P3d cutover](#ordering-for-the-future-p3d-cutover).

Publishing the storage-governance projection, including the republish after
settlement, creates objects under `snapshots/metastore/` and
`manifests/metastore_projection/` and advances
`manifests/metastore_projection.pointer.json` by version match. The API needs
those grants wherever Unity Catalog or managed Delta is enabled, because the
native managed-root routes publish the projection too.

Native Delta authorization reads the ledger head on every deployment. Grant
the API read on `ledger/metastore-intents/` even with both features off. A
deployment that turns off both Unity Catalog and managed Delta while a
workspace's head is still unsettled keeps denying native Delta writes for that
workspace until the API can settle the head, so keep the ledger grants until
heads have settled.

## Rollout and rollback

Legacy settlement can write `append_aborted` even without the format marker.
A binary older than support for that event fails closed on replay. Roll
forward for affected workspaces. During a rolling deployment, older replicas
deny for those workspaces until they are replaced. The delete-on-error path of older replicas can leave a pending
watermark without its reservation; newer replicas restore the reservation and
settle the slot.
