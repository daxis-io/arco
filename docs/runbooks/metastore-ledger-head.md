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

Do not run this repair while `arco-api bootstrap-metastore` is running on the
same scope. See
[offline metastore bootstrap](../guide/src/reference/catalog-authorization-operations.md).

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
and pending writes before retirement. The retirement API requires a free next
slot. A pending watermark may be absent or behind the settled head. At the
same sequence it must name the same event as the latest watermark. A pending
watermark ahead of the head, or unreadable or inconsistent evidence, blocks
retirement.

When the first activation captured a settled legacy boundary, the latest
watermark must reach that slot. At the boundary slot it must also name the
captured legacy event. A missing or older watermark blocks retirement even
when the ledger listings are empty.

When the latest watermark is absent, the retirement API probes the slot-1
intent and reservation by exact key and checks listings for ledger intents,
reservations, and events. Evidence of history blocks retirement without a
durable latest watermark. A gap at slot 1 combined with an incomplete listing
can hide later ledger objects. The operator must verify from provisioning
history that the scope is fresh and has never held ledger data before using
the no-watermark retirement path. This is an operational check. The API only
checks the ledger objects and listings. If freshness cannot be verified, keep
the scope closed and require a durable latest watermark before retirement.

For an active scope, [offline ledger repair](#offline-repair-in-an-already-active-scope)
can persist the latest watermark even if both watermarks are absent. Before
running repair, use an independent inventory to verify a gap-free settled
history from slot 1 through the known final sequence. Confirm each slot has a
matching reservation and landed event, the last slot names the known final
event, and the reservations are discoverable by repair. The settlement walk
uses listed reservations and can skip gaps. After repair, read the persisted
latest watermark and verify its sequence and event ID against the known final
slot before attempting retirement.

Keep other writers, settling readers, and repair processes drained while
running the offline repair, and maintain that drain through retirement. The
retirement check is read-only. The activation write is conditional on the
activation key alone, so it cannot atomically fence writes to the ledger keys.
Intent keys are per sequence and survive deployment generations. A new activation cannot discard an old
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
  `reason=invariant_violation` and the request's tenant and workspace. An
  activation-record refusal from [Early-path refusals](#early-path-refusals)
  logs that line with `reason=storage` or `reason=invariant_violation` instead.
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
  `settle_span_exceeded`, `reservation_unresolved`, `storage_error`,
  `settle_race`, `integrity_error`.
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
- `metastore ledger head could not be settled` (warn): a read's settlement
  failed with `storage_error`, `settle_race` or `integrity_error`. It carries
  the internal error instead of `reason`, `sequence` and `idle_seconds`.

A refusal from reading the activation record, before settlement starts, writes
neither of the two warn lines above. Its permission denial log still follows.
See [Early-path refusals](#early-path-refusals).

### Early-path refusals

`latest_watermark` reads the protocol-activation record before it settles the
head, but only when a pending watermark lies ahead of the latest watermark
(`crates/arco-catalog/src/metastore/ledger.rs`, `latest_watermark` and
`settle_for_reader`). If that read fails, the read records one refusal and
returns. It writes neither `metastore ledger head is blocked` nor
`metastore ledger head could not be settled`. The request's permission denial
log still follows: `compiled permission view unavailable; denying closed` on
facade routes, or a native denial log. The triage below uses those logs.

| Cause | Counter `reason` | Unity Catalog denial `reason` | Native `internal_error` starts with |
|---|---|---|---|
| The record cannot be read from storage (`crates/arco-catalog/src/metastore/ledger/protocol.rs`, `read_activation`) | `storage_error` | `storage` | `storage error:` |
| The record is invalid: its size is outside 1 to 16 KiB, it is not JSON, its version is unsupported, its identity or attestation is inconsistent, or it names another scope | `integrity_error` | `invariant_violation` | `invariant violation: ledger_protocol_activation_invalid:` |

The record lives at `ledger/metastore-latest/protocol-activation.json` in the
workspace scope. Do not create, retire or replace it by hand.

Triage:

1. The counter identifies the class, not the workspace. Check
   `arco_metastore_ledger_rejections_total{operation="latest_watermark",reason="storage_error"}`
   or `reason="integrity_error"`. The first feeds the stalled warning and the
   second the page.
2. On a Unity Catalog route, the warn-level log
   `compiled permission view unavailable; denying closed` names the tenant,
   workspace and `request_id`. Match its `reason` to the table. Its
   `reason=invariant_violation` also covers a blocked or in-flight head, so
   confirm with `internal_error`: the activation-record prefix means this path.
   This is the only log of the refusal that names the workspace.
3. On a native route (for example Delta stage and commit, or the
   storage-governance routes), the warn-level log `Delta write permissions
   unavailable` or `storage governance permissions unavailable` carries
   `request_id` and `internal_error`, but not the workspace. If your HTTP access
   log or audit trail retains the request with that `request_id`, its path names
   the workspace on these routes. If neither record is retained, escalate with
   the `request_id` and the counter reason. Do not infer the workspace from scrape
   configuration: the counter has no workspace label.
4. For `storage_error`, check storage health and the API's read access to
   `ledger/metastore-latest/protocol-activation.json`. For
   `integrity_error`, escalate and leave the record as it is.

### Alerts

`monitoring/alerts.yaml` (group `arco.metastore`) alerts on these signals.
The metrics carry no tenant or workspace label, and each rule sums across
workspaces and API replicas. The warn-level logs above and the denial log in
[Symptoms](#symptoms) name the tenant and workspace, except for an
[early-path refusal](#early-path-refusals), which writes neither ledger warning; an
in-flight append is logged only at debug level.

- `ArcoMetastoreLedgerHeadBlocked` (critical): a read refused with
  `slot_mismatch`, `age_unknown`, `settle_span_exceeded`,
  `reservation_unresolved` or `integrity_error` in the last 90 minutes. One refusal pages, because these reasons do not
  clear on their own. Head reads are request-driven, so a wedged workspace
  that is read rarely refuses rarely: the page stays firing while refusals
  recur less than about 90 minutes apart, such as an hourly job, and resolves
  about 90 minutes after the last one. The API creates every
  `latest_watermark` series at zero when it starts, so a replica's first
  refusal pages. A refusal that no scrape records, before Prometheus first
  scrapes a replica or after it last scrapes one (shutdown, crash or
  scale-in), is missed; the page then fires on the next refusal that a scrape
  records. Scrape each API replica as its own target, with a unique `instance`
  label: if one series alternates between replicas, `increase()` reads its
  drops as counter resets and its rises as increases, so once any replica has
  refused, the page fires with no new refusal and does not resolve. Follow
  [Blocked states that need escalation](#blocked-states-that-need-escalation).
- `ArcoMetastoreLedgerHeadSettlementStalled` (warning): reads refused with
  `in_flight`, `settle_race` or `storage_error` for 15 minutes, three times
  the longer abandonment bound, at most the 5-minute window less one scrape
  interval apart (about 4 minutes at a 1-minute scrape). A longer gap restarts
  the hold, so sparser refusals never warn. Follow the reason's row in the same
  table. Appends that keep overlapping reads, in any workspace, can also hold
  `in_flight` without a stuck slot.
- `ArcoAuthzPermissionViewUnavailable` (warning): Unity Catalog requests denied
  because their compiled permission view could not be resolved, for 15 minutes
  with the same continuity. Every blocked or in-flight head also shows here as
  `invariant_violation`, so this alert alone does not say where the view
  failed. Find the workspace in the denial log, then search the API logs for
  `metastore ledger head is blocked` or `metastore ledger head could not be
  settled` in that workspace. If neither appears, first check the counter for
  `storage_error` or `integrity_error` and follow
  [Early-path refusals](#early-path-refusals): that refusal writes neither
  ledger warning, but its facade denial log names the workspace. If that
  does not explain it, the view failed outside head settlement, which records
  no ledger refusal: reading a watermark marker (`storage`), parsing one
  (`serialization`), a latest watermark that names a missing event
  (`invariant_violation`), or replaying or compiling the ledger (`other` for a
  compile refusal). Check storage for `storage`, and escalate the rest without
  editing ledger objects.

Coverage gaps:

- Uncounted: a watermark marker that cannot be read or parsed, and a latest
  watermark that names a missing event. These record no ledger refusal, so no
  ledger alert sees them. On a Unity Catalog (facade) route,
  `ArcoAuthzPermissionViewUnavailable` sees them, at warning severity and only
  while the denials continue, about 4 minutes apart, for 15 minutes. A rarely
  read workspace with such a failure raises no alert, even when the failure
  never clears, such as a watermark marker that does not parse. On a native
  route, these rules raise no alert for them at all: the native denial logs
  (`Delta write permissions unavailable`, `storage governance permissions
  unavailable`) carry only `request_id`, not the tenant or workspace.
- Counted: a failure reading the activation record, described in
  [Early-path refusals](#early-path-refusals). It records `storage_error`, which
  can drive the stalled warning, or `integrity_error`, which drives the critical
  page, on both facade and native routes. The facade's denial log names the
  workspace; on a native route, use the `request_id` route in that section.

#### Confirming recovery

`ArcoMetastoreLedgerHeadBlocked` keeps firing for about 90 minutes after the
last refusal, also once the head is repaired, and no endpoint reports a
head's state. To confirm a repair, wait 10 minutes after it, so that the query
below no longer covers refusals from before the repair. Then send a request
in the workspace that checks authorization, which reads the head. Many Unity
Catalog reads, such as getting a table, check no authorization and never read
the head.

- With the facade, send `GET {mount}/permissions/metastore/{workspace}`, where
  `{mount}` is `ARCO_UNITY_CATALOG_MOUNT_PREFIX` (default
  `/api/2.1/unity-catalog`), as a principal with `MANAGE` on the workspace's
  `METASTORE` securable, the principal that
  [Republish after settlement](#republish-after-settlement) needs. It is not
  read-only: its head read is an ordinary reader settlement, which can roll a
  landed event forward or write the abort of a slot. Each such step is counted
  in `arco_metastore_ledger_repairs_total` with `trigger="reader"`. The
  permissions GET does not republish the projection; the native replay below
  does.
- Without the facade, every native request that checks authorization writes.
  Where managed Delta is enabled, replay the identical managed-root `PUT` from
  [Republish after settlement](#republish-after-settlement), which the repair
  needs anyway. Otherwise stage a Delta payload without committing it, which
  leaves an uncommitted staged payload.

One scrape interval later, check that:

- the request succeeded. A denial confirms nothing, whatever it logged: an
  in-flight append (logged only at debug level and counted as `in_flight`), a
  head read that failed before settlement (see the coverage gaps above) and a
  failure after the head read, such as a permission view that does not
  compile, all deny. Retry, and diagnose a denial from its log, matched to the
  request by `request_id`: the facade's
  `compiled permission view unavailable; denying closed` carries `reason`, and
  the native `Delta write permissions unavailable` and
  `storage governance permissions unavailable` carry `internal_error`. A denial
  that writes none of these logs comes from a missing grant;
- the API has logged no `metastore ledger head is blocked` or
  `metastore ledger head could not be settled` for the workspace since the
  repair, and, on Unity Catalog routes, no `compiled permission view
  unavailable; denying closed` for it either, because an early-path refusal
  writes only that line of the three; and
- this query returns no result:

  ```promql
  sum by (reason) (
    increase(arco_metastore_ledger_rejections_total{operation="latest_watermark",reason=~"slot_mismatch|age_unknown|settle_span_exceeded|reservation_unresolved|integrity_error"}[10m])
  ) > 0
  ```

The query covers every workspace, because the metric has no workspace label,
but only the last 10 minutes, and it misses a refusal that no scrape recorded.
The logs name the workspace and record every refusal.

A successful permissions GET shows that the head read and the permission view
compile for that workspace. The GET does not republish the projection. If vending, managed
Delta allocation or governed table-location checks still return
`storage_governance_projection_stale`, follow
[Republish after settlement](#republish-after-settlement).

These checks confirm the repaired workspace, not the page. The page carries
only `reason`, so it also stands for every other workspace refused with that
reason, including one read less often than every 10 minutes, which the query
cannot see. Do not silence it: a silence hides those workspaces, and any new
wedge with the same reason, until it ends. Acknowledge the page and let it
resolve, about 90 minutes after the repaired workspace's last refusal. Before
closing the incident, search the API logs in every workspace, from 90 minutes
before the page first fired until now, for `metastore ledger head is blocked`
and `metastore ledger head could not be settled`. On Unity Catalog routes, also
search for `compiled permission view unavailable; denying closed`: an early-path
refusal writes no ledger warning, so this is the only log that names its
workspace. For each workspace they name, including the repaired one if it appears after the repair, follow the
reason's row in
[Blocked states that need escalation](#blocked-states-that-need-escalation).
The first log carries `reason`. The second carries `internal_error` instead:
`storage error: ...` is `storage_error` and `CAS failed: ...` is
`settle_race`, neither of which feeds the page, and anything else is
`integrity_error`. A page that still fires more than 90 minutes plus one rule
evaluation interval after the repair means that a workspace is still refusing:
another one, or the repaired one again. The pager can show the resolution up
to Alertmanager's `group_interval` later. If no log names a workspace, the
refusal was probably an early-path refusal on a native route, whose denial log
carries only `request_id`: follow [Early-path refusals](#early-path-refusals).
Scrape configuration does not identify a workspace. Vending and managed Delta
checks can still deny as stale until the projection is republished; see
[Republish after settlement](#republish-after-settlement).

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

## Recovering witnessed legacy table drops

Run this offline with the target deployment's authority-binding settings and
operator storage credentials.

```sh
ARCO_STORAGE_BUCKET=<bucket> arco-api metastore-ledger-repair TENANT WORKSPACE OPERATOR --reconcile-table-securables 32
```

This mode requires the legacy workspace alias, an active owned-slot protocol,
and the scope's format marker. It delivers a sticky UUID tombstone for each
selected table drop, including when the explicit registration has yet to
arrive, then publishes the storage-governance projection. A late explicit
create cannot activate a retired UUID. A generic TABLE record for the same
UUID stops this command at that witness even when the record is disabled or
deleted. Resume only after an approved migration clears the collision. That
migration remains a separate deliverable.

The operator credential needs reads for selected manifests, snapshot history
and event objects, access for owned-slot delivery and projection publication,
and read, create and replace-by-version on
`admin/table-securable-retirement/v3/cursor.json` in this workspace. Version 3
replays from genesis because draft v1 and v2 cursors could have passed a drop
without a tombstone. The older cursor objects remain available as evidence.
Their presence also blocks a v3 bootstrap that would otherwise report an empty
catalog when selected history is unavailable.
Explicit reconciliation retains its original Parquet registration and
sticky-drop contract. Maintenance reports witnessed registration candidates.

Each invocation examines up to 32 witnesses from one selected snapshot.
`examined` counts witnesses whose cursor advancement succeeded in that run.
`retired` counts drops with completed publication, including a retry of an
already durable tombstone. The remaining counters describe the selected
registration or update envelope, grouped by its resulting format; they
measure discovery rather than eligibility transitions. Rerun while `more`
is true. It reports remaining witnesses in the scanned snapshot or a changed
selected snapshot observed by the final read. A pointer-only publication for
the same snapshot leaves `more` false. A later catalog publication requires
another invocation.

Tier-1 DDL v1 carries table registrations, updates, renames and drops. V2
creates catalogs. V3 updates catalogs and deletes only empty catalogs. V4
renames catalogs and schemas while preserving their IDs. A forced schema or
catalog deletion selects one v1 drop per table before deleting the parents.
The cursor resumes within the commit's canonical EventId-sorted witness list.
Both schema and catalog drop producers allocate increasing EventIds, and the
compactor admits each revision's events above its predecessor's watermark.
Source-derived compaction fixtures cover v1 table records that omit
`table_type`, `properties_json`, and `owner_principal_id`. Deployed history
still needs verification. Replay requires complete, readable retained
witnesses.

The cursor stops at an unknown version, event kind, or non-null field,
including fields inside nested objects and array items. A missing event or
incomplete witness history also blocks advancement. Restore the original
authoritative history or resolve the unsupported encoding before retrying.
After a ledger, publication, or cursor write error, rerun the same command.
An already retired UUID still goes through publication before the cursor
advances.

## Blocked states that need escalation

| Reason | Meaning | Action |
|---|---|---|
| `slot_mismatch` | The reserving append's event key holds an event for another slot, or bytes that do not parse, usually because an event ID was reused | Escalate with the logged tenant, workspace and sequence. Settlement never overwrites the object. |
| `age_unknown` | Storage reports no modification time for the slot | Escalate. Check the storage adapter's metadata. |
| `settle_span_exceeded` | More than 1024 slots lie above the latest watermark | Escalate. An append by a writer that chose that sequence settles the span. |
| `reservation_unresolved` | A slot is reserved with neither a matching intent nor an event, in an activated scope | Escalate. Run the offline repair in [Offline repair in an already active scope](#offline-repair-in-an-already-active-scope); no reader or writer clears it. |
| `storage_error` | Storage failed during settlement, or while reading the activation record ([Early-path refusals](#early-path-refusals)) | Check storage health and the API's access to the prefixes below. Settlement retries on the next read. |
| `settle_race` | A concurrent writer or settler changed a slot or a watermark marker while a read settled the head | None while it is occasional: the next read settles again. Escalate only if it is sustained for one workspace. |
| `integrity_error` | A ledger marker does not parse, the latest watermark conflicts with the settled ledger, or the activation record is invalid ([Early-path refusals](#early-path-refusals)) | Escalate. Do not edit the markers or the activation record. |
| `in_flight`, sustained past the bound | The bound has not elapsed by the API host's clock | Check host clock synchronization. |

`MetastoreLedger::inspect_head` reports reserved slots above the latest
watermark and how settlement treats them. `MetastoreLedger::repair_head`
performs ordinary settlement. Shorter abandonment bounds can fence a legacy
append sooner. With slot ownership active, ordinary settlement can adopt an
intent and only audited offline repair can create a filler. After a repair,
follow [Confirming recovery](#confirming-recovery). Do not silence the page:
acknowledge it and let it resolve.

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
