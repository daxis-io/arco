# Indexed table identity and commit fence

Plan item 3.0 applies [ADR-049 sections 7-9](../adr/adr-049-indexed-catalog-authority.md#7-restore).
See [Iceberg](indexed-iceberg-commit-fence.md) and [root restore](indexed-table-restore.md)
for the deferred operations.

## Identity and authority

Within the authenticated metastore allocation and incarnation, HEAD selects
a name-to-ID record and a versioned row keyed by the immutable Arco table UUID.
Names use catalog and schema IDs. Recreating a name allocates a new UUID and
storage prefix.

| Row field | Binding |
| --- | --- |
| `table_id`, `format` | Immutable Arco UUID and Delta or Iceberg. |
| `placement` | Canonical provider, account, bucket or container and table prefix, approved root and storage binding IDs, and the exact owner keys. Delta binds its coordinator and numbered log prefix. Iceberg binds its pointer. |
| `lifecycle_epoch`, `state` | Epoch advanced by lifecycle operations and preserved monotonically across restore. States are `creating`, `active`, `closing` and `dropped`. Transitions carry their operation ID. |
| `recorded_cut` | Exact format version at activation or the last explicit catalog cut. Delta stores the log number and object identity. Iceberg stores metadata object identity and optional snapshot ID. |

Delta publishes by conditional create of the numbered log JSON. Iceberg
publishes by CAS of its pointer. HEAD selects the binding and policy. Ordinary
data commits check the expected base at the format owner and leave HEAD off
their write path. The recorded cut can lag data publication.

A format owner stores monotone permission and tenant identity floors alongside
the lifecycle epoch. Every attempt freezes its binding, decision revisions and
owner predicate. A decision below either floor, an old lifecycle epoch or a
stale restore generation requires fresh admission. Each admission and
disclosure uses current policy. Recovery of an already reserved commit uses
the frozen reservation.

Use create-only PUT (`If-None-Match: *`) for immutable objects and exact
provider CAS (`If-Match`) for mutable state. Read state and token coherently,
change the token on every rewrite, and disable automatic conditional-write
retries. After a lost reply, inspect exact objects and retained outcomes. A
missing receipt alone leaves a live attempt unresolved. A keyed retry first
authorizes, then matches the original table, caller and request fingerprint.
Apply the key window and retention rules in ADR-049 section 7. For name-based
routes, a durable key binding must resolve the original ID even after name
reuse. The milestone commit route takes the immutable table ID.

Arco keeps publication rights and the access needed to settle until the
operation is acknowledged. Clients may stage data but must lack rights to
write publication objects or overwrite/delete selected files. Direct
publication credentials can bypass the fence. Their expiry and revocation
follow the provider.

## Revoke

| Step | Storage and recovery |
| --- | --- |
| Select policy | After privileged audit is acknowledged, CAS HEAD once to select the permission prefix with the revoke and a durable keyed intent. The intent contains the target permission position, affected scope, and a pin to the pre-change membership revision. Before the CAS the old policy applies. After it, reads and new admissions use the new policy, even if the reply was lost. A retry finds the intent. SELECT-only revoke ends here. A tenant disable denies new requests at the tenant authority immediately and uses its identity revision as the fence target. |
| Fence owners | The catalog runner walks the pinned affected IDs in bounded pages, conservatively including a scope's writable tables when a revoke is inherited. For each owner, apply a floor at least as high as the intent target. Delta raises the floor in one coordinator CAS that captures its outstanding reservation, if any. New reservations on that owner wait during settlement. Iceberg consumes its pointer predicate. Persist progress per intent in bounded records. Restart from pinned membership and verify each owner's durable evidence. |
| Acknowledge | After verifying every required owner fence and settlement, persist the keyed completion and acknowledge. A lost reply replays that completion under current authorization. A stuck owner remains pending for its intents. Later permission changes can advance HEAD, and the runner keeps working on other owners and intents. Published later prefixes preserve the revoke in ledger order. |

The revoke CAS changes the permission position and bounded intent/receipt
records. It rewrites zero table rows, within the 16-cell command limit in
[draft PR #861](https://github.com/daxis-io/arco/pull/861). Scope enumeration
uses the pinned revision and retains old placements until settled. A table
activated after that revision requires admission under current policy. An
intent racing activation, drop or relocation must be able to resolve the
original owner or retained proof of its closure. Work is one successful
owner CAS per affected table in the uncontended case, plus owner reads,
settlement and batched progress. Bound and qualify fan-out before the default.

A pre-revoke decision can win the reservation CAS until the owner fence
wins. That reservation is captured and settled before acknowledgment.
A delayed CAS holding the old token loses after the fence. A stale process
that reloads owner state still fails the new floor. The row stays active,
and anyone still allowed gets a fresh decision against the fenced owner.
Only drop and restore put live rows into `closing`. A HEAD publisher may
cross a revoke in ledger order only if its durable intent is already selected
or is selected in that same CAS. It need not wait for owner settlement.

## Managed Delta

At `863c6fec`, native stage checks table and MODIFY and binds separate
catalog and analytical storage for a verified managed placement. The
coordinator reserves, creates the log, writes a receipt and finalizes.
Recovery can create a missing log after expiry. The existing staged read
checks the object version, and the state decoder lacks the proposed
version/unknown-field checks. The indexed design requires validated actions
and a digest for every reservation.
`crates/arco-api/src/routes/delta.rs:255-288,922-956`,
`crates/arco-catalog/src/managed_delta.rs:195-253,393-415`,
`crates/arco-delta/src/coordinator.rs:530-538,622-658,849-862,1021-1037,1235-1243`.
Draft [#787](https://github.com/daxis-io/arco/pull/787) supplies the named
allocation shape. Draft [#838](https://github.com/daxis-io/arco/pull/838)
tightens Delta ownership at admission.

| Step | Storage and recovery |
| --- | --- |
| Create | Authorize CREATE, verify approved storage, and CAS HEAD to reserve the name internally with a caller-bound intent, UUID, prefix and epoch. Create-only PUT a valid version 0 log and versioned coordinator initialized open at the reserved epoch and version 0. Use an explicit coordinator encoding version. Refuse unknown versions and fields, including in nested reservation records. Keep older writers off these objects. Verify both objects and reauthorize before the HEAD CAS that makes the table active and records the result. Before activation no writer can obtain admission. Before bootstrap PUTs land the catalog runner retries the frozen bytes. After either lands it verifies identity and completes the other. A lost activation reply replays the selected receipt. No extra open CAS. |
| Stage and reserve | Authorize MODIFY under current policy. PUT staged actions create-only and read them at their immutable object identity. Validate the Delta actions and referenced data before reserving. GET the coordinator and check the key's receipt before testing the expected base or reserving. CAS its one in-flight slot for base + 1, binding UUID, placement, epochs and decision, caller, key, request fingerprint, staged identity and payload SHA-256. A failed CAS restarts from state and receipt lookup. Before reservation only staging exists. After reservation the owner recovers that exact slot. Retain staging from validation through settlement. Leave cleanup off until it can prove it cannot race reservation. |
| Publish and replay | Verify the reserved digest and create-only PUT those bytes at the reserved slot. GET the slot on conflict or ambiguity and verify its identity. Create-only PUT the frozen receipt before the finalization CAS. A crash after log publication leaves the log as evidence. The format owner verifies the slot and finishes the receipt and finalization. A retry reauthorizes and matches the key, caller and fingerprint. Receipt lookup precedes a stale-base response. An old binding can recover its outcome only, and changed intent conflicts. |
| Settle during a fence | The closer's epoch/floor CAS captures the at-most-one reservation. Verify staged bytes against its SHA-256, create-only PUT exactly those bytes, verify the winner, write the outcome, then finalize. A recoverer that paused before closure writes identical bytes to the same slot. A crash or lost reply resumes from the captured reservation, occupied slot or receipt. A different winner proves refusal while the slot stays occupied. Record the refusal and hold for repair. Missing or corrupt staging also holds the owner and acknowledgment, even if a paused writer may have the bytes. Automated settlement never writes a seal. An audited operator repair may use a seal later, with its bytes frozen first and the outcome decided by the verified winner. |
| Drop and recreate | CAS HEAD with a keyed `closing` intent guarded by the observed ID, format and placement. Close the coordinator by CAS with a fresh lifecycle epoch and settle the captured reservation. CAS HEAD to tombstone that ID and remove its name. The runner resumes these phases by ID after a crash or lost reply. Recreate uses a fresh key, UUID and prefix. Keep old slots and owner state while old requests or retained reads can reach them. |
| Read exact version | Resolve the catalog revision, table ID and exact log version together. GET and verify the required logs/checkpoints and data objects, retaining them through the read and any pin. Reauthorize immediately before responding. Retry reads the same cut after reauthorization. A missing dependency fails the read. To issue a durable cut, establish a hold before collection, then CAS HEAD against the same pinned revision to select the exact cut and hold. A crash before selection leaves an expirable hold. After selection, replay the cut and retain its dependencies. |

### Normal-path write cost

Successful native staged route at `863c6fec`, with caller-bound replay
enabled. Counts exclude authorization and other reads, audit, conflict
recovery and physical data uploads.

| Stage request | Today | Milestone |
| --- | ---: | ---: |
| Stage actions PUT | 1 | 1 |
| One-time lazy root bind CAS on an unbound owner | 0 or 1 | 0 |

The indexed create provisions the coordinator up front. Current staging
calls the coordinator's root binding before the payload PUT.
`crates/arco-delta/src/coordinator.rs:548-558,754-779`.

| Keyed commit request | Today | Milestone |
| --- | ---: | ---: |
| Replay-index reservation PUT | 1 | 0 |
| Coordinator reservation CAS, including the indexed caller binding | 1 | 1 |
| Numbered log PUT | 1 | 1 |
| Receipt PUT | 1 | 1 |
| Finalization CAS | 1 | 1 |
| Replay-index completion CAS | 1 | 0 |
| **Total** | **6** | **4** |

`crates/arco-api/src/routes/delta.rs:406-417,570-599,644-664`,
`crates/arco-catalog/src/delta_replay_index.rs:475-495,553-594`,
`crates/arco-delta/src/coordinator.rs:622-645`.
Forward settlement preserves the ordinary Delta log. It can serve Spark Delta
and delta-rs path readers for supported table features. Writers publish
through Arco. An alternative is to stage and CAS an epoch-bearing Delta
catalog-managed ratification, then PUT the numbered log at materialization.
That moves selection to the CAS and can replace reservation/finalization, but
requires a catalog-managed client integration. Iceberg already checks its
pointer epoch at selection.
[Delta protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#catalog-managed-tables).

Keep the reservation and retained receipts reachable by immutable table ID.
For the milestone, placement is fixed and reclamation is off. Establish
placement-independent replay before enabling relocation.

## First milestone

Create a named managed Delta table with version 0, append version 1 and read
exactly version 1. Revoke SELECT and verify the next read is refused. Revoke
MODIFY and verify a fresh request and an old decision paused before
reservation are refused after the fence. Settle a reservation captured by
the fence before acknowledging. Resume any stale process and verify it
selects no new version after acknowledgment.

| Item | Required slice |
| --- | --- |
| 1.1a | One revision can change the permission position and table rows together. Row values are versioned and unknown versions are refused. |
| 2.4a | Hidden name reservation, creating and active rows, UUID, placement, lifecycle epoch and keyed create intent. |
| 2.7a | Permission selection and durable revoke intent in one CAS, separate SELECT and MODIFY behavior, and per-owner settlement and acknowledgment. |
| 2.7b | One approved managed root, immutable placement binding, approved credential and external location for governed reads, and server access through settlement without client publication rights. |
| 3.1a | Open versioned coordinator at bootstrap, valid version 0, validated stage/reserve/publish with a durable caller binding, exact replay and settle-forward fencing. |

3.3a supplies the governed exact descriptor and read. Defer drop/recreate,
relocation, Delta preview, other writers, public retained-cut tokens,
Iceberg and restore. Keep alternative publication routes and reclamation
disabled for these tables. Restore remains a default gate.

Fault tests cover both sides of the hidden reservation, bootstrap PUTs and
activation CAS, then duplicate create and name reuse. Pause before and after
reservation, publication, receipt and finalization, including lost replies
at each write. Exercise a stale CAS, a stale decision against a freshly
loaded owner, a reservation winning before the closer, competing identical
PUTs, different winner bytes and missing/corrupt staging. Interrupt the
revoke after HEAD selection and each batched owner advance. Use a scope
larger than 16 cells and verify unrelated grants and revokes complete while
one owner is held. Exercise SELECT revocation during an exact read and
before replay disclosure. Qualify coherent reads and conditional writes
on the target provider before enabling it.

## Proposed ADR wording

- **Section 8.** A data-write revoke is acknowledged only after HEAD covers
  it and every affected format fence is verified. Settling a commit reserved
  before its fence closed completes that commit. It is not a newly selected
  change.
- **Section 7.** A root restore keeps each table's latest settled data.
  Rolling data back is a separate format operation.
- **Section 9.** A Delta fence settles its one reserved version before
  acknowledgment.
