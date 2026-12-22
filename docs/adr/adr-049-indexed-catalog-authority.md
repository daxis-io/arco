# ADR-049: Indexed Catalog Authority And Final Format

## Status

Proposed

This ADR fixes the format and authority rules for the indexed catalog state.
It is a target. It does not claim that the final format, the HTTP operations
or the default have been implemented or qualified.

When accepted, it supersedes these parts of earlier decisions:

- [ADR-043](adr-043-s3-state-token-authority.md): `control/v1` as the catalog
  authority, its hard-cut procedure and its catalog object format. The
  principle of immutable objects selected by one conditional head update stays.
- [ADR-018](adr-018-tier1-write-path.md): the ledger, compactor and Parquet
  snapshot path for catalog metadata.

[ADR-044](adr-044-tenant-level-identity-authority.md) stays in force.
[ADR-045](adr-045-catalog-authorization-enforcement.md) and
[ADR-048](adr-048-independent-catalog-storage-identity.md) remain proposed;
this ADR relies only on the rules it restates below.

## Context

Arco has three catalog write paths: the legacy ledger and compactor,
`control/v1`, and the indexed state in `arco-indexed-state`. Only the indexed
state keeps the cost of one operation independent of catalog size.

Arco has no users, so nothing has to be migrated. The indexed state can take
its final format once, and the other two catalog paths can be deleted.

The current indexed format is not final. It uses experimental object names,
accepts two HEAD encodings, stores only small values, and has no boundary for
expired history. Each write also checks for old layouts that a new root can
never contain.

## Decision

The indexed state becomes the only catalog authority. There is no migration,
no reader for earlier formats and no dual write.

### 1. One HEAD per metastore allocation

- One HEAD object is the authority for one authenticated tenant and metastore
  allocation. An atomic change never spans two HEADs.
- For now each workspace has its own metastore, through an explicit binding.
  More workspaces can bind to one metastore later without a format change.
- HEAD, read tokens and request handles carry the allocation and its
  incarnation. A mismatch is refused.
- The external ready record and the local claim stay. The present checks
  around each write also stay until a replacement fence is proved by test. A
  single check before a write is not such a proof.

### 2. Revisions and commands

- A revision is one atomic published state. HEAD's conditional write is the
  only publication point.
- Version 1 writes one command per revision, but its records must be able to
  hold several commands in one revision.
- Every command has its own caller-bound receipt, frozen result and audit
  identity, also when it shares a revision.
- In a group, preconditions are checked in order against the staged state, not
  only against the base revision. A command that fails is left out and does
  not fail the others.
- After a lost conditional write, every command is authorized and checked
  again on the new base.
- Commands in a group may share the final revision's token only if the API
  promises nothing more than the group's final state. An API that promises the
  state directly after one command must publish a selected root for it.

### 3. Values

- Small values are stored inline. Larger metadata and results are stored in an
  immutable object with an authenticated reference in the row.
- The reference records scope, type, length, digest and the unique physical
  object name.
- The object is uploaded and verified before HEAD selects the reference. It is
  read from the same pinned revision and under current authorization.
- The implementation must set and test a maximum payload size and a maximum
  number of object reads per operation.
- A deleted key is stored as a cell without a value. Emptiness checks before a
  drop must cover the whole child range, including deleted cells.

### 4. Names, versions and encodings

- Every stored object, page, pack, checkpoint, receipt, token and cursor has a
  final name and an explicit version. Names containing `experiments` or
  `probe` are removed.
- An unknown version is refused. It is never guessed or ignored.
- HEAD has one encoding, the framed form, with a 256 KiB limit. The JSON form
  is removed.
- Keys keep the present order-preserving hexadecimal form. Object names in the
  catalog are limited to 255 bytes.
- Objects are not compressed in version 1.

### 5. History and expiry

- HEAD records the oldest readable revision. This boundary only moves forward.
- Revisions stay readable for 30 days by default. A token carries a defined
  expiry and fails cleanly after it.
- History is kept longer while a live receipt, an undelivered audit record or
  a durable pin still needs it.
- Packing and checkpointing are both required, because HEAD has a fixed number
  of recent roots and packs. They run before a limit is reached and resume
  after a restart.
- Trimming is a HEAD conditional write. Objects can be reclaimed only
  afterwards.

### 6. Physical names and reclamation

- Every object that can ever be reclaimed has a name unique to its attempt.
- An object is never reclaimed while a retained root, receipt, capture or
  still-publishable attempt can reach it.
- Reclamation stays disabled until attempts have either a durable reservation
  or an equivalent fence.

### 7. Restore

- A root is restored by publishing earlier content as a new revision through
  the normal HEAD conditional write. Writers holding the old HEAD then fail.
- A restore keeps current permissions. It also keeps the receipts and audit
  evidence of commands that were already acknowledged.
- Replacing the backing storage needs more: close admission, settle or fence
  calls in progress, validate the successor, then reopen. It is not supported
  in version 1.

### 8. Authorization and audit

- A new root starts with an enforced permission ledger and a named first
  administrator. Setup writes the authorization marker.
- Current permission and visibility are checked before existence, a stored
  result or a receipt status is disclosed. A retry is admitted again before it
  is replayed.
- The allow decision is stored with the change it allowed. Privileged
  operations need an acknowledged audit record before they take effect.
- Audit records have one encoding. Delivery and trimming use the exact
  identity of the record.

### 9. Table data

Delta and Iceberg keep their own commit protocols. An indexed commit does not
make their file writes atomic.

- Each table has one publication authority. That format's own conditional
  commit decides when data becomes visible.
- Each data commit is bound to the immutable table ID, placement, lifecycle
  epoch, expected format version and caller.
- Create, register, drop, relocation and restore are fenced against data
  publication and recovery. Checking metadata again does not grant the right
  to publish.
- A read that promises an exact catalog and data cut selects the exact format
  version in that cut and retains what it depends on.

### 10. Old-layout checks

The requests that look for old layouts are removed from the write path once no
process can start an old-layout writer. Before a root is published as ready,
its setup proves that the storage supports the conditional writes it needs.

## Consequences

- Existing development and test roots cannot be opened. They are recreated.
- The legacy catalog path and the catalog parts of `control/v1` can be deleted
  after shared code has moved. Lineage, executions, search, tenant identity,
  storage path records and saved revisions need an owner first.
- Published catalog Parquet files are no longer an output.
- Every write in a metastore competes for one HEAD. With one command per
  revision, throughput is limited by the time of one conditional write.
  Grouping can be added later without a format change.
- Until reclamation is enabled, storage only grows.
- Amazon S3 is the first qualified provider. Others need their own evidence
  for conditional writes and bounded reads.

## Alternatives considered

- **Finish `control/v1` first.** The indexed state needs only its command,
  receipt and audit code, which can be moved.
- **Keep a second path as a fallback.** It would double the correctness work
  and protect no existing data.
- **Split HEAD by schema or object type.** Rename, drop and permission changes
  would then need transactions across several heads.
- **Require grouped commits now.** They improve throughput but are not needed
  for correct results.
