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
  Its stop condition of 25 changes per second does not apply to the new
  default. Production performance claims need their own evidence.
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

- A revision is one atomic published state. In version 1, HEAD's
  conditional write is the only publication point.
- Version 1 writes one command per revision, but its records must be able to
  hold several commands in one revision.
- Every published command has its own audit identity, also when it shares a
  revision. A command with an idempotency key also has its own caller-bound
  receipt with the frozen result. A command without a key gets no receipt.
- In a group, preconditions are checked in order against the staged state, not
  only against the base revision. A command that fails contributes no staged
  change and does not fail the others.
- After a definite conflict, every command is authorized and evaluated again
  on the new base.
- Once published, a commit's logical ID and revision number never change.
  Relocation, packing, checkpoints and mode changes preserve them. Readers
  treat the ID as opaque and never derive it again from a HEAD version.
  Revision numbers are never reused, also not after a restore.
- After an unclear result, nothing runs again until each command has been
  authorized and its original receipt has been looked up in all retained
  committed history of the active publication mode. In version 1 that is the
  history reached from HEAD.
- A missing receipt leaves the outcome unclear while the attempt's original
  HEAD predicate still matches, because a delayed write can still land.
- An independent follower may publish after an inconclusive proof. It does not
  wait until the earlier attempt is settled, and it does not settle it. It pins
  HEAD again and meets every rule here for its own commands.
- After current authorization and a receipt lookup, the same caller, key and
  frozen command may compete again on that exact HEAD predicate, provided the
  command has no independently visible effect outside HEAD. A new request with
  the same key does this with a new object ID. At most one of the two attempts
  can be selected, so the key never names two objects.
- After a conflict, the writer pins HEAD again and looks for this command's
  receipt. If it is there, it is replayed. Otherwise the command is authorized
  and evaluated on the new base, but only when the earlier attempt is fenced
  and retained evidence proves that it did not publish.
- Every successful publication consumes a predicate that the storage provider
  enforces and that can never match again, also after a restore. A write that
  would not change HEAD is not sent.
- Automatic retries of conditional writes inside the storage client are
  disabled, because a retry's conflict could hide an earlier success.
- Failure is reported only when the attempt is proved unpublished. Otherwise
  the caller is told that the outcome is unknown and can retry with its key.
  There is one exception. A retry is authorized before its receipt is looked up,
  and tenant identity has its own HEAD. A caller who was disabled after an
  unknown outcome therefore gets 403 on a retry, although the original attempt
  can still land. That 403 refuses the retry. It does not say that the original
  was not applied. Direct creates, queued creates and a restarted server agree.
- A group has one externally visible state. An API that promises the state
  directly after one command must publish a selected root for it.
- The format tests must store two commands in one revision, replay each after
  a lost reply and after a checkpoint, and show that an excluded command
  leaves no staged change.

### 3. Values and commit size

- Small values are stored inline. Only table columns and responses may be stored
  in an immutable object with an authenticated reference in the row. Any other
  row above the inline limit is refused as permanent before anything is written.
- The reference records scope, type, length, digest and the unique physical
  object name.
- The object is uploaded and verified before HEAD selects the reference. It is
  read from the same pinned revision and under current authorization.
- The implementation must set and test a maximum payload size and a maximum
  number of object reads per operation.
- A delete removes the cell from the new root at once. Retained roots keep the
  earlier value. An emptiness check before a drop is one lower-bound lookup in
  the pinned tree, including the changes staged before it.
- One cell is written by at most one command of a revision. Deleting it counts as
  writing it. A cell's version is its revision, so a second writer would give the first command's receipt a
  version that also names the second command's state. A later command that needs
  the same cell moves to the next revision. A version that a client sends back
  must match both the cell's revision and the restore generation.
- Every command within the declared limits for live catalog size, retained
  state and encoded command size can be published after bounded maintenance.
  HEAD and maintenance keep space in reserve for the largest command and its
  reference. If protected state such as pins, unresolved attempts or
  undelivered audit records prevents progress, new writes are held back, while
  outstanding reads and outcomes are preserved.
- Changed pages are stored in HEAD while they fit. When the encoded commit
  would pass a byte threshold, its changed pages go to one immutable object
  that HEAD references. Version 1 readers support both places. The object is
  durable before HEAD selects it, so this adds one upload in sequence, on those
  commits only.
- The format has an authenticated index from a page's creating revision and
  digest to its location, with bounded reads. Packing, checkpointing, restore and mode changes keep every
  reachable page in a separate object, or move it atomically. Reclamation
  follows the same references.
- The place of a page does not change its digest, the commit's identity or any
  token. The present fallback object, named only by its content, is removed.
- That object follows the rules for large values: a name unique to the attempt,
  create-only upload, and a check of scope, type, length and digest before the
  HEAD conditional write, also when the upload's reply was lost. It is
  protected from reclamation while its attempt is unresolved.
- To make the guarantee provable, the format declares limits for key size, cell
  size, changes per command, live catalog size, retained state, tree depth, HEAD
  metadata, the size of that object and the reads one command may need. Limits
  apply to encoded bytes. A page that would pass its byte limit is split by
  bytes, not only by entry count.
- A request outside the limits is refused before anything is written, with an
  error that says so. It is not reported as temporary. Pressure from unpacked
  history is temporary and is retryable after maintenance.
- The threshold, the split rule and the packing schedule are implementation
  choices. The reference, its placement and its publication rules are format.
- The format tests cover commits stored in HEAD and in a separate object, the
  largest allowed command on an empty tail, exact reads of old revisions after
  their pages have moved, a lost reply at the upload and at the HEAD write, and
  bounded cold reads. Create and rename must also pass at
  100,000 objects with accumulated history and values at their limits.

### 4. Names, versions and encodings

- Every stored object, page, pack, checkpoint, receipt, token and cursor has a
  final name and an explicit version. Names containing `experiments` or
  `probe` are removed.
- An unknown version is refused. It is never guessed or ignored.
- HEAD has one encoding, the framed form. Its 256 KiB limit applies to the
  stored bytes. The JSON form is removed, and so is the check of its size.
- Audit payloads are stored as structured data, never as lists of byte numbers.
  Keeping the key form means shorter branch keys can be added in version 1 only
  if routing and absence checks are proved with them.
- The present limits on frame metadata and decoded pages stay.
- Catalog keys keep the present order-preserving hexadecimal form. Records use
  bounded keys defined for each family. Keys for governed paths keep the byte
  order of the canonical URI and its segment prefixes. Object names in the
  catalog are limited to 255 bytes.
- Objects are not compressed in version 1.

### 5. History and expiry

- HEAD records the oldest readable revision. This boundary only moves forward.
- Revisions stay readable for 30 days by default. The length of the period is
  policy. HEAD stores it, and it can only be raised, because issued tokens rely
  on it.
- A token is issued only for a committed root and carries an authenticated
  expiry. It fails cleanly after that time. Issuing a token for an old revision
  cannot extend the retention deadline without a durable pin. Validating or
  reading a token writes nothing.
- History is kept longer while a live token, receipt, undelivered audit record
  or durable pin still needs it. Validation of retained history starts at the
  boundary, not at the first revision.
- Expired receipts and delivered audit records leave the current tree by an
  ordinary commit, so that they do not add to every later one. A receipt leaves
  only after its retry obligation has ended and no attempt for it is unresolved.
  An audit record leaves only after delivery of its exact identity is confirmed,
  and not before the receipt it names. Both then leave in one commit. An audit
  record that names no receipt leaves alone after its confirmed delivery.
  Retained roots keep what they need.
- Packing starts on bytes as well as on the number of roots and packs.
- Packing and checkpointing are both required, because HEAD has a fixed number
  of recent roots and packs. They run before a limit is reached and resume
  after a restart.
- Trimming is a HEAD conditional write. Objects can be reclaimed only
  after admitted reads and publishable attempts are protected or fenced.

### 6. Physical names and reclamation

- Every object that can ever be reclaimed has a name unique to its attempt.
- An object is never reclaimed while a retained root, receipt, capture or
  still-publishable attempt can reach it. An unresolved attempt stays
  protected even when a later attempt selects identical content.
- Reclamation stays disabled until attempts have either a durable reservation
  or an equivalent fence.

### 7. Restore

- A root is restored by publishing earlier catalog content as a new revision,
  with a higher revision number, through an exact HEAD conditional write.
- Each root has two trees. The catalog tree holds names and catalog metadata,
  and a restore can put an earlier one back. The records tree holds ownership,
  placement, table state, receipts and audit records, and never goes back.
- A restore keeps each table's latest settled data, with the columns that belong
  to it. Rolling data back is a separate operation of the table format.
- After the freeze and before any table is fenced, a restore is rejected if a
  table named in the source revision has been released. A create that was still
  hidden in the source and was cancelled later is treated as absent.
- HEAD carries a restore generation. An admitted attempt keeps the generation
  it started under. It cannot pin a later root and publish.
- A client retry is authorized first. It then resolves any retained outcome or
  durable attempt binding for its idempotency key. A binding from an earlier
  generation can recover its outcome but cannot publish.
- An idempotency key alone carries no generation. With neither a binding nor a
  committed receipt, a request may start a fresh attempt under the current
  generation and preconditions only within the key's window.
- A route that promises exact retries requires a caller-supplied canonical
  UUIDv7 key. After authorization, existing bindings and receipts are resolved
  first. A key without either is admitted only if its timestamp is within the
  documented window and not too far in the future, judged by server clocks with
  a bounded error. Otherwise the answer is outcome unavailable. A caller that
  wants a new change sends a new key.
- Receipts and bindings are kept until no serving clock can still admit their
  key and every attempt for it has settled.
- A change without a key, where a route allows one, has no protection against
  being repeated by a second request. The server never invents a key and
  presents the change as safe to retry.
- Affected table format writers and their recovery are fenced and settled
  before the restore is selected. The HEAD write alone cannot stop them.
- A restore keeps current permissions, ownership protections, unexpired
  receipts and undelivered audit records, with the source revisions they need.
  This includes commits whose reply was lost.
- The result of a command that a restore undid is returned only to an
  authorized caller, as evidence of the original outcome. It is not run again.
- Replacing the backing storage needs more: close admission, settle or fence
  calls in progress, validate the successor, then reopen. It is not supported
  in version 1.

### 8. Authorization and audit

- Principals come from the tenant identity authority in ADR-044. A workspace
  binding records where a request came from. It does not define principals.
- Root setup binds an existing, active tenant principal as first
  administrator at a named identity revision, with an idempotent receipt. It
  also writes the authorization marker.
- Grants and decisions record the identity and metastore permission revisions
  they used.
- HEAD selects a verified, settled prefix of the permission ledger. Requests
  are admitted against exactly that prefix, also when permissions are cached.
  If it cannot be loaded, the request is denied or retried. Ledger entries
  after the prefix grant no access.
- At admission and before an answer, a request pins HEAD and then reads tenant
  identity. If the tenant identity sequence equals one observed before that pin,
  identity did not change in between and the pair is used. Otherwise the request
  verifies after the identity read that HEAD still has the pinned version. If
  not, it repeats the check or denies access. Without this rule a revoke followed
  by a re-enable could pass both reads, although the caller never had access.
- A writer pins HEAD before it loads permissions. A catalog write that is
  still pending when the prefix advances must be authorized again before it
  can publish.
- Each permission change is bound to a durable caller and request identity.
  An interrupted change is recovered by finding that same ledger entry and
  advancing HEAD to a verified prefix that covers it. Concurrent publishers
  read again on conflict and never move the prefix back.
- A grant or revoke is acknowledged only after HEAD is verified to cover it. A
  revoke that removes data-write authority also waits until the fence of every
  affected table format is verified (section 9). Its durable intent is selected
  no later than the HEAD write that crosses the revoke. The new policy applies
  to reads and new admissions at once. The completion is selected in HEAD after
  every affected fence is verified, and before the acknowledgment.
- Once the tenant identity authority selects a disable, every new admission
  and final disclosure check uses it, including retained reads. Stale or
  missing identity evidence is a denial. The disable is reported as in
  progress until every affected publication authority has fenced earlier
  attempts. A new root starts from the current tenant identity revision.
- Current permission and visibility are checked before existence, a stored
  result or a receipt status is disclosed. A read makes its last check after
  resolving the data and directly before its response starts. A response that
  has already started may finish.
- A successful HEAD write proves that its base was still current, for the
  commands of its revision and for refusals checked against that base. It is not
  the last check before their answers. After the outcome of the write is known,
  current HEAD is pinned again and tenant identity is read after that pin, by
  the same rule. The same holds for a plain read and for a group that publishes
  nothing. Requests may share the two reads if both start after the last of them
  arrived. Permissions, the guard and identity are then evaluated for each
  caller. If either read fails, the outcome is reported as unknown.
- A retry is authorized again before it is replayed. An old decision never
  authorizes a retry, a later disclosure or a newly selected change.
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
  epoch, expected format version and caller. Its replay uses the idempotency
  key and request fingerprint, so a later move of the table does not break it.
- Create, register, drop, relocation and restore are fenced against data
  publication and recovery. Checking metadata again does not grant the right
  to publish.
- Before a revoke that removes data-write authority is acknowledged, admission
  of affected commits is closed. Each affected format owner settles or durably
  fences earlier publication attempts, including recovery. New commits need a
  fresh allow decision.
- After that acknowledgement, an old allow decision cannot select a new Delta
  log version or Iceberg pointer through Arco. Recovery may still finish
  bookkeeping for a version that was already selected.
- A Delta fence settles its reserved version, if any, before the
  acknowledgement. Settling a commit that was reserved before the fence closed
  completes that commit. It is not a newly selected change.
- Direct storage credentials issued earlier follow the provider's revocation
  and expiry.
- A read that promises an exact catalog and data cut selects the exact format
  version in that cut and retains what it depends on.

### 10. Old-layout checks

The requests that look for old layouts are removed from the write path once no
process can start an old-layout writer. Before a root is published as ready,
its setup proves that the storage supports the conditional writes it needs.

### 11. Room for a write-ahead log

Version 1 publishes each commit with one HEAD conditional write, after any
immutable uploads that the commit needs. A commit that fits in HEAD
beside the recent revisions and has no large values needs none. Version 1 has no write-ahead log.

A sealed write-ahead log is designed separately and is not part of version 1.
In that design one attached writer owns a
root for a time and commits by creating the next numbered log slot. HEAD changes
only when ownership or a checkpoint changes. A new owner first seals the next
slot, which stops the old one. It needs an owner, takeover, routing and log
cleanup. Version 1 is correct without them and does not wait for them.

Version 1 keeps these openings, and builds nothing else for it:

- HEAD declares a required publication mode. The only value is direct HEAD
  commit. An unknown mode is refused by readers, writers, restore and
  reclamation.
- The logical identity of a commit is independent of where it is stored. It is
  assigned before its receipts are rendered, so a receipt never contains the
  digest of the state that contains it.
- The published ID and revision number are preserved as section 2 requires. A
  later mode continues revision numbers from the complete state it adopts.
- An unexpired token identifies one exact committed root in its allocation and
  incarnation. It is proved by evidence that the active publication mode
  retains. In version 1 that evidence is reached from HEAD. A mode change does
  not invalidate or extend a token. A token grants no access by itself.
- After current authorization, a receipt is resolved against all retained
  committed history of the active mode. In a log mode this includes commits
  made after the HEAD checkpoint. The unclear-result rules in section 2 apply,
  with a fence that the later decision must define.
- Physical positions stay internal and are never exposed by the API.
- Logical revision numbers do not count HEAD writes, and one revision can hold
  several commands (section 2).
- The format tests must keep one token and one receipt whose reply was lost,
  rewrite HEAD as a pretend later version that carries history forward, and
  show that both still resolve to the same commit ID and revision.
- The history boundary is a logical revision. Reclamation refuses to run when
  it meets an object class it does not know.

A later log mode needs a new publication mode and new log object formats. It
must carry forward authenticated retained history, and must resolve existing
tokens and receipts unchanged across the switch and when checkpoints move.
Under that condition, existing pages, packs and checkpoints need no rewrite.
Every server must understand the mode before any root uses it, because an
older server would miss commits in the log. Switching back to direct commits
requires sealing the log and adopting its complete cut.

Moving HEAD does not stop a writer from creating a log slot, so the HEAD rules
in sections 5, 7, 8 and 9 are not sufficient in log mode. Policy and lifecycle
barriers must be ordered in the log, or the log must be sealed and its complete
cut adopted. Delta and Iceberg keep their own publication fences. Slots and
seals are reclaimed only after late creates are impossible and retained readers
and outcomes are protected. The decision that adds the log must define this.

## Consequences

- Existing development and test roots cannot be opened. They are recreated.
- The legacy catalog path and the catalog parts of `control/v1` can be deleted
  after shared code has moved. Lineage, executions, search, tenant identity,
  storage path records and saved revisions need an owner first.
- Published catalog Parquet files are no longer an output.
- Every catalog write in a metastore competes for one HEAD. With one command per
  revision, throughput is limited by the time of one conditional write.
  Groups that fit the limits of one commit need no later format change. They
  share one HEAD write and store a page that several of them change only once.
  Distinct changed pages and each command's own records still take space. Size
  tests show how much fits. Throughput needs its own measurement.
- Until reclamation is enabled, storage only grows.
- Permission changes compete for HEAD with catalog changes.
- S3 is the first qualification target. Each provider needs its own evidence
  for conditional writes and bounded reads.

## Alternatives considered

- **Always store changed pages outside HEAD.** It is simpler, but adds an upload
  to every commit.
- **Rely on packing or page splitting alone.** Packing cannot shrink a single
  commit, and smaller pages can still add up to a commit that is too large.

- **Finish `control/v1` first.** The indexed state needs only its command,
  receipt and audit code, which can be moved.
- **Keep a second path as a fallback.** It would double the correctness work
  and protect no existing data.
- **Split HEAD by schema or object type.** Rename, drop and permission changes
  would then need transactions across several heads.
- **Build the sealed write-ahead log now.** Small experiments on S3 support
  the protocol, but they used synthetic changes without catalog authorization
  or public tokens. Section 11 keeps room for it.
- **Require grouped commits now.** They improve throughput but are not needed
  for correct results.
