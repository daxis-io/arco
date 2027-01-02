# Indexed Catalog Format, Version 1

> Status: Draft for review. Implements the format rules of
> [ADR-049](../adr/adr-049-indexed-catalog-authority.md).
> Implementation status: the engine reads and writes this format. The rules for
> servers are only partly implemented; section 13 lists what each step adds. In
> particular, **only a server of a metastore that is bound to tenant identity checks
> it**, at admission and before the answer. Existing roots are recreated, not migrated.

"Must" is a rule of the format. "Writer rule" is a rule that version 1 writers
follow but readers do not check. Section 14 lists where this text reads,
extends or questions the ADR.

## 1. Design in short

- One mutable object, HEAD, selects everything. All other objects are immutable
  and are created once under a name that is never reused.
- Each revision has two trees of pages. The **catalog tree** is what a restore can
  put back. The **records tree** never goes back. A page is identified by the digest of its
  bytes. A parent also records the **revision that created** each child.
- Every revision has exactly one place that holds the pages it created: HEAD,
  or one pack. A page is found by its revision first and its digest second. No
  search over several objects is needed.
- A commit that does not fit in HEAD writes one pack that holds the pages of the
  recent revisions and its own, and HEAD selects that pack. The separate object
  of ADR-049 section 3 is therefore a pack. There is no other object kind for it.
- A pack checkpoint is an ordered list of packs, stored as a small tree.
  A separate permission checkpoint bounds permission replay (section 4).

## 2. Common encodings

**JSON.** Compact, UTF-8, no insignificant whitespace, fields in the order shown
here, every field present, absent values written as `null`. The optional
`permission_checkpoint` field in HEAD is omitted when absent, preserving the
original version 1 encoding. Map keys are in ascending byte order. Integers are unsigned decimal unless stated. A reader must
refuse unknown, missing or repeated fields, and must refuse metadata or a page
whose bytes differ from its own re-encoding.

Every string in this format, including keys and event IDs, consists of the
characters 0x21 to 0x7e without `"` and `\`. No escape ever occurs, and a reader
refuses one. Row values are arbitrary bytes and are stored in base64. The JSON
inside receipts, audit rows and permission checkpoint state can contain any
text. There the only escapes are
`\"`, `\\`, `\b`, `\f`, `\n`, `\r`, `\t` and, for the other characters below 0x20,
`\u00` with two lowercase hexadecimal digits. All other characters are plain UTF-8.

**Digest.** 64 lowercase hexadecimal characters of SHA-256 over:

```text
"arco/indexed/v1"
|| u64be(len(domain)) || domain
|| u64be(len(scope))  || scope
|| u64be(len(bytes))  || bytes
```

`scope` is the authenticated storage prefix, for example
`tenant=acme/metastore=main`. It has at most 256 bytes. The domains are `page`, `pack`, `pack-index`,
`checkpoint-page`, `value`, `commit`, `read-token`, `principal`, `request` and
`operation`. The last three are only stored inside rows (section 11). A digest
therefore proves scope and type as well as content.

**Object ID and attempt ID.** A random UUID (version 4, 122 random bits) as 32 lowercase
hexadecimal characters without hyphens. An ID is drawn for each attempt and never used twice. A second try of
the same command is a new attempt, also when it uses the same HEAD version.

**Frame.** Capture records and permission checkpoint objects are unframed.
Other stored objects have the following header.

| Bytes | Content |
|---|---|
| 0-7 | Magic: `ARCOHEAD`, `ARCOPACK`, `ARCOCKPT` or `ARCOVALU` |
| 8-11 | u32be version, 1 |
| 12-15 | u32be length of the metadata |
| 16- | JSON metadata, then the payload |

**Base.** The metadata of a pack, pack checkpoint and large value contains
`"base"`: the `write.sequence` of the HEAD that the attempt had pinned. Only the
HEAD write with sequence `base + 1` can be the first to select the object.
Section 8 uses this to decide when an unused object is safe to delete.

**Page directory.** `"pages":{"<digest>":<byte length>,...}`. The payload is the
pages in directory order without gaps, so a page's offset is the sum of the
lengths before it. The lengths must add up to the payload length exactly.

## 3. Names and versions

Names under `indexed/` are relative to the authenticated root. Names under
`ledger/` are relative to workspace storage. `<id>` is an object ID.

| Object | Name | Version is in |
|---|---|---|
| HEAD | `indexed/head` | frame |
| Pack | `indexed/packs/<id>` | frame |
| Pack checkpoint object | `indexed/checkpoints/<id>` | frame |
| Permission checkpoint | `ledger/permission-checkpoints/v1/<digest>.json` | path and JSON envelope |
| Large value (written from item 1.2) | `indexed/values/<id>` | frame, and `type` for the content |
| Capture record and its protection (records of the present capture owner) | `indexed/captures/<digest>`, `indexed/protected/<digest>` | record |
| Page | none, it is always inside another object | tag, for example `leaf.v1` |
| Read token | none, prefix `arcoread1.` | prefix |
| List cursor (reserved, item 2.2) | none, prefix `arcolist1.` | prefix |

The `<digest>` of a capture record is the plain SHA-256 of its capture ID, and that
of a protection record is the plain SHA-256 of its own bytes. Both are 64 lowercase
hexadecimal characters without a file suffix. They do not use the digest input of
section 2, because the engine never reads these records.

Names under `indexed/` carry no format version. A later version of HEAD must
replace the same object. If it used another name, an old server would keep
reading and writing the old one.

**Refusal.** An unknown frame version, page tag, token prefix or publication mode
is reported as *unsupported*, which is distinct from *corrupt* and from
*temporary*. The frame version is checked before the metadata is parsed. For a
page, the digest is checked first; correct bytes with an unknown tag are
unsupported. Row values, receipts and audit rows start with their own `version`, and
an unknown one is refused in the same way. Readers, writers, maintenance, restore and reclamation all open HEAD
through one function that makes these checks, so none of them can skip one.
Reclamation must also refuse to run when it finds a name under `indexed/` that
the table does not list.

## 4. HEAD

At most 262,144 stored bytes, of which at most 65,536 are metadata. There is no
other size check. Metadata:

```text
{"scope":string,
 "allocation":{"id":uuid,"incarnation":u64},
 "mode":"direct_head",
 "write":{"sequence":u64,"attempt":id},
 "restore_generation":u64,
 "permissions":null | {"sequence":u64,"event_id":string},
 "permission_checkpoint":{"position":{"sequence":u64,"event_id":string},"digest":string,"bytes":u64},
 "history":{"oldest":u64,"retention_ms":u64},
 "current":Root,
 "recent":[Root, ...],
 "packs":[PackRef, ...],
 "checkpoint":null | Pointer,
 "pages":{digest:length, ...}}
```

`permissions` and the optional `permission_checkpoint` belong to HEAD. The
permission publisher selects both in one conditional HEAD write. It cannot stage
catalog changes in that write. Commits, packing, pack checkpoints and restores
carry both fields forward unchanged.

| Field | Meaning |
|---|---|
| `allocation` | The identity that the allocation record gives this root. `id` is a lowercase hyphenated UUID and is never reused. `incarnation` starts at 1 and would rise if the backing storage were replaced, which version 1 does not support |
| `mode` | How commits are published. One value |
| `write.sequence` | 1 in the first HEAD, then exactly one more in every HEAD write of any kind |
| `write.attempt` | ID of the attempt that wrote this HEAD |
| `restore_generation` | 0, then one more for each restore |
| `permissions` | Last entry of the settled permission ledger prefix. The pair is how the ledger identifies an entry, and ledger entries are created once. `event_id` is 1 to 128 printable ASCII characters. `null` means that no prefix is selected, and then no request may be admitted |
| `permission_checkpoint` | Optional immutable enforcement state for a prefix of `permissions`. Omit the field entirely when absent. An explicit `null` is invalid |
| `history.oldest` | Oldest readable revision. It never decreases and is at most the current revision |
| `history.retention_ms` | Promised readable time after a revision is superseded. Default 2,592,000,000 (30 days) |
| `current` | The current root |
| `recent` | Up to 8 roots whose pages are in this HEAD. If not empty, the last one equals `current` |
| `packs` | Up to 16 packs, oldest first |
| `checkpoint` | Root of the pack list for all older revisions |
| `pages` | Up to 512 pages of the recent revisions |

**Root:** `{"revision":u64,"commit_id":digest,"committed_at_ms":i64,"catalog":Ref,
"records":Ref}`. A revision that does not change a tree repeats the earlier Ref. The
time is Unix milliseconds and positive. The writer samples it after it has proof
that the previous revision was published: after pinning HEAD, or after the success
reply of its own previous commit. If the sample is lower than the previous root's
time, the previous time is used.

**PackRef:** `{"object":id,"bytes":u64,"digest":digest,"index_bytes":u64,
"index_digest":digest,"first":u64,"last":u64}`. `digest` covers the whole object
(domain `pack`). `index_digest` covers its first `index_bytes` bytes: the frame
header and metadata (domain `pack-index`). The field name gives the type and the
digest binds the scope.

**Coverage.** Checkpoint, packs and recent roots must cover every revision from 0
to the current one, in this order, without gaps or overlap. A checkpoint starts
at 0. Coverage includes revisions older than `history.oldest`, because their pages
can still be part of newer trees.

**Every HEAD differs from every earlier one.** Each published HEAD replaced its
predecessor by an exact conditional write, so all of them form one chain, and
`write.sequence` rises along it. Metadata has one encoding, so a different
sequence gives different bytes. This also holds for packing, checkpoints and
restores. It matters on S3, where the write condition is derived from the
content. That a provider never matches an old condition again is still to be
qualified for each provider. The random attempt ID keeps a recreated HEAD different too.

**Expected allocation.** Whoever opens a root states the operation ID and incarnation
that it expects. Each HEAD that is read, and each HEAD inside a capture, is compared
with both, also when the server is warm and when an unclear write is resolved. A
mismatch is refused and proves nothing about an earlier write. The allocation record
has no incarnation in version 1, so its owner expects 1.

**A running server never goes back.** Each process remembers the newest HEAD it saw,
before its next request, also if a later read fails or is cancelled. Its own writes
count too. It refuses a HEAD with

- a lower `write.sequence` or a lower revision,
- the same sequence and any other content, or the same revision and another root,
- a lower `permissions` position, the same position with another entry, or `null`
  after a position,
- loss of a selected permission checkpoint, a lower checkpoint sequence or a
  different entry, digest or byte length at the same checkpoint sequence.
  Changing a checkpoint at an unchanged permission position is allowed only
  for the first exact backfill described below.

A later HEAD must also contain the last root that the process proved, and every root
that it saw since. If the recent roots of HEAD do not show that, the process reads
the pack index, and checkpoint pages if needed. At most 8 roots may wait for such a
proof. One more ends the use of this root in the process.

The indexed HTTP server records a changed `permissions` position as soon as
the allocation verifier accepts the HEAD, including at open and before reading
any pack. A new page cache for physical validation retains the same witness.
The ledger loader must prove the recorded entries before serving a later
position. A failed load or view compilation leaves them pending. Up to 8
distinct positions may await proof per binding. Losing a ninth observation
fences that binding for its lifetime. Repeated reads of one position count once.

A reply that a newer one overtook is read once more. A late success reply of an own
write counts only if the newest HEAD contains it. A process that starts after old
storage contents were put back cannot notice. Version 1 does not support that
operation. **Trimming must keep the root entries that this proof needs,** also when
the revisions themselves are no longer readable.

**Carry-forward.** Every HEAD writer copies the fields it does not mean to change.
A writer must refuse a HEAD whose fields it cannot carry forward.

### Permission checkpoints

**Selection.** HEAD must name a permission position whenever it selects a
checkpoint. The checkpoint sequence must be positive, at most the named sequence
and at most 8 entries behind it. The event ID obeys the same rules as
`permissions.event_id`. Equal sequences require equal event IDs. The object
length must be 1 to 1,048,576 bytes inclusive. Its name and HEAD use the same
64 lowercase hexadecimal digits of plain SHA-256 over the exact JSON bytes.
The envelope carries the binding directly, so this digest omits the section 2
prefix and length fields.

**Object.** The canonical envelope has the following field order. The ledger
watermark inside it puts the event ID first. The two position pairs in HEAD put
the sequence first.

```text
{"version":1,
 "scope":{"tenant_id":string,"workspace_id":string,"metastore_id":string},
 "allocation":uuid,"incarnation":u64,
 "position":{"event_id":string,"sequence":u64},
 "state":MetastoreState}
```

The scope must match the authenticated tenant, workspace and metastore. The
allocation UUID and positive incarnation must match the pinned HEAD.
The watermark must match the checkpoint position exactly and
`state.ledger_watermark` must equal its event ID. Readers verify byte length
and digest before decoding, then require an exact re-encoding under the expected
binding. Unknown or duplicate fields, alternate encodings and oversized objects
are refused.

The [permission state codec](../../crates/arco-catalog/src/metastore/ledger/permission_state.rs)
defines the compact projection of `MetastoreState`. It allows at most 4,096
rows total across principals, principal bindings, active grants, catalog
objects, table securables, external locations and managed roots. Principal
lifecycle and binding evidence, table retirements and inactive legacy table
records survive compaction. Credential material, name indexes, workspace
bindings and event scope history are excluded. This state is only sufficient
to compile permission checks. Catalog lookup, audit and credential vending
must use their own authorities.

**Publication.** The administrative `IndexedCatalog::publish_permissions` call
settles the ledger and proves the prefix it publishes. The first checkpoint is
written when the settled sequence reaches or exceeds 10. With no checkpoint,
initial publication or backfill streams and proves the full prefix. That
administrative work grows with history. With a checkpoint, the publisher can
carry its reference forward through 8 later events. Crossing that limit
requires a new checkpoint at the settled position before publishing HEAD.

Create the immutable object before the HEAD compare-and-swap. An existing
object, lost upload reply or success without provider body verification
requires an exact read-back comparison. A retry can use the same
content-addressed name only for identical bytes. An object that no HEAD
selects grants no authority. A stale condition requires a fresh pin and
proof. After an unclear reply, establish what HEAD selected before reporting
success. A lost backfill reply cannot be settled from the permission sequence
alone.

The only permission publication at the same position adds a first checkpoint
for that exact sequence and event ID. It increments `write.sequence`, fences
writers pinned to the old version and leaves the catalog revision and time
unchanged. Once selected, a checkpoint can only be replaced at a later
permission position with a later checkpoint sequence. A replacement at the
previously named sequence must identify the same ledger entry. The witness
checks these rules even when a successful write reply arrives after a newer
HEAD was observed.

**Serving.** Pin HEAD and use only its selected prefix. A cold load validates
the selected checkpoint, the active protocol and the committed bootstrap
evidence. It rechecks the checkpoint slot and proves each later slot through
the pinned position. Apply at most 8 later events, in order. An uncheckpointed
prefix through sequence 9 can be proven from the start. A longer legacy prefix
requires administrative backfill. A missing or invalid object required by the
proof, a failed slot proof or an excessive projection withholds access. Serving
never scans unbounded history, creates a checkpoint or falls back to another
position.

The publisher certifies the projection of the earlier prefix. Cold readers
trust that certification under the same trusted-writer and immutable-object
assumptions as HEAD. They do not re-audit every pre-checkpoint event for
damage. The bootstrap batch, anchor, tail and outstanding position witnesses
are independently checked. A checkpoint grants no permission to reclaim the
ledger.

**Warm reads.** A matching view needs no checkpoint or slot read. A forward
refresh rechecks the known slot. For up to eight new slots it proves each one
directly. If the checkpoint is the very next slot, it can also prove that
slot and all eight following slots directly. Up to eight outstanding
observations require independent proof. If their verification would erase
the savings of a checkpoint read, the refresh proves those slots in order
with the anchor and tail. Crossing a new checkpoint this way verifies its
canonical length and digest from local replay, even if its stored object is
unavailable. Larger gaps use the selected object, anchor and tail with the
previously verified bootstrap. An overtaken read proves
its own older pin without replacing a newer view. All paths retain the
pending observation checks above.

**Limits.** Indexed readers admit at most 64 bootstrap events, 128 bytes per
slot reservation, 1 MiB per bootstrap or recovery receipt or ledger event,
and 2 MiB per intent. The final compact state has the same 4,096-row and
1 MiB bounds as the checkpoint body. An administrative backfill checks
intermediate state every 64 slots against a separate 8,192-row and 2 MiB
scratch budget. Tail publication proves the new slots without rebuilding
the whole projection. If a tail exceeds the serving limits, access remains
closed until an admissible position is published.

The indexed permission cache retains at most 16 projections per tenant and
64 per process, across sources. These correspond to at most 16 MiB and
64 MiB of encoded projection bodies. Compiled indexes, in-flight readers,
temporary buffers and per-binding position witnesses are separate. Hits
require no global registry lock. Eviction releases the projection and keeps
the witness. The next load reconstructs the selected prefix.

**Rollout.** Upgrade every reader and writer, including maintenance, restore
and capture tools, before publishing the first checkpoint. Older decoders
reject the new HEAD field. Run the administrative publisher for existing
long prefixes before enabling traffic on those roots. Reverting to a reader
that cannot carry the field is unsafe after publication. Keep all checkpoints
and ledger slots, including uploads left behind by failed attempts.

## 5. Trees and pages

### Pages

```text
{"leaf.v1":[[key,Cell], ...]}        0 to 16 entries
{"branch.v1":[Ref, ...]}             1 to 16 children
```

**Ref:** `{"digest":digest,"bytes":u64,"level":u8,"count":u64,"revision":u64,
"first":key,"last":key}`. `digest` uses the domain `page`. `count` is the number
of cells below, at most 16^(L+1) for level L. `revision` is the revision that created the page. Leaves have
level 0. An empty tree is one empty leaf with count 0 and empty keys.

**Cell:** `{"generation":u64,"expires_at_ms":i64|null,"value":base64}`, followed by
`"object":ValueRef` only if the row has a large value. `generation` is the revision
that wrote the cell. Base64 is the padded standard form.

**ValueRef:** `{"id":id,"type":string,"bytes":u64,"digest":digest}`. `bytes` and
`digest` (domain `value`) cover the whole object. `type` is 1 to 32 characters from
`a-z0-9.-` and includes the version of the content. The object has the metadata
`{"scope":string,"base":u64,"type":string}`, and its payload is the content. Large
values are only referenced from this field, never from inside a row value, so that
packing and reclamation can see every reference.

**A deleted key has no cell.** The key is removed from the tree. A marker is not
needed: old revisions have their own roots, a recreated key gets a higher
generation, and every write competes for the exact HEAD, so nobody can miss a
deletion. An emptiness check is then one search for the first key of the range. It
follows one path and never walks over deleted keys.

A reader must check that a page matches its Ref in every field that the page
determines, that keys ascend strictly, that children have one level and do not
overlap, that no child's revision is higher than its parent's, and that no cell's
generation is higher than the page's revision.

**Page size.** A reader accepts pages up to 65,536 bytes. Writer rule: no page is
written above 32,768 bytes or 16 entries, and every page except a root keeps at
least 4 cells or 8 children. After each insert, a page that is too large is cut.
After each removal, a page below the minimum is joined with its right sibling, or
the left one if it is the last. If the union is too large it is cut again, so the
two siblings share their entries. A cut is made

1. where the halves are closest in bytes, if the page is above 32,768 bytes,
2. otherwise in the middle by count.

A cell takes at most 3,645 bytes, so cut 1 leaves at least
(32,769 - 3,645) / 2 = 14,562 bytes, which is more than 3 cells, so at least 4. Sixteen children
take at most 23,247 bytes, so branches are only cut by count, into at least 8 and 8.
A root branch with one child is replaced by that child.

### Which tree holds what

A key has 1 to 640 characters. The catalog tree keeps the present form: `kv/` and
the hexadecimal key. Families of the records tree are plain text.

| Tree | Family | Key | Longest |
|---|---|---|---|
| Catalog | Catalog, schema or table row: name, parent, comment, and the properties that belong to the catalog | `kv/` hex(1, kind, ID) | 83 |
| Catalog | Name of a catalog, schema or table | `kv/` hex(2, kind, parent ID, name) | 597 |
| Records | Receipt | `receipt/<32 hex of the UUID key>/<principal digest>` | 105 |
| Records | Audit row | `audit/<revision, 20 digits>/<command, 2 digits>` | 29 |
| Records | Object guard | `guard/<kind digit>/<ID>` | 136 |
| Records | Table format state: recorded cut, columns, partitioning | `table/<ID>` | 134 |
| Records | Durable intent of a create, revoke or restore, with its progress | `intent/create/<ID>`, `intent/revoke/<ID>`, `intent/restore/<ID>` | 143 |
| Records | Governed path of a table | `path/table/<path>` | 640 |
| Records | Governed path of an external location | `path/location/<path>` | 640 |
| Records | Governed path of a managed root | `path/root/<path>` | 640 |
| Records | Path declaration | `declaration/<ID>` | 140 |
| Records | Storage credential, external location, managed root | `credential/<ID>`, `location/<ID>`, `root/<ID>` | 139 |
| Records | Names of those | `credential-name/<hex>`, `location-name/<hex>`, `root-name/<hex>` | 526 |
| Records | Workspace binding | `binding/<ID>` | 136 |
| Records | Durable pin | `pin/<32 hex>` | 36 |
| Neither | Grants | permission ledger, selected by `permissions` | - |

An ID in a records key has 1 to 128 characters from `A-Za-z0-9._-`. Creation refuses
other IDs. UUIDs have 36. A new family needs a line in this table, its tree and its
longest key before it is used.

**Why these are records.** Restoring any of them could bring back access that was
withdrawn, free storage that is still in use, or pair old columns with newer files.

- An **object guard** is written when a catalog, schema or table is created. Section 11
  has its encoding. It
  holds the current owner and, for a table, its placement, `format`, lifecycle state
  (creating, active, closing or dropped), lifecycle epoch, operation ID and release
  state. A table name resolves only when its guard is active. Authorization reads the
  owner from here. An owner in a catalog row is information only. A drop marks the
  guard and does not remove it.
- The **table format state** holds what Arco derives from the settled state of the
  Delta or Iceberg table: the recorded cut, the columns and the partitioning. They
  are one value and always change together. The catalog row never repeats them.
- An **intent** makes an operation of several steps resumable. It holds the target
  and its progress as a cursor, never as a list. The live reservation of a table commit is not here. It stays
  with the format owner, as do the lowest permission and identity positions that the
  owner accepts.
- A **path** row stays until the table's data is released, also after a drop or a
  restore that removes the table's name. Another table cannot take the path.

**Authorization uses one HEAD per decision.** Each decision takes both trees and `permissions` from
one pinned HEAD. A read of an older revision finds the data by object ID in the trees
of that revision, including the format state of that time. It is authorized with
the *current* guard, permissions and tenant identity. A missing guard, or one
that says the object is released, is a refusal, also for old revisions.
The current revision is stricter: there an object needs an *active* guard, because a
restore can bring back the row of a dropped one. A refusal for the guard looks exactly
like an object that does not exist. A metastore has no guard, because it is not a row.

**Final check before an answer.** A successful HEAD write proves that the base was still
current, for every command in its revision and for refusals that were checked against the
same base. It is not the last check before the answer, because a revoke can be confirmed
after it. Once the outcome of the write is known, current HEAD is pinned again and tenant
identity is read after that pin, in this order. A group that saved nothing, and any plain
read, needs the same check, started after its last command arrived. ADR-049 section 8 has
the complete rule. It belongs to the HEAD publisher and not to the shared checks.

The experimental create adapter checks the caller binding and enforcing
permission view again, even when the position stayed the same. On a metastore that
is bound to tenant identity, it also reads the identity of each caller after the
pin, at admission and at this final check. Without that binding it reads no tenant
identity (item 1.5). A catalog create can be denied at metastore
scope before reading packed root pages. The HEAD witness still checks ancestry.
The adapter authenticates both root pages before using the trees.

A point read checks the exact storage version and HEAD contents after resolving
the row and guard. A changed selection invalidates the earlier allow. A reader
must repeat the decision on the new selection or withhold the answer. A revision
number alone misses permission advances and maintenance.

**Governed paths.** The path is the canonical URI with a final `/`, as path
normalization returns it. Normalization runs once, before this encoding, and decides
which spellings are the same path. The row holds the canonical URI, so the key is never
decoded. Each byte is encoded alone:

| Byte | Encoding |
|---|---|
| 0x00 to 0x22 | `!` and two lowercase hexadecimal digits |
| 0x5b `[` and 0x5c `\` | `[5b` and `[5c` |
| 0x7e to 0xff | `~` and two lowercase hexadecimal digits |
| all others | unchanged |

*Order is kept.* No code word is a prefix of another, because `!`, `[` and `~`
only appear as the first character of a three-character word. The words ascend with
the byte: `!00` to `!22`, then `#` to `Z`, then `[5b` and `[5c`, then `]` to `}`,
then `~7e` to `~ff`. Two different paths therefore compare by the words of their
first different byte, exactly as their bytes do, and one encoded path is a prefix
of another exactly when the paths are. A test checks all 256 words.

An encoded key above 640 characters is refused before any write, as permanent. The
longest path is 629 characters for a table and 626 for a location.

*Finding overlaps takes two searches in each family.* Paths within one family never
contain each other. If A contains P, every key between A and P also starts with A.
So for a new path P

- the first key at or after P is P itself, or the only candidate inside P,
- the last key before P is the only candidate that contains P.

No read per path segment is needed. The final `/` keeps `/a/` apart from `/ab/`.

| New path | Must not equal, contain or lie in | Must lie strictly inside |
|---|---|---|
| Table in managed storage | Any other table | Its approved managed root, read by ID |
| Table in an external location | Any other table | One external location |
| Managed root or external location | Any table, managed root or external location | - |

A root or location cannot be removed while a table path lies in it. So a table path
always has exactly one root or location above it.

## 6. Packs and checkpoints

**Pack metadata:** `{"scope":string,"base":u64,"first":u64,"last":u64,"roots":[Root, ...],
"pages":{...}}`. A pack holds all pages created by revisions `first` to `last` that
a retained root needs. At most 4,194,304 bytes, 98,304 index bytes, 900 pages
and 64 roots. Roots are consecutive and end at `last`. Roots older than
`history.oldest` may be left out, and then the list can be empty. A missing root
for a readable revision is corruption.

**Checkpoint pages:**

```text
{"checkpoint-leaf.v1":[PackRef, ...]}      1 to 128
{"checkpoint-branch.v1":[Pointer, ...]}    1 to 128
```

**Pointer:** `{"object":id,"offset":u64,"bytes":u64,"digest":digest,"level":u8,
"count":u64,"first":u64,"last":u64}`. `count` is the number of packs below. `offset` counts from the start of the checkpoint object.
`digest` uses the domain `checkpoint-page`. Entries must cover the pointer's range
without gaps, and their counts must add up to `count`. A page of level L has at most
128^(L+1) packs below it, and never more than 2,097,152. A page has at most 65,536 bytes and level at most 3. A checkpoint
object has the metadata `{"scope":string,"base":u64}` and at most 1,048,576 bytes. Its
payload is the new checkpoint pages, children first. Unchanged pages stay in
older objects.

**Operations.** Each ends in one HEAD conditional write.

| Operation | Effect |
|---|---|
| Pack | Moves all recent roots and pages into a new pack. `recent` and `pages` become empty |
| Checkpoint | Moves the oldest packs from HEAD into the checkpoint. It reads and rewrites only the right edge of the list, at most 4 pages, and moves no catalog page. A full page is not split: a new one is started to its right |
| Consolidate | Replaces adjacent packs by one that covers the same range and holds the same needed pages and roots |

Consolidation can also replace packs inside the checkpoint. Pages there keep at
least 64 entries, except on the right edge and in the root, and are joined and
shared as in section 5. The two packs can lie in different pages, so one consolidation
changes up to 3 pages on each level below the root: the two that hold the packs, and a
sibling. A tree of level 4 would then have at least 64^4 = 16,777,216
packs, above the limit of section 12, so level 3 is enough.

**Both packing and checkpointing are needed to keep writing.** Without checkpoints a
root accepts at most 16 packs and then only commits that still fit in HEAD. After
that every commit is refused until a checkpoint has run. A server that writes must
therefore also run both.

None of them changes a Ref, page digest, commit ID, revision or token.

## 7. Finding a page

Given a Ref with revision `r` and digest `d`:

1. If `r` is in the range of `recent`, the page is in HEAD under `d`.
2. Otherwise choose the one PackRef that covers `r`: from `packs` in HEAD, or by
   one descent through the checkpoint.
3. If its index is not known and the pack has at most 327,680 bytes, read the whole
   object with one request and check `digest`. The operation then has the index and all
   pages of this pack. One operation reads at most 3,145,728 bytes in this way. A
   lookup that needs only a root, and no page, never does it.
4. Otherwise read the pack index with one range read of `index_bytes`, and check it.
   Then read the page with one range read.
5. Check the page against the Ref.

A page missing from the chosen place is corruption. So is a missing pack, checkpoint
or large value that history selects: a reader reports damage, and never an absent
record, an empty list or a free name. There is no fallback. A checked index or pack
serves only the complete PackRef it was checked for. A cold
page costs at most 4 checkpoint reads, 1 index read and 1 page read. The size in
step 3 is a choice of the reader and not part of the stored format. Packs of single
creates measured at most 302,371 bytes with 100,000 schemas. An old root
is found in the same way: its revision chooses the pack, and the pack index
contains the root.

**Absence.** A key is absent only if a checked page says so. The root page is read and
checked before its Ref is used, because nothing else covers the bounds in a root's
Ref. The bounds of a child come from its checked parent.

**Copying.** Every page is hashed again before it goes into a new pack, also a page that
the commit did not change. So damage in HEAD stops the write before any upload.

The same page bytes can be created again by a later revision. Both places then
hold them, and each Ref finds its own copy. Caches must key pages by digest and
not treat a different `revision` as an error.

## 8. Commits

**Revision.** One published state, holding one or more commands. An attempt pins
HEAD and takes `revision = current + 1` and

```text
commit_id = digest("commit", ["<allocation id>",incarnation,revision,"<attempt>"])
```

Both are known before any receipt or audit record is rendered. A receipt contains
the commit ID and never a state digest. Nobody derives a commit ID again; readers
compare the stored value.

**Commands.** A command starts from the tree that the earlier commands of its
revision left. Preconditions see that staged tree. If the command fails, the
writer returns to the tree from before it. Pages that only the failed command
created are then unreachable and are not written. Accepted commands are numbered
0, 1, 2 without gaps. The number goes into each command's receipt and audit
record, so that these are distinct and ordered within one revision.

**One cell is written by at most one command of a revision.** Removing a key counts
as writing it. A later command that needs the same cell moves to the next revision;
it has not failed.

- *Why.* The generation of a cell is its version. If two commands wrote one cell in
  one revision, the first command's receipt would carry a version that also names
  the second command's state. A client that uses it in a later version check would
  overwrite a change it never saw.
- *What it costs.* Little. Creates of different schemas write different object,
  name, guard, receipt and audit cells. They only read their common parent, so they
  still share a revision.

The shared create loop prepares at most 64 requests at a time, including
refusals and replays. It stops sooner if the engine cannot open another command.
A call publishes at most one revision and returns the untouched suffix in order.
Preparation may read storage but performs no durable write. The publisher
discards the whole candidate after a failed condition, then reloads permissions
and checks receipts against a fresh base. Requests retain their generated IDs,
timestamps and resolved parent identities across retries.

A receipt staged by an earlier command has no committed token yet. It must name
this attempt, revision, restore generation and an earlier accepted command. The
duplicate gets the selected token only after publication. A replay or refusal
uses no command number and writes no audit row.

**Publication.**

1. Collect the pages created by this revision that are reachable from its two trees.
   Render the new HEAD, and the pack if one is needed, and check every limit before
   the first upload.
2. If they fit in HEAD with the recent ones, within every limit of section 4,
   write HEAD. This is an *inline* commit with one upload.
3. Otherwise render one pack with all recent roots and pages plus this root and its
   pages. Upload it, then write a HEAD with that pack appended and `recent` and
   `pages` empty. This is a *packed* commit with two uploads in sequence. It needs
   a free place in `packs`.
4. If there is no free place, refuse as temporary before any upload.

Large values are uploaded and verified before step 2 or 3, in any order.

The fallback object that is named only by page content is removed.

### Uploads

The writer keeps the exact bytes and creates the object only if it does not exist.
The table covers attempt-specific objects. The separate permission checkpoint
upload rule is in section 4.

| Reply | Next step |
|---|---|
| Success, and the backend states that the provider checked the body | Continue |
| Success, without that statement | Read back and compare, as in the next line |
| Lost, or already exists | Read at most `bytes + 1` bytes by name and compare all of them. Equal: continue. Different: stop, corruption |
| Lost, and the object is missing | Send the same create once more, then apply this table again. If it is still unclear, stop |

The storage backend has one property, "a successful write proves the exact body",
which is false by default. The S3 backend states it only when its client signs the
payload, because S3 then compares the body with the signed hash. With unsigned
payloads or another endpoint configured, in either endpoint setting, or behind a wrapper that does not pass the property on, the
writer reads back. Nothing has to be refused at startup, and a missing statement is
always safe.

Every stop here is before the HEAD write, so the command is certainly **not
published** and is reported that way. A late upload can leave an unused object.
An attempt-specific object name is never reused.

### Writing HEAD

Preflight binds the target root, HEAD bytes and original condition to one
request. For a checked allocation it verifies the registry, claim, layout and
proposed HEAD before submitting that request. A failed check or an already
false condition proves this attempt sent no HEAD write. Count zero HEAD PUTs
and zero HEAD bytes in that case. Any packs already uploaded remain unselected.

The provider still checks the condition when the request arrives. Once
submission starts, a storage error leaves the outcome unclear even if it
has the same error type as a preflight failure. This rule covers the first
HEAD, commits, permission advances and maintenance.

Each conditional HEAD write is sent once. The client does not repeat it by itself.

| Reply | Outcome |
|---|---|
| Success | Published. If the reply has no version, the next command must pin HEAD again |
| The provider refused the condition | Not published by this attempt |
| Anything else | Unclear. Read HEAD again |

**Commit or restore, unclear.** An attempt names the scope and the allocation that it
wrote to. The history of any other root leaves it unclear. In its own root, the
attempt's commit ID decides:

- A proof pinned at or before the base write sequence, or still at the base
  version, leaves the attempt unclear. A delayed write can still land.
- The root at the attempt's revision has the attempt's commit ID: published.
- That root has another commit ID, or HEAD has another version and its revision is
  still lower: not published, and it never will be.
- The attempt's revision is older than `history.oldest`: still unclear.

An ordered publisher reads this proof once. If the attempt stays unclear, its
callers get an unknown outcome and the publisher keeps nothing. It may submit a
follower at once, on these terms:

- The follower pins HEAD again, authorizes its callers, looks up their receipts
  and writes on the condition of the version that it pinned.
- If the unclear attempt landed before that pin, the follower starts from the
  state and the receipts of the attempt. Both can then take effect, one after
  the other. If another write landed before the pin, the attempt can never land.
- If HEAD has not moved at the pin, both writes name the same version. The
  provider accepts at most one of them. `write.sequence` rises and
  `write.attempt` is random, so HEAD bytes never repeat and the version never
  returns, also when it is a hash of the bytes. If the follower lands first, the
  attempt can never land, whatever its delay.
- If the attempt lands between the pin and the write of the follower, the
  follower gets a conflict. It starts again on a base that shows the state and
  the receipts of the attempt.
- A retry with the same key obeys the same rule. Either the receipt is there and
  is replayed, or the retry competes with a new object ID on the version that the
  first attempt still needs. One key never selects two creates. ADR-049 has this
  rule, and the one case where a retry is denied before the attempt is settled: a
  caller who was disabled in the meantime.

The follower has no duty to settle the attempt. It still needs all evidence for
its own commands, which includes the check that HEAD was not rolled back. That
evidence can lie in the same history as the attempt. If it cannot be read, the
follower fails too.

An unpublished attempt can be prepared again after authorization and receipt
lookup on a fresh base. A proof pin cannot serve as the disclosure pin. Read HEAD again after proof,
then evaluate each caller separately on that selection. If final evidence
cannot be read, withhold even a refusal and return an unknown outcome. This
does not reopen a settled publication or prevent the next group from running.

**First HEAD, unclear.** It is reported as unclear, never as a storage error. The owner of
the allocation settles it under its own fence.

**Maintenance, unclear.** Packing, checkpoints and consolidation have no commit ID.
The write is proved done if HEAD's `write.attempt` is this attempt, or if the object
it created is selected for its range, in HEAD or in the checkpoint. It is proved not
done if HEAD has sequence `base + 1` from another attempt. Later maintenance can
replace the result before anyone looks, so neither may be provable. The outcome
then stays unknown, also when a read for this proof fails. A checkpoint page can lie
below a new root by then, so the search follows its range down to the exact pointer. That is harmless, because maintenance changes no catalog state:
the server plans again from a fresh HEAD with new object names and leaves the old
objects alone.

### When an object may be deleted

Nothing is deleted in version 1 until item 5.2 is built. These rules are fixed now
because they depend on the format. They apply to attempt-specific objects
with a `base`. Permission checkpoints have no `base` and identical uploads may
be selected later. These rules cannot authorize their deletion or any ledger
trimming. All must hold for attempt-specific objects. Age alone is never a reason.

1. **No attempt can still select it.** HEAD's `write.sequence` is higher than the
   object's `base`. The HEAD that its attempt had pinned is then gone, and that
   attempt's write can never match again. This needs no list of attempts.
2. **Nothing selects it.** It is not reachable from HEAD, a retained root, a durable
   pin, a capture or an outcome that must still be answered. This is checked on a
   HEAD read after rule 1 was seen to hold.
3. **No admitted reader needs it.** Readers that pinned an older HEAD are finished or
   protected. How this is proved is part of item 5.2.

**What a successor may select.** A HEAD write may only select attempt-specific objects that its
predecessor reaches, or that were created for this very write. The predecessor
reaches everything that a readable revision needs, so a restore keeps to this.
Without this rule an old, unselected object could come back after rule 1 was checked.

An object that belonged to HEAD earlier and was replaced by packing or
consolidation passes rule 1 at once, so rules 2 and 3 decide. An upload that lands
late, after a scan, is found by the next scan and judged by the same rules.

## 9. Read tokens and history

```text
arcoread1.<base64url(payload)>.<base64url(tag)>
payload = {"allocation":uuid,"incarnation":u64,"revision":u64,
           "commit_id":digest,"expires_at_ms":i64}
tag     = HMAC-SHA-256(key, digest input of section 2 with domain "read-token",
                       the scope, and the payload bytes)
```

Base64url has no padding. Keys have at least 32 random bytes and belong to the
server configuration, not to storage. A server signs with one key and accepts up to
4 different keys. There is no default key. A server without a key issues no token
and refuses every token.

**Key rotation.** Each step is complete on every server before the next one starts:

1. Every server accepts the new key and still signs with the old one.
2. Every server signs with the new key and still accepts the old one.
3. The old key is removed after every token signed with it has expired: no earlier
   than `retention_ms` plus D, the clock allowance below, after the last server
   stopped signing with it.

A token names no HEAD version, state digest, page or object. It is checked in this
order: prefix, tag, allocation and incarnation, expiry, then the root of its
revision as in section 7, whose commit ID must match. It does not matter whether
that root is recent, packed or checkpointed. A token gives no permission by itself.

**Expiry.** The issuer samples its clock *before* it pins HEAD. For the current
revision, expiry is at most that time plus `retention_ms`. For an older revision it
is at most `committed_at_ms` of the next revision plus `retention_ms`. Issuing never
writes.

**Trimming.** Let D be the largest difference between two server clocks. It is
declared as 5 minutes. Revision k may be trimmed only when revision k+2 exists and

```text
now >= committed_at_ms(k+2) + retention_ms + 2 x D
```

So `history.oldest` may become n only when this holds for n-1, **and** nothing still
needs a revision below n: no durable pin, capture, open intent, receipt, undelivered audit row or
unresolved outcome. Without proof for one of them, `oldest` does not move.

- *Audit rows and receipts.* An audit row stays as long as its receipt exists, also
  after delivery (section 11), and audit rows are ordered by revision. So the first
  audit row gives the lowest revision that either of them was written in. If a row
  depends on an even earlier revision, that one is protected separately, by a pin.
- *Pins and captures.* A pin or capture is registered in the root before the
  protection of its source ends. A token alone protects only until it expires.
- *Intents.* An open restore or revoke intent protects the revision that it pinned.
- *Unresolved outcomes.* Item 3.6 builds trimming and must bring this proof.

*Why no token breaks.* A token for k as the current revision was timed before its
issuer pinned a HEAD that still showed k, so before k+1 was published. The writer of
k+2 sampled its time after it knew that k+1 was published. In real time the first
event is earlier. On two clocks it can look later by at most D. So the token expires
at or before `committed_at_ms(k+2) + D + retention_ms`. The server that checks it can
be another D behind the server that trims, which gives 2 x D. A token issued for k
when k was no longer current expires at or before `committed_at_ms(k+1) +
retention_ms`, and times never go down, so the same rule covers it.

| Case | Effect |
|---|---|
| The write of k+1 lands hours late | k+2 can only be sampled after it landed. Nothing is trimmed early |
| A time was raised to the previous one | Times only move up, so trimming is later, never earlier |
| The clock of a committing server runs ahead by more than D | Later times stay high until real time catches up. Trimming waits. No token breaks |
| Any other error above D: a committing server far behind, or an issuing or trimming server far ahead | Outside the declared bound, and a token could end early. A server must have evidence that its clock is within the bound, and otherwise refuse to commit, issue or trim |
| Restore | It is an ordinary revision with its own time |
| Packing, checkpoint, permission change | No new revision and no new time. Neither the current root nor the rule changes |
| No revision k+2 is ever written | k is kept. One extra old revision stays readable |

`retention_ms` can be raised but not lowered, because issued tokens rely on it.

PR A has no check of a server clock. Its function to issue a token needs a value that
only such a check may create, and it has no function to trim.

## 10. Restore

A restore brings back catalog names and catalog metadata. It never moves table data
back. Placement, lifecycle and everything derived from the settled format state
(columns, partitioning, recorded cut) come from the records tree, so a restored table
has its latest settled data with the columns that match it. Rolling data back is a
separate commit in the table format.

| Step | Effect |
|---|---|
| 1. Freeze | A commit writes the restore intent. It names the source revision, and new changes are refused from here on |
| 2. Check | The guard of every table in the source revision is checked, as described below. A restore that fails here is **rejected**: no owner was fenced and nothing is selected |
| 3. Settle | The format owner of every affected table is fenced and its open commit settled, in bounded steps. Ordinary commits record the settled cuts and columns, the closed state and the progress |
| 4. Select | One commit takes the **catalog** Ref from the source root and keeps the **records** Ref, plus its own changes: the intent, a receipt and an audit row. It gets a new, higher revision and commit ID, and raises `restore_generation` |
| 5. Reopen | Every table that the restored catalog contains is reopened in bounded steps. Tables that it does not contain stay closed |

After the freeze and before any owner is fenced, check the guard of every table in the
source revision. If one is released, reject the restore, name the tables and reopen
admission. A create that was still hidden in the source and later cancelled is treated
as absent. The guard check on each access remains.

Step 2 also checks the current approval of each placement and the data that each table
needs, with the same result if one fails. The freeze keeps the answers valid until
step 4.

Only step 4 has a fixed size. The others take work for every affected table. Success is
reported or replayed only after step 5 is done for every required owner. A crash
resumes from the intent. The source root must still be readable, and the intent
protects it like a pin. The reused pages
keep their Refs, and coverage from revision 0 keeps them findable.

- Every version that a client can send back in a precondition contains both
  `restore_generation` and the cell's generation. A version from an earlier restore
  generation is refused.
- An attempt records the restore generation it pinned. It must not pin a HEAD of a
  later generation and publish.
- A restored table row is usable only if its guard has the same table ID, is active and
  is not released. Otherwise access is refused.
- A table that the restore removes loses its name and stays closed. It keeps its
  guard, format state, path and data. Only a later command can release them.
- The engine provides step 4. Items 3.0 and 3.7 build the others.

## 11. Rows, receipts and audit rows

The encodings are fixed here. Every value is one JSON object that starts with its
version.

**Object row and name row**, in the catalog tree:

```text
object = {"version":1|2,"id":string,...}
name   = {"version":1,"id":string}
```

An object row keeps the form that the older catalog format has for a catalog, schema or
table, so that both formats share one interpreter. Version 2 adds the owner at the
creation or at the last write of the row. It is information only. A name row holds only
the ID of its object.

**Object guard**, the value of `guard/<kind digit>/<ID>` for a catalog (1) or a schema (2):

```text
{"version":1,"owner":string,"state":"active"|"dropped"|"released"}
```

- `active`: in use. `dropped`: the name is gone, and old revisions and a restore can
  still need the object. `released`: nobody can use the object again in any revision.
- A create writes `active` with its caller as the owner. Only a command that changes
  this object writes its guard again. A create below it only reads the guard.
- The guard of a table (3) also has the fields of section 5. Its encoding is fixed with
  the first command that writes a table, before any is stored.

**What a create writes.** Creating a catalog or a schema writes exactly these cells and
changes no cell that exists: the object row, its name row, its guard, a receipt if the
request has a key, and the audit row. There is no write to the parent, no counter and no
summary row.

**Receipt**, the value of `receipt/<key>/<principal digest>`:

```text
{"version":1,"key":uuid,"principal":string,"family":string,
 "request_digest":digest,"commit_id":digest,"revision":u64,"command":u8,
 "restore_generation":u64,"target":string,"replayable_until_ms":i64,
 "result":{"type":string,"body":JSON object|null}}
```

- `key` is the caller's canonical UUIDv7. It comes first in the row key, so new
  receipts are near each other and share pages.
- The principal digest has the domain `principal` and covers the principal's bytes.
  Because it is part of the row key, two callers can use the same UUID, and neither
  can see or block the other.
- `family` and `request_digest` are bound in the row. The same caller with another
  family or body gets a conflict. Such a request is authorized like a new one, on its own
  target, before it learns of the conflict. The scope is bound by the page digests.
- `target` is the immutable object on which the original request was authorized, as
  type and ID. A replay is authorized on that object, even if its name now belongs to
  another one. Returning the body requires current visibility of the created
  object by its own immutable ID. If only the target is authorized, return
  `{"status":"committed","replayed":true}` with no body fields from the object.
  The same check applies to recovery without a key.
- `result` is the complete response, frozen when the command ran. An authorized
  replay returns those bytes without rebuilding them. `type` includes the version of its encoding: `catalog.v1` and
  `schema.v1` are the JSON bodies of the API, byte for byte, and leave out an absent
  `description`. There are three forms:

  | Form | `body` | Cell `object` |
  |---|---|---|
  | The row fits in 2,048 bytes | The response | None |
  | It fits without the table columns, and those are a large value | The response without its columns | The same `table-columns.v1` value that the table's format state uses. Nothing is copied |
  | Otherwise | `null` | One large value of type `receipt-result.v1` with the complete response |

- A private receipt lookup may precede authorization to identify the original
  target. Authorize before disclosing the result, a key conflict or existence.
  A request can start new work only in the absence of a receipt or another
  durable binding of an earlier attempt.
- A key without a receipt is admitted only while its own time is inside the admission
  window of ADR-049 section 7. A receipt is kept until no server can still admit its
  key and every attempt for it has settled.
- `expires_at_ms` of the cell equals `replayable_until_ms`. Until item 1.1c sets the
  numbers, this is 24 hours after the first attempt. A key without a receipt is admitted
  from 23 hours before the server time to 5 minutes after it.
- Until large values exist (item 1.2), only the first form is written. If a request has
  a key and its receipt does not fit in 2,048 bytes, it is refused before any write, as
  permanent.
- A request without a key gets no receipt. The server does not invent one. Its response is
  stored nowhere, so this limit does not apply to it.

**Request digest.** The digest with the domain `request` over

```text
{"family":string,"input":{...}}
```

`input` has every value of the request that can change its result, as the caller sent
it: names and not the IDs they resolve to, and preconditions. Keys are in ascending byte
order on every level. An absent value is left out and never written as `null`, so a field
that a later server adds does not change the digest of a request without it. The caller,
the idempotency key, the request ID and the ID that the server draws for a new object
are not in it.

**Operation ID.** It names one operation across all its attempts and HTTP requests.

- With a key: take the first 16 bytes of the digest with the domain `operation` over
  `["<key>","<principal>"]`, then set the version to 8 and the variant bits as RFC 9562
  requires. Two callers with one key have two operation IDs.
- Without a key: a random UUID (version 4), drawn once for the request.

**Audit row**, the value of `audit/<revision>/<command>`:

```text
{"version":1,"commit_id":digest,"revision":u64,"command":u8,
 "restore_generation":u64,"receipt":uuid|null,"operation_id":uuid,
 "principal":string,"family":string,"request_id":string,
 "request_digest":digest,"occurred_at_ms":i64,"identity":string,
 "permissions":{"sequence":u64,"event_id":string},
 "decisions":[Decision, ...]}
Decision = {"id":string,"at_ms":i64,"securable":string,"privilege":string,
            "allow_via":string,"reason":string}
```

- `identity` is the tenant identity revision. While a server does not read tenant
  identity it writes the fixed value `unchecked`. The gate for making this format the
  default must refuse a server that still writes `unchecked`, and such a row never
  counts as proof that the caller was active.
- `permissions` is the ledger prefix that
  the decision used. There is at least one decision, and all are allows, because a
  refused command publishes nothing.
- Everything is structured JSON. No part is a list of byte numbers.
- The exact identity for delivery and removal is the commit ID and the command
  number. Delivery reads rows in key order, which is commit order.

A cleaning step goes through audit rows in order. An audit row and the receipt that it
names are removed in **one commit**, when the delivery is confirmed **and** the receipt
may expire: its time has passed and no attempt for it is unresolved. Until then both
stay, also when the audit row is already delivered. Without a receipt, the delivery is
enough. Cleaning is an ordinary commit in the records tree only.

**Nothing changes a stored receipt or audit row.** Their input is the frozen request, its
own decision, and the place of the command: commit ID, revision and command number. All
are fixed when the command is staged. A later command of the same revision gets another
number and cannot write these cells (section 8). A command that is excluded leaves no
cell. If the write does not happen, every record is made again from the new place.

**Sizes.** These limits apply to the length after JSON encoding: `principal` 256;
`target` and `securable` 138; `event_id` 128; `family`, `request_id`, `identity`,
`reason` and a result `type` 64; `privilege` and `allow_via` 32; a decision `id` 26.

- A receipt has at most 940 bytes without its `body`, so a response of up to 1,108 bytes
  is always inline. With names as they are today, about 1,600 bytes fit.
- An audit row never uses a large value. It has at most 1,113 bytes without decisions
  and 387 for each one. Two always fit. With IDs and names as they are today, one
  decision takes about 200 bytes, so four fit. Present commands make one. A command
  whose audit row would be larger is refused before any write, as permanent.

### Example

`alice` creates the schema `raw` with the comment `the "raw" data` in the catalog `sales`,
with the scope and allocation of the example in section 13. It is command 0 of revision 7
and its attempt is `000000000000000000000000000000b7`. The server time and the time in the
key are 1766000000000.

Request: `{"family":"create_schema","input":{"catalog":"sales","description":"the \"raw\" data","name":"raw"}}`

| Item | Value |
|---|---|
| Request digest | `5760995ae2369be8c10db3b2de63bfd90e9056c93e90b03260b7209a7971bc5b` |
| Principal digest | `2e378933400320a711b5f8c73dbfc4b707562743c45dde565e034efeeb0be0b0` |
| Operation ID | `5d8860f2-b0e9-8c0a-8daf-60695739fb79` |
| Name row `kv/020230313866303030302d303030302d373030302d383030302d30303030303030303030633100007261770000` | `{"version":1,"id":"019b2dcd-7c00-7000-8000-0000000000d1"}` |
| Guard `guard/2/019b2dcd-7c00-7000-8000-0000000000d1` | `{"version":1,"owner":"alice","state":"active"}` |

Receipt, `receipt/019b2dcd7c00700080000000000000aa/<principal digest>`, 635 bytes:

```text
{"version":1,"key":"019b2dcd-7c00-7000-8000-0000000000aa","principal":"alice","family":"create_schema","request_digest":"5760995ae2369be8c10db3b2de63bfd90e9056c93e90b03260b7209a7971bc5b","commit_id":"b765e1a20b95632148bf7234094e77337127fef18482ffcd3f5cd651b92f87ff","revision":7,"command":0,"restore_generation":0,"target":"CATALOG:018f0000-0000-7000-8000-0000000000c1","replayable_until_ms":1766086400000,"result":{"type":"schema.v1","body":{"id":"019b2dcd-7c00-7000-8000-0000000000d1","catalog":"sales","name":"raw","description":"the \"raw\" data","created_at":"2025-12-17T19:33:20+00:00","updated_at":"2025-12-17T19:33:20+00:00"}}}
```

Audit row, `audit/00000000000000000007/00`, 738 bytes:

```text
{"version":1,"commit_id":"b765e1a20b95632148bf7234094e77337127fef18482ffcd3f5cd651b92f87ff","revision":7,"command":0,"restore_generation":0,"receipt":"019b2dcd-7c00-7000-8000-0000000000aa","operation_id":"5d8860f2-b0e9-8c0a-8daf-60695739fb79","principal":"alice","family":"create_schema","request_id":"019b2dcd-7c00-7000-8000-0000000000e1","request_digest":"5760995ae2369be8c10db3b2de63bfd90e9056c93e90b03260b7209a7971bc5b","occurred_at_ms":1766000000000,"identity":"unchecked","permissions":{"sequence":9,"event_id":"event-9"},"decisions":[{"id":"01KCPWTZ000000000000000000","at_ms":1766000000000,"securable":"CATALOG:018f0000-0000-7000-8000-0000000000c1","privilege":"CREATE_SCHEMA","allow_via":"v2","reason":"requirements_satisfied"}]}
```

An independent encoder makes these rows in `crates/arco-catalog/vectors/indexed-records-v1.json`.

## 12. Limits

| Limit | Value |
|---|---|
| Scope | 256 bytes |
| Key | 640 characters |
| Inline value | 2,048 bytes before base64 |
| Object names in the catalog | 255 bytes |
| Large value object | 4,194,304 bytes with its frame |
| Table columns | 4,177,920 bytes, which leaves 16,384 for the rest of a response that contains them |
| Large values written per command | 2: columns and response |
| Units per command, both trees together | 16. An insert or update is 1 unit, a removal is 2. A second change to one key counts again |
| Different keys read or written per command | 32. A removed key counts twice |
| Commands per revision | 64, and the joining rule below |
| Cells in each tree | 16,000,000 |
| Packs in the checkpoint | 2,097,152 |
| Tree level | 7, which is 8 pages from root to leaf |
| HEAD | 262,144 bytes, 65,536 of metadata, 512 pages, 8 recent roots, 16 packs |
| Pack | 4,194,304 bytes, 98,304 of index, 900 pages, 64 roots |
| Pack checkpoint object | 1,048,576 bytes |
| Permission checkpoint | 1,048,576 bytes including its envelope, 4,096 projected rows, at most 8 later events |

An object takes 2 cells in the catalog tree and at most 3 in the records tree (guard,
format state and path of a table), so the format holds at least 5,000,000 objects. This is a limit of the
encoding. Only the sizes that tests cover are claimed to work.

A request above a per-command limit is refused before any write, as permanent. A
full HEAD, tree or checkpoint is refused as temporary. The two are different errors.

**Columns.** All columns of a table are one value in its format state row. It is inline
while the row fits in 2,048 bytes, otherwise one large value of type
`table-columns.v1`. There is no cell for each column, so a table with 1,000 columns
is still one unit. A table whose columns pass 4,177,920 bytes is refused as permanent.

**Uploads per commit.** Only the columns and a response can become large values. Any
other row above 2,048 bytes, for example one with very long properties, is refused
before any write, as permanent. A commit uploads up to two large values for each of its
commands, at most one pack, and HEAD. Large values and the pack do not depend on each
other and are sent at the same time. There are never more than two steps in sequence:
the immutable objects, then HEAD.

**Units in practice.** Create schema: object, name, guard, receipt, audit = 5.
Create table: also format state and path = 7. Rename: object, remove name, new name,
receipt, audit = 6. Drop: remove object, remove name, guard, receipt, audit = 7. A
create in several steps also writes its intent.

### Read budgets

Each kind of read has its own budget. HEAD reads are not included.

| Kind | Budget | At the limit |
|---|---|---|
| Point: each command of a revision, or one lookup of up to 32 keys | 1,024 reads, 58,720,256 bytes | Cannot be reached by valid trees, see below |
| Cold permission load | One selected checkpoint, its own ledger slot and at most 8 later slots, or up to 9 slots from the start. Bootstrap proof (up to 64 events) and pending witness proofs are separate. Each slot can require several storage reads | Refuse an unprovable or over-limit selection |
| Range: one page of a list | 256 reads, 16,777,216 bytes | Returns the rows so far and a cursor. One key costs less than the budget, so each page makes progress |
| Large values: one command or request | 4 objects, 16,777,216 bytes. A replay needs at most one | Refused before the first read, because the sizes are in the references. A list does not read them |
| Recovery: one unclear commit | 1 proof pin, then a separate disclosure pin after settlement, with a fresh point budget for each command. A changed selection can require another disclosure check | Outcome stays unclear |
| Maintenance: one checkpoint | 4 reads, 128,742 bytes. Writes at most 8 pages, 257,484 bytes | - |
| Maintenance: one consolidation of packs in HEAD | 16 reads, 4,718,592 bytes, to find the first pair whose union meets every pack limit: indexes, or whole small packs. Then 2 reads, 8,388,608 bytes, for the two packs, which can share pages. Writes one pack | Refused as temporary if no pair fits |
| Maintenance: one consolidation in the checkpoint | 12 reads, 8,714,366 bytes: 2 packs and 10 checkpoint pages. Writes one pack and at most 10 pages, 325,758 bytes, in one checkpoint object | Pairs whose union passes a pack limit are left alone |

The 10 checkpoint pages are the root and 3 on each of the 3 levels below it. The same
number is written, because joining and sharing never leaves more pages than it read.

A point lookup of more than 32 keys is split by the caller at the same revision.

### The largest command fits

Sizes at the longest key and largest integers, which the format tests must compute
again: leaf entry 3,645 bytes, child Ref 1,452, branch with 16 children 23,247, root
3,075, PackRef 297, Pointer 236, directory entry 73. The first five include their
comma where they have one.

**Depth.** Non-root leaves have at least 4 cells, branches 8 children, and the root
2. A tree of level 8 has at least 2 x 8^7 x 4 = 16,777,216 cells, above the limit.
So the level is at most 7, and no command can raise it further.

**Pages written.** A unit changes at most one page on each level: an insert changes
one page, which may be cut in two, and a removal changes two siblings and counts as
two. The bytes of a cut page stay the same apart from the new wrapper. The table
charges this wrapper (16 bytes) and one more child Ref to every unit on every level,
and to both trees a cut of the root and a new root above it.

| Part | Bytes |
|---|---|
| Leaves: 16 x (32,768 + 3,645 + 16) | 582,864 |
| Levels 1-6: 96 x (23,247 + 1,452 + 16) | 2,372,640 |
| Two roots: 2 x 23,247, 16 more Refs, and two new roots | 75,598 |
| **Largest command** | **3,031,102** |

It has at most 2 x 16 x 7 + 6 = 230 pages. The writer reserves 3,145,728 bytes.

**Object.** A pack has 4,194,304 - 98,304 = 4,096,000 bytes for pages. The recent
pages take less than 262,144. That leaves 3,833,856, so the largest command fits
whatever HEAD holds. With 512 recent pages it has at most 742, below 900. The index
needs at most 93,764 bytes with 900 pages, 9 roots and the longest scope.

**HEAD afterwards.** With 16 packs, a checkpoint, no recent roots and no pages, HEAD
has at most 9,201 bytes for incarnation 1 (9,220 with a full-width incarnation).
This includes up to 305 bytes for the optional permission checkpoint reference
and its comma. The first metadata limit reached turns the commit into a packed
one.

**Groups.** A further command joins a revision only while recent and staged pages
together have at most 950,272 bytes and 670 pages. A largest command then still fits.

**Every output is checked before the first upload.** The writer renders HEAD, the pack,
the checkpoint object and each large value completely and checks each limit. A commit
that does not fit has sent nothing.

**Capacity is reserved before a command is admitted.**

- *Packs.* Maintenance leaves one of the 16 places free and starts before it is used.
  If all are used, a commit that needs one is refused as temporary. The root is never
  stuck: a checkpoint needs no free place, only makes HEAD smaller, and frees up to 16.
- *Checkpoint.* The `count` in HEAD is used only after the checkpoint page it points to
  was read and its entries add up to it. A server does this once for each checkpoint.
  A new pack is admitted only if this count plus the packs
  in HEAD, including the new one, is at most 2,097,152. So every pack in HEAD has a
  place in the checkpoint. When this is reached, commits that need a pack are refused
  as temporary. Consolidation of neighbouring packs frees places in steps that are
  each bounded as above. If no neighbours fit together, the root waits until history
  expires. Reads and outcomes keep working.
- *Trees.* At 16,000,000 cells, commands that add cells are refused as temporary.
  Commits that only remove cells still run.

**Point reads.** 32 keys in two trees of 8 levels need at most 2 + 32 x 7 = 226
pages. A removal needs a sibling on each level and counts as two keys. Each page may
be in a different pack: 226 index reads. A pack that is read whole takes one
read, and all whole packs of an operation together at most 3,145,728 bytes. Added in full
to the table, this gives 55,905,832 and stays within the budget. In the checkpoint, level 2 has at most 9
pages, because each holds at least 64^3 packs. So the paths have at most
1 + 9 + 226 = 236 branches and 226 leaves.

| Reads | Count | Bytes each | Bytes |
|---|---|---|---|
| Pages | 226 | 65,536 | 14,811,136 |
| Pack indexes | 226 | 98,304 | 22,216,704 |
| Checkpoint branches | 236 | 30,234 | 7,135,224 |
| Checkpoint leaves | 226 | 38,040 | 8,597,040 |
| **Total** | **914** | | **52,760,104** |

One key needs at most 41 reads and 2,129,018 bytes. Pages are charged at the size that
a reader accepts, not the 32,768 bytes that version 1 writes. These figures prove a
bound. They are not expected costs, and tests report the real counts.

## 13. What each step writes

PR A writes and reads the complete HEAD, page, pack, checkpoint and token
encodings. Reserved parts have their final encoding now. A PR A reader obeys them
or refuses them, and a PR A writer carries them forward. The optional permission
checkpoint extends the original HEAD encoding under the rollout rules in section 4.

| Part | PR A | Later |
|---|---|---|
| `allocation` | Writes the real operation ID of the allocation and incarnation 1 | PR B: every caller passes the identity it expects, and a mismatch is refused |
| `mode`, `write` | Final | - |
| `restore_generation` | Writes 0, carries any value | Restore (3.7) raises it |
| `permissions` | Writes `null`, carries any value | PR B writes the settled prefix, and catalog routes refuse `null`. A request loads exactly the prefix of its pinned HEAD: later ledger entries grant nothing. A running server never accepts an older HEAD (section 4) |
| `permission_checkpoint` | Absent | The administrative publisher selects a bounded projection for long prefixes. Earlier readers refuse the field |
| Tenant identity check at admission, and again before the answer after a new HEAD pin (section 5) | Not implemented. The server has no loader for the tenant authority | 1.3 and 1.5 add both checks, before the indexed path becomes the default |
| Two trees in each root | Final. The engine writes both and can select an earlier catalog tree | PR B puts each family in its tree. 3.0 and 3.7 build the other restore steps |
| `history.oldest` | Writes 0, refuses reads of older revisions, carries any value | 1.1b raises it |
| `history.retention_ms` | Writes the default | 1.1b |
| Packs without old roots | Reads them | 1.1b and 1.1c write them |
| Packed commits, splitting by bytes, two commands per revision | Final | 1.1c measures them and adds packing by bytes, consolidation inside the checkpoint, and cleaning |
| Removing a key | Final, with joining and sharing of siblings | 1.2 uses it in commands |
| Large values | Checks the reference. Refuses to return such a row, as unsupported | 1.2 |
| Tokens | Encoding, checks and expiry rule. Issuing needs clock evidence that nothing can create yet | PR B gives the engine its key interface; 1.1b adds the clock check; 3.6 adds the setting for keys together with the API |
| Receipts, audit rows and other row values | Opaque bytes to the engine | PR B writes them for catalogs and schemas, as in section 11. Its audit rows have the identity `unchecked` until 1.3 and 1.5 |
| Capture records | Moves the path | PR B |

Leaving these for later cannot break stored data. A field with a value of 0 or
`null` stays valid when a later step writes another value. Large values are a cell
form that no PR A root contains. Receipts and audit rows are cell contents and
do not affect how a tree is read. Roots made between PR A and PR B are the one
exception: they contain present-day receipts and must be recreated. Only test code
makes such roots.

A later HEAD version, for example for a write-ahead log, can carry `current`,
`packs`, `checkpoint` and `history` over unchanged. Tokens and receipts name a
revision and a commit ID, so they still resolve.

### Example

Scope `tenant=acme/metastore=main`, allocation
`018f0000-0000-7000-8000-000000000001`, attempt
`000102030405060708090a0b0c0d0e0f`, time 1766000000000, new root with two empty trees:

| Item | Value |
|---|---|
| Page | `{"leaf.v1":[]}`, 14 bytes |
| Page digest | `1dc32cebf19899395128c5ac42131cf189a325b74d1ca66682b399c6398c97dc` |
| Commit ID | `656336046d3e5f0b940fef0ec67ee4bf230e96ce46c18651cfa4989e01d90993` |
| HEAD | 1,287 metadata bytes, 1,317 bytes in total |
| Plain SHA-256 of HEAD | `93c1d4e46ae16b7d04f1020ceb5377c58dfa00abc41874f84a2191c711815a53` |
| Token tag, key bytes 00 to 1f, expiry 1768592000000 | `awQRzYswWe2Q4io6UyjRu3jnBVFwusnGZ6D1EV-0ivA` |

## 14. Notes on ADR-049

**Needs a change in the ADR**

1. *A deleted key is stored as a cell without a value* (section 3), and *deleted cells
   leave the tree by an ordinary commit* (section 5). This format removes the cell at
   once. Section 5 above gives the reason. An emptiness check is one search.
2. *Keys keep the present hexadecimal form* (section 4). Only the catalog tree does.
   Hexadecimal doubles a governed path, and a hash of it would lose the search for
   overlapping paths.

**Readings, now decided**

3. *Check before the HEAD write* (section 3). A success reply is trusted only when the
   provider checked the exact body. Otherwise the object is read back.
4. *Index from page digest to location* (section 3). The index key is revision and
   digest. An index by digest alone needs one entry for each page ever kept, in
   random order. This one needs one entry for each pack, and it is appended in
   order. The place still does not affect any digest.
5. *Changed pages go to one object* (section 3). That object also takes the recent
   pages that are already in HEAD. They would move to a pack soon anyway, and it
   avoids a second kind of object and lookup.
6. *A write that would not change HEAD is not sent* (section 2). Because of
   `write.sequence` every write changes HEAD, so this means: a commit without a
   changed cell and maintenance without work are not sent.

**Stricter than the ADR**

7. One cell is written by at most one command of a revision.
8. The key limit falls from 1,024 to 640. Longer governed paths are refused.
9. `retention_ms` is stored and can only be raised.
10. Owners, storage access, bindings and table columns are in the records tree. The
    ADR asks that a restore keeps current permissions. An owner has access, so an owner
    in the catalog tree would return with the old content. Old columns would not match
    the table's settled data.
11. Audit rows have a fixed largest size and are never stored outside the tree. They
    stay as long as their receipt, also after delivery.

**Costs to know**

12. A packed commit uploads up to 256 KiB of recent pages again.
13. A read of a page in a cold pack also reads that pack's index, up to 96 KiB, or the
    whole pack, up to 320 KiB.
14. The guard adds one cell to each create, and a table also has a format state row.
15. A response that is stored whole can repeat columns that the table also has.
16. The last superseded revision of an idle root stays readable longer than promised.
