# Indexed Catalog Format, Version 1

> Status: Draft for review. Implements the format rules of
> [ADR-049](../adr/adr-049-indexed-catalog-authority.md).
> Implementation status: none. The engine on main still writes the experimental
> format. Existing roots are recreated, not migrated.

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
- A checkpoint is an ordered list of packs, stored as a small tree.

## 2. Common encodings

**JSON.** Compact, UTF-8, no insignificant whitespace, fields in the order shown
here, every field present, absent values written as `null`. Map keys are in
ascending byte order. Integers are unsigned decimal unless stated. A reader must
refuse unknown, missing or repeated fields, and must refuse metadata or a page
whose bytes differ from its own re-encoding.

Every string in this format, including keys and event IDs, consists of the
characters 0x21 to 0x7e without `"` and `\`. No escape ever occurs, and a reader
refuses one. Row values are arbitrary bytes and are stored in base64. The JSON
inside receipts and audit rows can contain any text. There the only escapes are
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
`checkpoint-page`, `value`, `commit` and `read-token`. A digest
therefore proves scope and type as well as content.

**Object ID and attempt ID.** 128 random bits as 32 lowercase hexadecimal
characters. An ID is drawn for each attempt and never used twice. A second try of
the same command is a new attempt, also when it uses the same HEAD version.

**Frame.** Every stored object except a capture record starts with:

| Bytes | Content |
|---|---|
| 0-7 | Magic: `ARCOHEAD`, `ARCOPACK`, `ARCOCKPT` or `ARCOVALU` |
| 8-11 | u32be version, 1 |
| 12-15 | u32be length of the metadata |
| 16- | JSON metadata, then the payload |

**Base.** The metadata of a pack, checkpoint object and large value contains
`"base"`: the `write.sequence` of the HEAD that the attempt had pinned. Only the
HEAD write with sequence `base + 1` can be the first to select the object.
Section 8 uses this to decide when an unused object is safe to delete.

**Page directory.** `"pages":{"<digest>":<byte length>,...}`. The payload is the
pages in directory order without gaps, so a page's offset is the sum of the
lengths before it. The lengths must add up to the payload length exactly.

## 3. Names and versions

All names are relative to the authenticated scope. `<id>` is an object ID.

| Object | Name | Version is in |
|---|---|---|
| HEAD | `indexed/head` | frame |
| Pack | `indexed/packs/<id>` | frame |
| Checkpoint object | `indexed/checkpoints/<id>` | frame |
| Large value (written from item 1.2) | `indexed/values/<id>` | frame, and `type` for the content |
| Capture record (reserved, PR B) | `indexed/captures/<digest>` | record |
| Page | none, it is always inside another object | tag, for example `leaf.v1` |
| Read token | none, prefix `arcoread1.` | prefix |
| List cursor (reserved, item 2.2) | none, prefix `arcolist1.` | prefix |

Object names carry no format version. This matters for HEAD: a later version must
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
 "history":{"oldest":u64,"retention_ms":u64},
 "current":Root,
 "recent":[Root, ...],
 "packs":[PackRef, ...],
 "checkpoint":null | Pointer,
 "pages":{digest:length, ...}}
```

`permissions` belongs to HEAD and not to a root. One HEAD write may change it alone
or together with a new revision, so a permission change and catalog rows can be
published at once.

| Field | Meaning |
|---|---|
| `allocation` | The identity that the allocation record gives this root. `id` is a lowercase hyphenated UUID and is never reused. `incarnation` starts at 1 and would rise if the backing storage were replaced, which version 1 does not support |
| `mode` | How commits are published. One value |
| `write.sequence` | 1 in the first HEAD, then exactly one more in every HEAD write of any kind |
| `write.attempt` | ID of the attempt that wrote this HEAD |
| `restore_generation` | 0, then one more for each restore |
| `permissions` | Last entry of the settled permission ledger prefix. The pair is how the ledger identifies an entry, and ledger entries are created once. `event_id` is 1 to 128 printable ASCII characters. `null` means that no prefix is selected, and then no request may be admitted |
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

**Carry-forward.** Every HEAD writer copies the fields it does not mean to change.
A writer must refuse a HEAD whose fields it cannot carry forward.

## 5. Trees and pages

### Pages

```text
{"leaf.v1":[[key,Cell], ...]}        0 to 16 entries
{"branch.v1":[Ref, ...]}             1 to 16 children
```

**Ref:** `{"digest":digest,"bytes":u64,"level":u8,"count":u64,"revision":u64,
"first":key,"last":key}`. `digest` uses the domain `page`. `count` is the number
of cells below. `revision` is the revision that created the page. Leaves have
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
| Catalog | Catalog, schema or table row. A table row contains all columns | `kv/` hex(1, kind, ID) | 83 |
| Catalog | Name of a catalog, schema or table | `kv/` hex(2, kind, parent ID, name) | 597 |
| Records | Receipt | `receipt/<32 hex of the UUID key>` | 40 |
| Records | Audit row | `audit/<revision, 20 digits>/<command, 2 digits>` | 29 |
| Records | Object guard | `guard/<kind digit>/<ID>` | 136 |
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
withdrawn, or free storage that is still in use.

- An **object guard** is written when a catalog, schema or table is created. It
  holds the current owner and, for a table, its placement, publication fence and
  release state. Authorization reads the owner from here. An owner in a catalog row
  is information only. A drop marks the guard and does not remove it.
- A **path** row stays until the table's data is released, also after a drop or a
  restore that removes the table's name. Another table cannot take the path.

**Governed paths.** The path is the canonical URI with a final `/`. Each byte is
encoded alone:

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

*Overlap checks take two searches.* Paths within one family never contain each
other. If A contains P, then every key between A and P also starts with A. So the
only possible ancestor of P is the nearest key before it, and the only possible
descendant needed is the nearest key after it. No read per path segment is needed.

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
without gaps. A page has at most 65,536 bytes and level at most 3. A checkpoint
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
shared as in section 5. A tree of level 4 would then have at least 64^4 = 16,777,216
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
3. Read the pack index with one range read of `index_bytes`, and check it.
4. Read the page with one range read, and check it against the Ref.

A page missing from the chosen place is corruption. There is no fallback. A cold
page costs at most 4 checkpoint reads, 1 index read and 1 page read. An old root
is found in the same way: its revision chooses the pack, and the pack index
contains the root.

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

| Reply | Next step |
|---|---|
| Success, and the backend states that the provider checked the body | Continue |
| Success, without that statement | Read back and compare, as in the next line |
| Lost, or already exists | Read at most `bytes + 1` bytes by name and compare all of them. Equal: continue. Different: stop, corruption |
| Lost, and the object is missing | Send the same create once more, then apply this table again. If it is still unclear, stop |

The storage backend has one property, "a successful write proves the exact body",
which is false by default. The S3 backend states it only when its client signs the
payload, because S3 then compares the body with the signed hash. With unsigned
payloads configured, or behind a wrapper that does not pass the property on, the
writer reads back. Nothing has to be refused at startup, and a missing statement is
always safe.

Every stop here is before the HEAD write, so the command is certainly **not
published** and is reported that way. A late upload can leave an unused object. No
other attempt uses its name.

### Writing HEAD

Each conditional HEAD write is sent once. The client does not repeat it by itself.

| Reply | Outcome |
|---|---|
| Success | Published |
| The provider refused the condition | Not published by this attempt |
| Anything else | Unclear. Read HEAD again |

**Commit or restore, unclear.** The attempt's commit ID decides:

- HEAD still has the pinned version: still unclear, a delayed write can land.
- The root at the attempt's revision has the attempt's commit ID: published.
- That root has another commit ID, or HEAD has another version and its revision is
  still lower: not published, and it never will be.
- The attempt's revision is older than `history.oldest`: still unclear.

This does not replace ADR-049 section 2. Each command is authorized again and its
receipt is looked up before anything runs again.

**Maintenance, unclear.** Packing, checkpoints and consolidation have no commit ID.
The write is proved done if HEAD's `write.attempt` is this attempt, or if the object
it created is selected for its range, in HEAD or in the checkpoint. It is proved not
done if HEAD has sequence `base + 1` from another attempt. Later maintenance can
replace the result before anyone looks, so neither may be provable. The outcome
then stays unknown. That is harmless, because maintenance changes no catalog state:
the server plans again from a fresh HEAD with new object names and leaves the old
objects alone.

### When an object may be deleted

Nothing is deleted in version 1 until item 5.2 is built. These rules are fixed now
because they depend on the format. All must hold. Age alone is never a reason.

1. **No attempt can still select it.** HEAD's `write.sequence` is higher than the
   object's `base`. The HEAD that its attempt had pinned is then gone, and that
   attempt's write can never match again. This needs no list of attempts.
2. **Nothing selects it.** It is not reachable from HEAD, a retained root, a durable
   pin, a capture or an outcome that must still be answered. This is checked on a
   HEAD read after rule 1 was seen to hold.
3. **No admitted reader needs it.** Readers that pinned an older HEAD are finished or
   protected. How this is proved is part of item 5.2.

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
4, so that an old key can stay valid until its tokens expire.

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

So `history.oldest` may become n only when this holds for n-1.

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

## 10. Restore

A restore is one ordinary commit with an exact HEAD write. It

1. takes the **catalog** Ref from the root of a readable earlier revision,
2. keeps the current **records** Ref and adds only its own receipt and audit row,
3. gets a new, higher revision and commit ID, and raises `restore_generation`.

Its size does not depend on the size of the catalog. Current receipts, undelivered
audit rows, owners, storage access and path protection stay as they are. The reused
pages keep their Refs, and coverage from revision 0 keeps them findable.

- Every version that a client can send back in a precondition contains both
  `restore_generation` and the cell's generation. A version from an earlier restore
  generation is refused.
- An attempt records the restore generation it pinned. It must not pin a HEAD of a
  later generation and publish.
- A table's data commits are bound to its guard and the restore generation, so
  commits from before the restore do not pass. Settling writers that are already
  running is item 3.0 and comes before the restore is selected.
- A restored table row is usable only if its guard still holds the same table ID and
  its data is not released. Otherwise access is refused.
- A table that the restore removes keeps its guard and path. Its data can be released
  only by a later command.

## 11. Receipts and audit rows

PR B writes these. The encodings are fixed here.

**Receipt**, the value of `receipt/<key>`:

```text
{"version":1,"key":uuid,"principal":string,"family":string,
 "request_digest":digest,"commit_id":digest,"revision":u64,"command":u8,
 "restore_generation":u64,"replayable_until_ms":i64,
 "result":null | {"type":string,"body":JSON object}}
```

- `key` is the caller's canonical UUIDv7. Its time order keeps new receipts next to
  each other, so that they share pages.
- `principal`, `family` and `request_digest` are the binding. A retry must match all
  three. Each mismatch gives the same conflict error, so it does not show whether
  the command ran. The scope is bound by the page digests.
- `result` is the frozen response. If the row would pass 2,048 bytes, `result` is
  `null` and the cell's `object` has the same JSON object, with type
  `receipt-result.v1`. `null` without an object is corruption.
- `expires_at_ms` of the cell equals `replayable_until_ms`.
- A request without a key gets no receipt. The server does not invent one.

**Audit row**, the value of `audit/<revision>/<command>`:

```text
{"version":1,"commit_id":digest,"revision":u64,"command":u8,
 "restore_generation":u64,"receipt":uuid|null,"operation_id":uuid,
 "principal":string,"family":string,"request_digest":digest,
 "occurred_at_ms":i64,"identity":string,
 "permissions":{"sequence":u64,"event_id":string},
 "decisions":[Decision, ...]}
Decision = {"id":string,"at_ms":i64,"request_id":string,"securable":string,
            "privilege":string,"allow_via":string,"reason":string,
            "operation":string}
```

- `identity` is the tenant identity revision and `permissions` the ledger prefix that
  the decision used. There are 1 to 8 decisions, all of them allows, because a refused
  command publishes nothing.
- If the row would pass 2,048 bytes, `decisions` is empty and the cell's `object` has
  the array, with type `audit-decisions.v1`.
- Everything is structured JSON. No part is a list of byte numbers.
- The exact identity for delivery and removal is the commit ID and the command
  number. Delivery reads rows in key order, which is commit order.

A cleaning step goes through audit rows in order. It removes a row when its delivery
is confirmed, and with it the receipt named in `receipt` when that has expired and no
attempt for it is unresolved. An audit row whose receipt cannot go yet also waits, so
no second search is needed. Cleaning is an ordinary commit in the records tree only.

`principal` has at most 256 bytes. `family`, `privilege`, `operation`, `allow_via` and
`reason` have at most 64 each.

## 12. Limits

| Limit | Value |
|---|---|
| Scope | 256 bytes |
| Key | 640 characters |
| Inline value | 2,048 bytes before base64 |
| Object names in the catalog | 255 bytes |
| Large value object | 4,194,304 bytes with its frame |
| Large values written per command | 2 |
| Units per command, both trees together | 16. An insert or update is 1 unit, a removal is 2 |
| Different keys read or written per command | 32. A removed key counts twice |
| Commands per revision | 64, and the joining rule below |
| Cells in each tree | 16,000,000 |
| Packs in the checkpoint | 2,097,152 |
| Tree level | 7, which is 8 pages from root to leaf |
| HEAD | 262,144 bytes, 65,536 of metadata, 512 pages, 8 recent roots, 16 packs |
| Pack | 4,194,304 bytes, 98,304 of index, 900 pages, 64 roots |
| Checkpoint object | 1,048,576 bytes |

A catalog object takes 2 cells in the catalog tree and one guard in the records
tree, so the format holds more than 5,000,000 objects. This is a limit of the
encoding. Only the sizes that tests cover are claimed to work.

A request above a per-command limit is refused before any write, as permanent. A
full HEAD, tree or checkpoint is refused as temporary. The two are different errors.

**Columns.** All columns of a table are one value in the table row. It is inline
while the row fits in 2,048 bytes, otherwise one large value of type
`table-columns.v1`. There is no cell for each column, so a table with 1,000 columns
is still one unit. A table whose columns pass 4 MiB is refused as permanent.

**Units in practice.** Create schema: object, name, guard, receipt, audit = 5.
Create table also writes a path = 6. Rename: object, remove name, new name, receipt,
audit = 6. Drop: remove object, remove name, guard, receipt, audit = 7.

### Read budgets

Each kind of read has its own budget. HEAD reads are not included.

| Kind | Budget | At the limit |
|---|---|---|
| Point: one command, or one lookup of up to 32 keys | 1,024 reads, 58,720,256 bytes | Cannot be reached by valid trees, see below |
| Range: one page of a list | 256 reads, 16,777,216 bytes | Returns the rows so far and a cursor. One key costs less than the budget, so each page makes progress |
| Large values: one command or request | 4 objects, 16,777,216 bytes | Refused before the first read, because the sizes are in the references. A list does not read them |
| Recovery: one unclear commit | 2 HEAD reads and one read-back for each uploaded object, then a new point budget for each command | Outcome stays unclear |
| Maintenance: one checkpoint | 4 reads, 262,144 bytes | - |
| Maintenance: one consolidation | 2 packs, 8,388,608 bytes, and one checkpoint path | - |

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
two. The bytes of a cut page stay the same apart from the new wrapper.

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
needs at most 93,766 bytes with 900 pages, 9 roots and the longest scope.

**HEAD afterwards.** With 16 packs, a checkpoint, no recent roots and no pages, HEAD
has at most 8,895 bytes. The metadata limits cannot all be used at once: whichever is
reached first turns the commit into a packed one.

**Groups.** A further command joins a revision only while recent and staged pages
together have at most 950,272 bytes and 670 pages. A largest command then still fits.

**Capacity is reserved before a command is admitted.**

- *Packs.* Maintenance leaves one of the 16 places free and starts before it is used.
  If all are used, a commit that needs one is refused as temporary. The root is never
  stuck: a checkpoint needs no free place, only makes HEAD smaller, and frees up to 16.
- *Checkpoint.* A new pack is admitted only if the checkpoint's `count` plus the packs
  in HEAD, including the new one, is at most 2,097,152. So every pack in HEAD has a
  place in the checkpoint. When this is reached, commits that need a pack are refused
  as temporary. Consolidation of neighbouring packs frees places in steps that are
  each bounded as above. If no neighbours fit together, the root waits until history
  expires. Reads and outcomes keep working.
- *Trees.* At 16,000,000 cells, commands that add cells are refused as temporary.
  Commits that only remove cells still run.

**Point reads.** 32 keys in two trees of 8 levels need at most 2 + 32 x 7 = 226
pages. A removal needs a sibling on each level and counts as two keys. Each page may
be in a different pack: 226 index reads. In the checkpoint, level 2 has at most 9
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
or refuses them, and a PR A writer carries them forward. Later steps change values,
not encodings.

| Part | PR A | Later |
|---|---|---|
| `allocation` | Writes the real operation ID of the allocation and incarnation 1 | PR B: every caller passes the identity it expects, and a mismatch is refused |
| `mode`, `write` | Final | - |
| `restore_generation` | Writes 0, carries any value | Restore (3.7) raises it |
| `permissions` | Writes `null`, carries any value | PR B writes the settled prefix. From then on catalog routes refuse `null`. Until then only test code writes catalog commands |
| Two trees in each root | Final. The engine writes both and restores the catalog tree in a test | PR B puts each family in its tree. 3.7 builds the restore command |
| `history.oldest` | Writes 0, refuses reads of older revisions, carries any value | 1.1b raises it |
| `history.retention_ms` | Writes the default | 1.1b |
| Packs without old roots | Reads them | 1.1b and 1.1c write them |
| Packed commits, splitting by bytes, two commands per revision | Final | 1.1c measures them and adds packing by bytes and cleaning |
| Removing a key | Final, with joining and sharing of siblings | 1.2 uses it in commands |
| Large values | Checks the reference. Refuses to return such a row, as unsupported | 1.2 |
| Tokens | Encoding, checks and expiry rule | PR B supplies keys; 3.6 adds the API |
| Receipts, audit rows and other row values | Opaque bytes to the engine | PR B, as in section 11. Every row value starts with a version |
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
   once. Section 5 above gives the reason.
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
10. Owners, storage access and bindings are in the records tree. The ADR asks that a
    restore keeps current permissions. An owner has access, so an owner in the catalog
    tree would return with the old content.

**Costs to know**

11. A packed commit uploads up to 256 KiB of recent pages again.
12. A read of a page in a cold pack also reads that pack's index, up to 96 KiB.
13. The guard adds one cell to each create.
14. The last superseded revision of an idle root stays readable longer than promised.
