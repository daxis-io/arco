# Indexed Catalog Format, Version 1

> Status: Draft for review. Implements the format rules of
> [ADR-049](../adr/adr-049-indexed-catalog-authority.md).
> Implementation status: none. The engine on main still writes the experimental
> format. Existing roots are recreated, not migrated.

"Must" is a rule of the format. "Writer rule" is a rule that version 1 writers
follow but readers do not check. Section 12 lists where this text reads,
extends or questions the ADR.

## 1. Design in short

- One mutable object, HEAD, selects everything. All other objects are immutable
  and are created once under a name that is never reused.
- The catalog is a tree of pages. A page is identified by the digest of its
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

**Digest.** 64 lowercase hexadecimal characters of SHA-256 over:

```text
"arco/indexed/v1"
|| u64be(len(domain)) || domain
|| u64be(len(scope))  || scope
|| u64be(len(bytes))  || bytes
```

`scope` is the authenticated storage prefix, for example
`tenant=acme/metastore=main`. The domains are `page`, `pack`, `pack-index`,
`checkpoint-page`, `commit`, `read-token` and, reserved, `value`. A digest
therefore proves scope and type as well as content.

**Object ID and attempt ID.** 128 random bits as 32 lowercase hexadecimal
characters. An ID is drawn for each attempt and never used twice. A second try of
the same command is a new attempt, also when it uses the same HEAD version.

**Frame.** HEAD, packs and checkpoint objects start with:

| Bytes | Content |
|---|---|
| 0-7 | Magic: `ARCOHEAD`, `ARCOPACK` or `ARCOCKPT` |
| 8-11 | u32be version, 1 |
| 12-15 | u32be length of the metadata |
| 16- | JSON metadata, then the payload |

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
| Large value (reserved, item 1.2) | `indexed/values/<id>` | `type` in its reference |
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
unsupported. Readers, writers, maintenance, restore and reclamation all open HEAD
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

**Root:** `{"revision":u64,"commit_id":digest,"committed_at_ms":i64,"state":Ref}`.
The time is Unix milliseconds, positive, sampled by the writer, and never lower
than in the previous root.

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
content. The random attempt ID keeps a recreated HEAD different too.

**Carry-forward.** Every HEAD writer copies the fields it does not mean to change.
A writer must refuse a HEAD whose fields it cannot carry forward.

## 5. Pages

```text
{"leaf.v1":[[key,Cell], ...]}        0 to 16 entries
{"branch.v1":[Ref, ...]}             1 to 16 children
```

**Ref:** `{"digest":digest,"bytes":u64,"level":u8,"count":u64,"revision":u64,
"first":key,"last":key}`. `digest` uses the domain `page`. `count` is the number
of cells below. `revision` is the revision that created the page. Leaves have
level 0. An empty tree is one empty leaf with count 0 and empty keys.

**Cell:** `{"generation":u64,"expires_at_ms":i64|null,"value":base64|null}` or,
reserved for item 1.2,
`{"generation":u64,"expires_at_ms":i64|null,"object":{"id":id,"type":string,
"bytes":u64,"digest":digest}}`. `generation` is the revision that wrote the cell.
Base64 is the padded standard form. `"value":null` is a deleted key, which reads
report as absent and range checks for emptiness still visit. `type` is 1 to 32
characters from `a-z0-9.-` and includes its version.

A key is 1 to 640 printable ASCII characters, 0x21 to 0x7e, without `"` and `\`.
Catalog keys keep the present form: `kv/` and the hexadecimal key.

A reader must check that a page matches its Ref in every field that the page
determines, that keys ascend strictly, that children have one level and do not
overlap, that no child's revision is higher than its parent's, and that no cell's
generation is higher than the page's revision.

**Size.** A reader accepts pages up to 65,536 bytes. Writer rule: no page is
written above 32,768 bytes. After each insert:

1. A page above 32,768 bytes is cut where the two halves are closest in bytes.
2. Otherwise, a page with more than 16 entries is cut in the middle by count.

Rule 1 leaves at least 5 cells in each half, because a cell takes at most 3,460
bytes. Sixteen children take at most 23,247 bytes, so branches only split by
count and keep at least 8 children. When item 1.1c adds removal of cells, a leaf
below 4 cells or a branch below 8 children must be merged with a neighbour.

## 6. Packs and checkpoints

**Pack metadata:** `{"scope":string,"first":u64,"last":u64,"roots":[Root, ...],
"pages":{...}}`. A pack holds all pages created by revisions `first` to `last` that
a retained root needs. At most 4,194,304 bytes, 98,304 index bytes, 1,024 pages
and 64 roots. Roots are consecutive and end at `last`. Roots older than
`history.oldest` may be left out, and then the list can be empty. A missing root
for a readable revision is corruption.

**Checkpoint pages:**

```text
{"checkpoint-leaf.v1":[PackRef, ...]}      1 to 128
{"checkpoint-branch.v1":[Pointer, ...]}    1 to 128
```

**Pointer:** `{"object":id,"offset":u64,"bytes":u64,"digest":digest,"level":u8,
"first":u64,"last":u64}`. `offset` counts from the start of the checkpoint object.
`digest` uses the domain `checkpoint-page`. Entries must cover the pointer's range
without gaps. A page has at most 65,536 bytes and level at most 2. A checkpoint
object has the metadata `{"scope":string}` and at most 1,048,576 bytes. Its
payload is the new checkpoint pages, children first. Unchanged pages stay in
older objects.

**Operations.** Each ends in one HEAD conditional write.

| Operation | Effect |
|---|---|
| Pack | Moves all recent roots and pages into a new pack. `recent` and `pages` become empty |
| Checkpoint | Moves the oldest packs from HEAD into the checkpoint. It reads and rewrites only the right edge of the list, at most 3 pages before splits, and moves no catalog page. A full page is not split: a new one is started to its right |
| Consolidate | Replaces adjacent packs by one that covers the same range and holds the same needed pages and roots |

Replacing packs inside the checkpoint is allowed later. The writer must then merge
part-full neighbours, so that the level limit still holds.

None of them changes a Ref, page digest, commit ID, revision or token.

## 7. Finding a page

Given a Ref with revision `r` and digest `d`:

1. If `r` is in the range of `recent`, the page is in HEAD under `d`.
2. Otherwise choose the one PackRef that covers `r`: from `packs` in HEAD, or by
   one descent through the checkpoint.
3. Read the pack index with one range read of `index_bytes`, and check it.
4. Read the page with one range read, and check it against the Ref.

A page missing from the chosen place is corruption. There is no fallback. A cold
page costs at most 3 checkpoint reads, 1 index read and 1 page read. An old root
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

One cell is written by at most one command of a revision. A later command that
needs the same cell is moved to a later revision. Without this rule two states of
an object would share one generation, and a client's version check could pass
although another command had changed the object.

**Publication.**

1. Collect the pages created by this revision that are reachable from its root.
2. If they fit in HEAD with the recent ones, within every limit of section 4,
   write HEAD. This is an *inline* commit with one upload.
3. Otherwise render one pack with all recent roots and pages plus this root and its
   pages. Upload it, then write a HEAD with that pack appended and `recent` and
   `pages` empty. This is a *packed* commit with two uploads in sequence. It needs
   a free place in `packs`.
4. If there is no free place, refuse as temporary before any upload.

The fallback object that is named only by page content is removed.

**Uploading a pack or checkpoint.** The writer keeps the exact bytes and creates
the object only if it does not exist.

| Reply | Next step |
|---|---|
| Success | The stored bytes are those that were rendered and hashed. Continue |
| Lost, or already exists | Read at most `bytes + 1` bytes by name and compare all of them. Equal: continue. Different: stop, corruption |
| Lost, and the object is missing | Send the same create once more, then apply this table again. If it is still unclear, stop |

Every stop here is before the HEAD write, so the command is certainly **not
published** and is reported that way. A late upload can leave an unused object. It
cannot be selected, because its name is never used again.

**Writing HEAD.** The condition is the exact version of the pinned HEAD.

| Reply | Outcome |
|---|---|
| Success | Published |
| Condition failed | Not published by this attempt. Pin again and evaluate again |
| Lost | Unclear. Read HEAD again |

After a lost reply, a new read of HEAD decides:

- HEAD still has the pinned version: still unclear, a delayed write can land.
- The root at the attempt's revision has the attempt's commit ID: published.
- Any other root is there, or HEAD changed while its revision is still lower: not
  published, and never will be, because its condition can no longer match.
- The attempt's revision is already older than `history.oldest`: still unclear.

This proof does not replace the rules of ADR-049 section 2: each command is
authorized again and its receipt is looked up before anything runs again.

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

**Expiry.** The issuer samples its clock before it pins HEAD. For the current
revision, expiry is at most that time plus `retention_ms`. For an older revision it
is at most `committed_at_ms` of the next revision plus `retention_ms`. Issuing
never writes. `history.oldest` may pass a revision only when the next revision is
older than `retention_ms` plus one hour. The hour covers clock error and the time
between sampling and publishing. If it were ever too short, the token would be
refused as expired; it could never return other data. In version 1
`retention_ms` can be raised but not lowered, because older tokens rely on it.

**Restore** publishes a new, higher revision whose tree may reuse old pages. They
keep their Refs, and coverage from revision 0 keeps them findable. An attempt
records the restore generation it pinned. It must not pin a HEAD of a later
generation and publish.

## 10. Limits

| Limit | Value |
|---|---|
| Key | 640 encoded bytes |
| Inline value | 2,048 bytes before base64 |
| Object names in the catalog | 255 bytes |
| Large value (item 1.2) | 4,194,304 bytes |
| Changed cells per command | 16 |
| Different keys read or written per command | 32 |
| Commands per revision | 64, and the joining rule below |
| Cells in one tree, live and retained | 16,000,000 |
| Catalog objects, with up to 4 live cells each | 1,000,000 |
| Retained cells: receipts, audit records, deleted keys | the remaining 12,000,000 |
| Packs in the checkpoint | 2,097,152 |
| Tree level | 7, which is 8 pages from root to leaf |
| HEAD | 262,144 bytes, 65,536 of metadata, 512 pages, 8 recent roots, 16 packs |
| Pack | 4,194,304 bytes, 98,304 of index, 1,024 pages, 64 roots |
| Checkpoint object | 1,048,576 bytes |
| Range reads for one command or one lookup | 1,024 reads and 50,331,648 bytes |

A request above a per-command limit is refused before any write, as permanent. A
full HEAD or a full tree is refused as temporary. The two are different errors.

### The largest command fits

These sizes follow from the encodings at the longest key and largest integers, and
the format tests must compute them again: cell 3,460
bytes, child Ref 1,452, branch with 16 children 23,247, root 1,611, PackRef 297,
directory entry 73.

**Depth.** Non-root leaves have at least 4 cells, branches 8 children, and the root
2. A tree of level 8 has at least 2 x 8^7 x 4 = 16,777,216 cells, above the limit.
So the level is at most 7.

**Pages written.** 16 cells change at most 16 leaves, 16 branches on each of levels
1 to 6, and the root.

| Part | Bytes |
|---|---|
| Leaves: 16 x (32,768 + 3,460 + 16) | 579,904 |
| Levels 1-6: 96 x (23,247 + 1,452 + 16) | 2,372,640 |
| Root, its splits and a new root | 49,415 |
| **Largest command** | **3,001,959** |

**Object.** A pack has 4,194,304 - 98,304 = 4,096,000 bytes for pages. The recent
pages take less than 262,144. That leaves 3,833,856, so the largest command fits
whatever HEAD holds. It has at most 2 x 16 x 7 + 2 = 226 pages, and with 512 recent
ones 738, below 1,024. The index needs at most 73 x 1,024 + 9 x 1,611 + 400 =
89,651 bytes, below 98,304.

**HEAD afterwards.** With 16 packs, a checkpoint, no recent roots and no pages, HEAD
has less than 8,000 bytes. With 8 recent roots and 512 pages the metadata has less
than 57,600 bytes. The largest command therefore needs only one free place in
`packs`. Writer rule: maintenance always leaves one free, and starts before the
last one is used. One checkpoint frees up to 16 places.

**Groups.** A further command joins a revision only while the staged pages have at
most 688,128 bytes and 286 pages. A largest command then still fits, so admission
never has to be undone for lack of space.

**Reads.** 32 keys in a tree of 8 levels need at most 1 + 32 x 7 = 225 pages. Each
may be in a different pack: 225 index reads. The checkpoint has at most 1 + 128 +
225 = 354 pages on those paths. Together that is 804 reads and at most 41,176,447
bytes. One key needs at most 33 reads and 1,631,329 bytes. These are proofs of a
bound, not expected costs. Tests report the real counts. Lists and lookups of many
keys stop at the same limit.

## 11. What each step writes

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
| `history.oldest` | Writes 0, refuses reads of older revisions, carries any value | 1.1b raises it |
| `history.retention_ms` | Writes the default | 1.1b |
| Packs without old roots | Reads them | 1.1b and 1.1c write them |
| Packed commits, splitting by bytes, two commands per revision | Final | 1.1c measures them and adds packing by bytes and removal of cells |
| Deleted keys (`"value":null`) | Reads them | 1.2 adds the write call |
| Large values | Refuses such a cell as unsupported | 1.2 |
| Tokens | Encoding, checks and expiry rule | PR B supplies keys; 3.6 adds the API |
| Receipts, audit records, capture records | Opaque bytes to the engine | PR B. Each must carry a version, and receipts and audit records also the commit ID, revision and command number |

Leaving these for later cannot break stored data. A field with a value of 0 or
`null` stays valid when a later step writes another value. Large values are a cell
form that no PR A root contains. Receipts and audit records are cell contents and
do not affect how the tree is read. Roots made between PR A and PR B are the one
exception: they contain present-day receipts and must be recreated. Only test code
makes such roots.

A later HEAD version, for example for a write-ahead log, can carry `current`,
`packs`, `checkpoint` and `history` over unchanged. Tokens and receipts name a
revision and a commit ID, so they still resolve.

### Example

Scope `tenant=acme/metastore=main`, allocation
`018f0000-0000-7000-8000-000000000001`, attempt
`000102030405060708090a0b0c0d0e0f`, time 1766000000000, new empty root:

| Item | Value |
|---|---|
| Page | `{"leaf.v1":[]}`, 14 bytes |
| Page digest | `1dc32cebf19899395128c5ac42131cf189a325b74d1ca66682b399c6398c97dc` |
| Commit ID | `656336046d3e5f0b940fef0ec67ee4bf230e96ce46c18651cfa4989e01d90993` |
| HEAD | 977 metadata bytes, 1,007 bytes in total |
| Plain SHA-256 of HEAD | `1cee9c55871e11ae60defd16f5579da700c0c69340cf55377230d106e12a066c` |
| Token tag, key bytes 00 to 1f, expiry 1768592000000 | `awQRzYswWe2Q4io6UyjRu3jnBVFwusnGZ6D1EV-0ivA` |

## 12. Notes on ADR-049

**Readings to confirm**

1. *Check before the HEAD write* (section 3). After a successful create the writer
   relies on the reply and on the digest of the bytes it sent. Reading the object
   back every time would add a download of up to 4 MiB to each packed commit. S3
   checks the body against the signed content hash, which our client sends by
   default. A provider or setting without
   such a check must read back. After a lost reply the object is always read back.
2. *Index from page digest to location* (section 3). The index key is revision and
   digest. An index by digest alone needs one entry for each page ever kept, in
   random order. This one needs one entry for each pack, and it is appended in
   order. The place still does not affect any digest.
3. *Changed pages go to one object* (section 3). That object also takes the recent
   pages that are already in HEAD. They would move to a pack soon anyway, and it
   avoids a second kind of object and lookup.
4. *A write that would not change HEAD is not sent* (section 2). Because of
   `write.sequence` every write changes HEAD, so this means: a commit without a
   changed cell and maintenance without work are not sent.

**Stricter than the ADR**

5. One cell is written by at most one command of a revision (section 8 above).
6. The key limit falls from 1,024 to 640 bytes. The longest catalog key, a name
   index with a 255-byte name, has 597. A longer natural key must be hashed.
7. `retention_ms` is stored and can only be raised. The ADR calls the period
   policy. It still is, but shortening it would break tokens already issued.

**Possibly needless**

8. The incarnation. An allocation ID is never reused and version 1 cannot replace
   the backing storage, so it is always 1. It is kept because the ADR asks for it
   and it costs 16 bytes.

**Costs to know**

9. A packed commit uploads up to 256 KiB of recent pages again.
10. A read of a page in a cold pack also reads that pack's index, up to 96 KiB.
