# Indexed Iceberg commit fence

Use the [shared binding and revoke order](indexed-table-commit-fence.md).
The pointer CAS selects the immutable metadata object and snapshot. The
coherent object token used to evaluate REST requirements is the conditional
publication predicate. Indexed pointers never carry `pending`. Keep
multi-table commit disabled.

At `863c6fec`, create/register write the catalog row before metadata and
pointer. Drop removes the row and then tries to delete the pointer.
Single-table commit CASes its pointer. Multi-table commit CASes a
transaction record that makes pending updates visible.
`crates/arco-iceberg/src/routes/tables.rs:295-314,354-424,929-955,1215-1279`,
`crates/arco-iceberg/src/commit.rs:746-844`,
`crates/arco-iceberg/src/coordinator.rs:414-426`,
`crates/arco-iceberg/src/pointer.rs:288-315`.
Draft [#844](https://github.com/daxis-io/arco/pull/844) binds drop to the
observed ID and format.

| Operation | Storage and recovery |
| --- | --- |
| Create | CAS HEAD for a hidden catalog row, name, path, keyed intent and `creating` guard. Create-only PUT valid initial metadata and an open pointer at the reserved epoch. Reauthorize and CAS HEAD to activate the guard and write the format-state row with its exact metadata cut. On failure before activation the runner verifies or completes the frozen bootstrap. After activation the selected receipt answers retry. Cancel by settling issued creates and closing the pointer before releasing the name. |
| Register | Claim the approved, exclusive placement and reserve the name and `creating` guard in HEAD. GET and verify the pinned source metadata, UUID and referenced locations. Prove the former owner has stopped publishing before adoption. Freeze source identity, preserve the native Iceberg UUID and use Arco's UUID for catalog and pointer keys. Create-only PUT adopted metadata and pointer, then activate. Recovery resumes the same claim and source. Refuse overlap or unverifiable handoff. Defer overwrite. |
| Fence | After the revoke selection, GET and CAS the pointer with a new revision and target floors, retaining selected metadata and evidence. For drop or restore also mark it closed and advance the lifecycle epoch. If a commit wins first, verify its selected evidence and fence the new pointer. On a lost reply, read the pointer and verify the barrier. A prior token can never match again. A stale decision also fails the floors on a renewed read. |
| Drop | CAS HEAD with a keyed `closing` intent guarded by ID, format and placement. Close the pointer, then CAS HEAD to tombstone the bound ID and remove its name. Recover the same intent and pointer by ID, including after recreation. Retain the tombstoned pointer and dependencies for replay and pins. Purge is separate. |
| Exact load | GET the recorded metadata object and exact snapshot's manifests and files by identity, with retention and final current authorization as in the shared spec. A newer pointer does not change a retained cut. |

### Commit and replay

1. Authorize and GET the pointer and token coherently. Verify the guard,
   epoch, floors and REST requirements. Freeze the expected metadata and
   token in the caller-bound attempt.
2. Verify data and manifests are durable, then create-only PUT the metadata.
   CAS the frozen pointer token to select that metadata and link the retained
   attempt evidence. Before the CAS only staged files exist.
3. Recover the receipt from selected evidence preserved across commits and
   fences. Reauthorize before looking up or disclosing the outcome. Repeat a
   frozen CAS only on its original live token. After conflict, prove the
   original outcome before a fresh attempt. A changed request requires a new
   key, and old-generation keys only recover outcomes.

### Pending transaction recovery

If a fence encounters `pending`, GET and verify its transaction record.
For a nonterminal record, CAS its exact token to aborted. Clear pending
entries only after verifying abort. If commit won, finalize the committed
transaction at all its prepared pointers, preserving the selected metadata
and evidence. Recover each phase by rereading the record and pointers.
Only then fence the target pointer. A missing or unreadable record, or an
unprovable participant, holds the fence. A pointer edit alone cannot decide
the fate of a prepared transaction.

REST clients use standard requirements and file staging. Qualify the scoped
staging credentials and caller-supplied key before promising exact retries
to Iceberg Java RESTCatalog/Spark or PyIceberg clients. Test lost replies
before and after metadata PUT, pointer CAS and receipt. Race abort with
transaction commit, inject missing transaction evidence, and pause intents
around close, reopen and same-name recreation.
