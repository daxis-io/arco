# Schema-create interpreter boundary

The production `CREATE SCHEMA` interpreter now takes a private point-only
transaction interface. Its existing `ControlMvpTxn` implementation delegates
reads, staged writes and absence assertions to the same state-store methods.
The interface has no scan, state materialization, publication or authorization
operation. Native futures avoid adding another boxed future per call.

This is the first production integration seam for the indexed state experiment
in #646. It reuses the production command, key codec, record codec, name rules
and owner-version validation instead of defining another schema-shaped command.

The interpreter needs three point values: the parent catalog name index, its
catalog record, and the target schema name index. It records the absence
precondition before staging the schema object and name-index writes. Tests call
the actual interpreter with 100, 1,000 and 100,000 unrelated index entries, for
both ownerless version-1 and owned version-2 output records. They assert the
exact selected keys and preserve description, properties, storage root and
frozen timestamps, including Unicode and spaces in valid names.

These are logical interpreter calls, not S3 requests. An indexed implementation
still has to authenticate the selected point values and prove absence at one
pinned revision. The production adapter still uses format 9 and its current
commit implementation: this change alone removes no replay, full-state hashing
or remote requests and claims no latency improvement.

Authorization and format gating stay in `execute_mutation` before the
interpreter. That existing owner also records caller-bound retry receipts,
projection intents, decision audit and the final publication. The point
interface cannot acknowledge or commit a mutation. The shared parent lookup
and name-availability helpers also serve other commands; their concrete
production implementation and error propagation are unchanged.

Next, connect the authenticated indexed transaction to this interpreter seam
and compare its full output against the production transaction, including
errors and caller binding. Only then integrate receipt/outbox publication with
a versioned format-admission and migration design. Retention, reclamation,
checkpoint consolidation and maintained matched S3 performance remain separate
qualification gates. The interface is deliberately private until that indexed
implementation and ownership contract exist.
