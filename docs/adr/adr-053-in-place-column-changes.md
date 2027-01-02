# ADR-053 In-place column changes

## Status

Proposed. Nothing here is implemented, except that reader tests are approved and under way. An earlier version of this ADR kept a second record of columns in the catalog. This version uses the table format's own history.

## Context

[ADR-052](adr-052-catalog-column-identity.md) makes the table format the source of column identity. The format log already records which columns exist at each version, with their IDs. Arco needs to control who may change a schema, check the change, and keep the catalog's copy up to date. It does not need its own column history.

Today the bounded Delta reader refuses any table version whose history includes a second `metaData` action, and refuses column mapping. The native Delta commit route publishes a client's actions without parsing them, so a client can change the schema without any check.

## Decision

### The format commit is the change

A column change is one commit to the table format, made through the existing coordinator. The change exists once the coordinator finalizes that version. Arco reads the columns at version V from the format's schema at version V.

The catalog's column rows are a copy for search and display. They are updated after the commit, from the committed schema, by an operation that is safe to repeat. They may lag. No reader uses them to decide which columns a version has, and a failure to update them does not block reads of the table.

Once the coordinator has reserved a version for a change, recovery completes it. A drop that arrives later waits for that.

### What Arco checks before a commit

- The caller may alter the table and commit to it.
- The request names the table ID and the version it is based on. If another commit got there first, the request fails with a conflict. Nothing is merged automatically.
- The change follows the format's rules: existing fields keep their IDs, a new field gets a new ID above the highest one used, and the table's own ID does not change.
- Every reader the table requires supports the result.
- No live Flow read hold would be broken. Starting a change and taking a hold use the same fence.

The checks run on the exact bytes that will be committed, including those sent through the native commit route.

### Operations

| Operation | Delta with column mapping | Delta without column mapping |
|---|---|---|
| Add a nullable column | Allowed | Allowed only if the name was never used in the table's history and no active data file contains it. The table still has no column identity |
| Rename a column | Allowed | Refused |
| Drop a column | Allowed | Refused |
| Change a type, or add a column that is not nullable | Later decision | Refused |

Iceberg changes wait for the checks listed in ADR-052.

Enabling column mapping on an existing table requires a protocol upgrade, which Arco treats as permanent. It needs every required reader to support mapping, and explicit confirmation from the caller.

## Order of work

| Step | Change | Done when |
|---|---|---|
| 1 | Reader tests: an added column, a hidden old column, and a mapped table with a rename and a drop followed by a re-add | Each reader's behavior is recorded, and no reader returns wrong rows without a tracked defect |
| 2 | The bounded Delta reader supports mapped tables in name mode, through the upstream library of [ADR-047](adr-047-table-format-protocol-libraries.md) | It passes the mapped fixtures at every version, and still refuses what it cannot read |
| 3 | The descriptor returns format field IDs | Default responses do not change. A rename keeps the ID, a re-added column has a new one, and an unmapped table reports none |
| 4 | The standard browser engine supports mapped tables | It passes the same fixtures |
| 5 | The commit route checks schema changes | Ordinary appends and retries still work, and a change that breaks the rules writes nothing |
| 6 | New managed tables can be created with column mapping, then column changes are offered through an API that is off by default | Crash, conflict, permission and hold tests pass |

Step 5 changes a public write contract, so clients need notice first. Each step after step 1 needs the owner's approval.

## Consequences

- There is no second record of columns to keep correct, repair or migrate to ADR-049.
- A failed catalog update no longer makes the newest version unreadable.
- A column change alters the table fingerprint. Existing snapshot pins stop matching and must be taken again.
- Renames wait for column mapping support in the readers.

## Related work

Pull request 580 reads Delta tables through the upstream library and is the base for step 2. Pull request 838 limits native commits to tables Arco owns and should land before step 5.
