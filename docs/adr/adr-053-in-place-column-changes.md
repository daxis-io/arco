# ADR-053 In-place column changes

## Status

Accepted on 2027-01-01. Nothing here is implemented yet. Step 1, the reader tests, is under way. Each later step needs its own approval. An earlier version of this ADR kept a second record of columns in the catalog. This version uses the table format's own history.

## Context

[ADR-052](adr-052-catalog-column-identity.md) makes the table format the source of column identity. The format log already records which columns exist at each version, with their IDs. Arco needs to control who may change a schema, check the change, and keep the catalog's copy up to date. It does not need its own column history.

Today the bounded Delta reader refuses any table version whose history includes a second `metaData` action, and refuses column mapping. The native Delta commit route authorizes a commit but does not look at the schema changes inside it.

## Decision

### The format commit is the change

A column change is one commit to the table format, made through the existing coordinator. The change exists once the coordinator finalizes that version. Arco reads the columns at version V from the format's schema at version V.

The catalog's column rows are a copy for search and display. They are updated after the commit, from the committed schema, by an operation that is safe to repeat. Only this copy may lag. No reader uses it to decide which columns a version has, and a failure to update it does not block reads of the table.

Permissions and any enforced policy never use the copy. They are resolved against the table ID and field IDs actually being read, and if a required policy cannot be resolved, the read is refused. Row filters and column masks are not supported today.

The table fingerprint changes when the schema change commits, and comes from the committed schema. Repairing the copy later does not change it. Existing snapshot pins stop matching at the commit, including pins of earlier versions.

Once the coordinator has reserved a version for a change, recovery completes it. A drop that arrives later waits for that.

### What Arco checks before a commit

- The caller may alter the table and commit to it.
- The request names the table ID and the version it is based on. If another commit got there first, the request fails with a conflict. Nothing is merged automatically.
- The change follows the format's rules. Where the format assigns field IDs, existing fields keep theirs and a new field gets an ID above the highest ever assigned. In a mapped Delta table, a new field also gets a physical path never used before. The format's own table ID does not change. A restore, schema overwrite or replacement must pass the same checks.
- Every reader the table requires supports the result.
- No live Flow read hold would be broken. Starting a change and taking a hold use the same fence. Named-owner holds from ADR-051 keep their files, even though their pin stops matching.

The checks run on the exact bytes that will be committed, including those sent through the native commit route.

### Operations

| Operation | Delta with column mapping | Delta without column mapping |
|---|---|---|
| Add a nullable column | Allowed | Allowed only under the rule below. The table still has no column identity |
| Rename a column | Allowed | Refused |
| Drop a column | Allowed | Refused |
| Change a type, or add a column that is not nullable | Later decision | Refused |

For a table without column mapping, a new column name must be proven unused. The check reads the complete schema history and the Parquet schema of every active file at the base version, and of any file added in the same commit. It compares names the way every required reader does, including case. File statistics are not enough. If anything is missing or unclear, the change is refused. Otherwise old hidden values could appear in the new column.

Iceberg changes wait for the checks listed in ADR-052.

Enabling column mapping needs a table protocol that supports it, which usually means an upgrade. Arco treats enabling it as permanent. It needs every required reader to support mapping, and explicit confirmation from the caller.

## Order of work

| Step | Change | Done when |
|---|---|---|
| 1 | Reader tests: an added column, a hidden old column, and a mapped table with a rename and a drop followed by a re-add | Each reader's behavior is recorded, and no reader returns wrong rows without a tracked defect |
| 2 | The bounded Delta reader supports mapped tables in name mode, through the upstream library of [ADR-047](adr-047-table-format-protocol-libraries.md) | It passes the mapped fixtures at every version, and still refuses what it cannot read |
| 3 | The descriptor returns format field IDs | Default responses do not change. A rename keeps the ID, a re-added column has a new one, and an unmapped table reports none. Continuity across versions is reported as not checked until step 5 is in force |
| 4 | The standard browser engine supports mapped tables | It passes the same fixtures |
| 5 | The commit route checks schema changes | Ordinary appends and retries still work, and a change that breaks the rules writes nothing |
| 6 | New managed tables can be created with column mapping, then column changes are offered through an API that is off by default | Crash, conflict, permission and hold tests pass |

Step 5 changes a public write contract, so clients need notice first. Each step after step 1 needs the owner's approval.

## Consequences

- There is no second record of columns to keep correct, repair or migrate to ADR-049.
- A failed catalog update no longer makes the newest version unreadable.
- Existing snapshot pins must be taken again after a column change.
- Renames wait for column mapping support in the readers.

## Related work

Two open pull requests come first. Pull request 580 reads Delta tables through the upstream library and is needed for step 2. Pull request 838 limits native commits to tables Arco owns and is needed for step 5.
