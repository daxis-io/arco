# Delta schema-change fixtures

Small unpartitioned Delta tables that change their columns partway through their history. The same
files are checked in to the Axon and Arco repositories, and both check every file against
`SHA256SUMS`.

| Table | Protocol | Versions |
|---|---|---|
| `added-column` | 1, 2 | 0: `id`, `name` and a data file. 1: `metaData` appends nullable integer `score`. 2: a data file with `score`, including a null |
| `hidden-column` | 1, 2 | As `added-column`, but the version 0 data file already holds a physical `score` (10, 20, 30) that the version 0 metadata does not declare |
| `column-mapping-name` | 2, 5, name mode | 0: `id`, `name`, `score` and data. 1: `name` renamed to `full_name`. 2: data. 3: `score` dropped. 4: data. 5: a new `score` added, with a new column ID and physical name. 6: data, including a null |
| `column-mapping-id` | 2, 5, ID mode | As `column-mapping-name` |

In `column-mapping-name` the first three physical names equal the original logical names, as they
do in a table that was upgraded to column mapping. A reader that looks up the new `score` by its
logical name therefore finds the dropped values 10 to 40. In `column-mapping-id` all physical names
are opaque.

`expected.json` is written by hand, not generated. `versions[n]` gives the logical schema and the
rows that a reader must return at version n; `column-mapping` covers both mapped tables. Old rows are
null in an added column unless the old file already holds that physical column.

In `hidden-column`, a reader must not show `score` at version 0, because the table does not declare
it. `rows_if_undeclared_column_shown` holds the rows that a reader with that defect returns. From
version 1 on, 10, 20 and 30 are the correct values: Delta resolves an unmapped column by name, and
the old file holds a column with the declared name. That is a table-evolution hazard, not a reader
leak. Writers can prevent it by checking active files for conflicting physical column names before
adding a column.

The logs carry no file statistics, because Arco's bounded reader refuses `stats`. `stats` in
`expected.json` holds truthful statistics that a test can add to a temporary copy of the log to
exercise file skipping. For mapped tables they use physical names, as Delta requires.

Regenerate the tables and `SHA256SUMS` in the Axon repository, then copy this directory to Arco:

```text
cargo test -p native-query-runtime --locked --test delta_schema_changes -- --ignored regenerate
```

Each Parquet file is written with fixed writer properties, so the output is deterministic for a
given `parquet` crate version. No writer available here can rename or drop a mapped column, so the
logs are assembled by the generator. `added-column` is compared with a table that delta-rs writes.
