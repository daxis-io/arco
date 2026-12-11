-- Trino against Arco's Iceberg REST catalog (quickstart, LOCAL ONLY).
-- Reads the table the PyIceberg smoke wrote, appends to it, reads the append
-- back and adds a column. fail() aborts the run on any mismatch.
-- Trino creates tables through staged creates, which Arco does not support
-- yet, so this script works on an existing table.

SELECT CASE WHEN count(*) = 5 THEN 'ok: 5 rows written by PyIceberg'
            ELSE fail(format('expected 5 rows written by PyIceberg, got %d', count(*))) END
FROM arco.quickstart.events;

INSERT INTO arco.quickstart.events (id, name, note) VALUES (6, 'zeta', 'written by Trino');

SELECT CASE WHEN count(*) = 6 AND count_if(note = 'written by Trino') = 1 THEN 'ok: Trino append is visible'
            ELSE fail(format('expected 6 rows with one Trino row, got %d', count(*))) END
FROM arco.quickstart.events;

ALTER TABLE arco.quickstart.events ADD COLUMN source VARCHAR;

INSERT INTO arco.quickstart.events (id, name, note, source) VALUES (7, 'eta', 'written after Trino evolved the schema', 'trino');

SELECT CASE WHEN count(*) = 7 AND count_if(source = 'trino') = 1 THEN 'ok: Trino schema evolution and append'
            ELSE fail(format('expected 7 rows with one sourced row, got %d', count(*))) END
FROM arco.quickstart.events;

SELECT id, name, note, source FROM arco.quickstart.events ORDER BY id;
