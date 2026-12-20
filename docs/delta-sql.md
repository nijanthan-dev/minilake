# Delta SQL and files

This guide shows the SQL for real Delta tables: changes, old versions, upkeep, and loads from files. Every statement
here works in the SQL Warehouse page, the SQL API and the MCP tool `run_sql`, with both
[SQL dialects](configuration.md#sql-dialect).

## Which tables have versions

A table has a Delta log if Spark writes it, or if it has a `LOCATION`:

```sql
CREATE TABLE demo.default.people USING DELTA LOCATION '/data/delta/people';
```

The folder must hold a Delta table, or get one from Spark later. MiniLake cannot fill a table at a `LOCATION` in the
same statement.

A table from a plain `CREATE TABLE` is a DuckDB table. It is fast, and `MERGE`, `UPDATE` and `DELETE` work on it, but it
has no versions. A statement about versions then fails with a message that says so.

## Change the data

```sql
MERGE INTO people USING new_people AS n ON people.id = n.id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

INSERT OVERWRITE people SELECT * FROM new_people;
INSERT INTO people BY NAME SELECT 'Di' AS name, 4 AS id;
INSERT INTO people REPLACE WHERE id = 1 SELECT 1, 'Ann';
UPDATE people SET name = 'Bo' WHERE id = 2;
DELETE FROM people WHERE id = 3;
TRUNCATE TABLE people;
ALTER TABLE people ADD COLUMN age INT;
```

Spark runs these statements in a container, so each one takes some seconds and needs Docker or [Podman](podman.md). The
other tables in the statement can be of any kind: MiniLake gives Spark a copy of a DuckDB table. A plain `INSERT INTO`
can [work without Spark](spark-and-delta.md#writing-with-sql).

## Read old versions

```sql
DESCRIBE HISTORY people;
SELECT * FROM people VERSION AS OF 1;
SELECT * FROM people TIMESTAMP AS OF '2026-12-20T10:00:00Z';
SELECT * FROM people@v1;
RESTORE TABLE people TO VERSION AS OF 1;
```

Reading needs no Spark. `RESTORE` uses Spark only if the table has settings that the faster writer does not support.

## Look after a table

```sql
DESCRIBE DETAIL people;
OPTIMIZE people ZORDER BY (id);
VACUUM people DRY RUN;
```

`VACUUM` removes the files of old versions. After that, time travel to those versions fails, as on Databricks.

## Read files

`read_files` reads CSV, JSON, Parquet, text and binary files from a volume or a local folder:

```sql
SELECT *, _metadata.file_name
FROM read_files('/Volumes/demo/default/raw/orders', format => 'csv', header => true, schemaHints => 'id INT');
```

It finds the columns, reads folders such as `day=2026-12-20` as columns, and puts values that do not fit into
`_rescued_data`. An option that MiniLake does not know is an error.

## Load files with COPY INTO

```sql
COPY INTO people FROM '/Volumes/demo/default/raw/people'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true');
```

A second run loads only new files. `'force' = 'true'` loads all of them again, and `VALIDATE` checks them without a load.
`mergeSchema` adds the new columns to the table.

## Limits

- `UPDATE` and `DELETE` on a Delta table take no subquery. Use `MERGE`. This limit comes from open source Delta.
- `avro`, `orc` and `xml` files need Spark, in a job or a pipeline.
- Paths such as `s3://` are an error. MiniLake reads no cloud storage.
- `TRUNCATE` is a `DELETE` in the history, because open source Delta has no `TRUNCATE`.
