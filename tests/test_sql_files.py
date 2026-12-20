"""Files in SQL: `read_files` and `COPY INTO`."""

import gzip
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from minilake.config import settings

V = "/Volumes/lake/s/raw"


class Files:
    def __init__(self, lake, folder: Path):
        self.lake, self.folder = lake, folder

    def add(self, name: str, content) -> None:
        path = self.folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content if isinstance(content, bytes) else content.encode())

    def rows(self, statement: str, **options) -> list:
        return self.lake.rows(statement, **options)

    def table(self, statement: str) -> tuple[list, list]:
        reply = self.lake.sql(statement)
        assert reply.status_code == 200, reply.text
        columns = reply.json()["manifest"]["schema"]["columns"]
        return [(c["name"], c["type_text"]) for c in columns], reply.json()["result"]["data_array"]

    def error(self, statement: str) -> str:
        reply = self.lake.sql(statement)
        assert reply.status_code in (400, 404, 501), reply.text
        return reply.json()["message"]


@pytest.fixture
def files(lake):
    volume = {"catalog_name": "lake", "schema_name": "s", "name": "raw", "volume_type": "MANAGED"}
    assert lake.request("POST", "/api/2.1/unity-catalog/volumes", json=volume).status_code == 200
    return Files(lake, settings.data_dir / "volumes" / "lake" / "s" / "raw")


@pytest.mark.workflow
def test_csv(files):
    files.add("a.csv", "id,name,day\n1,Alice,2026-01-02\n2,,2026-01-03\n")
    files.add("deep/b.csv.gz", gzip.compress(b"id,name,day,extra\n3,Cy,2026-01-04,x\n"))
    files.add("_hidden.csv", "no\n1\n")

    columns, rows = files.table(f"SELECT * FROM read_files('{V}', format => 'csv') ORDER BY id")

    assert [name for name, _ in columns] == ["id", "name", "day", "extra", "_rescued_data"]
    assert dict(columns)["id"] == "BIGINT" and dict(columns)["day"] == "DATE"
    assert rows[1:] == [["2", None, "2026-01-03", None, None], ["3", "Cy", "2026-01-04", "x", None]]


@pytest.mark.workflow
@pytest.mark.parametrize(
    "options, expected",
    [
        ("header => false, sep => ';'", [["1", "a,b"], ["2", "c"]]),
        ("schema => 'n INT, t STRING', sep => ';'", [["1", "a,b"], ["2", "c"]]),
        ("schema => 't INT, n STRING, more DATE', delimiter => ';'", [["1", "a,b", None], ["2", "c", None]]),
        ("schema => 'a STRING, b INT', sep => ';'", [["1", None], ["2", None]]),
        ("schema => 'a STRING, b INT', sep => ';', mode => 'DROPMALFORMED'", []),
        ("header => false, sep => ';', skipRows => 1, inferColumnTypes => false", [["2", "c"]]),
        ("header => false, sep => ';', schemaHints => '_c0 STRING'", [["1", "a,b"], ["2", "c"]]),
    ],
)
def test_csv_options(files, options, expected):
    files.add("a.csv", "1;a,b\n2;c\n")
    ending = "" if "schema =>" in options else ", schemaEvolutionMode => 'none'"

    assert files.rows(f"SELECT * FROM read_files('{V}/a.csv', format => 'csv', {options}{ending})") == expected


@pytest.mark.workflow
def test_dates_and_hints(files):
    files.add("a.csv", "code,day\n007,02/01/2026\n")

    read = f"read_files('{V}', format => 'csv', dateFormat => 'dd/MM/yyyy', schemaHints => 'code STRING')"
    assert files.rows(f"SELECT code, day FROM {read}") == [["007", "2026-01-02"]]
    read = f"read_files('{V}', format => 'csv', header => true, schema => 'day DATE', dateFormat => 'dd/MM/yyyy')"
    assert files.rows(f"SELECT * FROM {read}") == [["2026-01-02"]]


@pytest.mark.workflow
def test_json(files):
    files.add("a.json", '{"id": 1, "day": "2026-01-02", "o": {"x": [1]}}\n{"id": 2.5, "u": null}\n')

    columns, rows = files.table(f"SELECT id, day, o.x[0] AS x FROM read_files('{V}') ORDER BY id")

    if settings.sql_dialect == "databricks":
        assert rows == [["1.0", "2026-01-02", "1"], ["2.5", None, None]]
    assert dict(columns)["day"] == "VARCHAR"
    schema = "id STRING, o STRUCT<x: ARRAY<INT>>, missing DATE"
    assert files.rows(f"SELECT id, missing FROM read_files('{V}', schema => '{schema}')")[0] == ["1", None]
    files.add("list/b.json", json.dumps([{"id": 3}, {"id": 4}], indent=1))
    assert files.rows(f"SELECT sum(id) FROM read_files('{V}/list', multiLine => true)") == [["7"]]


@pytest.mark.workflow
def test_parquet_with_folders(files):
    for day in ("2026-01-02", "2026-01-03"):
        (files.folder / f"day={day}").mkdir(parents=True)
        pq.write_table(pa.table({"id": [int(day[-1])]}), files.folder / f"day={day}" / "a.parquet")

    read = f"read_files('{V}', format => 'parquet', schemaEvolutionMode => 'none'"
    assert files.rows(f"SELECT * FROM {read}) ORDER BY id") == [["2", "2026-01-02"], ["3", "2026-01-03"]]
    assert files.rows(f"SELECT * FROM {read}, partitionColumns => '') ORDER BY id") == [["2"], ["3"]]
    assert files.rows(f"SELECT * FROM {read}, schema => 'day STRING, id INT') LIMIT 1") == [["2026-01-02", "2"]]
    assert files.rows(f"SELECT id FROM read_files('{V}/day=*-03/*.parquet')") == [["3"]]


@pytest.mark.workflow
def test_text_and_binary_files(files):
    files.add("a.txt", "one\n\ntwo, 'three'\n")

    assert files.rows(f"SELECT * FROM read_files('{V}', format => 'text')") == [["one"], [""], ["two, 'three'"]]
    assert files.rows(f"SELECT * FROM read_files('{V}', format => 'text', wholeText => true)")[0][0].endswith("'\n")
    rows = files.rows(f"SELECT path, length FROM read_files('{V}', format => 'binaryFile')")
    assert rows == [[f"dbfs:{V}/a.txt", "18"]]


@pytest.mark.workflow
def test_metadata_is_not_in_the_star(files):
    files.add("a.csv", "id\n1\n")
    read = f"read_files('{V}', format => 'csv', schemaEvolutionMode => 'none')"

    assert files.rows(f"SELECT *, _metadata.file_name, _metadata.file_size FROM {read}") == [["1", "a.csv", "5"]]
    assert files.rows(f"SELECT f.*, f._metadata.file_path AS p FROM {read} AS f") == [["1", f"dbfs:{V}/a.csv"]]
    inner = f"SELECT *, _metadata.file_name AS name FROM {read}"
    assert files.rows(f"SELECT * FROM ({inner}) WHERE name = 'a.csv'") == [["1", "a.csv"]]


@pytest.mark.workflow
def test_patterns(files):
    for name in ("a.csv", "b.txt", "c.CSV", "d/e.csv"):
        files.add(name, "id\n1\n")
    read = "SELECT _metadata.file_name FROM read_files('{}', format => 'csv'{}) ORDER BY 1"

    assert files.rows(read.format(V + "/*.{csv,txt}", "")) == [["a.csv"], ["b.txt"]]
    assert files.rows(read.format(V, ", fileNamePattern => '*.csv'")) == [["a.csv"], ["e.csv"]]
    assert files.rows(read.format(f"dbfs:{V}/[^a]*", "")) == [["b.txt"], ["c.CSV"], ["e.csv"]]


@pytest.mark.workflow
def test_write_from_files(files):
    files.add("a.csv", "id,name\n3,Cy\n")
    read = f"read_files('{V}', format => 'csv')"

    files.rows(f"CREATE TABLE lake.s.made AS SELECT id, name FROM STREAM {read}")
    files.rows(f"INSERT INTO lake.s.people SELECT id, name FROM {read}")

    assert files.rows("SELECT * FROM lake.s.made") == [["3", "Cy"]]
    assert files.rows("SELECT count(*) FROM lake.s.people") == [["3"]]
    assert files.rows("SELECT count(*) FROM duckdb_views() WHERE starts_with(view_name, '__files')") == [["0"]]


@pytest.mark.error
@pytest.mark.parametrize(
    "call, message",
    [
        (f"read_files('{V}/none', format => 'csv')", "PATH_NOT_FOUND"),
        (f"read_files('{V}/empty', format => 'csv')", "no files"),
        ("read_files('/Volumes/lake/s/unknown', format => 'csv')", "not found"),
        ("read_files('s3://bucket/a', format => 'csv')", "not from 's3://bucket/a'"),
        ("read_files('folder/a.csv')", "not a full path"),
        (f"read_files('{V}/../../../x', format => 'csv')", "Invalid"),
        (f"read_files('{V}')", "Add the option format"),
        (f"read_files('{V}', format => 'avro')", "with Spark"),
        (f"read_files('{V}', format => 'excel')", "not a file format"),
        (f"read_files('{V}', format => 'csv', colour => 'red')", "'colour'"),
        (f"read_files('{V}', format => 'csv', mode => 'ANY')", "not a mode"),
        (f"read_files('{V}', format => 'csv', skipRows => 'x')", "whole number"),
        (f"read_files('{V}', format => 'csv', schema => 'id id id')", "not a list of columns"),
        (f"read_files('{V}', format => 'csv', header => upper('true'))", "name => 'value'"),
        (f"read_files('{V}', format => 'csv', schema => 'id INT', mode => 'FAILFAST')", "SQL execution failed"),
        ("read_files(format => 'csv')", "needs a path"),
    ],
)
def test_errors_of_read_files(files, call, message):
    files.add("a.csv", "id\nx\n")
    files.add("b.unknown", "id\nx\n")
    (files.folder / "empty").mkdir()

    assert message in files.error(f"SELECT * FROM {call}")


@pytest.mark.error
def test_no_view_on_files(files):
    files.add("a.csv", "id\n1\n")

    assert "Create a table" in files.error(f"CREATE VIEW lake.s.v AS SELECT * FROM read_files('{V}', format => 'csv')")


# --- COPY INTO


@pytest.mark.workflow
@pytest.mark.parametrize("table", ["lake.s.people", "lake.s.plain"])
def test_copy_into_loads_each_file_one_time(files, table):
    files.rows("CREATE TABLE lake.s.plain (id BIGINT, name STRING)")
    before = int(files.rows(f"SELECT count(*) FROM {table}")[0][0])
    copy = f"COPY INTO {table} FROM '{V}' FILEFORMAT = CSV FORMAT_OPTIONS ('header' = 'true')"
    files.add("a.csv", "id,name\n7,Cy\n")

    columns, rows = files.table(copy)
    assert [name for name, _ in columns] == ["num_affected_rows", "num_inserted_rows", "num_skipped_corrupt_files"]
    assert rows == [["1", "1", "0"]]
    files.add("a.csv", "id,name\n7,Cy\n8,Di\n")
    assert files.rows(copy) == [["0", "0", "0"]]
    files.add("b.csv", "name\nEd\n")
    assert files.rows(copy) == [["1", "1", "0"]]

    assert int(files.rows(f"SELECT count(*) FROM {table}")[0][0]) == before + 2
    assert files.rows(f"SELECT id FROM {table} WHERE name = 'Ed'") == [[None]]
    assert files.rows(f"{copy} COPY_OPTIONS ('force' = 'true')") == [["3", "3", "0"]]


@pytest.mark.workflow
def test_a_new_table_loads_all_files_again(files, tmp_path):
    folder = tmp_path / "in"  # not in a volume, because DROP SCHEMA deletes that
    folder.mkdir()
    (folder / "a.json").write_text('{"id": 1}\n')
    copy = f"COPY INTO t FROM '{folder}' FILEFORMAT = JSON"
    here = {"catalog": "lake", "schema": "s"}

    for drop in ("DROP TABLE t", "DROP SCHEMA lake.s CASCADE", "DROP SCHEMA lake.s CASCADE"):
        files.rows("CREATE TABLE t (id INT)", **here)
        assert files.rows(copy, **here)[0][0] == "1"
        files.rows(drop, **({} if "SCHEMA" in drop else here))
        if "SCHEMA" in drop:
            files.rows("CREATE SCHEMA lake.s")


@pytest.mark.workflow
def test_copy_into_with_a_select(files):
    files.add("a.json", '{"id": 1, "n": "x"}\n{"id": 2, "n": "y"}\n')
    files.rows("CREATE TABLE lake.s.t (id INT, n STRING, file STRING)")
    select = f"SELECT *, _metadata.file_name AS file FROM '{V}' WHERE id > 1"

    assert files.rows(f"COPY INTO lake.s.t FROM ({select}) FILEFORMAT = JSON")[0][0] == "1"
    assert files.rows("SELECT * FROM lake.s.t") == [["2", "y", "a.json"]]


@pytest.mark.workflow
def test_copy_into_by_position(files):
    files.add("a.csv", "1,x\n")
    files.rows("CREATE TABLE lake.s.t (a INT, b STRING, c STRING)")

    assert "2 columns" in files.error(f"COPY INTO lake.s.t BY POSITION FROM '{V}' FILEFORMAT = CSV")
    files.rows(f"COPY INTO lake.s.t (a, c) FROM '{V}' FILEFORMAT = CSV")
    assert files.rows("SELECT * FROM lake.s.t") == [["1", None, "x"]]


@pytest.mark.workflow
def test_copy_into_adds_columns(files):
    files.add("a.csv", "id,new\n1,2026-01-02\n")
    files.rows("CREATE TABLE lake.s.t (id INT)")
    copy = f"COPY INTO lake.s.t FROM '{V}' FILEFORMAT = CSV FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')"

    assert "mergeSchema" in files.error(copy)
    assert "mergeSchema" in files.error(f"{copy} VALIDATE ALL")
    assert files.rows(f"{copy} COPY_OPTIONS ('mergeSchema' = 'true') VALIDATE 5 ROWS") == [["1", "2026-01-02"]]
    assert files.rows("SELECT count(*) FROM lake.s.t") == [["0"]]
    assert files.rows(f"{copy} COPY_OPTIONS ('mergeSchema' = 'true')")[0][0] == "1"
    assert files.rows("SELECT id, new FROM lake.s.t") == [["1", "2026-01-02"]]


@pytest.mark.workflow
def test_copy_into_some_files(files):
    for name in ("a.csv", "b.csv", "c.txt"):
        files.add(name, "1\n")
    files.rows("CREATE TABLE lake.s.t (id INT)")

    assert files.rows(f"COPY INTO lake.s.t BY POSITION FROM '{V}' FILEFORMAT = CSV FILES = ('a.csv')")[0][0] == "1"
    assert files.rows(f"COPY INTO lake.s.t BY POSITION FROM '{V}' FILEFORMAT = CSV PATTERN = '*.csv'")[0][0] == "1"


@pytest.mark.error
@pytest.mark.parametrize(
    "rest, message",
    [
        ("FILEFORMAT = CSV FILES = ('none.csv')", "no file 'none.csv'"),
        ("FILEFORMAT = CSV FILES = ('a.csv') PATTERN = '*'", "not both"),
        ("FILEFORMAT = CSV COPY_OPTIONS ('fast' = 'true')", "'fast'"),
        ("FILEFORMAT = CSV QUICKLY", "QUICKLY"),
        ("", "FILEFORMAT"),
        ("WITH (CREDENTIAL x) FILEFORMAT = CSV", "CREDENTIAL"),
        ("FILEFORMAT = CSV", "does not have the columns _c0"),
    ],
)
def test_errors_of_copy_into(files, rest, message):
    files.add("a.csv", "1\n")
    files.rows("CREATE TABLE lake.s.t (id INT)")

    assert message in files.error(f"COPY INTO lake.s.t FROM '{V}' {rest}")
    assert files.rows("SELECT count(*) FROM lake.s.t") == [["0"]]


@pytest.mark.error
def test_copy_into_a_table_that_does_not_exist(files):
    files.add("a.csv", "1\n")

    assert "COPY INTO failed" in files.error(f"COPY INTO lake.s.none FROM '{V}' FILEFORMAT = CSV")
