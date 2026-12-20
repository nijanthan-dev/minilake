"""The versions of a Delta table in SQL: time travel, DESCRIBE HISTORY and RESTORE."""

import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable, write_deltalake

from minilake import delta_log, delta_writer
from minilake.config import settings
from minilake.services import sql_statements

T = "lake.s.people"
HERE = {"catalog": "lake", "schema": "s"}


@pytest.fixture
def versions(lake):
    """Version 0 has the ids 1 and 2, version 1 adds 3, and version 2 removes 1."""
    time.sleep(0.02)
    write_deltalake(lake.location, pa.table({"id": [3], "name": ["Cy"]}), mode="append")
    time.sleep(0.02)
    DeltaTable(lake.location).delete("id = 1")
    return lake


def _times(lake) -> dict:
    return {commit.version: commit.time for commit in delta_log.commits(_folder(lake))}


def _folder(lake) -> Path:
    return Path(lake.location)


@pytest.mark.workflow
@pytest.mark.parametrize(
    "statement, options, expected",
    [
        (f"SELECT id FROM {T} VERSION AS OF 0 ORDER BY id", {}, ["1", "2"]),
        (f"SELECT id FROM {T}@v1 ORDER BY id", {}, ["1", "2", "3"]),
        (f"SELECT id FROM {T} ORDER BY id", {}, ["2", "3"]),
        ("SELECT people.id FROM people FOR VERSION AS OF '0' WHERE people.id > 1", HERE, ["2"]),
        (f"SELECT old.id FROM {T}@v0 AS old LEFT ANTI JOIN {T} AS new ON old.id = new.id", {}, ["1"]),
        ("SELECT id FROM people VERSION AS OF 0 EXCEPT SELECT id FROM people", HERE, ["1"]),
        (f"WITH old AS (SELECT * FROM {T} VERSION AS OF 0) SELECT max(id) FROM old -- VERSION AS OF 7", {}, ["2"]),
        ("SELECT 'a VERSION AS OF 1 @v1'", {}, ["a VERSION AS OF 1 @v1"]),
    ],
)
def test_time_travel(versions, statement, options, expected):
    if settings.sql_dialect == "duckdb":
        statement = statement.replace("LEFT ANTI", "ANTI")
    assert [row[0] for row in versions.rows(statement, **options)] == expected


@pytest.mark.workflow
def test_time_travel_to_a_time(versions):
    at = {version: f"{moment:%Y-%m-%d %H:%M:%S.%f}" for version, moment in _times(versions).items()}

    for version, expected in {0: ["1", "2"], 1: ["1", "2", "3"], 2: ["2", "3"]}.items():
        rows = versions.rows(f"SELECT p.id FROM {T} TIMESTAMP AS OF '{at[version]}' AS p ORDER BY p.id")
        assert [row[0] for row in rows] == expected
    short = f"{_times(versions)[1]:%Y%m%d%H%M%S%f}"[:17]
    assert len(versions.rows(f"SELECT * FROM {T}@{short}")) == 3


@pytest.mark.workflow
def test_a_write_reads_an_old_version(versions):
    versions.rows(f"CREATE TABLE lake.s.copy AS SELECT * FROM {T} VERSION AS OF 0")

    assert versions.rows("SELECT count(*) FROM lake.s.copy") == [["2"]]


@pytest.mark.workflow
def test_the_path_of_a_table(versions):
    path = versions.location.replace("`", "``")

    assert versions.rows(f"SELECT count(*) FROM delta.`{path}` VERSION AS OF 1") == [["3"]]


@pytest.mark.workflow
def test_history(versions):
    reply = versions.sql(f"DESCRIBE HISTORY {T}").json()
    columns = [column["name"] for column in reply["manifest"]["schema"]["columns"]]
    rows = [dict(zip(columns, row)) for row in reply["result"]["data_array"]]

    assert columns == delta_log.HISTORY_SCHEMA.names
    assert [row["version"] for row in rows] == ["2", "1", "0"]
    assert [row["operation"] for row in rows] == ["DELETE", "WRITE", "WRITE"]
    assert "id = 1" in rows[0]["operationParameters"]
    assert versions.rows("DESC HISTORY people LIMIT 1", **HERE)[0][0] == "2"


@pytest.mark.workflow
def test_restore(versions):
    reply = versions.sql(f"RESTORE TABLE {T} TO VERSION AS OF 0").json()
    columns = [column["name"] for column in reply["manifest"]["schema"]["columns"]]
    numbers = dict(zip(columns, reply["result"]["data_array"][0]))

    assert versions.rows(f"SELECT id FROM {T} ORDER BY id") == [["1"], ["2"]]
    assert numbers["num_of_files_after_restore"] == "1"
    assert int(numbers["table_size_after_restore"]) > 0
    assert versions.rows(f"DESCRIBE HISTORY {T} LIMIT 1")[0][4] == "RESTORE"
    at = f"{_times(versions)[1]:%Y-%m-%d %H:%M:%S.%f}"
    assert versions.sql(f"RESTORE {T} TO TIMESTAMP AS OF '{at}'").status_code == 200
    assert len(versions.rows(f"SELECT * FROM {T}")) == 3


@pytest.mark.workflow
def test_restore_with_spark(versions, monkeypatch):
    statements = []

    async def run(statement, kind):
        statements.append(statement)

    monkeypatch.setattr(delta_writer, "is_available", lambda: False)
    monkeypatch.setattr(sql_statements, "_run_delta_statement", run)

    assert versions.sql(f"RESTORE TABLE {T} TO VERSION AS OF 1").status_code == 200
    assert statements == [f"RESTORE TABLE delta.`{versions.location}` TO VERSION AS OF 1"]


@pytest.mark.error
@pytest.mark.parametrize(
    "statement, message",
    [
        (f"SELECT * FROM {T} VERSION AS OF 9", "Available versions: [0, 2]"),
        (f"SELECT * FROM {T} VERSION AS OF x", "whole number"),
        (f"SELECT * FROM {T} VERSION AS OF", "needs a value"),
        (f"SELECT * FROM {T} TIMESTAMP AS OF '2000-01-01'", "before the oldest version"),
        (f"SELECT * FROM {T} TIMESTAMP AS OF '2100-01-01'", "after the latest version"),
        (f"SELECT * FROM {T} TIMESTAMP AS OF 'soon'", "not a time"),
        (f"SELECT * FROM {T} TIMESTAMP AS OF NULL", "is NULL"),
        (f"RESTORE TABLE {T} TO VERSION AS OF 9", "Available versions: [0, 2]"),
        ("DESCRIBE HISTORY lake.s.plain", "has no versions here"),
        ("SELECT * FROM lake.s.plain VERSION AS OF 0", "has no versions here"),
        ("DESCRIBE HISTORY delta.`/does/not/exist`", "not a Delta table"),
    ],
)
def test_errors(versions, statement, message):
    versions.rows("CREATE TABLE lake.s.plain (id INT)")
    reply = versions.sql(statement)

    assert reply.status_code == 400, reply.text
    assert message in reply.json()["message"]


@pytest.mark.error
def test_a_parquet_table_has_no_versions(lake, tmp_path):
    folder = tmp_path / "o'brien" / "files"
    folder.mkdir()
    pq.write_table(pa.table({"id": [1]}), folder / "a.parquet")
    table = {"name": "files", "catalog_name": "lake", "schema_name": "s", "table_type": "EXTERNAL"}
    table |= {"data_source_format": "PARQUET", "storage_location": str(folder)}
    assert lake.request("POST", "/api/2.1/unity-catalog/tables", json=table).status_code == 200

    assert "Parquet table" in lake.sql("DESCRIBE HISTORY lake.s.files").json()["message"]


@pytest.mark.workflow
def test_a_time_without_a_zone_is_utc(versions):
    moment = _times(versions)[1]

    assert moment.tzinfo is timezone.utc
    assert (
        delta_log.version_at(_folder(versions), T, datetime.fromtimestamp(moment.timestamp(), None).astimezone()) == 1
    )
    assert delta_log.version_at(_folder(versions), T, moment.replace(tzinfo=None)) == 1


@pytest.mark.crud
@pytest.mark.parametrize("columns", ["", "(id BIGINT, name STRING)"])
def test_register_a_table_with_a_short_name(lake, columns):
    statement = f"CREATE TABLE again {columns} USING DELTA LOCATION '{{}}'"
    location = lake.location.replace("o'brien", "other")
    write_deltalake(location, pa.table({"id": [7], "name": ["Cy"]}))

    assert lake.sql(statement.format(location), **HERE).status_code == 200
    assert lake.rows("SELECT * FROM lake.s.again") == [["7", "Cy"]]
    filled = lake.sql(statement.format(location).replace("again", "more") + " AS SELECT 1 AS id", **HERE)
    assert "cannot fill a table" in filled.json()["message"]
