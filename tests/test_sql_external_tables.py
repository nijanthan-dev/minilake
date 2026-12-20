"""EXTERNAL Delta tables behave like other tables in SQL, whatever the form of the statement."""

import re
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable

from minilake import docker_executor
from minilake.config import settings
from minilake.services import kafka, sql_statements


@pytest.mark.workflow
@pytest.mark.parametrize(
    "statement, options, expected",
    [
        ("SELECT id FROM LAKE.S.People ORDER BY id", {}, [["1"], ["2"]]),
        ("SELECT id FROM people ORDER BY id", {"catalog": "lake", "schema": "s"}, [["1"], ["2"]]),
        ("SELECT id FROM s.people ORDER BY id", {"catalog": "lake"}, [["1"], ["2"]]),
        ("SELECT id FROM People ORDER BY id", {"catalog": "LAKE", "schema": "S"}, [["1"], ["2"]]),
        ("SELECT people.name FROM lake.s.people WHERE people.id = 2", {}, [["Bob"]]),
        (
            "SELECT people.id, p.name FROM lake.s.people JOIN lake.s.people AS p ON people.id = p.id ORDER BY 1",
            {},
            [["1", "Alice"], ["2", "Bob"]],
        ),
        ("WITH people AS (SELECT 42 AS id) SELECT id FROM people", {"catalog": "lake", "schema": "s"}, [["42"]]),
        ("WITH people(id) AS (SELECT 42) SELECT people.id FROM people", {"catalog": "lake", "schema": "s"}, [["42"]]),
    ],
)
def test_select(lake, statement, options, expected):
    assert lake.rows(statement, **options) == expected


@pytest.mark.workflow
def test_describe(lake):
    assert [row[:2] for row in lake.rows("DESCRIBE TABLE lake.s.people")] == [["id", "BIGINT"], ["name", "VARCHAR"]]


@pytest.mark.crud
def test_drop_removes_the_table_and_keeps_the_files(lake):
    assert lake.sql("DROP TABLE lake.s.PEOPLE").status_code == 200

    assert lake.sql("SELECT * FROM lake.s.people").status_code == 400
    assert lake.request("GET", "/api/2.1/unity-catalog/tables/lake.s.people").status_code == 404
    assert DeltaTable(lake.location).version() == 0


def _spark(monkeypatch, logs: str = "") -> list:
    """Catch the statements that go to Spark."""
    sent = []

    async def run_python_task(path, **_options):
        script = open(path).read()
        compile(script, "script", "exec")
        line = next(line for line in script.splitlines() if line.startswith("result = spark.sql("))
        files = [Path(file) for file in re.findall(r"parquet\.`([^`]*)`", line)]
        exec(line, {"spark": SimpleNamespace(sql=sent.append)})
        sent.extend(pq.read_table(file).to_pylist() for file in files)
        return SimpleNamespace(exit_code=0, error=None, logs=logs)

    monkeypatch.setattr(docker_executor, "run_python_task", run_python_task)
    return sent


@pytest.mark.workflow
@pytest.mark.parametrize(
    "statement, sent",
    [
        (
            "UPDATE lake.s.people SET name = 'a, b = c', id = coalesce(id, 0) WHERE `id` = 2",
            "UPDATE {target} AS `people` SET name = 'a, b = c', id = coalesce(id, 0) WHERE `id` = 2",
        ),
        ("UPDATE lake.s.people AS p SET p.id = 5", "UPDATE {target} AS p SET p.id = 5"),
        (
            """/* note */ delete from `lake`.`s`.`people` WHERE `name` = "Bob\"""",
            """/* note */ delete from {target} AS `people` WHERE `name` = "Bob\"""",
        ),
        ("DELETE FROM lake.s.people;", "DELETE FROM {target} AS `people`"),
        ("TRUNCATE TABLE lake.s.people", "DELETE FROM {target}"),
        ("OPTIMIZE lake.s.people ZORDER BY (id)", "OPTIMIZE {target} ZORDER BY (id)"),
        ("VACUUM lake.s.people RETAIN 200 HOURS DRY RUN", "VACUUM {target} RETAIN 200 HOURS DRY RUN"),
        ("ALTER TABLE lake.s.people ADD COLUMN x INT", "ALTER TABLE {target} ADD COLUMN x INT"),
        ("DESCRIBE DETAIL lake.s.people", "DESCRIBE DETAIL {target}"),
        (
            "INSERT OVERWRITE TABLE lake.s.people WITH a AS (SELECT * FROM lake.s.people) SELECT * FROM a",
            "INSERT OVERWRITE TABLE {target} WITH a AS (SELECT * FROM {target} AS `people`) SELECT * FROM a",
        ),
        ("INSERT INTO lake.s.people BY NAME SELECT 1 AS id", "INSERT INTO {target} BY NAME SELECT 1 AS id"),
        (
            "INSERT INTO lake.s.people REPLACE WHERE id = 1 SELECT 1, 'x'",
            "INSERT INTO {target} REPLACE WHERE id = 1 SELECT 1, 'x'",
        ),
    ],
)
def test_spark_gets_the_text_of_the_user(lake, monkeypatch, statement, sent):
    caught = _spark(monkeypatch)

    assert lake.sql(statement).status_code == 200
    assert caught == [sent.format(target=f"delta.`{lake.location}`")]


@pytest.mark.workflow
def test_merge_from_a_table_of_duckdb(lake, monkeypatch):
    caught = _spark(monkeypatch, """a line\nMINILAKE_RESULT [["num_affected_rows"], [[2]]]\n""")
    lake.rows("CREATE TABLE lake.s.new AS SELECT 2 AS id, 'Bo' AS name")
    merge = "MERGE INTO people USING new ON people.id = new.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"

    assert lake.rows(merge, catalog="lake", schema="s") == [["2"]]
    assert caught[0].startswith(f"MERGE INTO delta.`{lake.location}` AS `people` USING parquet.`")
    assert "` AS `new` ON people.id = new.id WHEN MATCHED" in caught[0]
    assert caught[1] == [{"id": 2, "name": "Bo"}]
    assert list((settings.data_dir / "scratch").iterdir()) == []


@pytest.mark.error
@pytest.mark.parametrize(
    "statement, message",
    [
        ("MERGE INTO lake.s.people USING lake.s.none n ON true WHEN MATCHED THEN DELETE", "Failed to prepare the data"),
        ("UPDATE lake.s.people SET id = ((1 WHERE id = 1", "PARSE_SYNTAX_ERROR"),
    ],
)
def test_wrong_statements_for_spark(lake, statement, message):
    reply = lake.sql(statement)

    assert reply.status_code == 400
    assert message in reply.json()["message"]


@pytest.mark.error
def test_numbers_that_json_cannot_hold_are_text(lake):
    statement = "SELECT 9007199254740991, 9007199254740992, CAST('NaN' AS DOUBLE), CAST('-Infinity' AS DOUBLE)"
    expected = [["9007199254740991", "9007199254740992", "NaN", "-Infinity"]]
    assert lake.rows(statement) == expected

    link = lake.sql(statement, disposition="EXTERNAL_LINKS").json()["result"]["external_links"][0]["external_link"]
    assert lake.request("GET", link).json() == expected


@pytest.mark.error
@pytest.mark.parametrize("statement", ["", "  ", "-- only a comment"])
def test_empty_statement_has_a_clear_error(lake, statement):
    reply = lake.sql(statement)
    assert (reply.status_code, reply.json()["message"]) == (400, "The statement is empty")


@pytest.mark.error
@pytest.mark.parametrize(
    "parameters",
    [
        {"page_token": "-5"},
        {"filter_by": '{"query_start_time_range": {"start_time_ms": "soon"}}'},
        {"filter_by": '{"query_start_time_range": [1]}'},
        {"filter_by": '{"statuses": "FAILED"}'},
    ],
)
def test_bad_history_filter_is_a_client_error(lake, parameters):
    reply = lake.request("GET", "/api/2.0/sql/history/queries", params=parameters)
    assert (reply.status_code, reply.json()["error_code"]) == (400, "INVALID_PARAMETER_VALUE")


@pytest.mark.workflow
@pytest.mark.parametrize(
    "statement, kind",
    [
        ("WITH a AS (SELECT count(*) AS c FROM t), b AS (SELECT 1) SELECT * FROM a", "SELECT"),
        ("WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a", "INSERT"),
        ("-- a note\nSELECT 1", "SELECT"),
        ("/* a note */ (SELECT 1)", "SELECT"),
        ("", None),
    ],
)
def test_statement_type(statement, kind):
    assert sql_statements._statement_type(statement) == kind


@pytest.mark.workflow
def test_legacy_objects(lake):
    base = "/api/2.0/preview/sql"
    dashboard = lake.request("POST", f"{base}/dashboards", json={"name": "d"}).json()
    changed = lake.request("POST", f"{base}/dashboards/{dashboard['id']}", json={"name": "e", "id": "other"}).json()
    assert (changed["id"], changed["name"]) == (dashboard["id"], "e")

    query = lake.request("POST", f"{base}/queries", json={"name": "q", "query": "SELECT 1"}).json()
    lake.request("DELETE", f"{base}/queries/{query['id']}")
    assert lake.request("GET", f"{base}/queries/{query['id']}").json()["is_archived"] is True

    reply = lake.request("POST", f"{base}/queries", json={"name": 5})
    assert (reply.status_code, reply.json()["error_code"]) == (400, "INVALID_PARAMETER_VALUE")


@pytest.mark.workflow
def test_many_leading_comments_are_fast():
    statement = "/* a note */\n" * 200 + "SELECT 1"
    for pattern in (sql_statements._INSERT_RE, sql_statements._SPARK_DELTA_RE, sql_statements._DROP_TABLE_RE):
        assert pattern.match(statement) is None


@pytest.mark.workflow
def test_insert_from_kafka(lake, monkeypatch):
    async def read(options):
        return pa.table({"value": ["Cy"], "offset": [3]})

    monkeypatch.setattr(kafka, "read_as_table", read)
    source = "read_kafka(bootstrapServers => 'minilake-kafka:9092', subscribe => 'people')"

    assert lake.sql(f"INSERT INTO lake.s.people SELECT offset, value FROM {source}").status_code == 200
    assert lake.sql(f"INSERT INTO lake.s.people SELECT no_column FROM {source}").status_code == 400
    assert lake.rows("SELECT id, name FROM lake.s.people ORDER BY id")[-1] == ["3", "Cy"]
    assert lake.rows("SELECT count(*) FROM duckdb_views() WHERE starts_with(view_name, '__kafka')") == [["0"]]
