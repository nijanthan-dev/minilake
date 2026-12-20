"""EXTERNAL Delta tables behave like other tables in SQL, whatever the form of the statement."""

import asyncio
from types import SimpleNamespace

import httpx
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from minilake import docker_executor
from minilake.app import create_app
from minilake.config import settings
from minilake.services import kafka, sql_statements


class Lake:
    """MiniLake in this process. The data folder has an apostrophe in its name."""

    def __init__(self, loop, client, location):
        self._loop, self._client, self.location = loop, client, location

    def request(self, method: str, path: str, **options) -> httpx.Response:
        return self._loop.run_until_complete(self._client.request(method, path, **options))

    def sql(self, statement: str, **options) -> httpx.Response:
        body = {"warehouse_id": self.warehouse, "statement": statement, **options}
        return self.request("POST", "/api/2.0/sql/statements", json=body)

    def rows(self, statement: str, **options) -> list:
        reply = self.sql(statement, **options)
        assert reply.status_code == 200, reply.text
        return reply.json()["result"]["data_array"]


@pytest.fixture(params=["duckdb", "databricks"])
def lake(request, tmp_path, monkeypatch):
    data_dir = tmp_path / "o'brien"
    data_dir.mkdir()
    monkeypatch.setattr(settings, "data_dir", data_dir)
    monkeypatch.setattr(settings, "sql_dialect", request.param)
    monkeypatch.setattr(settings, "persist_state", False)
    monkeypatch.setattr(settings, "spark_prewarm", False, raising=False)
    monkeypatch.setattr(settings, "notebook_enabled", False)
    loop = asyncio.new_event_loop()
    app = create_app()
    lifespan = app.router.lifespan_context(app)
    loop.run_until_complete(lifespan.__aenter__())
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://minilake")
    found = Lake(loop, client, str(data_dir / "delta" / "people"))
    uc = "/api/2.1/unity-catalog"
    found.request("POST", f"{uc}/catalogs", json={"name": "lake"})
    found.request("POST", f"{uc}/schemas", json={"name": "s", "catalog_name": "lake"})
    found.warehouse = found.request("POST", "/api/2.0/sql/warehouses", json={"name": "w"}).json()["id"]
    write_deltalake(found.location, pa.table({"id": [1, 2], "name": ["Alice", "Bob"]}))
    table = {"name": "people", "catalog_name": "lake", "schema_name": "s", "table_type": "EXTERNAL"}
    table |= {"data_source_format": "DELTA", "storage_location": found.location}
    assert found.request("POST", f"{uc}/tables", json=table).status_code == 200
    try:
        yield found
    finally:
        found.request("POST", "/_minilake/reset?full=true")
        loop.run_until_complete(client.aclose())
        loop.run_until_complete(lifespan.__aexit__(None, None, None))
        loop.close()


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


@pytest.mark.workflow
@pytest.mark.parametrize(
    "statement, options",
    [
        ("INSERT INTO Lake.S.People VALUES (3, 'Cy')", {}),
        ("INSERT INTO people VALUES (3, 'Cy')", {"catalog": "lake", "schema": "s"}),
        ("INSERT INTO TABLE lake.s.people (`id`, `name`) VALUES (3, 'Cy'); -- end", {}),
        ("-- a note\nINSERT INTO lake.s.people WITH new AS (SELECT 3 AS id, 'Cy' AS name) SELECT * FROM new", {}),
        ("INSERT INTO lake.s.people SELECT people.id + 2, 'Cy' FROM lake.s.people WHERE people.id = 1 -- end", {}),
    ],
)
def test_insert(lake, statement, options):
    assert lake.rows(statement, **options) == [["1"]]
    assert lake.rows("SELECT id, name FROM lake.s.people ORDER BY id")[-1] == ["3", "Cy"]


@pytest.mark.crud
@pytest.mark.parametrize(
    "statement, sent",
    [
        (
            "UPDATE lake.s.people SET name = 'a, b = c', id = coalesce(id, 0) WHERE `id` = 2",
            "UPDATE {target} AS `people` SET name = 'a, b = c', id = coalesce(id, 0) WHERE `id` = 2",
        ),
        ("UPDATE lake.s.people AS p SET p.id = 5", "UPDATE {target} AS p SET p.id = 5"),
        (
            '/* note */ delete from `lake`.`s`.`people` WHERE `name` = "Bob"',
            'delete from {target} AS `people` WHERE `name` = "Bob"',
        ),
        ("DELETE FROM lake.s.people;", "DELETE FROM {target} AS `people`;"),
    ],
)
def test_update_and_delete_send_the_text_of_the_user_to_spark(lake, monkeypatch, statement, sent):
    scripts = []

    async def run_python_task(path, **_options):
        scripts.append(open(path).read())
        return SimpleNamespace(exit_code=0, error=None, logs="")

    monkeypatch.setattr(docker_executor, "run_python_task", run_python_task)
    assert lake.sql(statement).status_code == 200

    statement_sent = []
    compile(scripts[0], "script", "exec")
    session = SimpleNamespace(sql=statement_sent.append)
    line = next(line for line in scripts[0].splitlines() if line.startswith("spark.sql("))
    exec(line, {"spark": session})
    assert statement_sent == [sent.format(target=f"delta.`{lake.location}`")]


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
    for pattern in (sql_statements._INSERT_RE, sql_statements._UPDATE_DELETE_RE, sql_statements._DROP_TABLE_RE):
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
