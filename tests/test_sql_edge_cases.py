"""Statement Execution API: wrong requests, formats with many chunks, and a cancel before the end."""

import asyncio
import csv
import io
import json

import httpx
import pyarrow as pa
import pytest
from fastapi import Request

from minilake.errors import DatabricksError
from minilake.models.sql import ExecuteStatementRequest
from minilake.services import sql_statements, sql_warehouses

STATEMENTS = "/api/2.0/sql/statements"
HISTORY = "/api/2.0/sql/history/queries"


class Sql:
    """The API as plain JSON, because the SDK cannot send a wrong request."""

    def __init__(self, client: httpx.Client):
        self.client = client
        self.warehouse = client.post("/api/2.0/sql/warehouses", json={"name": "edge"}).json()["id"]

    def run(self, statement: str, status: int = 200, **options) -> dict:
        body = {"warehouse_id": self.warehouse, "statement": statement, **options}
        answer = self.client.post(STATEMENTS, json=body)
        assert answer.status_code == status, answer.text
        return answer.json()

    def get(self, path: str, status: int = 200, **query) -> dict:
        answer = self.client.get(path, params=query)
        assert answer.status_code == status, answer.text
        return answer.json()


@pytest.fixture
def sql(minilake_server):
    with httpx.Client(base_url=minilake_server, timeout=30) as client:
        yield Sql(client)


@pytest.mark.error
@pytest.mark.parametrize(
    "options, status, message",
    [
        ({"warehouse_id": "none"}, 400, "Warehouse 'none' not found"),
        ({"disposition": "SOMEWHERE"}, 501, "Disposition 'SOMEWHERE'"),
        ({"disposition": "EXTERNAL_LINKS", "format": "XML"}, 501, "Format 'XML'"),
        ({"format": "CSV"}, 400, "requires disposition=EXTERNAL_LINKS"),
        ({"wait_timeout": "soon"}, 400, "wait_timeout"),
        ({"wait_timeout": "51s"}, 400, "wait_timeout"),
        ({"catalog": "no_such_catalog"}, 400, "no_such_catalog"),
        ({"schema": "no_such_schema"}, 400, "no_such_schema"),
    ],
)
def test_wrong_options(sql, options, status, message):
    assert message in sql.run("SELECT 1", status, **options)["message"]


@pytest.mark.error
def test_statements_and_chunks_that_do_not_exist(sql):
    statement = sql.run("SELECT 1")["statement_id"]
    assert "not found" in sql.get(f"{STATEMENTS}/none", 404)["message"]
    assert "Chunk 1 not found" in sql.get(f"{STATEMENTS}/{statement}/result/chunks/1", 404)["message"]
    assert "Chunk -1 not found" in sql.get(f"{STATEMENTS}/{statement}/result/chunks/-1/data", 404)["message"]
    assert sql.client.post(f"{STATEMENTS}/none/cancel").status_code == 404
    other = f"/api/2.0/sql/warehouses/other/statements/{statement}"
    assert "not found on warehouse 'other'" in sql.get(other, 404)["message"]
    wrong = sql.client.post(f"/api/2.0/sql/warehouses/{sql.warehouse}/statements", json={"statement": ["SELECT 1"]})
    assert wrong.status_code == 400 and "statement" in wrong.json()["message"]


def _chunks(sql: Sql, answer: dict) -> list:
    """The content of each chunk. Each link names the next one."""
    found, link = [], answer["result"]["external_links"][0]
    while True:
        assert link["chunk_index"] == len(found)
        content = sql.client.get(link["external_link"]).content
        assert len(content) == link["byte_count"]
        found.append(content)
        if not (following := link.get("next_chunk_internal_link")):
            return found
        link = sql.get(following)["external_links"][0]


@pytest.mark.workflow
@pytest.mark.parametrize("fmt", ["JSON_ARRAY", "CSV", "ARROW_STREAM"])
def test_each_format_in_many_chunks(sql, fmt):
    count = sql_statements._CHUNK_SIZE * 2 + 3
    answer = sql.run(f"SELECT i FROM range({count}) t(i)", disposition="EXTERNAL_LINKS", format=fmt)
    chunks = _chunks(sql, answer)
    assert (len(chunks), answer["manifest"]["total_chunk_count"]) == (3, 3)
    if fmt == "ARROW_STREAM":
        values = [value for chunk in chunks for value in pa.ipc.open_stream(chunk).read_all()["i"].to_pylist()]
    elif fmt == "CSV":
        rows = [row for chunk in chunks for row in csv.reader(io.StringIO(chunk.decode()))]
        values = [int(row[0]) for row in rows if row != ["i"]]
    else:
        values = [int(row[0]) for chunk in chunks for row in json.loads(chunk)]
    assert values == list(range(count))


@pytest.mark.crud
def test_byte_limit_cuts_an_arrow_result(sql):
    options = {"disposition": "EXTERNAL_LINKS", "format": "ARROW_STREAM"}
    full = sql.run("SELECT i FROM range(1000) t(i)", byte_limit=1_000_000, **options)
    cut = sql.run("SELECT i FROM range(1000) t(i)", byte_limit=800, **options)
    assert (full["manifest"].get("truncated", False), full["manifest"]["total_row_count"]) == (False, 1000)
    assert cut["manifest"]["truncated"] and 0 < cut["manifest"]["total_row_count"] < 1000


@pytest.mark.error
def test_history_filters(sql):
    good, bad = sql.run("SELECT 1")["statement_id"], sql.run("SELECT * FROM no_such_table", 400)
    assert "no_such_table" in bad["message"]

    def listed(**filters) -> list:
        return [entry["query_id"] for entry in sql.get(HISTORY, filter_by=json.dumps(filters)).get("res") or []]

    assert len(listed()) == 2
    assert listed(statuses=["FINISHED"]) == [good]
    assert listed(statement_ids=["none"]) == []
    started = sql.get(HISTORY, filter_by=json.dumps({"statement_ids": [good]}))["res"][0]["query_start_time_ms"]
    assert good in listed(query_start_time_range={"start_time_ms": started, "end_time_ms": started + 60_000})
    assert listed(query_start_time_range={"start_time_ms": started + 600_000}) == []
    assert listed(query_start_time_range={"end_time_ms": started - 1}) == []

    for wrong, message in (
        ("no json", "must be a JSON object"),
        ("[]", "must be a JSON object"),
        ('{"statuses": "FINISHED"}', "filter_by.statuses must be a list"),
        ('{"query_start_time_range": {"start_time_ms": "x"}}', "integer bounds"),
    ):
        assert message in sql.get(HISTORY, 400, filter_by=wrong)["message"]
    dotted = {"filter_by.query_start_time_range.end_time_ms": "x"}
    assert "must be an integer" in sql.get(HISTORY, 400, **dotted)["message"]
    for wrong in ({"max_results": 0}, {"max_results": 1001}, {"page_token": "x"}, {"page_token": "-1"}):
        assert next(iter(wrong)) in sql.get(HISTORY, 400, **wrong)["message"]


@pytest.mark.crud
@pytest.mark.parametrize(
    "statement, expected",
    [
        ("SELECT `a` -- `b`\n, `c``d`", 'SELECT "a" -- `b`\n, "c`d"'),
        ("SELECT /* `a` /* `b` */ `c` */ `d`", 'SELECT /* `a` /* `b` */ `c` */ "d"'),
        ("SELECT '`a`' AS `b`, \"`c`\"", 'SELECT \'`a`\' AS "b", "`c`"'),
        ("SELECT $$`a`$$, $x$ `b` $$ $x$, `c`", 'SELECT $$`a`$$, $x$ `b` $$ $x$, "c"'),
        ("SELECT E'it\\'s `a`'\n  'b\\'`' , `c`", "SELECT E'it\\'s `a`'\n  'b\\'`' , \"c\""),
        ('SELECT `a"b`', 'SELECT "a""b"'),
        ("SELECT `open", "SELECT `open"),
    ],
)
def test_backticks_are_names_only_outside_strings_and_comments(statement, expected):
    assert sql_statements._debacktick_identifiers(statement) == expected


@pytest.mark.workflow
def test_a_cancel_stops_a_statement_that_has_not_ended(monkeypatch):
    """SQL runs to its end once it starts, so this test holds a statement at its start."""
    monkeypatch.setitem(sql_warehouses._state["warehouses"], "w", {})
    ended = []

    async def hold(*_args, **_options):
        try:
            await asyncio.Event().wait()
        finally:
            ended.append(True)

    monkeypatch.setattr(sql_statements, "_execute_sql_real_typed", hold)

    async def run() -> str:
        request = ExecuteStatementRequest(warehouse_id="w", statement="SELECT 1", wait_timeout="0s")
        started = json.loads((await sql_statements.execute_statement(request, None)).body)
        assert started["status"]["state"] == "PENDING"
        await asyncio.sleep(0)
        await sql_statements.cancel_statement(started["statement_id"])
        await asyncio.sleep(0.01)
        return started["statement_id"]

    statement_id = asyncio.run(run())
    try:
        record = sql_statements._state["statements"][statement_id]
        assert (record["status"], ended, statement_id in sql_statements._running) == ("CANCELED", [True], False)
    finally:
        sql_statements._state["statements"].pop(statement_id, None)


@pytest.mark.workflow
@pytest.mark.parametrize("on_timeout, state", [(None, "RUNNING"), ("CONTINUE", "RUNNING"), ("CANCEL", "CANCELED")])
def test_a_long_statement_answers_before_its_end(monkeypatch, on_timeout, state):
    """As on Databricks: the client asks again for a statement that takes longer than `wait_timeout`."""
    monkeypatch.setitem(sql_warehouses._state["warehouses"], "w", {})
    monkeypatch.setattr(sql_statements, "_DEFAULT_WAIT_SECONDS", 0.01)

    async def run() -> tuple:
        go = asyncio.Event()

        async def hold(*_args, **_options):
            await go.wait()
            return ["one"], ["INTEGER"], [[1]], None, False

        monkeypatch.setattr(sql_statements, "_execute_sql_real_typed", hold)
        body = ExecuteStatementRequest(warehouse_id="w", statement="SELECT 1", on_wait_timeout=on_timeout)
        request = Request({"type": "http", "headers": []})
        started = json.loads((await sql_statements.execute_statement(body, request)).body)
        go.set()
        await asyncio.sleep(0.01)
        return started, sql_statements._state["statements"].pop(started["statement_id"])

    started, record = asyncio.run(run())
    assert (started["status"]["state"], started.get("result")) == (state, None)
    ended = ("CANCELED", 0) if on_timeout == "CANCEL" else ("SUCCEEDED", 1)
    assert (record["status"], record["row_count"]) == ended


@pytest.mark.error
def test_a_long_statement_that_fails_keeps_its_error(monkeypatch):
    monkeypatch.setitem(sql_warehouses._state["warehouses"], "w", {})
    monkeypatch.setattr(sql_statements, "_DEFAULT_WAIT_SECONDS", 0.01)

    async def fail(*_args, **_options):
        await asyncio.sleep(0.03)
        raise DatabricksError("INVALID_REQUEST", "Delta MERGE failed")

    async def run() -> dict:
        monkeypatch.setattr(sql_statements, "_execute_sql_real_typed", fail)
        request = ExecuteStatementRequest(warehouse_id="w", statement="SELECT 1")
        started = json.loads((await sql_statements.execute_statement(request, None)).body)
        assert started["status"]["state"] == "RUNNING"
        await asyncio.sleep(0.06)
        return sql_statements._state["statements"].pop(started["statement_id"])

    record = asyncio.run(run())
    assert (record["status"], record["error_message"]) == ("FAILED", "Delta MERGE failed")
