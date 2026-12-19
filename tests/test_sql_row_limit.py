"""`row_limit` of the SQL Statement Execution API: the result is cut, the statement is not."""

import asyncio
import contextlib
import csv
import io
import uuid

import duckdb
import pyarrow as pa
import pytest
import requests
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import InvalidParameterValue
from databricks.sdk.service.sql import Disposition, Format, StatementResponse

from minilake.services import sql_statements as sql_service


@pytest.fixture
def run(workspace_client: WorkspaceClient):
    warehouse = workspace_client.warehouses.create(name=f"limit_{uuid.uuid4().hex[:6]}", cluster_size="Small")

    def execute(statement: str, **options) -> StatementResponse:
        return workspace_client.statement_execution.execute_statement(
            statement=statement, warehouse_id=warehouse.id, **options
        )

    return execute


def _download(response: StatementResponse) -> bytes:
    reply = requests.get(response.result.external_links[0].external_link, timeout=10)
    reply.raise_for_status()
    return reply.content


@pytest.mark.crud
@pytest.mark.parametrize(
    "available, limit, returned, truncated",
    [
        pytest.param(4, 5, 4, False, id="fewer-than-the-limit"),
        pytest.param(5, 5, 5, False, id="exactly-the-limit"),
        pytest.param(6, 5, 5, True, id="more-than-the-limit"),
        pytest.param(0, 5, 0, False, id="empty-result"),
        pytest.param(3, 0, 0, True, id="zero-limit"),
        pytest.param(0, 0, 0, False, id="zero-limit-empty-result"),
        pytest.param(3, None, 3, False, id="no-limit"),
        pytest.param(3, 2**63 - 1, 3, False, id="largest-limit"),
    ],
)
def test_row_limit_inline(workspace_client, run, available, limit, returned, truncated):
    response = run(f"SELECT i AS id FROM range({available}) t(i) ORDER BY i", row_limit=limit)

    assert response.manifest.truncated is truncated
    assert response.manifest.total_row_count == returned
    assert [column.name for column in response.manifest.schema.columns] == ["id"]
    assert [row[0] for row in response.result.data_array or []] == [str(i) for i in range(returned)]

    again = workspace_client.statement_execution.get_statement(response.statement_id)
    assert again.manifest.as_dict() == response.manifest.as_dict()
    assert again.result.as_dict() == response.result.as_dict()


@pytest.mark.error
@pytest.mark.parametrize("limit", [-1, 2**63])
def test_row_limit_out_of_range_is_rejected(run, limit):
    with pytest.raises(InvalidParameterValue, match="row_limit"):
        run("SELECT 1", row_limit=limit)


@pytest.mark.crud
def test_row_limit_keeps_types_nulls_nested_values_and_duplicate_names(run):
    statement = (
        "SELECT i AS a, NULL AS a, [i, i + 1] AS tags, {'k': i} AS s, 1.50::DECIMAL(10, 2) AS d FROM range(9) t(i)"
    )
    full, capped = run(statement), run(statement, row_limit=2)

    assert capped.manifest.schema.as_dict() == full.manifest.schema.as_dict()
    assert [column.name for column in capped.manifest.schema.columns][:2] == ["a", "a"]
    assert capped.result.data_array == full.result.data_array[:2]


@pytest.mark.crud
@pytest.mark.parametrize("limit, truncated", [(2, True), (3, False), (0, True)])
def test_row_limit_external_formats(run, limit, truncated):
    statement = "SELECT i AS id, DATE '2024-01-01' + i::INTEGER AS day FROM range(3) t(i)"
    full = run(statement, disposition=Disposition.EXTERNAL_LINKS, format=Format.ARROW_STREAM)
    full_table = pa.ipc.open_stream(_download(full)).read_all()

    for fmt in (Format.JSON_ARRAY, Format.CSV, Format.ARROW_STREAM):
        response = run(statement, disposition=Disposition.EXTERNAL_LINKS, format=fmt, row_limit=limit)
        assert response.manifest.truncated is truncated
        assert response.manifest.total_row_count == limit
        content = _download(response)
        if fmt is Format.JSON_ARRAY:
            assert len(requests.models.complexjson.loads(content)) == limit
        elif fmt is Format.CSV:
            rows = list(csv.reader(io.StringIO(content.decode())))
            assert (rows[0], len(rows) - 1) == (["id", "day"], limit)
        else:
            assert pa.ipc.open_stream(content).read_all().equals(full_table.slice(0, limit), check_metadata=True)


@pytest.mark.crud
@pytest.mark.parametrize("fmt", [Format.JSON_ARRAY, Format.ARROW_STREAM])
def test_row_limit_cuts_after_a_chunk_boundary(workspace_client, run, fmt):
    limit = sql_service._CHUNK_SIZE + 1
    response = run(
        f"SELECT i FROM range({limit + 5000}) t(i) ORDER BY i",
        disposition=Disposition.EXTERNAL_LINKS,
        format=fmt,
        row_limit=limit,
    )
    assert (response.manifest.total_chunk_count, response.manifest.total_row_count) == (2, limit)
    assert response.manifest.truncated is True

    last = workspace_client.statement_execution.get_statement_result_chunk_n(response.statement_id, 1)
    assert last.external_links[0].row_count == 1
    assert last.external_links[0].next_chunk_index is None
    content = requests.get(last.external_links[0].external_link, timeout=10).content
    if fmt is Format.ARROW_STREAM:
        assert pa.ipc.open_stream(content).read_all().column(0).to_pylist() == [limit - 1]
    else:
        assert requests.models.complexjson.loads(content) == [[str(limit - 1)]]


@pytest.mark.workflow
def test_row_limit_does_not_change_what_a_statement_writes(run):
    table = f"limit_{uuid.uuid4().hex[:6]}"
    run(f"CREATE TABLE {table} (id INTEGER)")
    try:
        response = run(f"INSERT INTO {table} SELECT * FROM range(5000) RETURNING id", row_limit=3)
        assert (len(response.result.data_array), response.manifest.truncated) == (3, True)
        run(f"INSERT INTO {table} VALUES (-1)", row_limit=0)
        # One write each: a second run of either statement would change the count.
        assert run(f"SELECT count(*) FROM {table}").result.data_array == [["5001"]]
    finally:
        run(f"DROP TABLE {table}")


@pytest.mark.crud
def test_query_history_counts_the_returned_rows(workspace_client, run):
    statement_id = run("SELECT * FROM range(50)", row_limit=5).statement_id
    history = workspace_client.query_history.list(max_results=10).res
    assert next(q for q in history if q.query_id == statement_id).rows_produced == 5


@pytest.mark.workflow
@pytest.mark.parametrize("include_arrow", [False, True])
def test_only_the_returned_rows_are_read_and_formatted(monkeypatch, include_arrow):
    @contextlib.asynccontextmanager
    async def session(*args):
        with duckdb.connect() as conn:
            yield conn

    formatted = []
    monkeypatch.setattr(sql_service, "_uc_session", session)
    monkeypatch.setattr(sql_service, "_format_value", formatted.append)

    # A thousand billion rows: the test ends only if the server stops at the limit.
    _, _, rows, table, truncated = asyncio.run(
        sql_service._execute_sql_real_typed(
            "w", "SELECT * FROM range(1000000000000)", include_arrow=include_arrow, row_limit=200
        )
    )

    assert (len(rows), truncated) == (200, True)
    assert len(formatted) == (0 if include_arrow else 200)
    assert (table.num_rows if include_arrow else table) == (200 if include_arrow else None)
