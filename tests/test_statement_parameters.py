"""Parameters, limits, waiting and version 2 of the Statement Execution API."""

import time
from datetime import timedelta

import pytest
from databricks.sdk.errors import BadRequest, InvalidParameterValue, NotFound
from databricks.sdk.service import statementexecutionv2 as v2
from databricks.sdk.service.sql import QueryTag, StatementParameterListItem, StatementState

P = StatementParameterListItem


@pytest.fixture
def warehouse(workspace_client):
    return workspace_client.warehouses.create(name="parameters_wh").id


@pytest.fixture
def run(workspace_client, warehouse):
    def execute(statement, *parameters, **options):
        return workspace_client.statement_execution.execute_statement(
            statement, warehouse, parameters=list(parameters) or None, **options
        )

    return execute


@pytest.mark.crud
def test_named_parameters_are_values(run):
    rows = run(
        "SELECT :name AS n, :day + INTERVAL 1 DAY AS d, :n * 2 AS i, :none AS x, 'a :name' AS t, '1'::INT AS c",
        P("name", value="it's \\ a `test` -- no comment"),
        P("day", value="2024-02-28", type="DATE"),
        P("n", value="21", type="INT"),
        P("none", type="INT"),
    ).result.data_array
    assert rows[0][0] == "it's \\ a `test` -- no comment"
    assert rows[0][1].startswith("2024-02-29")
    assert rows[0][2:] == ["42", None, "a :name", "1"]


@pytest.mark.crud
def test_a_value_is_never_sql(run):
    rows = run("SELECT count(*) FROM range(5) t(i) WHERE CAST(i AS STRING) = :v", P("v", value="x' OR '1'='1"))
    assert rows.result.data_array == [["0"]]


@pytest.mark.crud
def test_identifier_clause(workspace_client, run):
    workspace_client.catalogs.create("params_cat")  # with its schema "default"
    run("CREATE TABLE params_cat.default.named AS SELECT 7 AS id")
    rows = run("SELECT id FROM IDENTIFIER(:tbl)", P("tbl", value="params_cat.default.named")).result
    assert rows.data_array == [["7"]]


@pytest.mark.error
def test_parameter_errors(run):
    with pytest.raises(BadRequest, match="UNBOUND_SQL_PARAMETER.*missing"):
        run("SELECT :missing", P("other", value="1"))
    with pytest.raises(BadRequest, match="has type"):
        run("SELECT :a", P("a", value="1", type="INT) --"))


@pytest.mark.crud
def test_byte_limit(run):
    full = run("SELECT i FROM range(100) t(i)", byte_limit=10_000)
    cut = run("SELECT i FROM range(100) t(i)", byte_limit=50)
    assert (full.manifest.truncated, len(full.result.data_array)) == (False, 100)
    assert cut.manifest.truncated and 0 < len(cut.result.data_array) < 20


@pytest.mark.workflow
def test_wait_timeout_zero_returns_before_the_result(workspace_client, run):
    started = run("SELECT 1 AS one", wait_timeout="0s")
    assert (started.status.state, started.result) == (StatementState.PENDING, None)
    assert _finished(workspace_client, started).result.data_array == [["1"]]

    failed = _finished(workspace_client, run("SELECT * FROM no_such_table", wait_timeout="0s"))
    assert failed.status.state is StatementState.FAILED
    assert "no_such_table" in failed.status.error.message
    with pytest.raises(InvalidParameterValue, match="wait_timeout"):
        run("SELECT 1", wait_timeout="3s")


def _finished(workspace_client, started):
    for _ in range(100):
        answer = workspace_client.statement_execution.get_statement(started.statement_id)
        if answer.status.state not in (StatementState.PENDING, StatementState.RUNNING):
            return answer
        time.sleep(timedelta(milliseconds=50).total_seconds())
    raise AssertionError("the statement did not end")


@pytest.mark.workflow
def test_version_2_routes(workspace_client, warehouse):
    api = v2.StatementExecutionV2API(workspace_client.api_client)
    answer = api.execute_statement(
        warehouse,
        statement="SELECT :a AS a",
        parameters=[v2.StatementParameter(name="a", value="5", type="INT")],
        query_tags=[v2.QueryTag(key="team", value="data")],
    )
    assert answer.result.data_array == [["5"]]
    assert api.get_statement_result(warehouse, answer.statement_id).result.data_array == [["5"]]
    assert api.get_result_data(warehouse, answer.statement_id, 0).data_array == [["5"]]
    history = next(q for q in workspace_client.query_history.list().res if q.query_id == answer.statement_id)
    assert history.query_tags == [QueryTag(key="team", value="data")]

    other = workspace_client.warehouses.create(name="other_wh").id
    with pytest.raises(NotFound):
        api.get_statement_result(other, answer.statement_id)
    api.cancel_statement(warehouse, answer.statement_id)
