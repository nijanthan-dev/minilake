"""The MCP tools for data lineage and for the monitors of tables."""

import pytest

pytestmark = pytest.mark.anyio


async def _tables(mcp, catalog):
    await mcp.call("create_catalog", {"name": catalog})
    await mcp.call("run_sql", {"statement": f"CREATE SCHEMA {catalog}.s"})
    await mcp.call(
        "run_sql", {"statement": f"CREATE TABLE {catalog}.s.a AS SELECT 1 AS id, TIMESTAMP '2026-01-01' AS at"}
    )
    await mcp.call("run_sql", {"statement": f"CREATE TABLE {catalog}.s.b AS SELECT id AS number FROM {catalog}.s.a"})


@pytest.mark.workflow
async def test_lineage_of_a_table_and_a_column(mcp):
    await _tables(mcp, "lintool")
    found = await mcp.call("get_lineage", {"full_name": "lintool.s.a"})
    assert [node["tableInfo"]["name"] for node in found["downstreams"]] == ["b"]
    found = await mcp.call("get_lineage", {"full_name": "lintool.s.b", "column": "number"})
    assert [(c["table_name"], c["name"]) for c in found["upstream_cols"]] == [("a", "id")]


@pytest.mark.workflow
async def test_a_monitor_from_start_to_end(mcp):
    await _tables(mcp, "dqtool")
    table, output = {"full_name": "dqtool.s.a"}, {"output_schema_name": "dqtool.s"}
    made = await mcp.call("create_table_monitor", {**table, **output, "timestamp_column": "at"})
    assert made["profile_metrics_table_name"] == "dqtool.s.a_profile_metrics"
    assert (await mcp.call("refresh_table_monitor", table))["state"] == "SUCCESS"
    monitor = await mcp.call("get_table_monitor", table)
    assert monitor["time_series"]["granularities"] == ["1 day"] and len(monitor["refreshes"]) == 2
    await mcp.call("delete_table_monitor", table)
    made = await mcp.call("create_table_monitor", {**table, **output, "slicing_exprs": ["id"]})
    assert made["snapshot"] == {} and made["slicing_exprs"] == ["id"]


@pytest.mark.error
async def test_errors_name_the_problem(mcp):
    assert "does not exist" in await mcp.call_expecting_error("get_lineage", {"full_name": "no.such.table"})
    assert "no.such.table" in await mcp.call_expecting_error("get_table_monitor", {"full_name": "no.such.table"})
