"""Monitors of tables: their two APIs, and the metrics that a refresh computes."""

import asyncio
import time
from datetime import datetime

import duckdb
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound, ResourceAlreadyExists
from databricks.sdk.service import catalog as uc
from databricks.sdk.service import dataquality as dq

from minilake import table_metrics
from minilake.services import data_quality

SUCCESS = uc.MonitorRefreshInfoState.SUCCESS
ROWS = """SELECT TIMESTAMP '2026-01-01' + INTERVAL (i) HOUR AS at, i % 10 + i // 24 AS amount,
    CASE WHEN i % 8 = 0 THEN NULL ELSE 'c' || (i % 3) END AS kind, i % 2 AS guess, (i % 4 = 0)::INT AS truth,
    'm1' AS model FROM range(72) r(i)"""


@pytest.fixture
def sql(workspace_client: WorkspaceClient):
    """Run SQL in a schema that has the table `sales`."""
    workspace_client.catalogs.create(name="dq")
    workspace_client.schemas.create(name="s", catalog_name="dq")
    warehouse = workspace_client.warehouses.create(name="dq", cluster_size="Small").id

    def run(statement: str) -> list:
        answer = workspace_client.statement_execution.execute_statement(statement, warehouse)
        assert answer.status.error is None, answer.status.error
        return (answer.result.data_array if answer.result else None) or []

    run(f"CREATE TABLE dq.s.sales AS {ROWS}")
    return run


@pytest.mark.workflow
def test_a_snapshot_monitor_computes_metrics(workspace_client: WorkspaceClient, sql):
    api, table = workspace_client.quality_monitors, "dq.s.sales"
    made = api.create(table, output_schema_name="dq.s", assets_dir="/Shared/m", snapshot=uc.MonitorSnapshot())
    assert made.profile_metrics_table_name == "dq.s.sales_profile_metrics"
    assert [r.state for r in api.list_refreshes(table).refreshes] == [SUCCESS]  # a new monitor refreshes once

    metrics = "count, num_nulls, distinct_count, min, max, percent_null, data_type"
    found = sql(f"SELECT {metrics} FROM dq.s.sales_profile_metrics WHERE column_name = 'amount'")
    assert found == [["72", "0", "12", "0.0", "11.0", "0.0", "bigint"]]
    found = sql(
        "SELECT num_nulls, max_len, frequent_items[1].item FROM dq.s.sales_profile_metrics WHERE column_name = 'kind'"
    )
    assert found == [["9", "2.0", "c0"]]
    assert sql("SELECT count(*) FROM dq.s.sales_drift_metrics") == [["0"]]

    sql("INSERT INTO dq.s.sales (amount) SELECT 100 FROM range(72)")
    refresh = api.run_refresh(table)
    assert refresh.state is SUCCESS and api.get_refresh(table, refresh.refresh_id).end_time_ms
    drift = sql(
        "SELECT drift_type, count_delta, avg_delta > 40 FROM dq.s.sales_drift_metrics WHERE column_name = 'amount'"
    )
    assert drift == [["CONSECUTIVE", "72.0", "true"]]


@pytest.mark.workflow
def test_windows_slices_and_baseline(workspace_client: WorkspaceClient, sql):
    sql("CREATE TABLE dq.s.base AS SELECT * FROM dq.s.sales WHERE amount < 5")
    workspace_client.quality_monitors.create(
        "dq.s.sales",
        output_schema_name="dq.s",
        assets_dir="/Shared/m",
        time_series=uc.MonitorTimeSeries(timestamp_col="at", granularities=["1 day"]),
        slicing_exprs=["kind", "amount > 5"],
        baseline_table_name="dq.s.base",
    )
    where = "column_name = 'amount' AND slice_key IS NULL"
    days = sql(
        'SELECT "window".start, count FROM dq.s.sales_profile_metrics '
        f"WHERE {where} AND log_type = 'INPUT' ORDER BY 1"
    )
    assert [count for _day, count in days] == ["24", "24", "24"] and days[0][0].startswith("2026-01-01")
    slices = sql("SELECT DISTINCT slice_key, slice_value FROM dq.s.sales_profile_metrics WHERE slice_key IS NOT NULL")
    assert sorted(slices) == [["amount > 5", "false"], ["amount > 5", "true"], *[["kind", f"c{i}"] for i in range(3)]]
    tests = "ks_test.statistic > 0, wasserstein_distance > 0, population_stability_index > 0, chi_squared_test IS NULL"
    drift = sql(f'SELECT drift_type, {tests} FROM dq.s.sales_drift_metrics WHERE {where} ORDER BY 1, "window".start')
    assert drift == [[kind, *["true"] * 4] for kind in ["BASELINE"] * 3 + ["CONSECUTIVE"] * 2]


@pytest.mark.workflow
@pytest.mark.parametrize(
    "problem, metric, value",
    [("CLASSIFICATION", "accuracy_score", 0.25), ("REGRESSION", "mean_squared_error", 0.75)],
)
def test_inference_log(workspace_client: WorkspaceClient, sql, problem, metric, value):
    log = uc.MonitorInferenceLog(
        problem_type=uc.MonitorInferenceLogProblemType[f"PROBLEM_TYPE_{problem}"],
        timestamp_col="at",
        granularities=["1 week"],
        prediction_col="guess",
        model_id_col="model",
        label_col="truth",
    )
    workspace_client.quality_monitors.create(
        "dq.s.sales", output_schema_name="dq.s", assets_dir="/Shared/m", inference_log=log
    )
    found = sql(
        f"SELECT model_id_col, avg({metric}) FROM dq.s.sales_profile_metrics WHERE column_name = ':table' GROUP BY 1"
    )
    assert (found[0][0], float(found[0][1])) == ("m1", pytest.approx(value, abs=0.02))


@pytest.mark.error
def test_wrong_monitors(workspace_client: WorkspaceClient, sql):
    api, table = workspace_client.quality_monitors, "dq.s.sales"

    def create(**settings):
        return api.create(table, **({"output_schema_name": "dq.s", "assets_dir": "/Shared/m"} | settings))

    with pytest.raises(BadRequest, match="exactly one of"):
        create()
    with pytest.raises(NotFound, match="dq.nope"):
        create(output_schema_name="dq.nope", snapshot=uc.MonitorSnapshot())
    with pytest.raises(BadRequest, match="no column 'nope'"):
        create(time_series=uc.MonitorTimeSeries(timestamp_col="nope", granularities=["1 day"]))
    with pytest.raises(BadRequest, match="not a granularity"):
        create(time_series=uc.MonitorTimeSeries(timestamp_col="at", granularities=["daily"]))
    with pytest.raises(BadRequest, match="Invalid schedule"):
        create(snapshot=uc.MonitorSnapshot(), schedule=uc.MonitorCronSchedule("wrong", "UTC"))
    create(snapshot=uc.MonitorSnapshot(), slicing_exprs=["nope > 1"])
    failed = api.list_refreshes(table).refreshes[0]
    assert failed.state is uc.MonitorRefreshInfoState.FAILED and "nope" in failed.message
    assert "nope" in api.get(table).latest_monitor_failure_msg
    with pytest.raises(ResourceAlreadyExists):
        create(snapshot=uc.MonitorSnapshot())
    with pytest.raises(NotFound):
        api.get_refresh(table, 1)

    assert api.update(table, output_schema_name="dq.s", snapshot=uc.MonitorSnapshot()).monitor_version == 1
    assert api.run_refresh(table).state is SUCCESS
    assert api.get(table).latest_monitor_failure_msg is None
    workspace_client.tables.delete(table)
    with pytest.raises(NotFound):
        api.get(table)


@pytest.mark.crud
def test_the_newer_api_shows_the_same_monitors(workspace_client: WorkspaceClient, sql):
    api = workspace_client.data_quality
    table = workspace_client.tables.get("dq.s.sales").table_id
    schema = workspace_client.schemas.get("dq.s").schema_id
    day = dq.AggregationGranularity.AGGREGATION_GRANULARITY_1_DAY
    config = dq.DataProfilingConfig(
        output_schema_id=schema, time_series=dq.TimeSeriesConfig(timestamp_column="at", granularities=[day])
    )
    made = api.create_monitor(dq.Monitor(object_type="table", object_id=table, data_profiling_config=config))
    assert made.data_profiling_config.status is dq.DataProfilingStatus.DATA_PROFILING_STATUS_ACTIVE
    assert made.data_profiling_config.time_series.granularities == [day]
    assert workspace_client.quality_monitors.get("dq.s.sales").time_series.granularities == ["1 day"]

    schedule = dq.CronSchedule("0 0 1 * * ?", "UTC")
    change = dq.DataProfilingConfig(output_schema_id=schema, schedule=schedule, slicing_exprs=["ignored"])
    monitor = dq.Monitor(object_type="table", object_id=table, data_profiling_config=change)
    changed = api.update_monitor("table", table, monitor, "data_profiling_config.schedule").data_profiling_config
    assert (changed.schedule.quartz_cron_expression, changed.slicing_exprs) == ("0 0 1 * * ?", None)
    assert changed.time_series.timestamp_column == "at" and changed.monitor_version == 1

    refresh = api.create_refresh("table", table, dq.Refresh(object_type="table", object_id=table))
    assert refresh.state is dq.RefreshState.MONITOR_REFRESH_STATE_SUCCESS
    assert [r.refresh_id for r in api.list_refresh("table", table)][0] == refresh.refresh_id
    assert api.cancel_refresh("table", table, refresh.refresh_id).refresh.state is refresh.state  # it has ended
    api.delete_refresh("table", table, refresh.refresh_id)
    with pytest.raises(NotFound):
        api.get_refresh("table", table, refresh.refresh_id)

    anomalies = dq.Monitor(object_type="schema", object_id=schema, anomaly_detection_config=dq.AnomalyDetectionConfig())
    api.create_monitor(anomalies)
    assert sorted(m.object_type for m in api.list_monitor()) == ["schema", "table"]
    with pytest.raises(BadRequest, match="Only a monitor of a table"):
        list(api.list_refresh("schema", schema))
    for kind, object_id in (("schema", schema), ("table", table)):
        api.delete_monitor(kind, object_id)
        with pytest.raises(NotFound):
            api.get_monitor(kind, object_id)
    with pytest.raises(BadRequest, match="object_type"):
        api.get_monitor("volume", "x")


@pytest.mark.workflow
def test_a_schedule_starts_a_refresh(monkeypatch):
    started = []

    async def start(table_name, trigger):
        started.append((table_name, trigger))

    monkeypatch.setattr(data_quality, "_start_refresh", start)
    monkeypatch.setattr(data_quality, "_refreshes", lambda _name: [])
    monkeypatch.setattr(data_quality, "_next_times", {})
    schedule = {"quartz_cron_expression": "0 * * * * ?", "timezone_id": "UTC"}
    monitor = {"table_name": "a.b.c", "schedule": schedule}

    async def follow(now: float, **changes) -> int:
        await data_quality._follow_schedule(monitor | changes, now)
        return len(started)

    start_of_minute = 1_800_000_000 // 60 * 60
    assert asyncio.run(follow(start_of_minute + 1)) == 0
    assert asyncio.run(follow(start_of_minute + 59)) == 0
    assert asyncio.run(follow(start_of_minute + 61)) == 1
    assert asyncio.run(follow(start_of_minute + 62)) == 1
    assert asyncio.run(follow(start_of_minute + 125, schedule=schedule | {"pause_status": "PAUSED"})) == 1
    assert started == [("a.b.c", "SCHEDULE")]


@pytest.mark.workflow
def test_cancel_stops_a_refresh():
    """DuckDB stops the query, and the thread gives the connection back."""
    conn, refresh = duckdb.connect(), {"refresh_id": 1, "state": "RUNNING"}

    async def run() -> float:
        data_quality._computing[1] = conn
        query = "SELECT count(*) FROM range(1000000) a, range(1000000) b WHERE a.range * b.range % 7 = 1"
        work = asyncio.create_task(asyncio.to_thread(lambda: conn.execute(query).fetchall()))
        await asyncio.sleep(0.2)
        data_quality._cancel(refresh)
        started = time.monotonic()
        with pytest.raises(duckdb.InterruptException):
            await work
        return time.monotonic() - started

    try:
        assert asyncio.run(run()) < 5 and refresh["state"] == "CANCELED"
    finally:
        data_quality._computing.pop(1, None)


@pytest.mark.workflow
def test_statistics_have_the_known_values():
    """Values from the usual tables of both distributions."""
    assert table_metrics.chi_squared_pvalue(3.841, 1) == pytest.approx(0.05, abs=1e-4)
    assert table_metrics.chi_squared_pvalue(18.307, 10) == pytest.approx(0.05, abs=1e-4)
    assert table_metrics.ks_pvalue(1.358 / 10**0.5, 1e9, 10) == pytest.approx(0.05, abs=0.02)
    assert (table_metrics.ks_pvalue(0, 5, 5), table_metrics.chi_squared_pvalue(0, 3)) == (1, 1)

    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT unnest([1, 2, 3, 4]) AS x, unnest(['a', 'a', 'b', NULL]) AS s")
    conn.execute("CREATE TABLE b AS SELECT unnest([3, 4, 5, 6]) AS x, unnest(['a', 'b', 'b', 'b']) AS s")
    columns = [table_metrics.Column("x", "INTEGER", "int"), table_metrics.Column("s", "VARCHAR", "string")]
    rows, base = table_metrics.Source("t", columns), table_metrics.Source("b", columns, "BASELINE")
    conn.execute(f"CREATE TABLE p ({table_metrics.PROFILE_COLUMNS})")
    conn.execute(f"CREATE TABLE d ({table_metrics.DRIFT_COLUMNS})")
    plan = table_metrics.Plan(version=0, now=datetime(2026, 1, 1))
    for source in (rows, base):
        table_metrics.profile(conn, "p", source, plan)
    table_metrics.drift(conn, "p", "d", rows, plan, base)
    number = "SELECT ks_test.statistic, wasserstein_distance, avg_delta FROM d WHERE column_name = 'x'"
    assert conn.execute(number).fetchall() == [(0.5, 2.0, -2.0)]
    text = "SELECT tv_distance, l_infinity_distance, ks_test FROM d WHERE column_name = 's'"
    assert conn.execute(text).fetchone() == (pytest.approx(5 / 12), pytest.approx(5 / 12), None)
