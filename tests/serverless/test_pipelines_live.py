"""Updates of pipelines on open source Spark Declarative Pipelines, in real containers.

They need the image of environment 6. `test_serverless_live.py` says how to build it.
"""

import io
import os
import time
import uuid

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs
from databricks.sdk.service import pipelines as p
from databricks.sdk.service.catalog import VolumeType
from databricks.sdk.service.workspace import ImportFormat
from pipeline_helpers import ROOT, pipelines, update

pytestmark = pytest.mark.skipif(
    os.getenv("MINILAKE_TEST_SERVERLESS") != "6", reason="Pipelines need MINILAKE_TEST_SERVERLESS=6"
)


@pytest.fixture(autouse=True)
def reset_state_sync():
    """The tests of this file share one catalog."""


@pytest.fixture(scope="module")
def w(minilake_server):
    return WorkspaceClient(host=minilake_server, token="x")


@pytest.fixture(scope="module")
def catalog(w):
    name = f"dp_{uuid.uuid4().hex[:6]}"
    w.catalogs.create(name)
    w.schemas.create("s", name)
    w.volumes.create(name, "s", "v", VolumeType.MANAGED)
    yield name
    w.catalogs.delete(name, force=True)


@pytest.fixture(scope="module")
def make(w, catalog):
    with pipelines(w) as make:
        yield lambda files, name, **settings: make(files, name, **{"catalog": catalog, "schema": "s"} | settings)


@pytest.fixture(scope="module")
def sql(w):
    warehouse = w.warehouses.create(name="pipelines").id

    def run(statement):
        result = w.statement_execution.execute_statement(statement, warehouse)
        assert result.status.error is None, result.status.error
        return result.result.data_array or []

    yield run
    w.warehouses.delete(warehouse)


def put(w, catalog, name, text):
    w.files.upload(f"/Volumes/{catalog}/s/v/{name}", io.BytesIO(text.encode()), overwrite=True)


PYTHON = """
import dlt
from pyspark.sql import functions as F
from tools.numbers import double

@dlt.table(comment="The orders")
@dlt.expect("small", "id < 8")
@dlt.expect_or_drop("positive", "id > 0")
def bronze():
    return spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").option(
        "cloudFiles.inferColumnTypes", "true").load(VOLUME + "/orders")

@dlt.view
def named():
    return dlt.read("bronze").withColumn("twice", double(F.col("id")))

@dlt.table
def silver():
    return spark.sql("SELECT id, twice FROM named").where(f"id < {spark.conf.get('my.limit')}")
"""
SQL = """-- Databricks notebook source
-- MAGIC %md The gold tables

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold (CONSTRAINT some EXPECT (n > 0) ON VIOLATION FAIL UPDATE)
COMMENT 'Totals' AS SELECT count(*) AS n, CAST(sum(twice) AS BIGINT) AS total FROM LIVE.silver WHERE id < ${my.limit};

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE lines AS SELECT * FROM STREAM read_files('VOLUME/lines', format => 'csv', header => true);
CREATE OR REFRESH STREAMING TABLE everything (CONSTRAINT no_two EXPECT (id <> 2) ON VIOLATION DROP ROW);
CREATE FLOW first_flow AS INSERT INTO everything BY NAME SELECT id FROM STREAM(bronze);
CREATE FLOW second_flow AS INSERT INTO everything BY NAME SELECT CAST(n AS BIGINT) AS id FROM STREAM(lines);
"""


@pytest.mark.workflow
def test_python_and_sql_datasets(w, catalog, make, sql):
    volume = f"/Volumes/{catalog}/s/v"
    put(w, catalog, "orders/1.json", "\n".join(f'{{"id": {n}}}' for n in range(10)))
    put(w, catalog, "lines/1.csv", "n\n100\n")
    files = {
        "src/a.py": PYTHON.replace("VOLUME + ", f"'{volume}' + "),
        "src/b.sql": SQL.replace("VOLUME", volume),
        "tools/numbers.py": "def double(c):\n    return c * 2\n",
    }
    root = f"{ROOT}/mixed"
    libraries = [p.PipelineLibrary(glob=p.PathPattern(include=f"{root}/src/**"))]
    pipeline_id = make(files, "mixed", configuration={"my.limit": "9"}, root_path=root, libraries=libraries)

    state, messages = update(w, pipeline_id, validate_only=True)
    assert state == "COMPLETED", messages
    assert f"{catalog}.s.gold" not in [t.full_name for t in w.tables.list(catalog, "s")]

    state, messages = update(w, pipeline_id)
    assert state == "COMPLETED", messages
    assert sql(f"SELECT n, total FROM {catalog}.s.gold") == [["8", "72"]]
    assert sql(f"SELECT count(*), max(id) FROM {catalog}.s.everything") == [["9", "100"]]
    assert f"Expectation small of {catalog}.s.bronze: 2 of 9 rows" in messages

    tables = {t.name: t for t in w.tables.list(catalog, "s")}
    assert {n: t.table_type.value for n, t in tables.items()} == {
        "bronze": "STREAMING_TABLE",
        "silver": "MATERIALIZED_VIEW",
        "gold": "MATERIALIZED_VIEW",
        "lines": "STREAMING_TABLE",
        "everything": "STREAMING_TABLE",
    }
    assert {t.pipeline_id for t in tables.values()} == {pipeline_id}

    newest = w.pipelines.get(pipeline_id).latest_updates[0]
    elements = list(w.pipelines.list_graph_elements(pipeline_id, newest.update_id))
    assert f"{catalog}.s.gold" in [e.identifier for e in elements if e.dataset]
    assert "first_flow" in [e.identifier for e in elements if e.flow]

    # The next update reads only the new file. The streaming table keeps its rows.
    put(w, catalog, "orders/2.json", '{"id": 5}')
    state, messages = update(w, pipeline_id)
    assert state == "COMPLETED", messages
    assert sql(f"SELECT count(*) FROM {catalog}.s.bronze") == [["10"]]
    # One table again from the start, and nothing else.
    state, messages = update(w, pipeline_id, full_refresh_selection=["bronze"])
    assert state == "COMPLETED", messages
    assert sql(f"SELECT count(*) FROM {catalog}.s.bronze") == [["10"]]

    w.pipelines.delete(pipeline_id)
    assert list(w.tables.list(catalog, "s")) == []


CDC = """
from pyspark import pipelines as dp

@dp.table
def changes():
    return spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").schema(
        "id INT, name STRING, city STRING, op STRING, ts INT").load("VOLUME/changes")

dp.create_streaming_table("people", comment="The newest state")
dp.create_auto_cdc_flow(target="people", source="changes", keys=["id"], sequence_by="ts",
    apply_as_deletes="op = 'D'", except_column_list=["op", "ts"])

dp.create_streaming_table("filled")
dp.create_auto_cdc_flow(target="filled", source="changes", keys=["id"], sequence_by="ts", ignore_null_updates=True,
    apply_as_deletes="op = 'D'", column_list=["id", "name", "city"])
"""
CDC_SQL = """
CREATE OR REFRESH STREAMING TABLE history COMMENT 'All states';
CREATE FLOW history_flow AS AUTO CDC INTO history FROM STREAM(changes) KEYS (id)
  APPLY AS DELETE WHEN op = 'D' SEQUENCE BY ts COLUMNS * EXCEPT (op, ts) STORED AS SCD TYPE 2
  TRACK HISTORY ON * EXCEPT (city);
"""


@pytest.mark.workflow
def test_auto_cdc(w, catalog, make, sql):
    def change(id, name, city, op, ts):  # noqa: A002
        values = {"id": id, "name": name, "city": city, "op": op, "ts": ts}
        return str({k: v for k, v in values.items() if v is not None}).replace("'", '"')

    first = [change(1, "Ada", "Rome", "I", 1), change(2, "Bob", "Oslo", "I", 1), change(1, "Ada", "Bonn", "U", 2)]
    put(w, catalog, "changes/1.json", "\n".join(first))
    volume = f"/Volumes/{catalog}/s/v"
    pipeline_id = make({"a.py": CDC.replace("VOLUME", volume), "b.sql": CDC_SQL}, "cdc")
    state, messages = update(w, pipeline_id)
    assert state == "COMPLETED", messages
    people = f"SELECT id, name, city FROM {catalog}.s.people ORDER BY id"
    assert sql(people) == [["1", "Ada", "Bonn"], ["2", "Bob", "Oslo"]]

    # A change that comes late, a delete, and a change without a city.
    second = [change(2, "Old", "Nice", "U", 0), change(2, None, None, "D", 3), change(1, "Eva", None, "U", 4)]
    put(w, catalog, "changes/2.json", "\n".join(second))
    state, messages = update(w, pipeline_id)
    assert state == "COMPLETED", messages
    assert sql(people) == [["1", "Eva", None]]
    assert sql(f"SELECT * FROM {catalog}.s.filled") == [["1", "Eva", "Bonn"]]
    history = f"SELECT id, name, city, __START_AT, __END_AT FROM {catalog}.s.history ORDER BY id, __START_AT"
    assert sql(history) == [
        ["1", "Ada", "Bonn", "1", "4"],
        ["1", "Eva", None, "4", None],
        ["2", "Old", "Nice", "0", "1"],
        ["2", "Bob", "Oslo", "1", "3"],
    ]


SNAPSHOTS = """
import re
from pyspark import pipelines as dp

@dp.materialized_view
def newest_copy():
    return spark.read.schema("id INT, name STRING").json("VOLUME/copies/newest.json")

dp.create_streaming_table("current")
dp.create_auto_cdc_from_snapshot_flow(target="current", source="newest_copy", keys=["id"])

def next_copy(last):
    version = (last or 0) + 1
    path = f"VOLUME/copies/{version}.json"
    return (spark.read.schema("id INT, name STRING").json(path), version) if os.path.exists(path) else None

dp.create_streaming_table("states")
dp.create_auto_cdc_from_snapshot_flow("states", next_copy, ["id"], stored_as_scd_type=2)

@dp.append_flow(target="events", name="old_events", once=True)
def old_events():
    return spark.read.json("VOLUME/old")

dp.create_streaming_table("events")

@dp.append_flow(target="events")
def new_events():
    return spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").option(
        "cloudFiles.inferColumnTypes", "true").load("VOLUME/new")

@dp.foreach_batch_sink(name="copy_sink")
def copy_sink(df, batch_id):
    clean(df).write.format("delta").mode("append").save("VOLUME/sink")

def clean(df):
    return df.where("id < 100")

@dp.append_flow(target="copy_sink")
def copy_events():
    return spark.readStream.table("events")
"""
SNAPSHOTS_SQL = """
CREATE OR REFRESH STREAMING TABLE sql_states
FLOW AUTO CDC FROM SNAPSHOT (SELECT * FROM read_files('VOLUME/copies/newest.json')) KEYS (id) STORED AS SCD TYPE 1;
CREATE STREAMING TABLE sql_events;
CREATE FLOW sql_old AS INSERT INTO ONCE sql_events BY NAME SELECT * FROM read_files('VOLUME/old');
"""


@pytest.mark.workflow
def test_snapshots_flows_that_run_once_and_batch_sinks(w, catalog, make, sql):
    def rows(*names):
        return "\n".join(f'{{"id": {number}, "name": "{name}"}}' for number, name in names)

    volume = f"/Volumes/{catalog}/s/v"
    put(w, catalog, "copies/1.json", rows((1, "Ada"), (2, "Bob")))
    put(w, catalog, "copies/2.json", rows((1, "Eva"), (2, "Bob")))
    put(w, catalog, "copies/newest.json", rows((1, "Eva"), (2, "Bob")))
    put(w, catalog, "old/1.json", rows((10, "old")))
    put(w, catalog, "new/1.json", rows((20, "new"), (200, "big")))
    code = "import os\n" + SNAPSHOTS.replace("VOLUME", volume)
    files = {"a.py": code, "b.sql": SNAPSHOTS_SQL.replace("VOLUME", volume)}
    pipeline_id = make(files, "snapshots")

    state, messages = update(w, pipeline_id, validate_only=True)
    assert state == "COMPLETED", messages
    state, messages = update(w, pipeline_id)
    assert state == "COMPLETED", messages

    def found(table, columns="id, name"):
        return sql(f"SELECT {columns} FROM {catalog}.s.{table} ORDER BY ALL")

    sink = f"SELECT id FROM delta_scan('{os.environ['MINILAKE_DATA_DIR']}/volumes/{catalog}/s/v/sink') ORDER BY id"
    assert found("current") == found("sql_states") == [["1", "Eva"], ["2", "Bob"]]
    states = [["1", "Ada", "1", "2"], ["1", "Eva", "2", None], ["2", "Bob", "1", None]]
    assert found("states", "id, name, __START_AT, __END_AT") == states
    assert found("events", "id") == [["10"], ["20"], ["200"]]
    assert found("sql_events", "id") == [["10"]]
    assert sql(sink) == [["10"], ["20"]]

    # The rows that a snapshot does not have any more are gone. A flow with `once` does not run again.
    put(w, catalog, "copies/3.json", rows((2, "Bob"), (3, "Cy")))
    put(w, catalog, "copies/newest.json", rows((2, "Bob"), (3, "Cy")))
    put(w, catalog, "old/2.json", rows((11, "late")))
    put(w, catalog, "new/2.json", rows((21, "newer")))
    state, messages = update(w, pipeline_id)
    assert state == "COMPLETED", messages
    assert found("current") == found("sql_states") == [["2", "Bob"], ["3", "Cy"]]
    states = [["1", "Ada", "1", "2"], ["1", "Eva", "2", "3"], ["2", "Bob", "1", None], ["3", "Cy", "3", None]]
    assert found("states", "id, name, __START_AT, __END_AT") == states
    assert found("events", "id") == [["10"], ["20"], ["21"], ["200"]]
    assert sql(sink) == [["10"], ["20"], ["21"]]

    state, messages = update(w, pipeline_id, full_refresh=True)
    assert state == "COMPLETED", messages
    assert found("states", "id, name, __START_AT, __END_AT") == states
    assert found("events", "id") == [["10"], ["11"], ["20"], ["21"], ["200"]]


@pytest.mark.workflow
def test_a_continuous_pipeline_reads_new_data_until_it_stops(w, catalog, make, sql):
    put(w, catalog, "endless/1.json", '{"id": 1}')
    code = f"CREATE STREAMING TABLE endless AS SELECT * FROM STREAM read_files('/Volumes/{catalog}/s/v/endless')"
    settings = {"continuous": True, "configuration": {"pipelines.trigger.interval": "1 second"}}
    pipeline_id = make({"a.sql": code}, "endless", **settings)

    def wait_for(count):
        end = time.monotonic() + 120
        while time.monotonic() < end:
            assert w.pipelines.get(pipeline_id).latest_updates[0].state.value != "FAILED"
            tables = [t for t in w.tables.list(catalog, "s") if t.name == "endless" and t.pipeline_id == pipeline_id]
            if tables and sql(f"SELECT count(*) FROM {catalog}.s.endless") == [[str(count)]]:
                return
            time.sleep(0.5)
        raise AssertionError(f"The table did not get {count} rows")

    wait_for(1)
    assert w.pipelines.get(pipeline_id).state == p.PipelineState.RUNNING
    for number in (2, 3):
        put(w, catalog, f"endless/{number}.json", f'{{"id": {number}}}')
        wait_for(number)
    w.pipelines.stop_and_wait(pipeline_id)
    assert w.pipelines.get(pipeline_id).latest_updates[0].state.value == "CANCELED"


@pytest.mark.error
def test_a_failed_expectation_and_a_wrong_query_fail_the_update(w, make):
    code = "import dlt\n@dlt.table\n@dlt.expect_or_fail('low', 'id < 5')\ndef numbers():\n    return spark.range(10)\n"
    pipeline_id = make({"a.py": code}, "fails")
    state, messages = update(w, pipeline_id)
    assert state == "FAILED" and "Expectation low of numbers was violated: id < 5" in messages
    assert w.pipelines.get(pipeline_id).health == p.GetPipelineResponseHealth.UNHEALTHY
    w.workspace.upload(f"{ROOT}/fails/a.py", b"import dlt\nboom", format=ImportFormat.RAW, overwrite=True)
    state, messages = update(w, pipeline_id)
    assert state == "FAILED" and "name 'boom' is not defined" in messages


@pytest.mark.workflow
def test_a_job_runs_a_pipeline(w, catalog, make, sql):
    code = "import dlt\n@dlt.table\ndef from_job():\n    return spark.range(int(spark.conf.get('rows')))\n"
    pipeline_id = make({"a.py": code}, "job", configuration={"rows": "1"})
    task = jobs.PipelineTask(pipeline_id=pipeline_id, parameters={"rows": "{{job.parameters.rows}}"})
    job = w.jobs.create(
        name="pipeline",
        parameters=[jobs.JobParameterDefinition(name="rows", default="4")],
        tasks=[jobs.Task(task_key="refresh", pipeline_task=task)],
    )
    run = w.jobs.run_now_and_wait(job.job_id)
    assert run.state.result_state == jobs.RunResultState.SUCCESS
    assert "is COMPLETED" in w.jobs.get_run_output(run.tasks[0].run_id).logs
    assert sql(f"SELECT count(*) FROM {catalog}.s.from_job") == [["4"]]
    assert w.pipelines.get_update(pipeline_id, w.pipelines.get(pipeline_id).latest_updates[0].update_id).update.cause

    # To cancel the run stops the update.
    started = w.jobs.run_now(job.job_id)
    while not (found := w.pipelines.get(pipeline_id)).state == p.PipelineState.STARTING:
        pass
    w.jobs.cancel_run_and_wait(started.run_id)
    assert w.pipelines.get(found.pipeline_id).latest_updates[0].state.value == "CANCELED"
    w.jobs.delete(job.job_id)
