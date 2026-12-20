"""The lineage that the Spark engine of serverless reports, for a job and for a pipeline."""

import io
import os
import time
import uuid

import docker
import httpx
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs
from databricks.sdk.service.compute import Environment
from databricks.sdk.service.workspace import ImportFormat
from pipeline_helpers import pipelines, update

VERSION = os.getenv("MINILAKE_TEST_SERVERLESS")
pytestmark = pytest.mark.skipif(not VERSION, reason="MINILAKE_TEST_SERVERLESS names no environment version")


@pytest.fixture(autouse=True)
def reset_state_sync():
    """The tests of this file share one catalog."""


@pytest.fixture(scope="module")
def w(minilake_server):
    return WorkspaceClient(host=minilake_server, token="x")


@pytest.fixture(scope="module")
def schema(w):
    """`catalog.schema`, without tables."""
    catalog = f"ln_{uuid.uuid4().hex[:6]}"
    w.catalogs.create(catalog)
    w.schemas.create("s", catalog)
    yield f"{catalog}.s"
    w.catalogs.delete(catalog, force=True)


CODE = """
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.getOrCreate()
spark.sql("USE CATALOG THE_CATALOG")
spark.sql("USE SCHEMA s")
spark.sql("CREATE TABLE orders AS SELECT id, id % 3 AS person, id * 2 AS amount FROM range(9)")
spark.sql("CREATE TABLE people AS SELECT id, concat('n', id) AS name FROM range(3)")

orders, people = spark.table("orders"), spark.table("people")
joined = orders.join(people, orders.person == people.id).groupBy(people.name).agg(F.sum("amount").alias("total"))
joined.write.saveAsTable("spend")
spark.sql("INSERT INTO spend SELECT name, 0 FROM people")
spark.sql("CREATE TABLE merged (id BIGINT, label STRING)")
spark.sql(
    "MERGE INTO merged m USING people p ON m.id = p.id "
    "WHEN MATCHED THEN UPDATE SET m.label = p.name WHEN NOT MATCHED THEN INSERT (id, label) VALUES (p.id, upper(p.name))"
)
spark.sql("CREATE VIEW best AS SELECT name FROM spend WHERE total > 1")

stream = spark.readStream.table("orders").select("id", (F.col("amount") + 1).alias("more"))
stream.writeStream.option("checkpointLocation", "/tmp/a").trigger(availableNow=True).toTable("streamed").awaitTermination()


def keep(batch, number):
    batch.write.mode("append").saveAsTable("THE_CATALOG.s.batched")


stream.writeStream.foreachBatch(keep).option("checkpointLocation", "/tmp/b").trigger(availableNow=True).start().awaitTermination()
spark.table("merged").collect()
"""


def lineage(w, schema, table):
    """The names before and after a table, and the programs that the API names."""
    query = {"table_name": f"{schema}.{table}", "include_entity_lineage": "true"}
    answer = w.api_client.do("GET", "/api/2.0/lineage-tracking/table-lineage", query=query)
    names = {side: {n["tableInfo"]["name"] for n in nodes if "tableInfo" in n} for side, nodes in answer.items()}
    return names["upstreams"], names["downstreams"], answer


def before(w, schema, table, column):
    query = {"table_name": f"{schema}.{table}", "column_name": column}
    answer = w.api_client.do("GET", "/api/2.0/lineage-tracking/column-lineage", query=query)
    return {f"{c['table_name']}.{c['name']}" for c in answer["upstream_cols"]}


@pytest.fixture(scope="module")
def job(w, schema):
    """The id of a job that ran, and that made all the tables."""
    path = f"/Shared/lineage_{uuid.uuid4().hex[:6]}.py"
    w.workspace.mkdirs("/Shared")
    code = CODE.replace("THE_CATALOG", schema.split(".")[0])
    w.workspace.upload(path, io.BytesIO(code.encode()), format=ImportFormat.RAW)
    task = jobs.Task(
        task_key="t", environment_key="e", spark_python_task=jobs.SparkPythonTask(python_file=f"/Workspace{path}")
    )
    environment = jobs.JobEnvironment(environment_key="e", spec=Environment(environment_version=VERSION))
    job = w.jobs.create(name="lineage", tasks=[task], environments=[environment]).job_id
    run = w.jobs.run_now(job).result()
    output = w.jobs.get_run_output(run.tasks[0].run_id)
    assert run.state.result_state is jobs.RunResultState.SUCCESS, f"{output.error} {output.error_trace} {output.logs}"
    return job


@pytest.mark.workflow
def test_a_job_reports_tables_and_columns(w, schema, job):
    upstream, downstream, answer = lineage(w, schema, "spend")
    assert (upstream, downstream) == ({"orders", "people"}, {"best"})
    assert {entry["job_id"] for node in answer["upstreams"] for entry in node["jobInfos"]} == {str(job)}
    assert before(w, schema, "spend", "total") == {"orders.amount"}
    assert before(w, schema, "spend", "name") == {"people.name"}
    assert before(w, schema, "best", "name") == {"spend.name"}
    assert before(w, schema, "merged", "label") == {"people.name"}
    assert lineage(w, schema, "merged")[0] == {"people"}
    assert lineage(w, schema, "streamed")[0] == {"orders"}
    assert before(w, schema, "streamed", "more") == {"orders.amount"}
    assert lineage(w, schema, "batched")[0] == {"orders"}
    assert lineage(w, schema, "orders")[1] == {"spend", "streamed", "batched"}


@pytest.mark.workflow
def test_an_instance_reports_too(w, schema, job, minilake_server):
    """A notebook, or a program on this machine, uses an instance."""
    url = f"{minilake_server}/_minilake/serverless/instances"
    created = httpx.post(url, json={"environment_version": VERSION, "name": "lineage"}, timeout=60).json()
    try:
        end = time.monotonic() + 300
        while created["state"] == "PENDING" and time.monotonic() < end:
            time.sleep(0.5)
            created = httpx.get(f"{url}/lineage").json()
        assert created["state"] == "RUNNING", created
        code = (
            "from pyspark.sql import SparkSession\n"
            f"SparkSession.builder.getOrCreate().sql('CREATE TABLE {schema}.by_hand AS SELECT name FROM {schema}.people')"
        )
        result = docker.from_env().containers.get(created["container_name"]).exec_run(["python", "-c", code])
        assert result.exit_code == 0, result.output.decode()[-2000:]
        end = time.monotonic() + 20  # the report comes after the query
        while lineage(w, schema, "by_hand")[0] != {"people"} and time.monotonic() < end:
            time.sleep(0.3)
        assert lineage(w, schema, "by_hand")[0] == {"people"}
        assert "jobInfos" not in lineage(w, schema, "by_hand")[2]["upstreams"][0]
    finally:
        httpx.delete(f"{url}/lineage", timeout=60)


PIPELINE = """
CREATE MATERIALIZED VIEW totals AS SELECT person, sum(amount) AS total FROM clean GROUP BY person;
CREATE TEMPORARY VIEW positive AS SELECT * FROM STREAM(orders) WHERE amount > 0;
CREATE STREAMING TABLE clean AS SELECT id, person, amount FROM STREAM(positive);
CREATE STREAMING TABLE latest;
CREATE FLOW latest_flow AS AUTO CDC INTO latest FROM STREAM(clean) KEYS (person) SEQUENCE BY id;
"""


@pytest.mark.workflow
@pytest.mark.skipif(VERSION != "6", reason="Pipelines need environment 6")
def test_a_pipeline_reports_its_tables(w, schema, job):
    with pipelines(w) as make:
        catalog, name = schema.split(".")
        pipeline = make({"p.sql": PIPELINE}, "lineage", catalog=catalog, schema=name)
        state, messages = update(w, pipeline)
        assert state == "COMPLETED", messages
        assert lineage(w, schema, "clean")[:2] == ({"orders"}, {"totals", "latest"})
        assert lineage(w, schema, "latest")[:2] == ({"clean"}, set())
        assert before(w, schema, "latest", "amount") == {"clean.amount"}
        assert before(w, schema, "totals", "total") == {"clean.amount"}
        nodes = lineage(w, schema, "totals")[2]["upstreams"]
        assert {entry["pipeline_id"] for entry in nodes[0]["pipelineInfos"]} == {pipeline}
        kinds = {n["tableInfo"]["table_type"] for n in nodes}
        assert kinds == {"STREAMING_TABLE"}
