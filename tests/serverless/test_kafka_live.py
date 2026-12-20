"""Spark with the local Kafka broker, in real containers: a classic job, a serverless job and pipelines.

They need the images of `test_kafka.py` and of the environment that MINILAKE_TEST_SERVERLESS names.
`test_serverless_live.py` says how to build it.
"""

import io
import json
import os
import time
import uuid

import pytest
import requests
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import compute, jobs
from databricks.sdk.service.catalog import VolumeType
from databricks.sdk.service.workspace import ImportFormat
from pipeline_helpers import pipelines, update

VERSION = os.getenv("MINILAKE_TEST_SERVERLESS")
pytestmark = pytest.mark.skipif(
    os.getenv("MINILAKE_TEST_KAFKA") != "1" or not VERSION,
    reason="Needs MINILAKE_TEST_KAFKA=1 and MINILAKE_TEST_SERVERLESS",
)


@pytest.fixture(autouse=True)
def reset_state_sync():
    """The tests of this file share one broker."""


@pytest.fixture(scope="module")
def w(minilake_server):
    return WorkspaceClient(host=minilake_server, token="x")


@pytest.fixture(scope="module")
def kafka(minilake_server):
    def call(method, path="", **more):
        answer = requests.request(method, f"{minilake_server}/_minilake/kafka{path}", timeout=60, **more)
        answer.raise_for_status()
        return answer.json()

    state = call("POST", "/start")
    end = time.monotonic() + 300
    while state["state"] == "PENDING" and time.monotonic() < end:
        time.sleep(0.3)
        state = call("GET")
    assert state["state"] == "RUNNING", state
    yield call
    call("POST", "/stop")


@pytest.fixture(scope="module")
def catalog(w):
    name = f"k_{uuid.uuid4().hex[:6]}"
    w.catalogs.create(name)
    w.schemas.create("s", name)
    w.volumes.create(name, "s", "v", VolumeType.MANAGED)
    yield name
    w.catalogs.delete(name, force=True)


@pytest.fixture(scope="module")
def sql(w):
    warehouse = w.warehouses.create(name="kafka").id

    def run(statement):
        result = w.statement_execution.execute_statement(statement, warehouse)
        assert result.status.error is None, result.status.error
        return result.result.data_array or []

    yield run
    w.warehouses.delete(warehouse)


@pytest.fixture
def orders(kafka):
    """A topic with four orders."""
    topic = f"orders-{uuid.uuid4().hex[:6]}"
    kafka("POST", "/topics", json={"name": topic, "partitions": 2})
    rows = [{"key": str(n), "value": json.dumps({"id": n, "amount": n * 10})} for n in range(4)]
    kafka("POST", f"/topics/{topic}/messages", json={"messages": rows})
    return topic


def run_job(w, code, **settings):
    path = f"/Workspace/Shared/kafka-{uuid.uuid4().hex[:6]}.py"
    w.workspace.upload(path, io.BytesIO(code.encode()), format=ImportFormat.RAW, overwrite=True)
    task = jobs.SubmitTask(task_key="t", spark_python_task=jobs.SparkPythonTask(python_file=path), **settings)
    environments = None
    if settings:
        spec = compute.Environment(environment_version=VERSION)
        environments = [jobs.JobEnvironment(environment_key=settings["environment_key"], spec=spec)]
    started = w.jobs.submit(run_name="kafka", tasks=[task], environments=environments)
    run = w.jobs.get_run(started.run_id)
    while run.state.life_cycle_state.value not in ("TERMINATED", "INTERNAL_ERROR"):
        time.sleep(0.3)
        run = w.jobs.get_run(started.run_id)
    output = w.jobs.get_run_output(run.tasks[0].run_id)
    assert run.state.result_state.value == "SUCCESS", f"{output.logs}\n{output.error}"[-5000:]
    return output.logs


STREAM = """
import os
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.getOrCreate()
servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
rows = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", servers)
        .option("subscribe", "TOPIC").option("startingOffsets", "earliest").load()
        .select(F.from_json(F.col("value").cast("string"), "id INT, amount INT").alias("o"), "timestamp").select("o.*"))
big = rows.where("amount > 5").select(F.col("id").cast("string").alias("key"), F.to_json(F.struct("id")).alias("value"))
(big.writeStream.format("kafka").option("kafka.bootstrap.servers", servers).option("topic", "TOPIC-big")
    .option("checkpointLocation", "CHECKPOINT").trigger(availableNow=True).start().awaitTermination())
back = spark.read.format("kafka").option("kafka.bootstrap.servers", servers).option("subscribe", "TOPIC-big").load()
print("ROWS", sorted(int(row.key) for row in back.selectExpr("CAST(key AS STRING) AS key").collect()))
"""


@pytest.mark.workflow
@pytest.mark.parametrize("settings", [{}, {"environment_key": "e"}], ids=["classic", "serverless"])
def test_a_stream_from_kafka_to_kafka(w, kafka, catalog, orders, settings):
    checkpoint = f"/Volumes/{catalog}/s/v/{orders}" if settings else f"/tmp/{orders}"
    code = STREAM.replace("TOPIC", orders).replace("CHECKPOINT", checkpoint)
    assert "ROWS [1, 2, 3]" in run_job(w, code, **settings)
    messages = kafka("GET", f"/topics/{orders}-big/messages")["messages"]
    assert sorted(json.loads(m["value"])["id"] for m in messages) == [1, 2, 3]


@pytest.mark.workflow
def test_avro_and_the_login_class_of_databricks(w, kafka):
    code = """
from pyspark.sql import SparkSession
from pyspark.sql.avro.functions import from_avro, to_avro
spark = SparkSession.builder.getOrCreate()
schema = '{"type": "record", "name": "r", "fields": [{"name": "id", "type": "long"}]}'
rows = spark.range(2).selectExpr("struct(id) AS r").select(to_avro("r").alias("b")).select(from_avro("b", schema).alias("r"))
print("ROWS", [row.id for row in rows.select("r.id").collect()])
login = 'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="a" password="b";'
try:
    (spark.read.format("kafka").option("kafka.bootstrap.servers", "127.0.0.1:1").option("subscribe", "t")
     .option("kafka.security.protocol", "SASL_PLAINTEXT").option("kafka.sasl.mechanism", "PLAIN")
     .option("kafka.sasl.jaas.config", login).option("kafka.default.api.timeout.ms", "2000")
     .option("kafka.request.timeout.ms", "1000").load().count())
except Exception as e:
    print("REASON", "LoginModule" in str(e), "imeout" in str(e))
"""
    output = run_job(w, code, environment_key="e")
    assert "ROWS [0, 1]" in output
    assert "REASON False True" in output


PIPELINE_SQL = """
CREATE OR REFRESH STREAMING TABLE raw AS
SELECT CAST(key AS STRING) AS k, from_json(CAST(value AS STRING), 'id INT, amount INT') AS o, topic, offset
FROM STREAM read_kafka(bootstrapServers => 'minilake-kafka:9092', subscribe => 'TOPIC', startingOffsets => 'earliest');
CREATE OR REFRESH MATERIALIZED VIEW totals AS SELECT count(*) AS n, sum(o.amount) AS total FROM raw;
"""
PIPELINE_PYTHON = """
from pyspark import pipelines as dp
from pyspark.sql import functions as F

dp.create_sink(name="out", format="kafka", options={
    "kafka.bootstrap.servers": "minilake-kafka:9092", "topic": "TOPIC-out"})

@dp.append_flow(target="out", name="to_kafka")
def to_kafka():
    return spark.readStream.table("raw").select(F.col("k").alias("key"), F.to_json("o").alias("value"))
"""


@pytest.mark.workflow
@pytest.mark.skipif(VERSION != "6", reason="Pipelines need MINILAKE_TEST_SERVERLESS=6")
def test_a_pipeline_from_kafka_and_to_kafka(w, kafka, catalog, orders, sql):
    files = {"a.sql": PIPELINE_SQL.replace("TOPIC", orders), "b.py": PIPELINE_PYTHON.replace("TOPIC", orders)}
    with pipelines(w) as make:
        pipeline = make(files, orders, catalog=catalog, schema="s")
        state, messages = update(w, pipeline)
        assert state == "COMPLETED", messages[-5000:]
        assert sql(f"SELECT n, total FROM {catalog}.s.totals") == [["4", "60"]]
        # The next update reads only what is new.
        row = {"key": "9", "value": json.dumps({"id": 9, "amount": 40})}
        kafka("POST", f"/topics/{orders}/messages", json={"messages": [row]})
        state, messages = update(w, pipeline)
        assert state == "COMPLETED", messages[-5000:]
        assert sql(f"SELECT n, total FROM {catalog}.s.totals") == [["5", "100"]]
    sent = kafka("GET", f"/topics/{orders}-out/messages")["messages"]
    assert sorted(m["key"] for m in sent) == ["0", "1", "2", "3", "9"]
