"""The local Kafka broker. The tests with `broker` start a real one, so they need Docker."""

import base64
import os
import time
from uuid import uuid4

import pytest
import requests
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest
from databricks.sdk.service import sql

from minilake import docker_executor, kafka_broker, pipeline_sql
from minilake.config import settings

needs_kafka = pytest.mark.skipif(os.getenv("MINILAKE_TEST_KAFKA") != "1", reason="Set MINILAKE_TEST_KAFKA=1")


@pytest.fixture
def api(workspace_client: WorkspaceClient):
    def call(method: str, path: str = "", expected: int = 200, **more):
        answer = requests.request(method, f"{workspace_client.config.host}/_minilake/kafka{path}", timeout=60, **more)
        assert answer.status_code == expected, answer.text
        return answer.json()

    return call


@pytest.fixture
def broker(api) -> dict:
    state = api("POST", "/start")
    end = time.monotonic() + 300
    while state["state"] == "PENDING" and time.monotonic() < end:
        time.sleep(0.3)
        state = api("GET")
    assert state["state"] == "RUNNING", state
    return state


@pytest.fixture
def run_sql(workspace_client: WorkspaceClient):
    warehouse = workspace_client.warehouses.create(name=f"k-{uuid4().hex[:8]}", cluster_size="Small").id

    def run(text: str):
        done = workspace_client.statement_execution.execute_statement(statement=text, warehouse_id=warehouse)
        assert done.status.state is sql.StatementState.SUCCEEDED, done.status
        return done.result.data_array

    return run


@pytest.mark.error
def test_a_broker_that_does_not_run(api, run_sql):
    assert api("GET")["state"] in ("STOPPED", "UNAVAILABLE")
    for method, path in (("GET", "/topics"), ("GET", "/topics/a/messages"), ("DELETE", "/topics/a")):
        assert "does not run" in api(method, path, expected=400)["message"]
    with pytest.raises(BadRequest, match="does not run"):
        run_sql("SELECT * FROM read_kafka(bootstrapServers => 'minilake-kafka:9092', subscribe => 'a')")


@pytest.mark.error
@pytest.mark.parametrize(
    "options, reason",
    [
        ("subscribe => 'a', bootstrapServers => 'other:9092'", "MINILAKE_KAFKA_BOOTSTRAP_SERVERS"),
        ("bootstrapServers => 'minilake-kafka:9092'", "needs the option subscribe"),
        ("bootstrapServers => 'minilake-kafka:9092', subscribe => 'a', startingOffsets => 'latest'", "'earliest'"),
        (
            "bootstrapServers => 'minilake-kafka:9092', subscribe => 'a', includeHeaders => 'true'",
            "no option 'includeheaders'",
        ),
        ("bootstrapServers => 'minilake-kafka:9092', subscribe => topic", "name => 'value'"),
    ],
)
def test_wrong_options_of_read_kafka(run_sql, options, reason):
    with pytest.raises(BadRequest, match=reason):
        run_sql(f"SELECT * FROM read_kafka({options})")


@pytest.mark.smoke
def test_read_kafka_in_a_pipeline():
    text = """CREATE OR REFRESH STREAMING TABLE events AS SELECT CAST(value AS STRING) AS v
    FROM STREAM read_kafka(bootstrapServers => 'minilake-kafka:9092', subscribe => 'a,b',
      startingOffsets => 'earliest', `kafka.security.protocol` => 'PLAINTEXT')"""
    (entry,) = pipeline_sql.translate(text, "events.sql", {})
    (source,) = entry["files"]
    assert source["options"] == {
        "format": "kafka",
        "kafka.bootstrap.servers": "minilake-kafka:9092",
        "subscribe": "a,b",
        "startingOffsets": "earliest",
        "kafka.security.protocol": "PLAINTEXT",
    }
    assert source["stream"] and source["path"] is None and f"STREAM {source['view']}" in entry["query"]


@pytest.mark.smoke
def test_the_code_decides_the_packages(tmp_path):
    def packages(text: str, *chosen: str) -> list:
        file = tmp_path / "code.py"
        file.write_text(text)
        return docker_executor._format_packages(str(file), list(chosen))

    kafka, avro = docker_executor.KAFKA_PACKAGE, docker_executor.AVRO_PACKAGE
    assert packages("df.write.format('kafka')") == [kafka]
    assert packages('spark.read.format("avro"); from_avro(c, s)') == [avro]
    assert packages("print('my kafka topic')") == []
    assert packages("f('kafka')", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") == []


@pytest.mark.smoke
def test_the_broker_of_the_user(monkeypatch):
    monkeypatch.setattr(settings, "kafka_bootstrap_servers", "mine:9092")
    assert kafka_broker.container_settings() == ({"KAFKA_BOOTSTRAP_SERVERS": "mine:9092"}, {})
    assert kafka_broker.servers_for_minilake() == "mine:9092"


@needs_kafka
@pytest.mark.serial
def test_topics_and_messages(api, broker):
    assert broker["bootstrap_servers"] == "minilake-kafka:9092"
    assert api("POST", "/topics", json={"name": "orders", "partitions": 3})["partitions"] == 3
    assert "already exists" in api("POST", "/topics", expected=400, json={"name": "orders"})["message"]
    messages = [{"key": str(n), "value": f"größe {n}", "headers": {"source": "test"}} for n in range(5)]
    assert api("POST", "/topics/orders/messages", json={"messages": messages})["sent"] == 5
    raw = base64.b64encode(b"\xff\x00").decode()
    api("POST", "/topics/raw/messages", json={"messages": [{"value": raw, "encoding": "base64"}]})

    topics = {topic["name"]: topic for topic in api("GET", "/topics")["topics"]}
    assert topics["orders"] == {"name": "orders", "partitions": 3, "messages": 5}
    found = api("GET", "/topics/orders/messages?limit=3")["messages"]
    assert len(found) == 3 and found[0]["headers"] == {"source": "test"} and found[0]["value"].startswith("größe")
    assert [(m["value"], m["encoding"]) for m in api("GET", "/topics/raw/messages")["messages"]] == [(raw, "base64")]

    api("DELETE", "/topics/raw")
    assert "does not exist" in api("GET", "/topics/raw/messages", expected=404)["message"]


@needs_kafka
@pytest.mark.serial
def test_read_kafka_in_sql(api, broker, run_sql):
    rows = [{"key": "k", "value": '{"id": %d, "name": "größe"}' % n} for n in range(3)]
    api("POST", "/topics/events/messages", json={"messages": [*rows, {"key": "gone"}]})
    table = "read_kafka(bootstrapServers => 'minilake-kafka:9092', subscribe => 'events')"
    assert run_sql(f"SELECT count(*), count(value), min(topic) FROM {table}") == [["4", "3", "events"]]
    assert run_sql(f"SELECT CAST(value AS STRING) FROM {table} WHERE offset = 1") == [['{"id": 1, "name": "größe"}']]
    newest = f"SELECT topic, partition, offset FROM {table} ORDER BY offset DESC LIMIT 1 OFFSET 1"
    assert run_sql(newest) == [["events", "0", "2"]]


@needs_kafka
@pytest.mark.serial
def test_stop_and_reset(api, broker):
    assert api("POST", "/start")["state"] == "RUNNING"
    assert api("POST", "/stop")["state"] == "STOPPED"
    assert "bootstrap_servers" not in api("GET")
