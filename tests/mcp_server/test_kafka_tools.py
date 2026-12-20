"""The Kafka tools. Those with a real broker need Docker, as in tests/test_kafka.py."""

import asyncio
import os
import time

import pytest

pytestmark = pytest.mark.anyio

needs_kafka = pytest.mark.skipif(os.getenv("MINILAKE_TEST_KAFKA") != "1", reason="Set MINILAKE_TEST_KAFKA=1")


@pytest.mark.error
async def test_tools_explain_that_kafka_is_stopped(mcp):
    """An agent learns what to do next from the state and from the error."""
    broker = await mcp.call("get_kafka")
    assert broker["state"] == "STOPPED"
    assert "topics" not in broker

    for tool, arguments in (
        ("create_kafka_topic", {"name": "orders"}),
        ("send_kafka_messages", {"topic": "orders", "messages": [{"value": "1"}]}),
        ("read_kafka_messages", {"topic": "orders"}),
        ("delete_kafka_topic", {"name": "orders"}),
    ):
        assert "does not run" in await mcp.call_expecting_error(tool, arguments), tool


@needs_kafka
@pytest.mark.workflow
async def test_topic_round_trip(mcp):
    """Start the broker, use a topic, and stop the broker."""
    broker = await mcp.call("start_kafka")
    end = time.monotonic() + 300
    while broker["state"] == "PENDING" and time.monotonic() < end:
        await asyncio.sleep(0.3)
        broker = await mcp.call("get_kafka")
    assert broker["state"] == "RUNNING", broker

    await mcp.call("create_kafka_topic", {"name": "orders", "partitions": 2, "configs": {"cleanup.policy": "compact"}})
    await mcp.call("send_kafka_messages", {"topic": "orders", "messages": [{"key": "7", "value": '{"id": 7}'}]})

    (message,) = (await mcp.call("read_kafka_messages", {"topic": "orders"}))["messages"]
    assert (message["key"], message["value"]) == ("7", '{"id": 7}')
    assert "orders" in [topic["name"] for topic in (await mcp.call("get_kafka"))["topics"]]

    await mcp.call("delete_kafka_topic", {"name": "orders"})
    assert "orders" not in [topic["name"] for topic in (await mcp.call("get_kafka"))["topics"]]
    assert (await mcp.call("stop_kafka"))["state"] == "STOPPED"
