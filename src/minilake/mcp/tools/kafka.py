"""MCP tools for the local Kafka broker (/_minilake/kafka)."""

from typing import Any, Optional

from minilake.mcp.client import MinilakeClient, url_name

_PREFIX = "/_minilake/kafka"


def register(mcp: Any, client: MinilakeClient) -> None:
    @mcp.tool()
    async def get_kafka() -> dict[str, Any]:
        """Show the state of the local Kafka broker, its addresses, and its topics if it runs.

        Spark code in a job, a notebook or a pipeline uses `bootstrap_servers`. A program on the
        machine of the user uses `local_bootstrap_servers`.
        """
        broker = await client.get(_PREFIX)
        if broker["state"] in ("RUNNING", "EXTERNAL"):
            broker["topics"] = (await client.get(f"{_PREFIX}/topics"))["topics"]
        return broker

    @mcp.tool()
    async def start_kafka() -> dict[str, Any]:
        """Start a local Kafka broker. The first start downloads an image of about 60 MB: ask the user first.

        Returns at once. Call get_kafka until the state is RUNNING or FAILED.
        """
        return await client.post(f"{_PREFIX}/start")

    @mcp.tool()
    async def stop_kafka() -> dict[str, Any]:
        """Stop the local Kafka broker. Its topics are gone, unless `keeps_data` is true."""
        return await client.post(f"{_PREFIX}/stop")

    @mcp.tool()
    async def create_kafka_topic(
        name: str, partitions: int = 1, configs: Optional[dict[str, str]] = None
    ) -> dict[str, Any]:
        """Make a Kafka topic.

        Args:
            configs: Settings of the topic, such as `{"cleanup.policy": "compact"}`.
        """
        body = {"name": name, "partitions": partitions, "configs": configs or {}}
        return await client.post(f"{_PREFIX}/topics", json=body)

    @mcp.tool()
    async def delete_kafka_topic(name: str) -> dict[str, Any]:
        """Delete a Kafka topic with all its messages."""
        return await client.delete(f"{_PREFIX}/topics/{url_name(name)}")

    @mcp.tool()
    async def send_kafka_messages(topic: str, messages: list[dict[str, Any]]) -> dict[str, Any]:
        """Send messages to a Kafka topic. Kafka makes the topic if it does not exist.

        Args:
            messages: Each has a `value` (text, for example JSON), and can have a `key` and `headers`, e.g.
                `[{"key": "7", "value": "{\\"id\\": 7}"}]`
        """
        return await client.post(f"{_PREFIX}/topics/{url_name(topic)}/messages", json={"messages": messages})

    @mcp.tool()
    async def read_kafka_messages(topic: str, limit: int = 20) -> dict[str, Any]:
        """Read the newest messages of a Kafka topic, newest first. Other readers do not notice it."""
        return await client.get(f"{_PREFIX}/topics/{url_name(topic)}/messages", params={"limit": limit})
