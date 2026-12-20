"""The local Kafka broker: start it, make topics, and send and read messages.

Databricks has no API for Kafka, because a broker is outside of it. These endpoints are only for the
web UI, the MCP server and tests. Spark jobs, notebooks and pipelines use the broker itself.
"""

import asyncio
import base64
import contextlib
import logging
from typing import Any, Callable, Dict, Iterator, List, Optional, TypeVar

import pyarrow as pa
from fastapi import APIRouter, Query
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import NewTopic
from kafka.errors import KafkaError as ClientError
from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError

from minilake import kafka_broker
from minilake.config import settings
from minilake.errors import DatabricksError
from minilake.models.kafka import (
    Broker,
    CreateTopicRequest,
    ListMessagesResponse,
    ListTopicsResponse,
    Message,
    NewMessage,
    SendMessagesRequest,
    SendMessagesResponse,
    Topic,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/_minilake/kafka", tags=["kafka"])

T = TypeVar("T")

_start: Optional["asyncio.Task[None]"] = None
_error = ""


# ------------------------------------------------------------------------------- the broker


@router.get("", response_model=Broker)
async def get_broker() -> Broker:
    """Whether the broker runs, and its addresses."""
    if servers := kafka_broker.own_servers():
        return Broker(state="EXTERNAL", bootstrap_servers=servers, local_bootstrap_servers=servers)
    shown = Broker(state="STOPPED", image=settings.kafka_image, keeps_data=settings.persist_state)
    if not kafka_broker.docker_is_allowed():
        shown.state, shown.state_message = "UNAVAILABLE", kafka_broker.NO_DOCKER
    elif _start is not None and not _start.done():
        shown.state = "PENDING"
        has_image = await asyncio.to_thread(kafka_broker.has_image)
        shown.state_message = "Starting the broker" if has_image else "Getting the image, about 60 MB"
    elif await asyncio.to_thread(kafka_broker.is_running):
        shown.state = "RUNNING"
        variables, _ = kafka_broker.container_settings()
        shown.bootstrap_servers = variables.get(kafka_broker.VARIABLE)
        shown.local_bootstrap_servers = kafka_broker.local_address()
    elif _error:
        shown.state, shown.state_message = "FAILED", _error
    return shown


@router.post("/start", response_model=Broker)
async def start_broker() -> Broker:
    """Start the broker. It returns at once: the state is PENDING until the broker answers."""
    global _start
    if not kafka_broker.own_servers() and not kafka_broker.docker_is_allowed():
        raise DatabricksError("FEATURE_DISABLED", kafka_broker.NO_DOCKER)
    is_starting = _start is not None and not _start.done()
    if not kafka_broker.own_servers() and not is_starting and not await asyncio.to_thread(kafka_broker.is_running):
        _start = asyncio.create_task(_run_start())
        await asyncio.sleep(0)
    return await get_broker()


async def _run_start() -> None:
    global _error
    _error = ""
    try:
        await asyncio.to_thread(kafka_broker.start)
    except kafka_broker.KafkaError as e:
        _error = str(e)
        logger.warning(f"Kafka did not start: {_error}")


@router.post("/stop", response_model=Broker)
async def stop_broker() -> Broker:
    """Stop the broker. Without MINILAKE_PERSIST=1 its topics are gone."""
    if kafka_broker.own_servers():
        raise DatabricksError("INVALID_STATE", "This is your own broker, so MiniLake does not stop it")
    await stop()
    return await get_broker()


async def stop(delete_data: bool = False) -> None:
    global _error
    if _start is not None and not _start.done():
        await _start  # a thread cannot be stopped, and the broker that it starts must not stay
    _error = ""
    await asyncio.to_thread(kafka_broker.stop, delete_data)


async def reset() -> None:
    """Remove the broker with its topics. A broker of the user stays as it is."""
    if kafka_broker.own_servers():
        return
    await stop(delete_data=True)
    if settings.kafka:
        await start_broker()


# ------------------------------------------------------------------------------- topics


async def _ask(function: Callable[..., T], *arguments: Any) -> T:
    """Talk to the broker in a thread, and say what is wrong in the form of Databricks errors."""
    try:
        return await asyncio.to_thread(function, *arguments)
    except kafka_broker.KafkaError as e:
        raise DatabricksError("INVALID_STATE", str(e)) from e
    except UnknownTopicOrPartitionError as e:
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"The topic '{arguments[0]}' does not exist") from e
    except (ClientError, OSError) as e:
        raise DatabricksError("INVALID_STATE", f"Kafka answered: {type(e).__name__}: {e}") from e


@contextlib.contextmanager
def _client(kind: Callable[..., T], **options: Any) -> Iterator[T]:
    client = kind(bootstrap_servers=kafka_broker.servers_for_minilake(), **kafka_broker.CLIENT_OPTIONS, **options)
    try:
        yield client
    finally:
        client.close()  # type: ignore[attr-defined]


@router.get("/topics", response_model=ListTopicsResponse)
async def list_topics() -> ListTopicsResponse:
    """The topics, without the ones that Kafka keeps for itself."""
    return ListTopicsResponse(topics=await _ask(_topics))


def _topics() -> List[Topic]:
    with _client(KafkaConsumer) as consumer:
        names = sorted(name for name in consumer.topics() if not name.startswith("__"))
        places = {name: _partitions(consumer, name) for name in names}
        every = [place for found in places.values() for place in found]
        first, last = consumer.beginning_offsets(every), consumer.end_offsets(every)
    return [
        Topic(name=name, partitions=len(found), messages=sum(last[place] - first[place] for place in found))
        for name, found in places.items()
    ]


def _partitions(consumer: KafkaConsumer, topic: str) -> List[TopicPartition]:
    numbers = consumer.partitions_for_topic(topic)
    if not numbers:
        raise UnknownTopicOrPartitionError()
    return [TopicPartition(topic, number) for number in sorted(numbers)]


@router.post("/topics", response_model=Topic)
async def create_topic(req: CreateTopicRequest) -> Topic:
    """Make a topic. A program that sends to a topic that does not exist also makes it."""
    await _ask(_create_topic, req.name, req)
    return Topic(name=req.name, partitions=req.partitions, messages=0)


def _create_topic(name: str, req: CreateTopicRequest) -> None:
    with _client(KafkaAdminClient) as admin:
        try:
            admin.create_topics([NewTopic(name, req.partitions, 1, topic_configs=req.configs)])
        except TopicAlreadyExistsError as e:
            raise DatabricksError("RESOURCE_ALREADY_EXISTS", f"The topic '{name}' already exists") from e


@router.delete("/topics/{name}")
async def delete_topic(name: str) -> Dict[str, Any]:
    """Delete a topic with its messages."""

    def delete(topic: str) -> None:
        with _client(KafkaAdminClient) as admin:
            admin.delete_topics([topic])

    await _ask(delete, name)
    return {}


# ------------------------------------------------------------------------------- messages


@router.post("/topics/{name}/messages", response_model=SendMessagesResponse)
async def send_messages(name: str, req: SendMessagesRequest) -> SendMessagesResponse:
    """Send messages to a topic. Kafka makes the topic if it does not exist."""
    await _ask(_send, name, [_encoded(message) for message in req.messages])
    return SendMessagesResponse(sent=len(req.messages))


def _encoded(message: NewMessage) -> Dict[str, Any]:
    def content(text: Optional[str]) -> Optional[bytes]:
        if text is None or message.encoding == "utf-8":
            return None if text is None else text.encode()
        try:
            return base64.b64decode(text, validate=True)
        except ValueError as e:
            raise DatabricksError("INVALID_PARAMETER_VALUE", f"'{text[:50]}' is not base64") from e

    headers = [(key, value.encode()) for key, value in message.headers.items()]
    return {
        "value": content(message.value),
        "key": content(message.key),
        "headers": headers,
        "partition": message.partition,
    }


def _send(topic: str, messages: List[Dict[str, Any]]) -> None:
    with _client(KafkaProducer) as producer:
        sent = [producer.send(topic, **message) for message in messages]
        for result in sent:
            result.get(timeout=20)


@router.get("/topics/{name}/messages", response_model=ListMessagesResponse)
async def read_messages(name: str, limit: int = Query(default=50, ge=1, le=1000)) -> ListMessagesResponse:
    """The newest messages of a topic, newest first. Other readers of the topic do not notice this."""
    records = await _ask(read, name, limit)
    records.sort(key=lambda record: (record.timestamp or 0, record.offset), reverse=True)
    return ListMessagesResponse(messages=[_shown(record) for record in records[:limit]])


def _shown(record: Any) -> Message:
    def text(content: Optional[bytes]) -> Optional[str]:
        return None if content is None else content.decode()

    encoding = "utf-8"
    try:
        key, value = text(record.key), text(record.value)
    except UnicodeDecodeError:
        encoding = "base64"
        key, value = (None if c is None else base64.b64encode(c).decode() for c in (record.key, record.value))
    return Message(
        partition=record.partition,
        offset=record.offset,
        timestamp=record.timestamp,
        key=key,
        value=value,
        headers={name: (content or b"").decode(errors="replace") for name, content in record.headers or []},
        encoding=encoding,  # type: ignore[arg-type]
    )


def read(topic: str, limit: Optional[int] = None) -> List[Any]:
    """Blocking: the records that a topic has now. With a limit, only the last ones of each partition."""
    records: List[Any] = []
    with _client(KafkaConsumer, enable_auto_commit=False, group_id=None) as consumer:
        places = _partitions(consumer, topic)
        consumer.assign(places)
        first, last = consumer.beginning_offsets(places), consumer.end_offsets(places)
        for place in places:
            consumer.seek(place, first[place] if limit is None else max(first[place], last[place] - limit))
        # The position also passes the marks of transactions, which are not records.
        while any(consumer.position(place) < last[place] for place in places):
            for found in consumer.poll(timeout_ms=1000).values():
                records += [record for record in found if record.offset < last[TopicPartition(topic, record.partition)]]
    return records


# ------------------------------------------------------------------------------- SQL

_SQL_OPTIONS = {"bootstrapservers", "subscribe", "startingoffsets", "endingoffsets"}


async def read_as_table(options: Dict[str, str]) -> pa.Table:
    """What `read_kafka` gives in a SQL warehouse: all messages that the topics have now.

    The key and the value are binary on Databricks. Here they are text when all of them are text,
    so that `CAST(value AS STRING)` gives the same text as on Databricks.
    """
    chosen = {name.lower(): value for name, value in options.items()}
    if unknown := sorted(set(chosen) - _SQL_OPTIONS):
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"read_kafka in MiniLake's SQL has no option '{unknown[0]}'")
    if not chosen.get("subscribe"):
        raise DatabricksError("INVALID_PARAMETER_VALUE", "read_kafka needs the option subscribe")
    if chosen.get("startingoffsets", "earliest") != "earliest" or chosen.get("endingoffsets", "latest") != "latest":
        message = (
            "read_kafka in MiniLake's SQL reads from 'earliest' to 'latest'. A job or a pipeline reads any offsets"
        )
        raise DatabricksError("INVALID_PARAMETER_VALUE", message)
    _check_servers(chosen.get("bootstrapservers"))
    records = []
    for topic in chosen["subscribe"].split(","):
        records += await _ask(read, topic.strip())

    def column(name: str) -> pa.Array:
        values = [getattr(record, name) for record in records]
        try:
            return pa.array([None if value is None else value.decode() for value in values], pa.string())
        except UnicodeDecodeError:
            return pa.array(values, pa.binary())

    return pa.table(
        {
            "key": column("key"),
            "value": column("value"),
            "topic": pa.array([record.topic for record in records], pa.string()),
            "partition": pa.array([record.partition for record in records], pa.int32()),
            "offset": pa.array([record.offset for record in records], pa.int64()),
            "timestamp": pa.array([record.timestamp for record in records], pa.timestamp("ms")),
            "timestampType": pa.array([record.timestamp_type for record in records], pa.int32()),
        }
    )


def _check_servers(servers: Optional[str]) -> None:
    """MiniLake's SQL connects only to its own broker, or to the one in the settings."""
    known = {
        kafka_broker.own_servers(),
        f"{kafka_broker.HOST_NAME}:{kafka_broker.PORT}",
        kafka_broker.local_address(),
        f"127.0.0.1:{kafka_broker.PORT}",  # on a network that containers share
    }
    if servers not in known:
        message = (
            f"read_kafka in MiniLake's SQL reads from '{kafka_broker.HOST_NAME}:{kafka_broker.PORT}', or from the "
            "broker in MINILAKE_KAFKA_BOOTSTRAP_SERVERS"
        )
        raise DatabricksError("INVALID_PARAMETER_VALUE", message)
