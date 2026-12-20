"""A local Apache Kafka broker in its own container, for jobs, notebooks and pipelines.

It is off until a user starts it. With `MINILAKE_KAFKA_BOOTSTRAP_SERVERS`, MiniLake uses the broker
of the user and starts none. Spark gets the connector from the images, see `docker_executor.py`.

The broker has two addresses. Containers use `minilake-kafka:9092`. Programs on this machine use
`127.0.0.1:9092`, and no other machine can reach it. It is not `localhost`, because that can be an
IPv6 address, and some clients try only the first address.
"""

import contextlib
import logging
import shutil
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional

import docker
from docker.errors import DockerException, ImageNotFound, NotFound
from docker.models.containers import Container

from minilake import docker_executor
from minilake.config import ensure_writable_dir, settings

logger = logging.getLogger(__name__)
# The client writes an error for each try while the broker starts. Real errors come back as exceptions.
logging.getLogger("kafka").setLevel(logging.CRITICAL)

# The name of the broker in the containers of jobs, notebooks and pipelines.
HOST_NAME = "minilake-kafka"
PORT, _HOST_PORT_INSIDE = 9092, 19092
# What a container finds the broker with.
VARIABLE = "KAFKA_BOOTSTRAP_SERVERS"
_START_TIMEOUT_SECONDS = 60
_LABEL = "minilake.kafka"
_DATA_DIRNAME = "kafka"
NO_DOCKER = "Kafka needs Docker or Podman, and MINILAKE_JOB_EXECUTOR=subprocess turns them off"


class KafkaError(Exception):
    """Why there is no broker. The message is for the user."""


@dataclass
class Broker:
    """Where the running broker is."""

    container_id: str
    address: str  # for the other containers
    local: str  # for MiniLake itself


_broker: Optional[Broker] = None
_lock = threading.Lock()


def local_address() -> str:
    """Where the programs of this machine find the broker of MiniLake."""
    return f"127.0.0.1:{settings.kafka_port}"


def own_servers() -> str:
    """The broker that the user named in the settings, or an empty text."""
    return settings.kafka_bootstrap_servers.strip()


def servers_for_minilake() -> str:
    """Where MiniLake itself finds the broker. Raises KafkaError if there is none."""
    if own_servers():
        return own_servers()
    if _broker is None:
        raise KafkaError("The Kafka broker does not run. Start it in the web UI, or with POST /_minilake/kafka/start")
    return _broker.local


def container_settings() -> "tuple[Dict[str, str], Dict[str, str]]":
    """(variables, extra hosts) that let a new container find the broker. Both are empty without a broker."""
    if own_servers():
        return {VARIABLE: own_servers()}, {}
    broker = _broker
    if broker is None:
        return {}, {}
    if broker.address == "127.0.0.1":
        return {VARIABLE: f"127.0.0.1:{PORT}"}, {}  # all containers share one network, without names
    return {VARIABLE: f"{HOST_NAME}:{PORT}"}, {HOST_NAME: broker.address}


def _configuration(shares_network: bool) -> Dict[str, str]:
    internal = "BROKER://127.0.0.1:9092" if shares_network else "BROKER://$ADDRESS:9092"
    configuration = {
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_LISTENERS": f"BROKER://:{PORT},HOST://:{_HOST_PORT_INSIDE},CONTROLLER://127.0.0.1:19093",
        "MINILAKE_LISTENERS": f"{internal},HOST://{local_address()}",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "BROKER:PLAINTEXT,HOST:PLAINTEXT,CONTROLLER:PLAINTEXT",
        "KAFKA_INTER_BROKER_LISTENER_NAME": "BROKER",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@127.0.0.1:19093",
        # One broker cannot have copies on other brokers.
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS": "1",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
        "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR": "1",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
    }
    if settings.persist_state:
        configuration["KAFKA_LOG_DIRS"] = str(settings.data_dir / _DATA_DIRNAME)
    return configuration


# A container learns its address only when it starts, and Kafka sends this address to its clients.
_START_COMMAND = (
    'ADDRESS=$(hostname -i | cut -d" " -f1); '
    'export KAFKA_ADVERTISED_LISTENERS=$(echo "$MINILAKE_LISTENERS" | sed "s/[$]ADDRESS/$ADDRESS/"); '
    "unset MINILAKE_LISTENERS; exec /etc/kafka/docker/run"
)


def start() -> Broker:
    """Blocking: start the broker and wait until it answers. Raises KafkaError."""
    global _broker
    with _lock:
        if _broker is not None:
            return _broker
        if not docker_is_allowed():
            raise KafkaError(NO_DOCKER)
        _remove_leftovers()
        container = None
        try:
            container = _create()
            container.start()
            _broker = _wait(container)
        except DockerException as e:
            _remove(container)
            reason = getattr(e, "explanation", None) or str(e)
            hint = f". Another program can use port {settings.kafka_port}: set MINILAKE_KAFKA_PORT"
            raise KafkaError(f"Docker could not start Kafka: {reason}{hint if 'port' in reason else ''}") from e
        except KafkaError:
            _remove(container)
            raise
        logger.info(f"Kafka runs at {local_address()}")
        return _broker


def docker_is_allowed() -> bool:
    return docker_executor._executor_mode() != "subprocess"


def _create() -> Container:
    client = docker_executor._get_client()
    network = docker_executor._resolve_network()
    shares_network = (network or "").startswith("container:")
    options: Dict[str, Any] = {"volumes": {}}
    if settings.persist_state:
        ensure_writable_dir(settings.data_dir / _DATA_DIRNAME)
        options["volumes"] = docker_executor._resolve_volume_mount()
    if not shares_network:  # else the container of MiniLake must publish the port
        options["ports"] = {f"{_HOST_PORT_INSIDE}/tcp": ("127.0.0.1", settings.kafka_port)}
    create = {
        "image": settings.kafka_image,
        "name": f"{HOST_NAME}-{docker_executor.server_id()}",
        "labels": {_LABEL: docker_executor.server_id()},
        "entrypoint": ["sh", "-c", _START_COMMAND],
        "environment": _configuration(shares_network),
        "network": network,
        "security_opt": docker_executor.security_options(),
        **options,
    }
    try:
        return client.containers.create(**create)
    except ImageNotFound:
        logger.info(f"Getting the Kafka image {settings.kafka_image}")
        client.images.pull(settings.kafka_image)
        return client.containers.create(**create)


def _wait(container: Container) -> Broker:
    """Wait until the broker answers."""
    network = docker_executor._resolve_network()
    deadline = time.monotonic() + _START_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        container.reload()
        if container.status not in ("running", "created"):
            output = container.logs(tail=20).decode(errors="replace").strip()
            raise KafkaError(f"The Kafka broker stopped. Its last output: {output}")
        networks = container.attrs["NetworkSettings"]["Networks"] or {}
        if docker_executor._own_container_address(network) == "127.0.0.1":
            address = "127.0.0.1"
        else:
            address = next((entry["IPAddress"] for entry in networks.values() if entry.get("IPAddress")), "")
        # MiniLake in a container is on the network of the broker. Otherwise it is on this machine.
        is_inside = docker_executor._own_container_address(network) is not None
        local = f"{address}:{PORT}" if is_inside else local_address()
        if address and _answers(local):
            return Broker(container.id, address, local)
        time.sleep(0.2)
    raise KafkaError("The Kafka broker did not start in time")


def _answers(servers: str) -> bool:
    from kafka import KafkaAdminClient
    from kafka.errors import KafkaConfigurationError
    from kafka.errors import KafkaError as ClientError

    try:
        with contextlib.closing(
            KafkaAdminClient(bootstrap_servers=servers, **{**CLIENT_OPTIONS, "bootstrap_timeout_ms": 1_000})
        ) as admin:
            admin.list_topics()
        return True
    except KafkaConfigurationError:
        raise  # a mistake here, and not a broker that still starts
    except (ClientError, OSError, ValueError):
        return False


# Short times: the broker is near.
CLIENT_OPTIONS: Dict[str, Any] = {"request_timeout_ms": 10_000, "bootstrap_timeout_ms": 5_000}


def is_running() -> bool:
    """Blocking: whether the broker still runs. It can end by itself, or somebody can stop it with Docker."""
    global _broker
    broker = _broker
    if broker is None:
        return False
    try:
        running = docker_executor._get_client().containers.get(broker.container_id).status == "running"
    except NotFound:
        running = False
    except DockerException:
        return True  # Docker does not answer, so nothing is known
    if not running and _broker is broker:
        _broker = None
    return running


def stop(delete_data: bool = False) -> None:
    """Blocking: stop the broker. Its topics stay only with MINILAKE_PERSIST=1."""
    global _broker
    with _lock:
        broker, _broker = _broker, None
        if broker is not None:
            with contextlib.suppress(DockerException):
                _remove(docker_executor._get_client().containers.get(broker.container_id))
        folder = settings.data_dir / _DATA_DIRNAME
        if delete_data and folder.is_dir():
            _delete_tree(folder)


def _delete_tree(folder: Path) -> None:
    shutil.rmtree(folder, ignore_errors=True)
    if folder.exists():
        logger.warning(f"Some Kafka files stay in {folder}, because they belong to another user")


def _remove(container: Optional[Container]) -> None:
    if container is None:
        return
    with contextlib.suppress(DockerException):
        container.stop(timeout=10)  # a clean stop writes what is in memory
    with contextlib.suppress(DockerException):
        container.remove(force=True)


def remove_leftovers() -> None:
    """Blocking: remove the broker of an earlier run of this server that did not stop cleanly."""
    with _lock:  # else it could remove a broker that starts now
        _remove_leftovers()


def _remove_leftovers() -> None:
    label = f"{_LABEL}={docker_executor.server_id()}"
    with contextlib.suppress(DockerException):
        for container in docker.from_env().containers.list(all=True, filters={"label": label}):
            if _broker is None or container.id != _broker.container_id:
                _remove(container)


def has_image() -> bool:
    """Blocking: whether the image is on this machine, so that a start needs no download."""
    try:
        docker_executor._get_client().images.get(settings.kafka_image)
        return True
    except DockerException:
        return False
