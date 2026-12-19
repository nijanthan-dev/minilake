"""Serverless instances: engines that keep running, for code outside of jobs.

Databricks has no API to make one. There, code asks for "serverless" and gets an engine. Here a
user starts an engine with `minilake serverless create`, the web UI, or these endpoints, and
connects with Spark Connect. The engine listens only on this machine, like MiniLake itself.
"""

import asyncio
import hashlib
import logging
import time
from typing import Any, Dict, List, Literal, Optional

import docker
from docker.errors import DockerException, NotFound
from fastapi import APIRouter
from pydantic import BaseModel, Field

from minilake import docker_executor, serverless
from minilake.errors import DatabricksError

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/_minilake/serverless", tags=["serverless"])

ENGINE_PORT = 15002
_READY = b"MiniLake serverless engine is ready"
_START_TIMEOUT_SECONDS = 600  # the dependencies of the user install in this time too
_LABEL = "minilake.serverless"

State = Literal["PENDING", "RUNNING", "FAILED"]


class CreateInstanceRequest(BaseModel):
    environment_version: str = serverless.LATEST_VERSION
    name: Optional[str] = Field(default=None, pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$")
    port: Optional[int] = Field(default=None, ge=1, le=65535)
    dependencies: List[str] = Field(default_factory=list)


class Instance(BaseModel):
    name: str
    environment_version: str
    dependencies: List[str] = Field(default_factory=list)
    state: State = "PENDING"
    state_message: str = ""
    port: int
    url: str
    container_name: str
    created_at: int


class ListInstancesResponse(BaseModel):
    instances: List[Instance] = Field(default_factory=list)
    environment_versions: List[str] = Field(default_factory=lambda: list(serverless.VERSIONS))


class Environment(BaseModel):
    """One environment version, and whether its image is on this machine."""

    environment_version: str
    state: Literal["NOT_SET_UP", "SETTING_UP", "READY", "FAILED", "UNAVAILABLE"]
    state_message: str = ""


class ListEnvironmentsResponse(BaseModel):
    environments: List[Environment] = Field(default_factory=list)


_instances: Dict[str, Instance] = {}
_starting: Dict[str, asyncio.Task] = {}
_setups: Dict[str, asyncio.Task] = {}
_setup_errors: Dict[str, str] = {}


def _owner() -> str:
    """Names this server on a machine that can run several, to find containers it left behind."""
    volume = sorted(docker_executor._resolve_volume_mount())[0]
    return hashlib.sha256(volume.encode()).hexdigest()[:12]


def _not_found(name: str) -> DatabricksError:
    return DatabricksError("RESOURCE_DOES_NOT_EXIST", f"There is no serverless instance '{name}'", 404)


def _free_port() -> int:
    used = {instance.port for instance in _instances.values()}
    return next(port for port in range(ENGINE_PORT, 65536) if port not in used)


_NO_DOCKER = "Serverless needs Docker, and MINILAKE_JOB_EXECUTOR=subprocess turns Docker off"


def _check_version(version: str) -> None:
    if version not in serverless.VERSIONS:
        message = f"There is no serverless environment version '{version}'. Use {', '.join(serverless.VERSIONS)}"
        raise DatabricksError("INVALID_PARAMETER_VALUE", message, 400)
    if not serverless.is_available():
        raise DatabricksError("FEATURE_DISABLED", _NO_DOCKER, 400)


@router.get("/environments", response_model=ListEnvironmentsResponse)
async def list_environments() -> ListEnvironmentsResponse:
    """Show which versions are set up. Nothing downloads until the user asks for a version."""
    return ListEnvironmentsResponse(environments=await asyncio.gather(*map(_environment, serverless.VERSIONS)))


@router.post("/environments/{version}/setup", response_model=Environment)
async def set_up_environment(version: str) -> Environment:
    """Get the image of a version. Returns at once: the state is SETTING_UP until it is here."""
    _check_version(version)
    if version not in _setups:
        _setup_errors.pop(version, None)
        _setups[version] = asyncio.create_task(_set_up(version))
    return await _environment(version)


async def _environment(version: str) -> Environment:
    if not serverless.is_available():
        return Environment(environment_version=version, state="UNAVAILABLE", state_message=_NO_DOCKER)
    try:
        ready = await asyncio.to_thread(serverless.has_image, version)
    except DockerException as e:
        message = f"MiniLake cannot reach Docker: {e}"
        return Environment(environment_version=version, state="UNAVAILABLE", state_message=message)
    if ready:
        return Environment(environment_version=version, state="READY")
    if version in _setups or serverless.is_getting_image(version):  # a job or an instance can get it too
        message = "Getting the image. This takes some minutes"
        return Environment(environment_version=version, state="SETTING_UP", state_message=message)
    if error := _setup_errors.get(version):
        return Environment(environment_version=version, state="FAILED", state_message=error)
    return Environment(environment_version=version, state="NOT_SET_UP")


async def _set_up(version: str) -> None:
    try:
        await asyncio.to_thread(serverless.ensure_image, version)
    except Exception as e:
        _setup_errors[version] = docker_executor.redact_url_credentials(str(e))
        logger.warning(f"Serverless environment {version} is not set up: {_setup_errors[version]}")
    finally:
        _setups.pop(version, None)


@router.post("/instances", response_model=Instance)
async def create_instance(req: CreateInstanceRequest) -> Instance:
    """Start an engine. Returns at once: the state is PENDING until the engine is ready."""
    version = req.environment_version
    _check_version(version)
    name = req.name or f"serverless-{version}"
    if name in _instances:
        raise DatabricksError("RESOURCE_ALREADY_EXISTS", f"The serverless instance '{name}' already exists", 409)
    port = req.port or _free_port()
    for other in _instances.values():
        if other.port == port:
            message = f"Port {port} already belongs to the serverless instance '{other.name}'"
            raise DatabricksError("INVALID_PARAMETER_VALUE", message, 400)

    instance = Instance(
        name=name,
        environment_version=version,
        dependencies=req.dependencies,
        state_message="Getting the image. The first time takes some minutes",
        port=port,
        url=f"sc://localhost:{port}",
        container_name=f"minilake-{name}",
        created_at=int(time.time() * 1000),
    )
    _instances[name] = instance
    _starting[name] = asyncio.create_task(_start(instance))
    return instance


@router.get("/instances", response_model=ListInstancesResponse)
async def list_instances() -> ListInstancesResponse:
    await asyncio.gather(*(_refresh(instance) for instance in list(_instances.values())))
    return ListInstancesResponse(instances=sorted(_instances.values(), key=lambda i: i.created_at))


@router.get("/instances/{name}", response_model=Instance)
async def get_instance(name: str) -> Instance:
    if name not in _instances:
        raise _not_found(name)
    await _refresh(_instances[name])
    return _instances[name]


@router.delete("/instances/{name}")
async def delete_instance(name: str) -> dict:
    instance = _instances.pop(name, None)
    if instance is None:
        raise _not_found(name)
    _starting.pop(name, None)
    await asyncio.to_thread(_remove_container, instance.container_name)
    return {}


async def _start(instance: Instance) -> None:
    try:
        error = await asyncio.to_thread(_start_sync, instance)
    except Exception as e:
        error = str(e)
    if _instances.get(instance.name) is not instance:
        # Deleted while it started, so its container can be newer than the delete.
        if instance.name not in _instances:
            await asyncio.to_thread(_remove_container, instance.container_name)
        return
    _starting.pop(instance.name, None)
    if error:
        instance.state, instance.state_message = "FAILED", docker_executor.redact_url_credentials(error)
        logger.warning(f"Serverless instance '{instance.name}' did not start: {instance.state_message}")
    else:
        instance.state, instance.state_message = "RUNNING", ""


def _start_sync(instance: Instance) -> Optional[str]:
    """Blocking: start the container and wait for its engine. Returns an error, or None."""
    environment = serverless.Environment(instance.environment_version, instance.dependencies)
    image = serverless.ensure_image(instance.environment_version)
    if _instances.get(instance.name) is not instance:
        return None
    instance.state_message = "Starting the engine"
    _remove_container(instance.container_name)
    client = docker.from_env()
    try:
        container = client.containers.run(
            image,
            name=instance.container_name,
            labels={_LABEL: _owner()},
            # Only on this machine: the engine has no password and runs any code.
            ports={f"{ENGINE_PORT}/tcp": ("127.0.0.1", instance.port)},
            detach=True,
            **serverless.container_options(environment),
        )
    except DockerException as e:
        _remove_container(instance.container_name)
        return f"Docker could not start the engine: {getattr(e, 'explanation', None) or e}"
    deadline = time.monotonic() + _START_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        container.reload()
        logs = container.logs()
        if container.status != "running":
            return f"The engine stopped. Its last output: {logs.decode(errors='replace')[-2000:].strip()}"
        if _READY in logs:
            return None
        time.sleep(0.3)
    return "The engine did not start in time"


async def _refresh(instance: Instance) -> None:
    """Notice an engine that ended by itself, or that somebody stopped with Docker."""
    if instance.state != "RUNNING":
        return

    def status() -> str:
        try:
            return docker.from_env().containers.get(instance.container_name).status
        except NotFound:
            return "removed"
        except DockerException as e:
            return f"unknown ({e})"

    current = await asyncio.to_thread(status)
    if current != "running" and instance.state == "RUNNING":
        instance.state, instance.state_message = "FAILED", f"The engine is not running. Docker says: {current}"


def _remove_container(name: str) -> None:
    """Blocking: remove an engine of this server. Another server can have one with the same name."""
    try:
        container = docker.from_env().containers.get(name)
        if container.labels.get(_LABEL) == _owner():
            container.remove(force=True)
    except NotFound:
        pass
    except DockerException as e:
        logger.warning(f"Could not remove the container {name}: {e}")


def remove_leftovers() -> None:
    """Blocking: remove the engines of an earlier run of this server that did not stop cleanly."""
    try:
        for container in docker.from_env().containers.list(all=True, filters={"label": f"{_LABEL}={_owner()}"}):
            if container.name not in {i.container_name for i in _instances.values()}:
                container.remove(force=True)
    except DockerException as e:
        logger.debug(f"Could not look for old serverless engines: {e}")


async def reset() -> None:
    """Remove all instances. Also runs when the server stops: an engine needs its catalogs."""
    names = [instance.container_name for instance in _instances.values()]
    _instances.clear()
    _starting.clear()
    await asyncio.gather(*(asyncio.to_thread(_remove_container, name) for name in names))


def get_state() -> Dict[str, Any]:
    """Nothing to keep: the engines end with the server."""
    return {}


def restore_state(data: Dict[str, Any]) -> None:
    """See `get_state`."""
