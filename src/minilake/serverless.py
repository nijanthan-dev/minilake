"""Databricks serverless environments: versions, images, and how a job task runs in one.

A container of a serverless image holds a Spark Connect engine and the Python libraries of one
environment version. A job task gets its own container, with its own engine, so it cannot see or
disturb another task. `services/serverless.py` keeps engines running for code outside of jobs.

See `serverless_image/` for what is in the image.
"""

import json
import logging
import re
import socket
import threading
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

import docker
from docker.errors import DockerException, ImageNotFound

from minilake import docker_executor, external_tables
from minilake.config import ensure_writable_dir, settings
from minilake.models.jobs import Task

logger = logging.getLogger(__name__)

VERSIONS = ("4", "5", "6")
LATEST_VERSION = VERSIONS[-1]
# Databricks has these too. MiniLake has no image for them, so their tasks run as tasks without
# an environment do: with classic Spark.
OLDER_VERSIONS = ("1", "2", "3")

_IMAGE_SOURCE = Path(__file__).parent / "serverless_image"
_image_locks = {version: threading.Lock() for version in VERSIONS}


class ServerlessError(ValueError):
    """A serverless task or instance that cannot run here. The message is for the user."""


@dataclass
class Environment:
    """What a task needs: a version, and libraries on top of those that the version has."""

    version: str = LATEST_VERSION
    dependencies: List[str] = field(default_factory=list)


# Environments of job tasks


def check_task(task: Task, environments: Optional[List[Dict[str, Any]]]) -> None:
    """Raise ServerlessError if Databricks would not save a job with this task."""
    key = task.environment_key
    if key is None:
        return
    spec = _spec(key, environments, task.task_key)
    _environment(spec)
    if task.libraries:
        raise ServerlessError(
            f"Task '{task.task_key}' has an environment_key, so it cannot have `libraries`. "
            "Put its libraries in the `dependencies` of the environment."
        )


def environment_for(
    task: Task, environments: Optional[List[Dict[str, Any]]], notebook: Optional[Path] = None
) -> Optional[Environment]:
    """The serverless environment of a task, or None if the task uses classic Spark.

    The environment of the job comes before the one in the notebook, as on Databricks.
    """
    if not is_available():
        return None
    environment = None
    if task.environment_key is not None:
        environment = _environment(_spec(task.environment_key, environments, task.task_key))
    elif notebook is not None and not _has_cluster(task):
        environment = _notebook_environment(notebook)
    if environment is not None and environment.version in OLDER_VERSIONS:
        logger.warning(
            f"Task '{task.task_key}' asks for serverless environment version {environment.version}. MiniLake has "
            f"versions {', '.join(VERSIONS)}, so the task runs with classic Spark, without its dependencies"
        )
        return None
    return environment


def engine_environment(task: Task, environments: Optional[List[Dict[str, Any]]]) -> Environment:
    """The environment of a task that always runs in a serverless container, also if it names a cluster."""
    if task.environment_key is None:
        packages = [library.pypi.package for library in task.libraries or [] if library.pypi]
        return Environment(LATEST_VERSION, packages)
    environment = _environment(_spec(task.environment_key, environments, task.task_key))
    if environment.version in OLDER_VERSIONS:
        return Environment(VERSIONS[0], environment.dependencies)
    return environment


def is_available() -> bool:
    """Serverless needs Docker. The subprocess executor has no Spark at all."""
    return docker_executor._executor_mode() != "subprocess"


def _spec(key: str, environments: Optional[List[Dict[str, Any]]], task_key: str) -> Dict[str, Any]:
    for environment in environments or []:
        if environment.get("environment_key") == key:
            return environment.get("spec") or {}
    raise ServerlessError(f"Task '{task_key}' uses the environment '{key}', but the job has no such environment.")


def _environment(spec: Dict[str, Any]) -> Environment:
    for name in ("project_environment", "base_environment", "java_dependencies"):
        if spec.get(name):
            raise ServerlessError(
                f"`{name}` is not supported in an environment. Use `environment_version` and `dependencies`."
            )
    # `client` is the old name of `environment_version`.
    version = str(spec.get("environment_version") or spec.get("client") or LATEST_VERSION)
    return Environment(_known_version(version), [str(line) for line in spec.get("dependencies") or []])


def _known_version(version: str) -> str:
    if version not in (*VERSIONS, *OLDER_VERSIONS):
        raise ServerlessError(
            f"There is no serverless environment version '{version}'. The versions are {', '.join(VERSIONS)}."
        )
    return version


def _has_cluster(task: Task) -> bool:
    extra = task.model_extra or {}
    return bool(task.new_cluster or extra.get("job_cluster_key") or extra.get("existing_cluster_id"))


# A block of inline script metadata, as PEP 723 defines it.
_METADATA_RE = re.compile(r"(?m)^# /// script\s*$\n(?P<content>(?:^#(?:| .*)$\n)+?)^# ///\s*$")


def _notebook_environment(notebook: Path) -> Optional[Environment]:
    """The environment that a notebook in source format carries at its top, or None.

    Databricks writes it when "Include in source file exports" is on.
    """
    source = notebook.read_text(encoding="utf-8-sig", errors="replace").replace("\r\n", "\n")
    block = _METADATA_RE.search(source)
    if block is None:
        return None
    content = "".join(line[2:] if line.startswith("# ") else line[1:] for line in block["content"].splitlines(True))
    try:
        metadata = tomllib.loads(content)
    except tomllib.TOMLDecodeError as e:
        raise ServerlessError(f"The `# /// script` block of the notebook is not valid TOML: {e}") from e
    spec = (metadata.get("tool") or {}).get("databricks", {}).get("environment")
    if not spec:
        return None
    return _environment({**spec, "dependencies": metadata.get("dependencies") or spec.get("dependencies")})


# Images


def image_name(version: str) -> str:
    return settings.serverless_image.replace("{version}", version)


def has_image(version: str) -> bool:
    """Blocking: True if the image is on this machine."""
    try:
        docker.from_env().images.get(image_name(version))
        return True
    except ImageNotFound:
        return False


def is_getting_image(version: str) -> bool:
    return _image_locks[version].locked()


def ensure_image(version: str) -> str:
    """The name of the image, after it is on this machine. The first time takes minutes."""
    name = image_name(version)
    with _image_locks[version]:
        client = docker.from_env()
        try:
            client.images.get(name)
            return name
        except ImageNotFound:
            pass
        try:
            logger.warning(f"Downloading the image of serverless environment {version}: {name}")
            client.images.pull(name)
            return name
        except DockerException as e:
            pull_error = e
        logger.warning(
            f"Could not download {name} ({pull_error}). Building it on this machine instead, which takes some minutes"
        )
        try:
            # No timeout: Docker sends nothing while a long step runs.
            builder = docker.from_env(timeout=None)
            builder.images.build(path=str(_IMAGE_SOURCE), tag=name, buildargs={"ENVIRONMENT": version}, rm=True)
        except (DockerException, OSError, TypeError) as e:
            raise ServerlessError(
                f"Could not get the image of serverless environment {version}. "
                f"Download of {name}: {pull_error}. Build on this machine: {e}"
            ) from e
        return name


# Containers


def container_options(environment: Environment) -> Dict[str, Any]:
    """The Docker options that every serverless container needs."""
    ensure_writable_dir(settings.data_dir)
    ensure_writable_dir(settings.data_dir / external_tables.MANAGED_TABLES_DIRNAME)
    docker_executor.make_files_writable()
    api, extra_hosts = docker_executor.container_api()
    options: Dict[str, Any] = {
        "volumes": docker_executor._resolve_volume_mount(),
        "network": docker_executor._resolve_network(),
    }
    if extra_hosts:
        options["extra_hosts"] = extra_hosts
    options["environment"] = {
        **api,
        "MINILAKE_URL": api["DATABRICKS_HOST"],
        "MINILAKE_DATA_DIR": str(settings.data_dir),
        "MINILAKE_SERVERLESS_STRICT": str(int(settings.serverless_strict)),
        "MINILAKE_DEPENDENCIES": json.dumps(environment.dependencies),
    }
    if (options["network"] or "").startswith("container:"):
        # The engines of parallel tasks share one network, so each one needs its own port.
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            options["environment"]["MINILAKE_ENGINE_PORT"] = str(free.getsockname()[1])
    return options


async def run_task(
    environment: Environment,
    command: List[str],
    timeout_seconds: Optional[int],
    env: Optional[Dict[str, str]],
    handle: Optional[docker_executor.StopHandle],
) -> docker_executor.ExecutionResult:
    """Run `script <file> ...` or `wheel <package> <entry point> ...` in its own container."""
    from minilake.services import lineage

    handle = handle or docker_executor.StopHandle()
    env = {**lineage.for_engine(), **(env or {})}
    return await docker_executor._run_in_thread(handle, _run_task_sync, environment, command, timeout_seconds, env)


def _run_task_sync(
    environment: Environment,
    command: List[str],
    timeout_seconds: Optional[int],
    env: Optional[Dict[str, str]],
    handle: docker_executor.StopHandle,
) -> docker_executor.ExecutionResult:
    try:
        image = ensure_image(environment.version)
        options = container_options(environment)
    except (ServerlessError, DockerException) as e:
        error = docker_executor.redact_url_credentials(str(e))
        return docker_executor.ExecutionResult(exit_code=-1, logs="", error=error)
    options["environment"].update(env or {})
    logger.info(f"Running job task in serverless environment {environment.version}")
    return docker_executor._run_container_sync(
        image,
        command,
        options.pop("volumes"),
        timeout_seconds,
        options.pop("environment"),
        options.get("extra_hosts"),
        handle,
    )
