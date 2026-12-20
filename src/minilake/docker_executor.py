"""Real job task execution via sibling Docker containers (Docker-out-of-Docker).

Mirrors how LocalStack executes Lambda functions: minilake mounts the host's
Docker socket (`/var/run/docker.sock`) and, for each job run, spawns a fresh
*sibling* container from a real Spark image to execute the task, instead of
running task code in-process. This gives real process isolation per run and
a real Spark/PySpark runtime for notebook_task / spark_python_task, which is
what makes minilake's job emulation realistic rather than a fake state machine.

Podman works in the same way, because it serves the API of Docker on its own socket.

Sibling containers do not share a filesystem with this container by default,
so the spawned container is given the *same* volume/bind-mount as this one at
the same destination path (see `_resolve_volume_mount`), which is how it can
see files written under `settings.data_dir` (e.g. imported workspace notebooks).
"""

import asyncio
import contextlib
import functools
import hashlib
import io
import logging
import os
import re
import shlex
import shutil
import signal
import subprocess
import tarfile
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional
from urllib.parse import urlparse

import docker
from docker.errors import APIError, DockerException, ImageNotFound

from minilake import notebook_source
from minilake.config import _package_version, ensure_writable_dir, settings
from minilake.serverless_image import minilake_serverless

logger = logging.getLogger(__name__)

DEFAULT_SPARK_IMAGE = "apache/spark:3.5.3-scala2.12-java17-python3-ubuntu"
DEFAULT_TIMEOUT_SECONDS = 600

# Must match the Spark version baked into DEFAULT_SPARK_IMAGE (delta-spark 3.2.1
# targets Spark 3.5.x). If MINILAKE_SPARK_IMAGE is overridden to a different
# Spark version, MINILAKE_DELTA_PACKAGE should be overridden to match.
#
# Deliberately held at the Scala 2.12 / Spark 3.5 line. Moving to Delta 4.x means
# Spark 4 + Scala 2.13, and with it the `catalogManaged` table feature, whose commit
# log lives partly in the catalog: DuckDB's delta_scan cannot read such a table at
# all ("Catalog-managed table requires max_catalog_version to be set"). That would
# break the write-with-Spark/read-with-SQL loop this project is built around.
DEFAULT_DELTA_PACKAGE = os.environ.get("MINILAKE_DELTA_PACKAGE") or "io.delta:delta-spark_2.12:3.2.1"

# Marks an Ivy home as already seeded from MINILAKE_IVY_SEED, so the copy happens once per
# data volume rather than on every job run.
_IVY_SEED_MARKER = ".minilake-seeded"

# Databricks has these formats in its runtime. Spark has them as packages, which the image brings.
# Spark already has the libraries that they ask for, except the Kafka client and its pool.
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
AVRO_PACKAGE = "org.apache.spark:spark-avro_2.12:3.5.3"
NOT_NEEDED_PACKAGES = (
    "org.apache.hadoop:hadoop-client-runtime",
    "org.apache.hadoop:hadoop-client-api",
    "org.lz4:lz4-java",
    "org.xerial.snappy:snappy-java",
    "org.slf4j:slf4j-api",
    "com.google.code.findbugs:jsr305",
    "commons-logging:commons-logging",
)
_FORMAT_WORDS = {
    KAFKA_PACKAGE: re.compile(r"""["']kafka["']""", re.IGNORECASE),
    AVRO_PACKAGE: re.compile(r"""["']avro["']|\b(?:from|to)_avro\b""", re.IGNORECASE),
}

# Where PyPI libraries requested by a task are installed, on the shared data volume. One
# directory per distinct set of libraries, so an unchanged set is installed once.
_PIP_LIBS_DIRNAME = ".pip-libs"

# Where the launcher and the output of a notebook run are while it runs, on the shared data volume.
_NOTEBOOK_RUNS_DIRNAME = ".notebook-runs"

# Delta is built in on Databricks. Here a task adds it as a Maven library, and the session that
# minilake makes for a notebook must then load it: these settings are fixed once it exists.
DELTA_SPARK_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}

# Placeholder handed to jobs as DATABRICKS_TOKEN: minilake has no auth, but the Databricks
# SDK refuses to build a client without some credential.
DEFAULT_JOB_TOKEN = "dapi-minilake"


class InvalidLibraryError(ValueError):
    """A task library that cannot be installed safely (e.g. a pip option as a package)."""


def redact_url_credentials(text: str) -> str:
    """Replace `user:password@` in each http(s) URL in `text`, for logs and error messages."""
    return re.sub(r"(https?://)[^/\s]+@", r"\1****@", text)


def validate_pypi_requirements(packages: List[str], index_urls: List[str]) -> None:
    """Reject library specs that pip would read as options or that are not plain URLs.

    The specs come straight from a request body, so a "package" such as `--index-url=...`
    or `-r /etc/passwd` must never reach pip's argument parser.
    """
    for package in packages:
        spec = package.strip()
        if not spec or spec.startswith("-") or any(c in spec for c in "\n\r\0"):
            raise InvalidLibraryError(f"Invalid pypi library '{redact_url_credentials(package)}'")
    for url in index_urls:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc or url.startswith("-"):
            # The URL is not in the message: a malformed one can hold a password anywhere.
            raise InvalidLibraryError("Invalid pypi repo: expected an http(s) URL")


def _pip_libs_target(packages: List[str], index_urls: List[str]) -> Path:
    """Cache directory for this exact set of libraries (order-insensitive)."""
    key = "\n".join([*sorted(p.strip() for p in packages), "--", *sorted(index_urls)])
    return settings.data_dir / _PIP_LIBS_DIRNAME / hashlib.sha256(key.encode()).hexdigest()[:16]


def _pip_install_args(packages: List[str], index_urls: List[str], target: Path) -> List[str]:
    """Arguments after the Python interpreter for `pip install --target <target>`."""
    args = ["-m", "pip", "install", "--quiet", "--disable-pip-version-check", "--no-input", "--upgrade"]
    for position, url in enumerate(index_urls):
        args += ["--index-url" if position == 0 else "--extra-index-url", url]
    # `--` ends option parsing, so no package spec can be read as a pip option.
    return [*args, "--target", str(target), "--", *(p.strip() for p in packages)]


def _container_command(spark_command: List[str], packages: List[str], index_urls: List[str], target: Path) -> List[str]:
    """Wrap the spark-submit command so the libraries are installed before it runs.

    Installs into a temporary directory and renames it into place only on success, so two
    tasks starting at once with the same libraries cannot leave a half-written directory
    behind. A failed install fails the task, with pip's output in the task logs.
    """
    tmp = Path(f"{target}.tmp-{uuid.uuid4().hex}")
    pip_cmd = shlex.join(["python3", *_pip_install_args(packages, index_urls, tmp)])
    script = (
        "set -e; "
        f"trap 'rm -rf {shlex.quote(str(tmp))}' EXIT; "
        f"if [ ! -d {shlex.quote(str(target))} ]; then "
        f"{pip_cmd}; "
        # Losing the rename race means another task already installed the same set.
        f"mv {shlex.quote(str(tmp))} {shlex.quote(str(target))} 2>/dev/null || true; "
        "fi; "
        f'export PYTHONPATH={shlex.quote(str(target))}"${{PYTHONPATH:+:$PYTHONPATH}}"; '
        f"{shlex.join(spark_command)}"
    )
    return ["sh", "-c", script]


def _executor_mode() -> str:
    """`docker` (default, real Spark via sibling container) or `subprocess`
    (fallback for environments without Docker socket access, no Spark)."""
    return os.environ.get("MINILAKE_JOB_EXECUTOR", "docker").strip().lower()


@dataclass
class ExecutionResult:
    """Result of running a task in a container."""

    exit_code: int
    logs: str
    timed_out: bool = False
    error: Optional[str] = None
    stopped: bool = False  # ended by StopHandle.stop(), not by itself
    notebook_output: Optional[Dict[str, Any]] = None  # see notebook_source.read_output


class StopHandle:
    """Stops the processes and containers that run with this handle. Any thread can use it."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._stop_functions: List[Callable[[], None]] = []
        self.stopped = False

    @contextlib.contextmanager
    def watch(self, stop_function: Callable[[], None]) -> Iterator[None]:
        """Let `stop` call this function until the block ends."""
        with self._lock:
            self._stop_functions.append(stop_function)
            stopped = self.stopped
        if stopped:
            stop_function()
        try:
            yield
        finally:
            with self._lock:
                self._stop_functions.remove(stop_function)

    def stop(self) -> None:
        """Stop the running work, and any work that starts later. Does not wait for the end."""
        with self._lock:
            self.stopped = True
            stop_functions = list(self._stop_functions)
        for stop_function in stop_functions:
            # Not asyncio.to_thread: waiting tasks can use all threads of that pool.
            threading.Thread(target=stop_function, daemon=True).start()


# One entry for each task that runs now.
_running: List[StopHandle] = []


async def _run_in_thread(handle: StopHandle, function: Callable[..., ExecutionResult], *args) -> ExecutionResult:
    """Run a blocking executor function in a thread, where `stop_all` can find it."""
    _running.append(handle)
    try:
        return await asyncio.to_thread(function, *args, handle)
    finally:
        _running.remove(handle)


async def stop_all(timeout_seconds: float = 8) -> None:
    """Stop every process and container that this server started, and wait for their removal.

    The limit is below the 10 seconds that Docker gives a container before it kills it.
    """
    for handle in list(_running):
        handle.stop()
    deadline = time.monotonic() + timeout_seconds
    while _running and time.monotonic() < deadline:
        await asyncio.sleep(0.05)
    if _running:
        logger.warning(f"{len(_running)} job task(s) did not stop in time")


def _get_client() -> "docker.DockerClient":
    return docker.from_env()


def server_id() -> str:
    """Names this server on a machine that can run several, to find the containers that it left behind."""
    volume = sorted(_resolve_volume_mount())[0]
    return hashlib.sha256(volume.encode()).hexdigest()[:12]


def _resolve_volume_mount() -> dict:
    """Determine what to mount into the spawned container so it sees the same
    files this (server) container has under `settings.data_dir`.

    Resolution order:
    1. `MINILAKE_DOCKER_VOLUME` env var: explicit named volume (set by docker-compose).
    2. Introspect our own container's mounts, matching Destination == data_dir.
    3. Fallback: bind-mount the host path directly (non-containerized local dev,
       e.g. `uv run minilake` without Docker at all).
    """
    data_dir = str(settings.data_dir)

    explicit_volume = os.environ.get("MINILAKE_DOCKER_VOLUME")
    if explicit_volume:
        return {explicit_volume: {"bind": data_dir, "mode": "rw"}}

    container_id = os.environ.get("HOSTNAME")
    if container_id:
        try:
            client = _get_client()
            self_container = client.containers.get(container_id)
            for mount in self_container.attrs.get("Mounts", []):
                if mount.get("Destination") == data_dir:
                    source = mount.get("Name") or mount["Source"]
                    return {source: {"bind": data_dir, "mode": "rw"}}
        except DockerException as e:
            logger.warning(f"Could not introspect own container mounts: {e}")

    # A job gets paths with and without resolved links, so both must exist in its container.
    paths = {data_dir, str(Path(data_dir).resolve())}
    return {path: {"bind": path, "mode": "rw"} for path in paths}


# The default network of rootless Podman: slirp4netns before version 5, pasta since then.
_NETWORKS_WITHOUT_ADDRESS = ("slirp4netns", "pasta")


def _resolve_network() -> Optional[str]:
    """The Docker network to attach the spawned container to, if any.

    A job task can need to reach minilake itself: Spark's Unity Catalog connector
    resolves `catalog.schema.table` by calling minilake's API, so a script using
    `spark.table()` fails with `java.net.ConnectException` from the default bridge, where
    the server's hostname does not resolve.

    Resolution mirrors `_resolve_volume_mount`: an explicit env var first, then
    introspection of our own container. Outside Docker there is no network to join and
    the spawned container keeps Docker's default.

    Rootless Podman gives a container no address if it is on no network that the user made.
    Then no other container can reach it, so the spawned one shares its network:
    `container:<id>`. There, minilake is at 127.0.0.1.
    """
    explicit = os.environ.get("MINILAKE_DOCKER_NETWORK")
    if explicit:
        return explicit

    container_id = os.environ.get("HOSTNAME")
    if not container_id:
        return None
    try:
        client = _get_client()
        own = client.containers.get(container_id)
        networks = own.attrs["NetworkSettings"]["Networks"] or {}
        if own.attrs.get("HostConfig", {}).get("NetworkMode", "").split(":")[0] in _NETWORKS_WITHOUT_ADDRESS:
            return f"container:{own.id}"
        # A container on several networks gives no basis to choose; skip rather than
        # guess wrong and produce a confusing partial-connectivity failure.
        if len(networks) == 1:
            return next(iter(networks))
        logger.debug(f"Not attaching job container: own container is on {len(networks)} networks")
    except (DockerException, KeyError) as e:
        logger.warning(f"Could not introspect own container network: {e}")
    return None


def security_options() -> List[str]:
    """The SELinux option for a container that MiniLake starts: the one of MiniLake's own container.

    With SELinux, each container gets a label of its own and cannot use the files of another one.
    A container without labels (`label=disable`) writes files that only such a container can use.
    MiniLake outside a container gives a folder of the user, which has the same limit.
    """
    container_id = os.environ.get("HOSTNAME")
    if container_id:
        try:
            options = _get_client().containers.get(container_id).attrs["HostConfig"].get("SecurityOpt") or []
            return [option for option in options if option.startswith("label")]
        except (DockerException, KeyError) as e:
            logger.debug(f"Could not introspect own security options: {e}")
    return ["label=disable"]


def _run_container_sync(
    image: str,
    command: List[str],
    volumes: dict,
    timeout_seconds: Optional[int],
    env: Optional[Dict[str, str]] = None,
    extra_hosts: Optional[Dict[str, str]] = None,
    handle: Optional[StopHandle] = None,
    links: Optional[Dict[str, Path]] = None,
) -> ExecutionResult:
    """Blocking: spawn a container, wait for it, collect logs, remove it.

    `links` are paths that the container gets, such as `/Workspace`, and where they lead.
    """
    handle = handle or StopHandle()
    client = _get_client()
    container = None
    name = f"minilake-job-{uuid.uuid4().hex}"

    def stop() -> None:
        with contextlib.suppress(DockerException):
            container.stop(timeout=5)

    try:
        create = functools.partial(
            client.containers.create,
            image,
            name=name,
            command=command,
            volumes=volumes,
            environment=env or None,
            # Joins minilake's own network so a task can call back into the API: Spark's
            # Unity Catalog connector needs that to resolve three-part table names.
            network=_resolve_network(),
            security_opt=security_options(),
            extra_hosts=extra_hosts,
            # No working_dir override: the shared data volume is root-owned and the
            # Spark image runs as a non-root UID whose entrypoint needs a writable
            # cwd (e.g. to write java_opts.txt). Let the image use its own default
            # writable work dir; the script path passed in is always absolute.
        )
        try:
            container = create()
        except ImageNotFound:
            client.images.pull(image, tag=None if ":" in image.rsplit("/", 1)[-1] or "@" in image else "latest")
            container = create()
        if links:
            _add_links(container, links)
        container.start()
        timed_out = False
        try:
            with handle.watch(stop):
                result = container.wait(timeout=timeout_seconds)
            exit_code = result.get("StatusCode", -1)
        except Exception:
            # docker-py raises on client-side timeout; the container is still running.
            stop()
            exit_code = -1
            timed_out = True

        logs = container.logs(stdout=True, stderr=True).decode("utf-8", errors="replace")
        return ExecutionResult(
            exit_code=exit_code, logs=logs, timed_out=timed_out, stopped=handle.stopped and exit_code != 0
        )
    except DockerException as e:
        # Docker can quote the command, which holds the package index URLs.
        error = redact_url_credentials(str(e))
        logger.error(f"Docker execution failed: {error}")
        return ExecutionResult(exit_code=-1, logs="", error=error)
    finally:
        if container is None:
            # `run` creates the container before it starts it. After a failed start, only the
            # name is left to find it. This cleanup must not hide the first error.
            with contextlib.suppress(Exception):
                container = client.containers.get(name)
        if container is not None:
            try:
                container.remove(force=True)
            except DockerException:
                pass


def _add_links(container: Any, links: Dict[str, Path]) -> None:
    """Make links in the root folder of a container. Its own user cannot write there, but Docker can."""
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        for name, target in links.items():
            link = tarfile.TarInfo(name.lstrip("/"))
            link.type, link.linkname, link.mode = tarfile.SYMTYPE, str(target), 0o777
            tar.addfile(link)
    try:
        container.put_archive("/", archive.getvalue())
    except DockerException as e:
        logger.warning(f"Could not add {', '.join(links)} to the job container: {e}")


def _own_container_address(network: Optional[str]) -> Optional[str]:
    """This container's IP on the network a job container will join, if discoverable.

    A job on the default bridge cannot resolve container names, so the address is used
    rather than a hostname; it is valid on any network and needs no DNS.
    """
    if (network or "").startswith("container:"):
        return "127.0.0.1"
    container_id = os.environ.get("HOSTNAME")
    if not container_id:
        return None
    try:
        networks = _get_client().containers.get(container_id).attrs["NetworkSettings"]["Networks"]
    except (DockerException, KeyError) as e:
        logger.debug(f"Could not introspect own container address: {e}")
        return None
    entry = networks.get(network or "bridge") or {}
    return entry.get("IPAddress") or None


def _job_api_env(in_container: bool) -> Dict[str, str]:
    """DATABRICKS_HOST / DATABRICKS_TOKEN for a job, so `WorkspaceClient()` needs no arguments.

    `MINILAKE_JOB_API_URL` overrides the address. Otherwise it is derived: loopback for a
    plain subprocess, or this container's own address on the job container's network. The
    result is empty if minilake does not run in a container, see `container_api`.
    """
    host = os.environ.get("MINILAKE_JOB_API_URL", "").strip().rstrip("/")
    if not host:
        if not in_container:
            host = f"http://127.0.0.1:{settings.port}"
        else:
            address = _own_container_address(_resolve_network())
            if address:
                host = f"http://{address}:{settings.port}"
    if not host:
        return {}
    return {
        "DATABRICKS_HOST": host,
        "DATABRICKS_TOKEN": os.environ.get("MINILAKE_JOB_TOKEN") or DEFAULT_JOB_TOKEN,
    }


def container_api() -> "tuple[Dict[str, str], Optional[Dict[str, str]]]":
    """Blocking: (variables with the address of MiniLake, extra hosts) for a container."""
    from minilake import kafka_broker  # it uses this module

    kafka, kafka_hosts = kafka_broker.container_settings()
    api = _job_api_env(in_container=True)
    if api:
        api |= kafka
        if (_resolve_network() or "").startswith("container:"):
            # Podman does not let the container find its own name there, and Spark stops without it.
            api["SPARK_LOCAL_IP"] = "127.0.0.1"
        return api, kafka_hosts or None
    # MiniLake runs without a container. Docker gives its machine this name.
    api = {
        "DATABRICKS_HOST": f"http://host.docker.internal:{settings.port}",
        "DATABRICKS_TOKEN": os.environ.get("MINILAKE_JOB_TOKEN") or DEFAULT_JOB_TOKEN,
        **kafka,
    }
    return api, {"host.docker.internal": "host-gateway", **kafka_hosts}


def _run_process(
    command: List[str],
    timeout_seconds: Optional[int],
    env: Optional[Dict[str, str]] = None,
    handle: Optional[StopHandle] = None,
) -> "tuple[int, bytes]":
    """Blocking: run a command and return (exit code, output). Raises TimeoutExpired.

    The command gets its own process group, so that a stop also ends what it started.
    """
    proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, start_new_session=True)

    def stop() -> None:
        with contextlib.suppress(OSError):
            if hasattr(os, "killpg"):
                os.killpg(proc.pid, signal.SIGKILL)
            else:
                proc.kill()

    with (handle or StopHandle()).watch(stop):
        try:
            stdout, stderr = proc.communicate(timeout=timeout_seconds)
        except subprocess.TimeoutExpired as e:
            stop()
            e.stdout, e.stderr = proc.communicate()
            raise
    return proc.returncode, stdout + stderr


def _install_pypi_libs_local(
    packages: List[str], index_urls: List[str], handle: Optional[StopHandle] = None
) -> "tuple[Optional[Path], str]":
    """Subprocess-mode counterpart of the in-container install: (target, pip output).

    `target` is None when the install failed; the output then holds pip's error.
    """
    target = _pip_libs_target(packages, index_urls)
    if target.is_dir():
        return target, ""
    ensure_writable_dir(target.parent)
    tmp = Path(f"{target}.tmp-{uuid.uuid4().hex}")
    try:
        exit_code, raw_output = _run_process(
            # Same interpreter that will run the script (`python3`), so the libraries match it.
            ["python3", *_pip_install_args(packages, index_urls, tmp)],
            timeout_seconds=DEFAULT_TIMEOUT_SECONDS,
            handle=handle,
        )
        output = redact_url_credentials(raw_output.decode("utf-8", errors="replace"))
        if exit_code != 0:
            return None, output
        try:
            tmp.rename(target)
        except OSError:
            pass  # another task installed the same set first
        return target, output
    except (subprocess.TimeoutExpired, OSError) as e:
        # A timeout quotes the whole command, with the index URLs.
        return None, redact_url_credentials(f"pip install failed: {e}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def _run_subprocess_sync(
    script_path: str,
    args: List[str],
    timeout_seconds: Optional[int],
    env: Optional[Dict[str, str]] = None,
    pypi_packages: Optional[List[str]] = None,
    pypi_index_urls: Optional[List[str]] = None,
    handle: Optional[StopHandle] = None,
) -> ExecutionResult:
    """Blocking: run the script as a plain local subprocess (no Docker, no Spark).

    Fallback for environments where mounting /var/run/docker.sock isn't possible.
    Still real process execution (real exit code, real stdout/stderr) just
    without container isolation or a Spark runtime.
    """
    handle = handle or StopHandle()
    merged_env = {**os.environ, **(env or {})}
    if pypi_packages:
        target, output = _install_pypi_libs_local(pypi_packages, pypi_index_urls or [], handle)
        if target is None:
            return ExecutionResult(exit_code=1, logs=output, stopped=handle.stopped)
        existing = merged_env.get("PYTHONPATH")
        merged_env["PYTHONPATH"] = f"{target}{os.pathsep}{existing}" if existing else str(target)
    try:
        exit_code, output = _run_process(["python3", script_path, *args], timeout_seconds, merged_env, handle)
        logs = output.decode("utf-8", errors="replace")
        return ExecutionResult(exit_code=exit_code, logs=logs, stopped=handle.stopped and exit_code != 0)
    except subprocess.TimeoutExpired as e:
        logs = ((e.stdout or b"") + (e.stderr or b"")).decode("utf-8", errors="replace")
        return ExecutionResult(exit_code=-1, logs=logs, timed_out=True)
    except OSError as e:
        return ExecutionResult(exit_code=-1, logs="", error=str(e))


async def run_python_task(
    script_path: str,
    args: Optional[List[str]] = None,
    image: Optional[str] = None,
    timeout_seconds: Optional[int] = DEFAULT_TIMEOUT_SECONDS,
    env: Optional[Dict[str, str]] = None,
    packages: Optional[List[str]] = None,
    pypi_packages: Optional[List[str]] = None,
    pypi_index_urls: Optional[List[str]] = None,
    handle: Optional[StopHandle] = None,
    format_source: Optional[str] = None,
) -> ExecutionResult:
    """Run a Python script as a job task: a real Spark container by default,
    or a plain local subprocess if MINILAKE_JOB_EXECUTOR=subprocess.

    `script_path` must be a path under `settings.data_dir`.

    `packages` are Maven coordinates passed to `spark-submit --packages`
    (e.g. delta-core, for scripts that need Delta write support the base
    image doesn't ship with). The Ivy cache lives under `settings.data_dir`
    (the shared volume) so packages are only resolved from Maven once, not
    on every single run.

    `pypi_packages` are pip requirement specs (from a task's `libraries[].pypi`), installed
    with `pip install --target` into a directory on the shared volume that is reused by
    later runs with the same set, and put on `PYTHONPATH`. `pypi_index_urls` are the
    optional `repo` indexes. The job also receives `DATABRICKS_HOST` / `DATABRICKS_TOKEN`
    (unless `env` sets them), so `WorkspaceClient()` reaches this minilake.

    `timeout_seconds=None` means no limit. `handle` lets the caller stop the task.
    `format_source` is the file that shows which formats the code uses. Default: the script.
    """
    mode = _executor_mode()
    handle = handle or StopHandle()
    pypi_packages = pypi_packages or []
    pypi_index_urls = pypi_index_urls or []
    validate_pypi_requirements(pypi_packages, pypi_index_urls)

    if mode == "subprocess":
        # Not the arguments: job parameters can hold secrets.
        logger.info(f"Running job task via subprocess (no Spark): {script_path}")
        job_env = {**_job_api_env(in_container=False), **(env or {})}
        return await _run_in_thread(
            handle,
            _run_subprocess_sync,
            script_path,
            args or [],
            timeout_seconds,
            job_env,
            pypi_packages,
            pypi_index_urls,
        )

    spark_image = image or os.environ.get("MINILAKE_SPARK_IMAGE") or DEFAULT_SPARK_IMAGE
    volumes = _resolve_volume_mount()
    # The script may write to a path that does not exist yet (the documented
    # PySpark flow saves a Delta table *before* create_table registers it) and
    # the Spark container runs as uid 185, which cannot mkdir under a root-owned
    # 0755 data_dir. Open up the root so sibling containers can create subtrees.
    ensure_writable_dir(settings.data_dir)
    # spark-submit (not bare python3) so scripts get a real local Spark driver
    # environment, matching how Databricks actually runs notebook/python tasks.
    submit_flags: List[str] = []
    if spark_image == DEFAULT_SPARK_IMAGE:
        packages = [*(packages or []), *_format_packages(format_source or script_path, packages or [])]
    if packages:
        ivy_cache = _prepare_ivy_cache()
        submit_flags = ["--packages", ",".join(packages), "--conf", f"spark.jars.ivy={ivy_cache}"]
        if KAFKA_PACKAGE in packages or AVRO_PACKAGE in packages:
            submit_flags += ["--exclude-packages", ",".join(NOT_NEEDED_PACKAGES)]
    command = ["/opt/spark/bin/spark-submit", *submit_flags, script_path, *(args or [])]
    if pypi_packages:
        libs_target = _pip_libs_target(pypi_packages, pypi_index_urls)
        ensure_writable_dir(libs_target.parent)
        command = _container_command(command, pypi_packages, pypi_index_urls, libs_target)
    api, extra_hosts = await asyncio.to_thread(container_api)
    job_env = {**api, **(env or {})}

    # Not the command: it holds the package index URLs, which can have credentials, and the job
    # parameters. services/jobs.py logs the run and the task.
    logger.info(f"Running job task in container: image={spark_image}")
    links = {"/Volumes": settings.data_dir / "volumes", "/Workspace": settings.data_dir / "workspace" / "Workspace"}
    return await _run_in_thread(
        handle,
        functools.partial(_run_container_sync, links=links),
        spark_image,
        command,
        volumes,
        timeout_seconds,
        job_env,
        extra_hosts,
    )


def _format_packages(source: str, packages: List[str]) -> List[str]:
    """The packages for the formats that the code names, unless the task already has them."""
    try:
        text = Path(source).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return []
    chosen = {package.rsplit(":", 1)[0].rsplit("_", 1)[0] for package in packages}
    return [
        package
        for package, words in _FORMAT_WORDS.items()
        if words.search(text) and package.rsplit(":", 1)[0].rsplit("_", 1)[0] not in chosen
    ]


async def run_notebook_task(
    notebook_path: str,
    args: Optional[List[str]] = None,
    timeout_seconds: Optional[int] = DEFAULT_TIMEOUT_SECONDS,
    env: Optional[Dict[str, str]] = None,
    packages: Optional[List[str]] = None,
    pypi_packages: Optional[List[str]] = None,
    pypi_index_urls: Optional[List[str]] = None,
    handle: Optional[StopHandle] = None,
    task_values: Optional[Dict[str, Dict[str, Any]]] = None,
    names: Optional[List[str]] = None,
) -> ExecutionResult:
    """Run a Databricks notebook as a job task, with `spark` and `dbutils` ready to use.

    spark-submit gets a launcher that ends in `.py`, so the notebook itself needs no file
    extension. Raises `UnsupportedNotebookError` for a notebook that cannot run here.
    `task_values` are those of the earlier tasks. `names` is for a Python file that uses names of
    Databricks, see `notebook_source.databricks_names`. The other arguments are those of
    `run_python_task`.
    """
    has_spark = _executor_mode() != "subprocess"
    has_delta = any(package.startswith("io.delta:") for package in packages or [])
    conf = {
        **minilake_serverless.dbfs_conf(str(settings.data_dir)),  # `dbfs:/...` paths also work in classic Spark
        **(DELTA_SPARK_CONF if has_delta else {}),
    }
    with notebook_run(notebook_path, "classic" if has_spark else None, conf, task_values, names) as run:
        # `%pip install` puts its libraries here: in the container, or in the folder of the run.
        libraries = "/tmp/notebook-libraries" if has_spark else str(run.folder / "libraries")
        result = await run_python_task(
            script_path=str(run.launcher),
            args=args,
            timeout_seconds=timeout_seconds,
            env={"MINILAKE_DATA_DIR": str(settings.data_dir), "PYTHONUSERBASE": libraries, **(env or {})},
            packages=packages,
            pypi_packages=pypi_packages,
            pypi_index_urls=pypi_index_urls,
            handle=handle,
            format_source=notebook_path,
        )
        result.notebook_output = notebook_source.read_output(run.folder)
        return result


@dataclass
class NotebookRun:
    folder: Path
    launcher: Path


@contextlib.contextmanager
def notebook_run(
    notebook_path: str,
    spark: Optional[str],
    spark_conf: Optional[Dict[str, str]] = None,
    task_values: Optional[Dict[str, Dict[str, Any]]] = None,
    names: Optional[List[str]] = None,
) -> Iterator[NotebookRun]:
    """Keep the launcher and the output of a notebook on the shared data volume while it runs."""
    folder = settings.data_dir / _NOTEBOOK_RUNS_DIRNAME / uuid.uuid4().hex
    ensure_writable_dir(folder)
    try:
        launcher = notebook_source.write_launcher(
            folder, notebook_path, settings.data_dir, spark, spark_conf, task_values, names
        )
        make_files_writable()
        # The notebook runs in its own folder, and can write there.
        ensure_writable_dir(Path(notebook_path).parent)
        yield NotebookRun(folder, launcher)
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def make_files_writable() -> None:
    """Let the user of a job container change the files of volumes and of the DBFS root."""
    for name in ("volumes", "dbfs"):
        ensure_writable_dir(settings.data_dir / name)
        make_tree_writable(settings.data_dir / name)


def _prepare_ivy_cache() -> str:
    """Create the Ivy home on the shared volume, seed it from the image, and return it.

    Ivy writes its resolved-*.xml descriptors into `<ivy.home>/cache` but never
    mkdirs it, so pointing spark.jars.ivy at a fresh directory makes the very
    first --packages resolution die with FileNotFoundException.
    """
    ivy_home = settings.data_dir / ".ivy2-cache"
    for path in (ivy_home / "cache", ivy_home / "jars"):
        ensure_writable_dir(path)
    _seed_ivy_cache(ivy_home)
    return str(ivy_home)


def _seed_ivy_cache(ivy_home: Path) -> None:
    """Copy the image's pre-resolved Delta/Unity-Catalog jars into the shared Ivy home.

    The Docker image resolves those coordinates at build time into MINILAKE_IVY_SEED, so a
    job never has to reach Maven Central. That directory lives inside *this* container
    though, and the Spark container is a sibling: the only filesystem the two share is the
    data volume, so the cache has to be copied there rather than mounted.

    Copied once per volume and version, guarded by a marker file. Failure is a warning, not an error,
    without the seed, resolution merely falls back to the network, which is what happened
    before the cache was baked in at all.
    """
    seed = os.environ.get("MINILAKE_IVY_SEED")
    if not seed:
        return
    seed_path = Path(seed)
    marker = ivy_home / _IVY_SEED_MARKER
    version = _package_version()
    if not seed_path.is_dir() or (marker.exists() and marker.read_text() == version):
        return
    try:
        # dirs_exist_ok: anything the user already resolved into this volume wins over the
        # baked copy rather than being clobbered.
        shutil.copytree(seed_path, ivy_home, dirs_exist_ok=True)
        # The Spark image runs as uid 185 and Ivy writes into this tree. ensure_writable_dir
        # only walks from a leaf up to data_dir, so the copied subtree needs its own pass.
        make_tree_writable(ivy_home)
        marker.write_text(version)
        logger.info(f"Seeded Ivy cache at {ivy_home} from {seed_path}")
    except OSError as e:
        logger.warning(f"Could not seed the Ivy cache from {seed_path} (non-critical): {e}")


def make_tree_writable(root: Path) -> None:
    """Let containers with another user change everything below `root`."""
    for folder, dirs, files in os.walk(root):
        for name in dirs:
            chmod_quietly(Path(folder) / name, 0o777)
        for name in files:
            chmod_quietly(Path(folder) / name, 0o666)


def chmod_quietly(path: Path, mode: int) -> None:
    try:
        path.chmod(mode)
    except OSError:
        pass


def prewarm_spark_image(image: Optional[str] = None) -> None:
    """Best-effort: pull the Spark image synchronously.

    Called once from app startup in a background task so the *first* real job
    run doesn't pay the image-pull cold-start cost. No-op in subprocess mode.

    This is the one thing an image cannot bake in (a Docker image cannot contain another
    Docker image) so on an offline machine it is the single remaining network call at
    startup. It already fails harmlessly, but `MINILAKE_SPARK_PREWARM=0` skips the attempt
    (and its several-second timeout) outright.
    """
    if _executor_mode() == "subprocess":
        return
    if os.environ.get("MINILAKE_SPARK_PREWARM", "").strip().lower() in ("0", "false", "no"):
        logger.info("Skipping Spark image pre-pull (MINILAKE_SPARK_PREWARM disabled)")
        return
    spark_image = image or os.environ.get("MINILAKE_SPARK_IMAGE") or DEFAULT_SPARK_IMAGE
    try:
        client = _get_client()
        logger.info(f"Pre-pulling job execution image: {spark_image}")
        client.images.pull(spark_image)
        logger.info(f"Pre-pulled job execution image: {spark_image}")
    except APIError as e:
        # The daemon answered but the pull failed (no network, registry error): real
        # execution falls back to pulling lazily on first job run.
        logger.warning(f"Failed to pre-pull job execution image {spark_image} (non-critical): {e}")
    except DockerException as e:
        # No daemon to talk to (missing socket, permissions). Common for a plain
        # `pip install`, where Docker is optional, so say what it means and how to opt out
        # rather than surfacing the raw connection error. Stays a WARNING: the default log
        # level hides INFO, and Spark job tasks really will fail without Docker.
        logger.warning(
            f"Docker is not reachable ({e}); skipping the Spark image pre-pull. "
            "Spark job tasks need Docker or Podman (or set MINILAKE_JOB_EXECUTOR=subprocess). "
            "Set MINILAKE_SPARK_PREWARM=0 to silence this."
        )
    except Exception as e:
        # Anything else is non-fatal too: real execution just falls back to pulling
        # lazily on first job run instead of being pre-warmed.
        logger.warning(f"Failed to pre-pull job execution image {spark_image} (non-critical): {e}")
