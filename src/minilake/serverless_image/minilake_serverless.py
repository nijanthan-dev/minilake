"""What runs in a serverless container: the Spark engine, and the code of a job task.

    engine                              the engine only, until the container stops
    script <file> [arguments]           the engine, then a Python file
    wheel <package> <entry point> [arguments]   the engine, then a function of a wheel

It uses only the standard library, because a task can install other versions of the rest.

MiniLake sets these variables:
    MINILAKE_URL           the address of MiniLake, from this container
    MINILAKE_DATA_DIR      the folder that MiniLake and its containers share
    MINILAKE_DEPENDENCIES  JSON: the lines of a requirements file
    MINILAKE_ENGINE_PORT   the port of the engine, if 15002 can be in use
    MINILAKE_LINEAGE_ORIGIN  JSON: the job or the pipeline that the lineage of this engine names
"""

import hashlib
import json
import os
import shutil
import signal
import site
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

PORT = int(os.environ.get("MINILAKE_ENGINE_PORT") or 15002)
READY = "MiniLake serverless engine is ready"
ENGINE_LOG = Path("/tmp/engine.log")
START_TIMEOUT_SECONDS = 180
STOP_TIMEOUT_SECONDS = 10

SPARK_CONF = {
    "spark.master": "local[*]",
    "spark.plugins": "org.apache.spark.sql.connect.SparkConnectPlugin",
    "spark.connect.grpc.binding.port": str(PORT),
    "spark.connect.grpc.interceptor.classes": "io.minilake.MiniLakeInterceptor",
    "spark.connect.extensions.relation.classes": "org.apache.spark.sql.connect.delta.DeltaRelationPlugin",
    "spark.connect.extensions.command.classes": "org.apache.spark.sql.connect.delta.DeltaCommandPlugin",
    # An error is the message of Spark, without 80 lines of Java after it.
    "spark.sql.connect.serverStacktrace.enabled": "false",
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension,io.minilake.MiniLakeExtensions",
    "spark.extraListeners": "io.minilake.LineageListener",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    # As on Databricks: Delta is the default format, and the time zone is UTC.
    "spark.sql.sources.default": "delta",
    "spark.sql.session.timeZone": "Etc/UTC",
    "spark.sql.ansi.enabled": "true",
    "spark.sql.warehouse.dir": "/tmp/spark-warehouse",
    "spark.ui.enabled": "false",
    "spark.log.level": "WARN",
}


def dbfs_conf(data_dir):
    """Settings that let Spark use the `dbfs:/...` paths that `dbutils.fs.ls` returns."""
    mounts = "spark.hadoop.fs.viewfs.mounttable.default"
    return {
        "spark.hadoop.fs.dbfs.impl": "org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme",
        f"{mounts}.link./Volumes": f"file://{data_dir}/volumes",
        f"{mounts}.link./Workspace": f"file://{data_dir}/workspace/Workspace",
        f"{mounts}.linkFallback": f"file://{data_dir}/dbfs",
        # How Delta writes its log there. The default needs a class that `dbfs` does not have.
        "spark.delta.logStore.dbfs.impl": "io.delta.storage.LocalLogStore",
    }


def link_paths():
    """Make `/Volumes/...` and `/Workspace/...` work as paths, as on Databricks."""
    data_dir = os.environ.get("MINILAKE_DATA_DIR")
    if not data_dir:
        return
    for name, folder in (("Volumes", "volumes"), ("Workspace", "workspace/Workspace")):
        link = Path("/run/minilake") / name
        if not link.is_symlink():
            link.symlink_to(Path(data_dir) / folder)


# Dependencies


def install_dependencies(lines):
    """Install the dependencies of the environment on top of its own libraries."""
    if not lines:
        # Python looks for this folder only at its start, so it exists before a notebook fills it.
        Path(site.getusersitepackages()).mkdir(parents=True, exist_ok=True)
        return
    target = _dependency_folder(lines)
    if not target.is_dir():
        # A new folder that gets its name when it is complete: two tasks can start together.
        unfinished = target.with_name(f"{target.name}.tmp-{uuid.uuid4().hex}")
        unfinished.mkdir(parents=True)
        requirements = Path(f"/tmp/requirements-{uuid.uuid4().hex}.txt")
        requirements.write_text("\n".join(lines) + "\n")
        # `--user` keeps the libraries of the environment and adds only what is missing.
        command = [sys.executable, "-m", "pip", "install", "--user", "--quiet", "--no-input"]
        command += ["--disable-pip-version-check", "--no-warn-script-location", "-r", str(requirements)]
        result = subprocess.run(command, env={**os.environ, "PYTHONUSERBASE": str(unfinished)})
        if result.returncode:
            shutil.rmtree(unfinished, ignore_errors=True)
            sys.exit("Could not install the dependencies of the environment.")
        try:
            unfinished.rename(target)
        except OSError:
            shutil.rmtree(unfinished, ignore_errors=True)  # another task was faster
    # Python looks here at its start. So the engine and the task find the libraries, and also a
    # Python that the user starts with `docker exec`.
    (Path.home() / ".local").symlink_to(target)


def _dependency_folder(lines):
    """One folder for each set of dependencies. A wheel counts with its content, not its name."""
    data_dir = os.environ.get("MINILAKE_DATA_DIR")
    if not data_dir or any(line.lstrip().startswith("-") for line in lines):
        # `-r file` can point to more files, and those can change. Do not keep the result.
        return Path(f"/tmp/libraries-{uuid.uuid4().hex}")
    key = hashlib.sha256(os.environ["MINILAKE_ENVIRONMENT_VERSION"].encode())
    for line in sorted(lines):
        key.update(b"\0" + line.encode())
        path = Path(line.strip())
        if path.is_file():
            key.update(path.read_bytes())
    return Path(data_dir) / ".serverless-libs" / key.hexdigest()[:16]


# The engine


def engine():
    """Run the engine in this process. `spark-submit` starts it, see `engine_command`."""
    from pyspark.sql import SparkSession

    SparkSession.builder.appName("minilake-serverless").getOrCreate()
    print(READY, flush=True)
    signal.pause()


def engine_command(bind_address):
    conf = {**SPARK_CONF, "spark.connect.grpc.binding.address": bind_address}
    if os.environ.get("MINILAKE_SERVERLESS_STRICT") != "0":
        conf["spark.sql.variable.substitute"] = "false"  # serverless has no `${name}`
    data_dir = os.environ.get("MINILAKE_DATA_DIR")
    if data_dir:
        conf.update(dbfs_conf(data_dir))
    command = [f"{os.environ['SPARK_HOME']}/bin/spark-submit"]
    for key, value in conf.items():
        command += ["--conf", f"{key}={value}"]
    return [*command, __file__, "--engine-process"]


def engine_environment():
    # With SPARK_REMOTE, the engine would try to connect to itself.
    env = {k: v for k, v in os.environ.items() if k != "SPARK_REMOTE"}
    if os.environ.get("MINILAKE_ENVIRONMENT_VERSION") == "4":
        # The code of `foreachBatch` runs with the Spark client of the engine. That client was made for
        # protobuf 6, and works with the protobuf 5 of this environment, but refuses it without this.
        env["TEMPORARILY_DISABLE_PROTOBUF_VERSION_CHECK"] = "true"
    return {**env, "PYSPARK_PYTHON": sys.executable, "PYSPARK_DRIVER_PYTHON": sys.executable}


def start_engine():
    """Start the engine in the background, and wait until it takes connections. Returns its process."""
    with ENGINE_LOG.open("wb") as log:
        process = subprocess.Popen(
            engine_command("127.0.0.1"), env=engine_environment(), stdout=log, stderr=subprocess.STDOUT
        )
    deadline = time.monotonic() + START_TIMEOUT_SECONDS
    while time.monotonic() < deadline and process.poll() is None:
        if READY in ENGINE_LOG.read_text(errors="replace"):
            with socket.create_connection(("127.0.0.1", PORT), timeout=5):
                return process
        time.sleep(0.1)
    sys.stderr.write(ENGINE_LOG.read_text(errors="replace")[-8000:])
    sys.exit("The Spark engine did not start.")


def stop_engine(process):
    """Let the engine end by itself, because it still sends the lineage of the last queries."""
    process.terminate()
    try:
        process.wait(STOP_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        process.kill()


# The code of a task

_WHEEL_LAUNCHER = """\
import importlib, sys
from importlib.metadata import PackageNotFoundError, distribution

package, name = sys.argv[1:3]
sys.argv[:3] = [name]
try:
    found = [e for e in distribution(package).entry_points if e.name == name]
except PackageNotFoundError:
    sys.exit(f"The package '{package}' is not installed. Add its wheel to the `dependencies` of the environment.")
if found:
    sys.exit(found[0].load()())
sys.exit(getattr(importlib.import_module(package.replace("-", "_")), name)())
"""


def main():
    os.umask(0)  # MiniLake and other containers use the files of this one, as other users
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    link_paths()
    mode, *arguments = sys.argv[1:] or ["engine"]
    if mode not in ("engine", "script", "wheel"):
        sys.exit(f"Unknown command '{mode}'. Use engine, script or wheel.")
    install_dependencies(json.loads(os.environ.get("MINILAKE_DEPENDENCIES") or "[]"))
    if mode == "engine":
        sys.exit(subprocess.run(engine_command("0.0.0.0"), env=engine_environment()).returncode)
    engine_process = start_engine()
    os.environ["SPARK_REMOTE"] = f"sc://localhost:{PORT}"
    command = [sys.executable, *(["-c", _WHEEL_LAUNCHER] if mode == "wheel" else []), *arguments]
    code = subprocess.run(command).returncode
    stop_engine(engine_process)
    sys.exit(code if code >= 0 else 128 - code)


if __name__ == "__main__":
    if sys.argv[1:] == ["--engine-process"]:
        engine()
    else:
        main()
