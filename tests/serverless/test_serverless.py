"""Serverless without Docker: which environment a task gets, and the rules of the API."""

import asyncio
import threading
import uuid
from pathlib import Path

import httpx
import pytest

from minilake import serverless, serverless_cli
from minilake.errors import DatabricksError
from minilake.models.jobs import RunNowRequest, Task
from minilake.services import jobs
from minilake.services import serverless as instances


@pytest.fixture(autouse=True)
def with_docker(monkeypatch):
    monkeypatch.setattr(serverless, "is_available", lambda: True)


@pytest.fixture
def api(minilake_server):
    with httpx.Client(base_url=minilake_server, timeout=30) as client:
        yield client


def environments(**spec):
    return [{"environment_key": "default", "spec": spec}]


def script_task(**fields):
    return Task(task_key="t", spark_python_task={"python_file": "/a.py"}, **fields)


@pytest.mark.error
def test_task_without_environment_uses_classic_spark():
    assert serverless.environment_for(script_task(), environments(environment_version="6")) is None


@pytest.mark.workflow
@pytest.mark.parametrize(
    ("spec", "version"),
    [
        ({"environment_version": "4"}, "4"),
        ({"client": "5"}, "5"),
        ({"environment_version": 6}, "6"),
        ({}, "6"),
    ],
)
def test_version_of_the_job_environment(spec, version):
    found = serverless.environment_for(script_task(environment_key="default"), environments(**spec))
    assert found.version == version


@pytest.mark.workflow
def test_older_version_uses_classic_spark(caplog):
    found = serverless.environment_for(
        script_task(environment_key="default"), environments(environment_version="2", dependencies=["x"])
    )
    assert found is None
    assert "version 2" in caplog.text


NOTEBOOK = """# Databricks notebook source
# /// script
# dependencies = [
#   "six==1.17.0",
# ]
# [tool.databricks.environment]
# environment_version = "5"
# ///
print(1)
"""


def notebook_task(**fields):
    return Task(task_key="t", notebook_task={"notebook_path": "/nb"}, **fields)


@pytest.mark.workflow
@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_environment_in_a_notebook(tmp_path, newline):
    path = tmp_path / "nb.py"
    path.write_bytes(NOTEBOOK.replace("\n", newline).encode())
    assert serverless.environment_for(notebook_task(), None, path) == serverless.Environment("5", ["six==1.17.0"])
    # The environment of the job comes first, and a cluster turns serverless off.
    with_key = notebook_task(environment_key="default")
    assert serverless.environment_for(with_key, environments(environment_version="4"), path).version == "4"
    assert serverless.environment_for(notebook_task(existing_cluster_id="c"), None, path) is None


@pytest.mark.error
def test_notebook_without_an_environment(tmp_path):
    path = tmp_path / "nb.py"
    path.write_text('# Databricks notebook source\n# /// script\n# dependencies = ["six"]\n# ///\nprint(1)\n')
    assert serverless.environment_for(notebook_task(), None, path) is None


@pytest.mark.workflow
def test_notebook_with_broken_environment(tmp_path):
    path = tmp_path / "nb.py"
    path.write_text("# /// script\n# [tool.databricks\n# ///\n")
    with pytest.raises(serverless.ServerlessError, match="not valid TOML"):
        serverless.environment_for(notebook_task(), None, path)


@pytest.mark.crud
@pytest.mark.parametrize("version", serverless.VERSIONS)
def test_image_has_a_library_list_for_each_version(version):
    lines = (serverless._IMAGE_SOURCE / f"requirements-{version}.txt").read_text().splitlines()
    names = {line.split("==")[0] for line in lines if not line.startswith("#")}
    assert "pyspark-client" in names
    # Their licence allows use only with Databricks, so they must never be in an image.
    assert not names & {"databricks-connect", "databricks-agents"}


@pytest.mark.workflow
@pytest.mark.parametrize(
    ("wheel", "run", "parameters", "named"),
    [
        ({"named_parameters": {"a": "1"}}, {}, None, {"a": "1", "day": "mon"}),
        ({"named_parameters": {"a": "1"}}, {"job_parameters": {"day": "tue"}}, None, {"a": "1", "day": "tue"}),
        ({"named_parameters": {"a": "1"}}, {"python_named_params": {"a": "2"}}, None, {"a": "2", "day": "mon"}),
        ({"parameters": ["x"]}, {"job_parameters": {"day": "tue"}}, ["x"], {}),
        ({"parameters": ["x"]}, {"python_params": ["y"]}, ["y"], None),
    ],
)
def test_parameters_of_a_wheel_task(wheel, run, parameters, named):
    task = Task(task_key="t", python_wheel_task={"package_name": "p", "entry_point": "e", **wheel})
    task, argv = jobs._with_run_parameters(task, {"day": "mon"}, RunNowRequest(job_id=1, **run))
    assert argv == []
    assert (task.python_wheel_task.parameters, task.python_wheel_task.named_parameters) == (parameters, named)


# The API


@pytest.mark.error
@pytest.mark.parametrize(
    ("task", "message"),
    [
        ({"environment_key": "other"}, "no such environment"),
        ({"environment_key": "default", "libraries": [{"pypi": {"package": "six"}}]}, "cannot have `libraries`"),
    ],
)
def test_job_with_a_wrong_environment_is_refused(api, task, message):
    task = {"task_key": "t", "spark_python_task": {"python_file": "/a.py"}, **task}
    job = {"name": "j", "tasks": [task], "environments": environments(environment_version="6")}
    for path in ("/api/2.2/jobs/create", "/api/2.2/jobs/runs/submit"):
        response = api.post(path, json=job)
        assert response.status_code == 400
        assert message in response.json()["message"]


@pytest.mark.error
@pytest.mark.parametrize("spec", [{"environment_version": "7"}, {"project_environment": "/p"}])
def test_job_with_an_unsupported_spec_is_refused(api, spec):
    task = {"task_key": "t", "environment_key": "default", "spark_python_task": {"python_file": "/a.py"}}
    job = {"name": "j", "tasks": [task], "environments": environments(**spec)}
    assert api.post("/api/2.2/jobs/create", json=job).status_code == 400


@pytest.mark.workflow
def test_job_keeps_its_environments(api):
    task = {"task_key": "t", "environment_key": "default", "spark_python_task": {"python_file": "/a.py"}}
    spec = environments(environment_version="6", dependencies=["six"])
    job = {"name": "j", "tasks": [task], "environments": spec}
    job_id = api.post("/api/2.2/jobs/create", json=job).json()["job_id"]
    # An update merges by `environment_key`, as it does for tasks.
    added = {"environment_key": "second", "spec": {"environment_version": "4"}}
    api.post("/api/2.2/jobs/update", json={"job_id": job_id, "new_settings": {"environments": [added]}})
    settings = api.get("/api/2.2/jobs/get", params={"job_id": job_id}).json()["settings"]
    assert settings["environments"] == [*spec, added]
    assert settings["tasks"][0]["environment_key"] == "default"
    # The job needs the first one, so it cannot go away.
    body = {"job_id": job_id, "fields_to_remove": ["environments/default"]}
    assert api.post("/api/2.2/jobs/update", json=body).status_code == 400


@pytest.mark.error
def test_instance_api_refuses_wrong_requests(api):
    path = "/_minilake/serverless/instances"
    assert "no serverless environment version '3'" in api.post(path, json={"environment_version": "3"}).text
    assert api.post(path, json={"name": "../x"}).status_code == 400
    assert api.get(f"{path}/none").status_code == 404
    assert api.delete(f"{path}/none").status_code == 404
    assert api.get(path).json() == {"instances": [], "environment_versions": ["4", "5", "6"]}


@pytest.mark.crud
def test_set_up_gets_one_image_when_the_user_asks(monkeypatch):
    """Nothing downloads before that, and a failed download can be tried again."""
    here, asked, errors = set(), [], ["no network"]
    go = threading.Event()  # the fake download waits, so that the test can see it work

    def ensure_image(version):
        asked.append(version)
        assert go.wait(30)
        if errors:
            raise serverless.ServerlessError(errors.pop())
        here.add(version)

    monkeypatch.setattr(serverless, "is_available", lambda: True)
    monkeypatch.setattr(serverless, "has_image", here.__contains__)
    monkeypatch.setattr(serverless, "ensure_image", ensure_image)

    async def states():
        return [(e.state, e.state_message) for e in (await instances.list_environments()).environments]

    async def scenario():
        assert await states() == [("NOT_SET_UP", "")] * 3
        assert asked == []
        assert (await instances.set_up_environment("5")).state == "SETTING_UP"
        go.set()
        await asyncio.gather(*instances._setups.values())
        assert await states() == [("NOT_SET_UP", ""), ("FAILED", "no network"), ("NOT_SET_UP", "")]
        await instances.set_up_environment("5")
        await asyncio.gather(*instances._setups.values())
        assert await states() == [("NOT_SET_UP", ""), ("READY", ""), ("NOT_SET_UP", "")]
        assert asked == ["5", "5"]

    asyncio.run(scenario())


@pytest.mark.error
def test_environments_without_docker(monkeypatch):
    monkeypatch.setattr(serverless, "is_available", lambda: False)
    environments = asyncio.run(instances.list_environments()).environments
    assert [(e.environment_version, e.state) for e in environments] == [(v, "UNAVAILABLE") for v in "456"]
    with pytest.raises(DatabricksError, match="Serverless needs Docker"):
        asyncio.run(instances.set_up_environment("6"))


@pytest.mark.crud
def test_spark_gets_locations_as_uris(api, tmp_path):
    """Only below the path of the engines. Terraform compares the location with its own."""
    catalog = f"c_{uuid.uuid4().hex[:6]}"
    api.post("/api/2.1/unity-catalog/catalogs", json={"name": catalog})
    api.post("/api/2.1/unity-catalog/schemas", json={"name": "s", "catalog_name": catalog})
    root = Path("/data") if Path("/data/catalogs").is_dir() else tmp_path
    location = f"{root}/delta/{catalog}"
    table = {
        "catalog_name": catalog,
        "schema_name": "s",
        "name": "t",
        "table_type": "EXTERNAL",
        "storage_location": location,
        "columns": [{"name": "id", "type_text": "int", "type_name": "INT", "position": 0}],
    }
    assert api.post("/api/2.1/unity-catalog/tables", json=table).status_code == 200
    path = f"/api/2.1/unity-catalog/tables/{catalog}.s.t"
    assert api.get(path).json()["storage_location"] == location
    for_spark = "/_minilake/serverless/catalog"
    assert api.get(for_spark + path).json()["storage_location"] == f"file://{location}"

    api.post("/api/2.1/unity-catalog/tables", json={**table, "name": "n", "table_type": "MANAGED"})
    native = f"/api/2.1/unity-catalog/tables/{catalog}.s.n"
    assert api.get(native).status_code == 200
    api.delete(f"/api/2.1/unity-catalog/catalogs/{catalog}", params={"force": "true"})


@pytest.mark.error
def test_tables_api_refuses_other_types(api):
    catalog = f"c_{uuid.uuid4().hex[:6]}"
    api.post("/api/2.1/unity-catalog/catalogs", json={"name": catalog})
    api.post("/api/2.1/unity-catalog/schemas", json={"name": "s", "catalog_name": catalog})
    view = {"catalog_name": catalog, "schema_name": "s", "name": "v", "table_type": "MATERIALIZED_VIEW"}
    assert api.post("/api/2.1/unity-catalog/tables", json=view).status_code == 501
    api.delete(f"/api/2.1/unity-catalog/catalogs/{catalog}", params={"force": "true"})


# The command


@pytest.mark.error
def test_command_lists_and_reports_errors(minilake_server, capsys):
    def run(*args):
        return serverless_cli.main(["--url", minilake_server, *args]), capsys.readouterr()

    code, output = run("list")
    assert code == 0 and "minilake serverless create" in output.out
    code, output = run("delete", "none")
    assert code == 1 and "no serverless instance 'none'" in output.err
    code, output = run("create", "--version", "9")
    assert code == 1 and "Use 4, 5, 6" in output.err
    code = serverless_cli.main(["--url", "http://127.0.0.1:9", "list"])
    assert code == 1 and "Cannot reach MiniLake" in capsys.readouterr().err


# The program in the image


@pytest.fixture
def program(monkeypatch, tmp_path):
    import importlib.util

    path = serverless._IMAGE_SOURCE / "minilake_serverless.py"
    spec = importlib.util.spec_from_file_location("minilake_serverless", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setenv("MINILAKE_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("MINILAKE_ENVIRONMENT_VERSION", "6")
    return module


@pytest.mark.workflow
def test_dependency_folder_follows_the_content_of_a_wheel(program, tmp_path):
    wheel = tmp_path / "a-1.0-py3-none-any.whl"
    wheel.write_bytes(b"one")
    first = program._dependency_folder([str(wheel), "six"])
    assert first == program._dependency_folder(["six", str(wheel)])
    wheel.write_bytes(b"two")
    assert program._dependency_folder([str(wheel), "six"]) != first
    # A requirements file can change or point to more files, so its result is not kept.
    assert program._dependency_folder(["-r /Workspace/r.txt"]).parent == Path("/tmp")


@pytest.mark.workflow
def test_engine_settings(program, monkeypatch):
    monkeypatch.setenv("MINILAKE_DATA_DIR", "/data")
    monkeypatch.setenv("SPARK_HOME", "/opt/spark")
    command = program.engine_command("127.0.0.1")
    assert "spark.hadoop.fs.viewfs.mounttable.default.link./Volumes=file:///data/volumes" in command
    assert "spark.sql.variable.substitute=false" in command
    monkeypatch.setenv("MINILAKE_SERVERLESS_STRICT", "0")
    assert "spark.sql.variable.substitute=false" not in program.engine_command("127.0.0.1")
