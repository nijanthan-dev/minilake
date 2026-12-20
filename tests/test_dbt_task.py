"""dbt_task in a job: what is checked before a container starts. `tests/serverless/test_dbt_live.py` has the rest."""

import io
import json
import tarfile

import pytest
from databricks.sdk.errors import DatabricksError
from databricks.sdk.service import jobs

from minilake import dbt_runner, serverless
from minilake.config import settings
from minilake.models.jobs import Task
from minilake.services import job_flow

PROJECT = "/Workspace/Users/x/shop"


@pytest.mark.error
@pytest.mark.parametrize(
    ("dbt", "message"),
    [
        ({"commands": []}, "commands is required"),
        ({"commands": ["dbt run"] * 11}, "at most 10"),
        ({"commands": ["dbt run", "rm -rf /"]}, "must start with 'dbt'"),
        ({"commands": ["dbt run --vars '{"]}, "is not correct"),
        ({"commands": ["dbt run"], "project_directory": None}, "project_directory is required"),
        ({"commands": ["dbt run"], "catalog": "c"}, "catalog needs a warehouse_id"),
        ({"commands": ["dbt run"], "warehouse_id": "1", "profiles_directory": "p"}, "not both"),
    ],
)
def test_a_wrong_task_is_refused(workspace_client, dbt, message):
    task = jobs.Task(task_key="t", dbt_task=jobs.DbtTask(**{"project_directory": PROJECT, **dbt}))
    with pytest.raises(DatabricksError, match=message):
        workspace_client.jobs.create(name="dbt", tasks=[task])


@pytest.mark.crud
def test_the_settings_come_back_unchanged(workspace_client):
    dbt = jobs.DbtTask(commands=["dbt deps", "dbt run"], project_directory=PROJECT, warehouse_id="1", schema="s")
    job = workspace_client.jobs.create(name="dbt", tasks=[jobs.Task(task_key="t", dbt_task=dbt)])
    assert workspace_client.jobs.get(job.job_id).settings.tasks[0].dbt_task == dbt


@pytest.mark.error
def test_a_project_that_does_not_exist_fails_the_run(workspace_client):
    dbt = jobs.DbtTask(commands=["dbt run"], project_directory="/Workspace/Users/x/nothing")
    run = workspace_client.jobs.submit(run_name="dbt", tasks=[jobs.SubmitTask(task_key="t", dbt_task=dbt)])
    while (found := workspace_client.jobs.get_run(run.run_id)).state.life_cycle_state.value != "TERMINATED":
        pass
    assert found.state.result_state.value == "FAILED"
    assert "nothing" in found.tasks[0].state.state_message


@pytest.mark.workflow
def test_the_project_of_a_git_repository():
    task = Task(task_key="t", dbt_task={"commands": ["dbt run"]})
    assert job_flow.in_git_folder(task, "/folder").dbt_task["project_directory"] == "/folder"
    task = Task(task_key="t", dbt_task={"commands": ["dbt run"], "project_directory": "a/b", "source": "GIT"})
    assert job_flow.in_git_folder(task, "/folder").dbt_task["project_directory"] == "/folder/a/b"
    local = Task(task_key="t", dbt_task={"commands": ["dbt run"], "project_directory": "/x", "source": "WORKSPACE"})
    assert job_flow.in_git_folder(local, "/folder") == local
    with pytest.raises(Exception, match="no git_source"):
        job_flow.in_git_folder(task, None)
    outside = Task(task_key="t", dbt_task={"commands": ["dbt run"], "project_directory": "../x"})
    with pytest.raises(Exception, match="must be a path in the Git repository"):
        job_flow.in_git_folder(outside, "/folder")


@pytest.mark.workflow
def test_the_environment_comes_from_the_job_or_the_libraries():
    task = Task(task_key="t", environment_key="e")
    old = [{"environment_key": "e", "spec": {"environment_version": "2", "dependencies": ["dbt-databricks"]}}]
    found = serverless.engine_environment(task, old)
    assert (found.version, found.dependencies) == (serverless.VERSIONS[0], ["dbt-databricks"])
    on_cluster = Task(task_key="t", existing_cluster_id="1", libraries=[{"pypi": {"package": "dbt-databricks==1.10"}}])
    assert serverless.engine_environment(on_cluster, None).dependencies == ["dbt-databricks==1.10"]


@pytest.mark.workflow
@pytest.mark.asyncio
async def test_dbt_gets_a_copy_of_the_project(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "data_dir", tmp_path / "data")
    project = tmp_path / "shop"
    for name in ("dbt_project.yml", "models/a.sql", "target/old.json", ".git/config"):
        (project / name).parent.mkdir(parents=True, exist_ok=True)
        (project / name).write_text(name)
    seen = {}

    async def run_task(environment, command, timeout_seconds, env, handle):
        folder = settings.data_dir / "dbt" / "7"
        plan = json.loads((folder / "run.json").read_text())
        seen["files"] = sorted(str(p.relative_to(folder)) for p in folder.rglob("*") if p.is_file())
        seen["plan"], seen["command"] = plan, command
        (folder / "project/target").mkdir()
        (folder / "project/target/manifest.json").write_text("{}")
        return "result"

    monkeypatch.setattr(serverless, "run_task", run_task)
    plan = {"commands": ["dbt run"]}
    assert await dbt_runner.run(serverless.Environment("6", []), project, plan, 7, None, None) == "result"
    assert seen["files"] == ["dbt_task.py", "project/dbt_project.yml", "project/models/a.sql", "run.json"]
    assert seen["command"][:1] == ["script"] and seen["plan"]["commands"] == ["dbt run"]
    with tarfile.open(fileobj=io.BytesIO(dbt_runner.artifacts(7).read_bytes())) as archive:
        assert "target/manifest.json" in archive.getnames()
    assert not (settings.data_dir / "dbt" / "7").exists()
    assert sorted(p.name for p in project.iterdir()) == [".git", "dbt_project.yml", "models", "target"]
    dbt_runner.forget([7, 8])
    assert not dbt_runner.artifacts(7).exists()


@pytest.mark.error
def test_artifacts_that_do_not_exist(minilake_server):
    import httpx

    assert httpx.get(f"{minilake_server}/_minilake/jobs/dbt-artifacts/123").status_code == 404
