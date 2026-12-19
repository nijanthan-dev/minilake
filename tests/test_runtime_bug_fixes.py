"""Regression tests for jobs, clusters, persistence, configuration and the notebook proxy.

Most tests run the app in this process, so they can set the state and replace the executor.
Tests that need a real process start their own server on a free port. No test needs Docker:
the container tests use a fake client.
"""

import asyncio
import base64
import contextlib
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from databricks.sdk import WorkspaceClient
from docker.errors import APIError
from fastapi import FastAPI
from persistence_helpers import _free_port, _stop_minilake, _wait_healthy

from minilake import admin, cli, docker_executor, notebook, persistence, tls
from minilake.app import create_app
from minilake.config import settings
from minilake.services import clusters, jobs

REPO = Path(__file__).resolve().parents[1]


@pytest.fixture
def local_app(monkeypatch, tmp_path):
    """Settings for an app in this process: own data folder, no Docker, no Jupyter, no downloads."""
    extensions = tmp_path / "extensions"
    extensions.mkdir()
    monkeypatch.setenv("MINILAKE_JOB_EXECUTOR", "subprocess")
    monkeypatch.setattr(settings, "data_dir", tmp_path / "data")
    monkeypatch.setattr(settings, "duckdb_extension_dir", extensions)
    monkeypatch.setattr(settings, "notebook_enabled", False)
    monkeypatch.setattr(settings, "persist_state", False)
    monkeypatch.setattr(settings, "snapshot_path", None)
    monkeypatch.setattr(settings, "cluster_start_delay_seconds", 0.05)
    monkeypatch.setattr(settings, "cluster_terminate_delay_seconds", 0.05)
    return tmp_path


@contextlib.asynccontextmanager
async def _client():
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            await client.post("/_minilake/reset")
            yield client


async def _post(client, path, body, status=200):
    response = await client.post(path, json=body)
    assert response.status_code == status, response.text
    return response.json()


async def _get(client, path, **params):
    response = await client.get(path, params=params)
    assert response.status_code == 200, response.text
    return response.json()


async def _import(client, path, source):
    body = {
        "path": path,
        "format": "SOURCE",
        "language": "PYTHON",
        "overwrite": True,
        "content": base64.b64encode(source.encode()).decode(),
    }
    await _post(client, "/api/2.0/workspace/import", body)


async def _upload(client, path, source):
    """For files that are not Python."""
    response = await client.post(f"/api/2.0/workspace-files/import-file{path}", content=source.encode())
    assert response.status_code == 200, response.text


async def _finish(client, run_id, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        run = await _get(client, "/api/2.2/jobs/runs/get", run_id=run_id)
        if run["state"]["life_cycle_state"] in ("TERMINATED", "INTERNAL_ERROR"):
            return run
        await asyncio.sleep(0.05)
    raise AssertionError(f"run {run_id} did not finish: {run['state']}")


async def _output(client, run_id):
    return await _get(client, "/api/2.2/jobs/runs/get-output", run_id=run_id)


async def _run_job(client, settings_body, **run_now):
    job_id = (await _post(client, "/api/2.2/jobs/create", settings_body))["job_id"]
    run_id = (await _post(client, "/api/2.2/jobs/run-now", {"job_id": job_id, **run_now}))["run_id"]
    return await _finish(client, run_id)


def _script(task_key, path, **extra):
    return {"task_key": task_key, "spark_python_task": {"python_file": path}, **extra}


async def _wait_for(condition, timeout=10):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        await asyncio.sleep(0.05)


def _alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def _save(path, funcs):
    asyncio.run(persistence.save_state(path, funcs))


def _load(path, funcs):
    asyncio.run(persistence.load_state(path, funcs))


# ============================================================================
# Snapshot: never destroy state that this process did not load
# ============================================================================


@pytest.mark.error
@pytest.mark.parametrize(
    "content",
    ['{"format_version": 2, "modules": {"jobs": {"n": 1}}}', '{"format_version": 1, "mod', "[]", '{"modules": [1]}'],
)
def test_unreadable_snapshot_is_renamed_and_not_overwritten(tmp_path, caplog, content):
    path = tmp_path / "snapshot.json"
    path.write_text(content)

    _load(path, {"jobs": lambda data: pytest.fail("must not restore")})
    _save(path, {"jobs": lambda: {}})

    (copy,) = tmp_path.glob("snapshot.json.bad-*")
    assert copy.read_text() == content
    assert str(copy) in caplog.text
    assert json.loads(path.read_text())["modules"] == {"jobs": {}}


@pytest.mark.error
def test_snapshot_without_modules_does_not_stop_startup(tmp_path):
    path = tmp_path / "snapshot.json"
    path.write_text('{"format_version": 1, "modules": null}')
    _load(path, {"jobs": lambda data: pytest.fail("nothing to restore")})


@pytest.mark.error
def test_snapshot_keeps_modules_that_are_off_or_failed_to_restore(tmp_path):
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps({"format_version": 1, "modules": {"sql": {"a": 1}, "jobs": {"b": 2}, "bad": {"c": 3}}}))

    def fail(data):
        raise ValueError("synthetic")

    funcs = {"sql": lambda data: None, "bad": fail}
    _load(path, funcs)
    _save(path, {"sql": lambda: {"a": 9}, "bad": lambda: {}})

    assert json.loads(path.read_text())["modules"] == {"sql": {"a": 9}, "jobs": {"b": 2}, "bad": {"c": 3}}


@pytest.mark.workflow
@pytest.mark.parametrize("full,expected", [(False, {"on": {}, "off": {"x": 1}}), (True, {"on": {}})])
def test_reset_also_clears_the_kept_snapshot_entries(monkeypatch, tmp_path, full, expected):
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps({"format_version": 1, "modules": {"on": {"x": 1}, "off": {"x": 1}}}))
    functions = {"on": {"get_state": dict, "restore_state": lambda data: 1 / 0, "reset": lambda: None}}
    monkeypatch.setattr(admin, "_state_functions", functions)
    monkeypatch.setattr(admin, "_duckdb_pool", None)
    monkeypatch.setattr(settings, "data_dir", tmp_path / "data")

    _load(path, {"on": functions["on"]["restore_state"]})
    asyncio.run(admin.reset_state(full=full))
    _save(path, {"on": dict})

    assert json.loads(path.read_text())["modules"] == expected


@pytest.mark.workflow
def test_state_is_saved_before_jupyter_stops(monkeypatch, local_app):
    """A supervisor can kill the process while Jupyter is slow to stop."""
    monkeypatch.setattr(settings, "persist_state", True)
    saved = []

    async def stop():
        saved.append((settings.data_dir / "snapshot.json").exists())

    monkeypatch.setattr(notebook, "stop", stop)

    async def scenario():
        async with _client():
            pass

    asyncio.run(scenario())
    assert saved == [True]


# ============================================================================
# Restore: nothing stays in a state that only a running process can end
# ============================================================================


@pytest.mark.workflow
def test_active_runs_end_when_they_are_restored(monkeypatch):
    monkeypatch.setattr(jobs, "_state", {**jobs._state, "runs": {}})
    done = {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS", "state_message": None}
    jobs.restore_state(
        {
            "runs": {
                "1": {"run_id": 1, "job_id": 1, "state": {"life_cycle_state": "RUNNING"}, "end_time": None},
                "2": {"run_id": 2, "job_id": 1, "state": dict(done), "end_time": 5},
            }
        }
    )
    runs = jobs._state["runs"]
    assert runs[1]["state"]["life_cycle_state"] == "INTERNAL_ERROR"
    assert runs[1]["state"]["result_state"] == "FAILED"
    assert "restart" in runs[1]["state"]["state_message"]
    assert runs[1]["end_time"]
    assert runs[2]["state"] == done and runs[2]["end_time"] == 5


@pytest.mark.workflow
@pytest.mark.parametrize(
    "before,after",
    [
        ("PENDING", "RUNNING"),
        ("RESTARTING", "RUNNING"),
        ("RESIZING", "RUNNING"),
        ("TERMINATING", "TERMINATED"),
        ("TERMINATED", "TERMINATED"),
    ],
)
def test_cluster_transitions_end_when_they_are_restored(monkeypatch, before, after):
    monkeypatch.setattr(clusters, "_state", {"clusters": {}})
    clusters.restore_state({"clusters": {"c": {"cluster_id": "c", "spark_version": "x", "state": before}}})
    assert clusters._state["clusters"]["c"]["state"] == after


# ============================================================================
# Jobs: update, list, old format
# ============================================================================


@pytest.mark.crud
def test_job_update_merges_tasks_and_clusters_by_key(local_app):
    async def scenario():
        async with _client() as client:
            body = {
                "name": "etl",
                "tasks": [_script("a", "/a.py"), _script("b", "/b.py")],
                "job_clusters": [{"job_cluster_key": "x", "new_cluster": {"num_workers": 1}}],
            }
            job_id = (await _post(client, "/api/2.2/jobs/create", body))["job_id"]
            new = {
                "tasks": [_script("a", "/a2.py"), _script("c", "/c.py")],
                "job_clusters": [{"job_cluster_key": "y", "new_cluster": {}}],
            }
            await _post(client, "/api/2.2/jobs/update", {"job_id": job_id, "new_settings": new})
            stored = (await _get(client, "/api/2.2/jobs/get", job_id=job_id))["settings"]
            files = {t["task_key"]: t["spark_python_task"]["python_file"] for t in stored["tasks"]}
            assert files == {"a": "/a2.py", "b": "/b.py", "c": "/c.py"}
            assert {c["job_cluster_key"] for c in stored["job_clusters"]} == {"x", "y"}

            remove = ["tasks/b", "job_clusters/x"]
            await _post(client, "/api/2.2/jobs/update", {"job_id": job_id, "fields_to_remove": remove})
            stored = (await _get(client, "/api/2.2/jobs/get", job_id=job_id))["settings"]
            assert {t["task_key"] for t in stored["tasks"]} == {"a", "c"}
            assert [c["job_cluster_key"] for c in stored["job_clusters"]] == ["y"]

            twice = {"tasks": [_script("a", "/1.py"), _script("a", "/2.py")]}
            await _post(client, "/api/2.2/jobs/update", {"job_id": job_id, "new_settings": twice}, status=400)

    asyncio.run(scenario())


@pytest.mark.crud
def test_job_and_run_lists_filter_sort_and_page(local_app):
    async def scenario():
        async with _client() as client:
            for number in range(5):
                await _post(client, "/api/2.2/jobs/create", {"name": f"Job{number % 2}"})
            path = "/api/2.2/jobs/list"
            listed = await _get(client, path)
            assert [j["job_id"] for j in listed["jobs"]] == [5, 4, 3, 2, 1]
            assert not listed["has_more"] and not listed.get("next_page_token")
            assert [j["job_id"] for j in (await _get(client, path, name="job1"))["jobs"]] == [4, 2]
            assert [j["job_id"] for j in (await _get(client, path, offset=3))["jobs"]] == [2, 1]

            first = await _get(client, path, limit=2)
            second = await _get(client, path, limit=2, page_token=first["next_page_token"])
            assert [j["job_id"] for j in first["jobs"] + second["jobs"]] == [5, 4, 3, 2]
            assert first["has_more"] is True
            back = await _get(client, path, limit=2, page_token=second["prev_page_token"])
            assert back["jobs"] == first["jobs"]
            for bad in ({"limit": 0}, {"limit": 101}, {"page_token": "x"}, {"offset": -1}):
                assert (await client.get(path, params=bad)).status_code == 400, bad

            for number in range(1, 5):
                state = {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS", "state_message": None}
                jobs._state["runs"][number] = {"run_id": number, "job_id": 1, "state": state, "start_time": number * 10}
            path = "/api/2.2/jobs/runs/list"
            assert [r["run_id"] for r in (await _get(client, path))["runs"]] == [4, 3, 2, 1]
            between = await _get(client, path, start_time_from=20, start_time_to=30)
            assert [r["run_id"] for r in between["runs"]] == [3, 2]
            page = await _get(client, path, limit=3)
            assert [r["run_id"] for r in page["runs"]] == [4, 3, 2] and page["has_more"] is True
            assert len((await _get(client, path, limit=0))["runs"]) == 4
            both = await client.get(path, params={"active_only": "true", "completed_only": "true"})
            assert both.status_code == 400

    asyncio.run(scenario())


@pytest.mark.crud
def test_sdk_lists_iterate_to_the_end(workspace_client: WorkspaceClient):
    created = [workspace_client.jobs.create(name="paged", tasks=[]).job_id for _ in range(5)]
    runs = [workspace_client.jobs.run_now(job_id=created[0]).run_id for _ in range(5)]

    assert [j.job_id for j in workspace_client.jobs.list(name="PAGED", limit=2)] == created[::-1]
    assert {j.job_id for j in workspace_client.jobs.list()} >= set(created)
    for options in ({}, {"limit": 2}, {"limit": 2, "expand_tasks": True}):
        assert sorted(r.run_id for r in workspace_client.jobs.list_runs(job_id=created[0], **options)) == runs


@pytest.mark.workflow
def test_old_single_task_format_runs(local_app):
    async def scenario():
        async with _client() as client:
            await _import(client, "/Shared/old.py", "import sys\nprint('ARGS', sys.argv[1:])\n")
            task = {"spark_python_task": {"python_file": "/Shared/old.py", "parameters": ["p"]}}
            old = {"name": "old", "new_cluster": {"num_workers": 1}, "timeout_seconds": 60, **task}
            run = await _run_job(client, old)
            assert run["state"]["result_state"] == "SUCCESS"
            assert "ARGS ['p']" in (await _output(client, run["run_id"]))["logs"]

            stored = (await _get(client, "/api/2.2/jobs/get", job_id=run["job_id"]))["settings"]
            assert len(stored["tasks"]) == 1 and stored["tasks"][0]["new_cluster"]["num_workers"] == 1
            assert "spark_python_task" not in stored and stored["timeout_seconds"] == 60

            submitted = await _post(client, "/api/2.2/jobs/runs/submit", {"run_name": "old", **task})
            run = await _finish(client, submitted["run_id"])
            assert run["state"]["result_state"] == "SUCCESS" and len(run["tasks"]) == 1

    asyncio.run(scenario())


# ============================================================================
# Jobs: results
# ============================================================================


def _fake_results(monkeypatch, results):
    """Replace the executor: `results` maps a task key to its result state."""

    async def execute(task, argv, environments, *_):
        state = jobs.RunState(life_cycle_state="TERMINATED", result_state=results.get(task.task_key, "SUCCESS"))
        return jobs.RunTaskInfo(task_key=task.task_key, state=state)

    monkeypatch.setattr(jobs, "_execute_task", execute)


def _run_graph(monkeypatch, results, tasks):
    monkeypatch.setattr(jobs, "_state", {**jobs._state, "jobs": {}, "runs": {}, "task_outputs": {}})
    _fake_results(monkeypatch, results)
    run = {"run_id": 1, "job_id": None, "state": {"life_cycle_state": "PENDING"}, "_tasks": tasks}
    jobs._state["runs"][1] = run
    asyncio.run(jobs._execute_run(1, []))
    return run["state"]["result_state"], {t["task_key"]: t["state"]["life_cycle_state"] for t in run["tasks"]}


def _node(key, *dependencies, run_if="ALL_SUCCESS"):
    return {"task_key": key, "depends_on": [{"task_key": d} for d in dependencies], "run_if": run_if}


@pytest.mark.workflow
def test_run_result_comes_from_the_leaf_tasks(monkeypatch):
    cleanup = [_node("a"), _node("b", "a", run_if="ALL_DONE")]
    assert _run_graph(monkeypatch, {}, cleanup)[0] == "SUCCESS"
    assert _run_graph(monkeypatch, {"a": "FAILED"}, cleanup)[0] == "SUCCESS_WITH_FAILURES"
    assert _run_graph(monkeypatch, {"b": "FAILED"}, cleanup)[0] == "FAILED"
    # A leaf that never ran because of the failure is not a success.
    assert _run_graph(monkeypatch, {"a": "FAILED"}, [*cleanup, _node("c", "a")])[0] == "FAILED"


@pytest.mark.error
def test_none_failed_needs_a_dependency_that_ran(monkeypatch):
    chain = [_node("a"), _node("b", "a"), _node("c", "b", run_if="NONE_FAILED")]
    result, states = _run_graph(monkeypatch, {"a": "FAILED"}, chain)
    assert states == {"a": "TERMINATED", "b": "SKIPPED", "c": "SKIPPED"}
    assert result == "FAILED"
    assert _run_graph(monkeypatch, {}, chain)[1]["c"] == "TERMINATED"


# ============================================================================
# Jobs: parameters, shared clusters, idempotency tokens
# ============================================================================


@pytest.mark.workflow
def test_run_now_parameters_replace_the_ones_of_the_job(local_app):
    async def scenario():
        async with _client() as client:
            await _import(client, "/Shared/args.py", "import sys\nprint('ARGS', sys.argv[1:])\n")
            task = {"python_file": "/Shared/args.py", "parameters": ["old"]}
            body = {"name": "args", "tasks": [{"task_key": "t", "spark_python_task": task}]}
            for params, expected in (({}, "['old']"), ({"python_params": ["new"]}, "['new']")):
                run = await _run_job(client, body, **params)
                assert f"ARGS {expected}" in (await _output(client, run["run_id"]))["logs"]

            await _import(
                client, "/Shared/nb", "# Databricks notebook source\nimport sys\nprint('ARGS', sys.argv[1:])\n"
            )
            notebook_task = {"notebook_path": "/Shared/nb", "base_parameters": {"a": "base", "b": "base", "c": "base"}}
            body = {
                "name": "nb",
                "tasks": [{"task_key": "t", "notebook_task": notebook_task}],
                "parameters": [{"name": "b", "default": "job"}, {"name": "d", "default": "job"}],
            }
            run = await _run_job(client, body, notebook_params={"a": "run"})
            assert "ARGS ['a=run', 'b=job', 'c=base', 'd=job']" in (await _output(client, run["run_id"]))["logs"]
            run = await _run_job(client, body, job_parameters={"d": "run"})
            assert "ARGS ['a=base', 'b=job', 'c=base', 'd=run']" in (await _output(client, run["run_id"]))["logs"]

    asyncio.run(scenario())


@pytest.mark.crud
def test_sql_task_gets_run_and_job_parameters(local_app):
    async def scenario():
        async with _client() as client:
            warehouse = (await _post(client, "/api/2.0/sql/warehouses", {"name": "w", "cluster_size": "Small"}))["id"]
            await _upload(client, "/Shared/q.sql", "SELECT '{{x}}' AS x, '{{y}}' AS y")
            sql_task = {"warehouse_id": warehouse, "file": {"path": "/Shared/q.sql"}, "parameters": {"x": "task"}}
            body = {
                "name": "sql",
                "tasks": [{"task_key": "t", "sql_task": sql_task}],
                "parameters": [{"name": "y", "default": "job"}],
            }
            for params, expected in (
                ({}, "['task', 'job']"),
                ({"sql_params": {"x": "run"}}, "['run', 'job']"),
                ({"job_parameters": {"y": "run"}}, "['task', 'run']"),
            ):
                run = await _run_job(client, body, **params)
                assert f"rows=[{expected}]" in (await _output(client, run["run_id"]))["logs"], params

    asyncio.run(scenario())


@pytest.mark.workflow
def test_shared_job_cluster_gives_its_environment_to_the_task(local_app):
    async def scenario():
        async with _client() as client:
            await _import(client, "/Shared/env.py", "import os\nprint('VALUE', os.environ.get('SYNTHETIC'))\n")
            body = {
                "name": "env",
                "tasks": [_script("t", "/Shared/env.py", job_cluster_key="shared")],
                "job_clusters": [
                    {"job_cluster_key": "shared", "new_cluster": {"spark_env_vars": {"SYNTHETIC": "from-cluster"}}}
                ],
            }
            run = await _run_job(client, body)
            assert "VALUE from-cluster" in (await _output(client, run["run_id"]))["logs"]
            submitted = await _post(client, "/api/2.2/jobs/runs/submit", body)
            run = await _finish(client, submitted["run_id"])
            assert "VALUE from-cluster" in (await _output(client, run["run_id"]))["logs"]

    asyncio.run(scenario())


@pytest.mark.crud
def test_idempotency_tokens_of_deleted_runs_and_empty_tokens(local_app):
    async def scenario():
        async with _client() as client:
            body = {"tasks": [{"task_key": "t"}], "idempotency_token": "once"}
            run_id = (await _post(client, "/api/2.2/jobs/runs/submit", body))["run_id"]
            await _finish(client, run_id)
            await _post(client, "/api/2.2/jobs/runs/delete", {"run_id": run_id})
            await _post(client, "/api/2.2/jobs/runs/submit", body, status=404)

            ids = [(await _post(client, "/api/2.2/jobs/create", {"name": n}))["job_id"] for n in ("a", "b")]
            runs = [
                (await _post(client, "/api/2.2/jobs/run-now", {"job_id": i, "idempotency_token": ""}))["run_id"]
                for i in ids
            ]
            assert runs[0] != runs[1]

    asyncio.run(scenario())


# ============================================================================
# Jobs: output, reset, timeout, cancel, shutdown
# ============================================================================


@pytest.mark.error
def test_every_early_failure_has_an_output(local_app):
    async def scenario():
        async with _client() as client:
            await _import(client, "/Shared/ok.py", "print('ok')\n")
            await _upload(client, "/Shared/nb.scala", "// Databricks notebook source\n")
            secret = {"spark_env_vars": {"X": "{{secrets/none/none}}"}}
            sql = {"warehouse_id": "none", "file": {"path": "/Shared/q.sql"}}
            tasks = [
                _script("file", "/Shared/missing.py"),
                _script("secret", "/Shared/ok.py", new_cluster=secret),
                _script("library", "/Shared/ok.py", libraries=[{"pypi": {"package": "--pre"}}]),
                {"task_key": "notebook", "notebook_task": {"notebook_path": "/Shared/nb"}},
                {"task_key": "warehouse", "sql_task": sql},
            ]
            run = await _run_job(client, {"name": "early", "tasks": tasks})
            for task in run["tasks"]:
                assert task["state"]["result_state"] == "FAILED"
                output = await _output(client, task["run_id"])
                assert output["error"] == task["state"]["state_message"], task["task_key"]
            assert "/Shared/missing.py" in (await _output(client, run["run_id"]))["error"]

    asyncio.run(scenario())


def _slow_script(folder, seconds=30):
    """A script that writes its process ID and then waits."""
    marker = Path(folder) / "pid"
    source = f"import os, time\nopen({str(marker)!r} + '.tmp', 'w').write(str(os.getpid()))\n"
    source += f"os.rename({str(marker)!r} + '.tmp', {str(marker)!r})\ntime.sleep({seconds})\nprint('OLD')\n"
    return marker, source


@pytest.mark.workflow
def test_reset_stops_the_run_and_its_output_is_not_stored(local_app):
    marker, source = _slow_script(local_app)

    async def scenario():
        async with _client() as client:
            await _import(client, "/Shared/slow.py", source)
            await _post(client, "/api/2.2/jobs/runs/submit", {"tasks": [_script("t", "/Shared/slow.py")]})
            await _wait_for(marker.exists)
            pid = int(marker.read_text())
            await _post(client, "/_minilake/reset", {})
            await _wait_for(lambda: not _alive(pid))
            await _wait_for(lambda: not docker_executor._running)
            await asyncio.sleep(0.1)
            assert jobs._state["task_outputs"] == {} and jobs._state["runs"] == {}

    asyncio.run(scenario())


@pytest.mark.workflow
def test_cancel_stops_the_process_of_the_task(local_app):
    marker, source = _slow_script(local_app)

    async def scenario():
        async with _client() as client:
            await _import(client, "/Shared/slow.py", source)
            tasks = [
                _script("slow", "/Shared/slow.py"),
                _script("next", "/Shared/slow.py", depends_on=[{"task_key": "slow"}]),
            ]
            run_id = (await _post(client, "/api/2.2/jobs/runs/submit", {"tasks": tasks}))["run_id"]
            await _wait_for(marker.exists)
            await _post(client, "/api/2.2/jobs/runs/cancel", {"run_id": run_id})
            run = await _finish(client, run_id, timeout=5)
            assert run["state"]["result_state"] == "CANCELED"
            assert [t["state"]["result_state"] for t in run["tasks"]] == ["CANCELED", "CANCELED"]
            assert not _alive(int(marker.read_text()))

    asyncio.run(scenario())


@pytest.mark.workflow
@pytest.mark.parametrize("submit", [True, False])
def test_timeout_of_the_whole_run_stops_it(local_app, submit):
    marker, source = _slow_script(local_app)

    async def scenario():
        async with _client() as client:
            await _import(client, "/Shared/slow.py", source)
            body = {"name": "slow", "tasks": [_script("slow", "/Shared/slow.py")], "timeout_seconds": 1}
            if submit:
                run_id = (await _post(client, "/api/2.2/jobs/runs/submit", body))["run_id"]
                run = await _finish(client, run_id, timeout=10)
            else:
                run = await _run_job(client, body)
            assert run["state"]["result_state"] == "TIMEDOUT"
            assert run["tasks"][0]["state"]["result_state"] == "TIMEDOUT"
            assert not _alive(int(marker.read_text()))

    asyncio.run(scenario())


@pytest.mark.error
@pytest.mark.parametrize("value,expected", [(None, None), (0, None), (7, 7)])
def test_task_without_timeout_has_no_limit(monkeypatch, local_app, value, expected):
    seen = []

    async def run_python_task(path, timeout_seconds=600, **options):
        seen.append(timeout_seconds)
        return docker_executor.ExecutionResult(exit_code=0, logs="")

    monkeypatch.setattr(docker_executor, "run_python_task", run_python_task)

    async def scenario():
        async with _client() as client:
            await _import(client, "/Shared/ok.py", "print('ok')\n")
            extra = {} if value is None else {"timeout_seconds": value}
            await _run_job(client, {"name": "t", "tasks": [_script("t", "/Shared/ok.py", **extra)]})

    asyncio.run(scenario())
    assert seen == [expected]


class _FakeContainers:
    """The part of the Docker client that a job needs. `wait` blocks until `stop`."""

    def __init__(self, start_fails=False):
        self.start_fails = start_fails
        self.calls = []
        self.existing = {}
        self.archives = []
        self.stopped = threading.Event()

    def create(self, image, name=None, **options):
        container = SimpleNamespace(
            name=name,
            start=self._start,
            put_archive=lambda path, data: self.archives.append(data),
            wait=self._wait,
            stop=lambda timeout=None: (self.calls.append("stop"), self.stopped.set()),
            logs=lambda **kwargs: b"log",
            remove=lambda force=False: (self.calls.append("remove"), self.existing.pop(name)),
        )
        self.existing[name] = container
        return container

    def _start(self):
        if self.start_fails:
            raise APIError("synthetic start error")

    def get(self, name):
        return self.existing[name]

    def _wait(self, timeout=None):
        assert self.stopped.wait(10), "nobody stopped the container"
        return {"StatusCode": 143}


@pytest.fixture
def fake_docker(monkeypatch, tmp_path):
    containers = _FakeContainers()
    monkeypatch.delenv("MINILAKE_JOB_EXECUTOR", raising=False)
    monkeypatch.delenv("HOSTNAME", raising=False)
    monkeypatch.setattr(docker_executor, "_get_client", lambda: SimpleNamespace(containers=containers))
    monkeypatch.setattr(settings, "data_dir", tmp_path)
    return containers


@pytest.mark.workflow
def test_container_that_does_not_start_is_removed(fake_docker):
    fake_docker.start_fails = True
    result = docker_executor._run_container_sync("image", ["sh"], {}, 1)
    assert "synthetic start error" in result.error
    assert fake_docker.calls == ["remove"] and fake_docker.existing == {}


@pytest.mark.workflow
def test_shutdown_stops_and_removes_running_containers(fake_docker, tmp_path):
    async def scenario():
        task = asyncio.create_task(docker_executor.run_python_task(str(tmp_path / "t.py"), timeout_seconds=None))
        await _wait_for(lambda: fake_docker.existing)
        await docker_executor.stop_all()
        assert fake_docker.calls == ["stop", "remove"] and fake_docker.existing == {}
        assert (await task).stopped is True

    asyncio.run(scenario())


@pytest.mark.crud
@pytest.mark.parametrize("relative", [True, False])
def test_container_mount_uses_the_paths_that_the_job_gets(monkeypatch, tmp_path, relative):
    """The default data folder is relative, and on macOS a temporary folder is behind a link."""
    monkeypatch.delenv("HOSTNAME", raising=False)
    monkeypatch.delenv("MINILAKE_DOCKER_VOLUME", raising=False)
    real = tmp_path.resolve() / "real"
    real.mkdir()
    link = tmp_path.resolve() / "link"
    link.symlink_to(real)
    if relative:
        monkeypatch.chdir(link)
        configured = type(settings)(data_dir="data").data_dir
    else:
        configured = link
    monkeypatch.setattr(settings, "data_dir", configured)

    volumes = docker_executor._resolve_volume_mount()

    assert configured.is_absolute()
    for path in {configured, configured.resolve()}:
        assert volumes[str(path)] == {"bind": str(path), "mode": "rw"}


def _server_env(tmp_path, **extra):
    (tmp_path / "extensions").mkdir(exist_ok=True)
    return {
        **os.environ,
        "MINILAKE_DATA_DIR": str(tmp_path / "data"),
        "MINILAKE_DUCKDB_EXTENSION_DIR": str(tmp_path / "extensions"),
        "MINILAKE_JOB_EXECUTOR": "subprocess",
        "MINILAKE_NOTEBOOK": "0",
        **extra,
    }


@pytest.mark.serial
@pytest.mark.parametrize("signal_number", [signal.SIGTERM, signal.SIGINT])
def test_server_stops_its_job_processes_at_shutdown(tmp_path, signal_number):
    marker, source = _slow_script(tmp_path)
    port = _free_port()
    command = [sys.executable, "-m", "minilake.cli", "--host", "127.0.0.1", "--port", str(port)]
    server = subprocess.Popen(
        command, env=_server_env(tmp_path, MINILAKE_PERSIST="1"), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    try:
        _wait_healthy(server, f"http://127.0.0.1:{port}")

        async def start_run():
            async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client:
                await _import(client, "/Shared/slow.py", source)
                await _post(client, "/api/2.2/jobs/runs/submit", {"tasks": [_script("t", "/Shared/slow.py")]})
                await _wait_for(marker.exists)

        asyncio.run(start_run())
        server.send_signal(signal_number)
        server.wait(timeout=8)
        assert not _alive(int(marker.read_text()))
        assert (tmp_path / "data" / "snapshot.json").exists()
    finally:
        _stop_minilake(server)


@pytest.mark.serial
def test_busy_https_port_leaves_no_child_process(tmp_path):
    """The lifespan must also clean up when the HTTPS server cannot start."""
    program = (
        "import sys\n"
        "from minilake import cli, notebook\n"
        "async def stop():\n    print('NOTEBOOK STOPPED', flush=True)\n"
        "async def start():\n    print('NOTEBOOK STARTED', flush=True)\n"
        "notebook.stop, notebook.start = stop, start\n"
        "sys.exit(cli.main())\n"
    )
    with socket.create_server(("127.0.0.1", 0)) as busy:
        result = subprocess.run(
            [sys.executable, "-c", program, "--port", str(_free_port()), "--tls"]
            + ["--https-port", str(busy.getsockname()[1])],
            env=_server_env(tmp_path, MINILAKE_NOTEBOOK="1"),
            capture_output=True,
            text=True,
            timeout=60,
        )
    assert result.returncode != 0
    # Without a start there is nothing to stop: the error can come before the end of the startup.
    assert "STARTED" not in result.stdout or "STOPPED" in result.stdout, result.stdout + result.stderr


# ============================================================================
# Updates with a wrong type, and cluster lifecycle
# ============================================================================


@pytest.mark.error
@pytest.mark.parametrize("mask", ["num_workers", "*"])
def test_cluster_update_with_a_wrong_type_changes_nothing(local_app, mask):
    async def scenario():
        async with _client() as client:
            body = {"spark_version": "14.3.x-scala2.12", "num_workers": 1}
            cluster_id = (await _post(client, "/api/2.1/clusters/create", body))["cluster_id"]

            async def update(cluster, update_mask, status):
                request = {"cluster_id": cluster_id, "update_mask": update_mask, "cluster": cluster}
                return await _post(client, "/api/2.1/clusters/update", request, status=status)

            error = await update({"num_workers": "many"}, mask, 400)
            assert error["error_code"] == "INVALID_PARAMETER_VALUE"
            await update({"policy_id": "none"}, "policy_id", 400)
            await update({"state": "BROKEN", "cluster_name": "new"}, "*", 200)
            (cluster,) = (await _get(client, "/api/2.1/clusters/list"))["clusters"]
            assert cluster["num_workers"] == 1 and "policy_id" not in cluster
            assert cluster["state"] != "BROKEN" and cluster["cluster_name"] == "new"

    asyncio.run(scenario())


@pytest.mark.error
@pytest.mark.parametrize(
    "path,key,bad",
    [("/api/2.0/sql/alerts", "alert", {"owner_user_name": 5}), ("/api/2.0/sql/queries", "query", {"id": 5})],
)
def test_update_with_mask_star_cannot_break_the_stored_object(local_app, path, key, bad):
    async def scenario():
        async with _client() as client:
            created = await _post(client, path, {key: {"display_name": "one"}})
            request = {key: {"display_name": "two", "lifecycle_state": "X", **bad}, "update_mask": "*"}
            response = await client.patch(f"{path}/{created['id']}", json=request)
            assert response.status_code in (200, 400), response.text
            (stored,) = (await _get(client, path))["results"]
            assert stored["id"] == created["id"] and stored["lifecycle_state"] == "ACTIVE"
            assert stored["owner_user_name"] == created["owner_user_name"]

    asyncio.run(scenario())


@pytest.mark.workflow
def test_resize_and_restart_do_not_start_a_stopped_cluster(local_app):
    async def scenario():
        async with _client() as client:
            body = {"spark_version": "14.3.x-scala2.12", "num_workers": 1}
            cluster_id = (await _post(client, "/api/2.1/clusters/create", body))["cluster_id"]
            cluster = clusters._state["clusters"][cluster_id]
            await _wait_for(lambda: cluster["state"] == "RUNNING")
            await _post(client, "/api/2.1/clusters/delete", {"cluster_id": cluster_id})
            await _wait_for(lambda: cluster["state"] == "TERMINATED")

            resize = {"cluster_id": cluster_id, "num_workers": 8}
            error = await _post(client, "/api/2.1/clusters/resize", resize, status=400)
            assert error["error_code"] == "INVALID_STATE"
            await _post(client, "/api/2.1/clusters/restart", {"cluster_id": cluster_id})
            await asyncio.sleep(0.2)
            assert cluster["state"] == "TERMINATED" and cluster["num_workers"] == 1
            assert cluster["last_restarted_time"] is None

    asyncio.run(scenario())


# ============================================================================
# Notebook proxy
# ============================================================================


def _proxy(monkeypatch, handler):
    monkeypatch.setattr(notebook, "_client", httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    monkeypatch.setattr(notebook, "_base_url", "http://127.0.0.1:9/jupyter")
    monkeypatch.setattr(notebook, "is_running", lambda: True)
    app = FastAPI()
    app.include_router(notebook.router, prefix="/jupyter")
    return app


@pytest.mark.workflow
@pytest.mark.parametrize(
    "target",
    [
        "/jupyter/api/contents/report%3Fold.ipynb",
        "/jupyter/api/contents/data%231.ipynb?a=1&a=2",
        "/jupyter/api/contents/50%25%20off.ipynb?name=a%26b",
        "/jupyter/",
    ],
)
def test_notebook_proxy_keeps_path_query_and_cookies(monkeypatch, target):
    seen = []

    async def body():
        yield b"ok"

    def handler(request):
        seen.append(request.url.raw_path.decode())
        return httpx.Response(
            200, headers=[("set-cookie", "a=1"), ("set-cookie", "b=2"), ("x-one", "1")], content=body()
        )

    app = _proxy(monkeypatch, handler)

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            return await client.get(target)

    response = asyncio.run(scenario())
    assert seen == [target]
    assert response.headers.get_list("set-cookie") == ["a=1", "b=2"]
    assert response.headers["x-one"] == "1" and response.content == b"ok"


@pytest.mark.workflow
def test_notebook_websocket_keeps_the_encoded_path(monkeypatch):
    import websockets
    from fastapi.testclient import TestClient

    seen = []

    def connect(target, **options):
        seen.append(target)
        raise OSError("not connected in this test")

    app = _proxy(monkeypatch, lambda request: httpx.Response(200))
    monkeypatch.setattr(websockets, "connect", connect)
    with contextlib.suppress(Exception):
        with TestClient(app).websocket_connect("/jupyter/terminals/websocket/a%3Fb?x=1&x=2") as socket_:
            socket_.receive()
    assert seen == ["ws://127.0.0.1:9/jupyter/terminals/websocket/a%3Fb?x=1&x=2"]


# ============================================================================
# Configuration
# ============================================================================


def _settings_in_new_process(tmp_path, **env):
    program = "from minilake.config import settings; print(settings.model_dump_json())"
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MINILAKE_")}
    result = subprocess.run(
        [sys.executable, "-c", program], env={**clean, **env}, cwd=tmp_path, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


@pytest.mark.workflow
def test_empty_environment_values_mean_the_default(tmp_path):
    """Compose files often pass `NAME=${NAME:-}`."""
    names = {f"MINILAKE_{name.upper()}" for name in type(settings).model_fields}
    names |= {"MINILAKE_PERSIST", "MINILAKE_MCP", "MINILAKE_TLS", "MINILAKE_NOTEBOOK", "MINILAKE_HOST"}
    names |= {"MINILAKE_CLUSTER_START_DELAY", "MINILAKE_CLUSTER_TERMINATE_DELAY"}
    defaults = _settings_in_new_process(tmp_path)
    assert _settings_in_new_process(tmp_path, **dict.fromkeys(names, "")) == defaults
    assert defaults["bind_host"] == "127.0.0.1"


@pytest.mark.workflow
@pytest.mark.parametrize(
    "env,expected",
    [
        ({"MINILAKE_HOST": "0.0.0.0"}, "0.0.0.0"),
        ({"MINILAKE_HOST": "0.0.0.0", "MINILAKE_BIND_HOST": "127.0.0.2"}, "127.0.0.2"),
        # The embedded notebooks get the server's URL in the same variable.
        ({"MINILAKE_HOST": "http://127.0.0.1:8000"}, "127.0.0.1"),
    ],
)
def test_minilake_host_is_the_bind_address(tmp_path, env, expected):
    assert _settings_in_new_process(tmp_path, **env)["bind_host"] == expected


@pytest.mark.workflow
def test_run_server_tells_jobs_its_real_port(monkeypatch):
    monkeypatch.setattr(settings, "port", 8000)
    monkeypatch.setattr(settings, "bind_host", "127.0.0.1")
    monkeypatch.delenv("MINILAKE_JOB_API_URL", raising=False)
    monkeypatch.setattr(cli.uvicorn, "run", lambda *args, **options: None)
    cli.run_server(app=object(), host="127.0.0.2", port=9123)
    assert docker_executor._job_api_env(in_container=False)["DATABRICKS_HOST"] == "http://127.0.0.1:9123"
    assert settings.bind_host == "127.0.0.2"


@pytest.mark.workflow
def test_certificate_is_made_again_for_other_names(tmp_path):
    pytest.importorskip("cryptography")
    cert, _ = tls.resolve_cert(None, None, tmp_path, ["localhost", "127.0.0.1"])
    first = cert.read_bytes()
    tls.resolve_cert(None, None, tmp_path, ["127.0.0.1", "localhost"])
    assert cert.read_bytes() == first
    tls.resolve_cert(None, None, tmp_path, ["localhost", "minilake.test"])
    assert cert.read_bytes() != first


@pytest.mark.error
def test_certificate_without_key_is_an_error(tmp_path):
    for cert, key in ((tmp_path / "a.crt", None), (None, tmp_path / "a.key")):
        with pytest.raises(ValueError, match="both"):
            tls.resolve_cert(cert, key, tmp_path / "certs", ["localhost"])
    assert not (tmp_path / "certs").exists()


# ============================================================================
# Test tooling
# ============================================================================


@pytest.mark.error
def test_dockerfile_version_limits_are_quoted():
    """Without quotes the shell reads `pytest>=8.0` as `pytest` with its output in a file."""
    for line in (REPO / "Dockerfile.test").read_text().splitlines():
        if ">=" in line and not line.lstrip().startswith("#"):
            assert '"' in line, line


@pytest.mark.workflow
@pytest.mark.parametrize(
    "run_exit,output,expected",
    [(1, "", 1), (0, "collected 3 items\\nt PASSED\\n", 0), (1, "collected 3 items\\nt FAILED\\n", 1)],
)
def test_docker_test_script_reports_the_result_of_pytest(tmp_path, run_exit, output, expected):
    docker = tmp_path / "bin" / "docker"
    docker.parent.mkdir()
    docker.write_text(
        f'#!/bin/bash\necho "$*" >> "{tmp_path}/calls"\n'
        f"case \"$*\" in *' run '*) printf '{output}'; exit {run_exit};; esac\nexit 0\n"
    )
    docker.chmod(0o755)
    env = {**os.environ, "PATH": f"{docker.parent}:{os.environ['PATH']}"}
    result = subprocess.run(
        ["bash", str(REPO / "scripts" / "run-tests-docker.sh")], cwd=tmp_path, env=env, capture_output=True, text=True
    )
    assert result.returncode == expected, result.stdout + result.stderr
    assert ("All tests passed" in result.stdout) is (expected == 0)
    assert " 91" not in result.stdout and "integer" not in result.stderr
    assert "down -v" in (tmp_path / "calls").read_text()
