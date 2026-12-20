"""Jobs: wrong requests, values that do not exist, and runs that stop before their end."""

import asyncio
import time
from types import SimpleNamespace

import httpx
import pytest

from minilake.errors import DatabricksError
from minilake.models.jobs import RunNowRequest, Task
from minilake.services import jobs, pipelines

OK = {"condition_task": {"op": "EQUAL_TO", "left": "1", "right": "1"}}
WRONG = {"condition_task": {"op": "EQUAL_TO", "left": "1", "right": "2"}}
SLOW = "SELECT count(*) FROM range(300000000) a(i) WHERE i % 7 = 3"


class Jobs:
    """The Jobs API as plain JSON, because the SDK cannot send a wrong request."""

    def __init__(self, client: httpx.Client):
        self.client = client
        self.warehouse = client.post("/api/2.0/sql/warehouses", json={"name": "edge"}).json()["id"]

    def call(self, path: str, body=None, status: int = 200, **query) -> dict:
        method = "GET" if body is None else "POST"
        answer = self.client.request(method, f"/api/2.2/jobs/{path}", json=body, params=query or None)
        assert answer.status_code == status, answer.text
        return answer.json()

    def create(self, *tasks: dict, **settings) -> int:
        tasks = [{"task_key": f"t{i}", **task} for i, task in enumerate(tasks)]
        return self.call("create", {"name": "edge", "tasks": tasks, **settings})["job_id"]

    def ended(self, run_id: int) -> dict:
        for _ in range(300):
            run = self.call("runs/get", run_id=run_id)
            if run["state"]["life_cycle_state"] in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
                return run
            time.sleep(0.1)
        raise AssertionError("The run did not end")

    def run(self, *tasks: dict, now=None, **settings) -> dict:
        job_id = self.create(*tasks, **settings)
        return self.ended(self.call("run-now", {"job_id": job_id, **(now or {})})["run_id"])

    def sql_file(self, text: str) -> dict:
        self.client.post("/api/2.0/workspace-files/import-file/edge.sql?overwrite=true", content=text.encode())
        return {"sql_task": {"warehouse_id": self.warehouse, "file": {"path": "/edge.sql"}}}


@pytest.fixture
def api(minilake_server):
    with httpx.Client(base_url=minilake_server, timeout=30) as client:
        yield Jobs(client)


def why(run: dict, task: int = 0) -> str:
    return run["tasks"][task]["state"].get("state_message") or ""


def outcomes(run: dict) -> list:
    return [task["state"].get("result_state") for task in run["tasks"]]


@pytest.mark.error
@pytest.mark.parametrize(
    "task, message",
    [
        ({"condition_task": {"op": "EQUAL_TO", "left": "1"}}, "condition_task.right is required"),
        ({"for_each_task": {"inputs": "[1]", "task": {}}}, "needs inputs, and a task with a task_key"),
        (
            {"for_each_task": {"inputs": "[1]", "task": {"task_key": "b", "for_each_task": {"inputs": "[1]"}}}},
            "cannot have another one inside",
        ),
        ({"run_job_task": {}}, "run_job_task.job_id is required"),
        ({"alert_task": {"warehouse_id": "x"}}, "alert_task.alert_id is required"),
        ({"pipeline_task": {}}, "pipeline_task.pipeline_id is required"),
        ({"notebook_task": {"notebook_path": "/a", "source": "GIT"}}, "the job has no git_source"),
        ({"dbt_task": {"commands": []}}, "dbt_task.commands is required"),
    ],
)
def test_a_wrong_task_is_refused(api, task, message):
    body = {"name": "wrong", "tasks": [{"task_key": "a", **task}]}
    assert message in api.call("create", body, 400)["message"]
    good = api.create(OK)
    assert message in api.call("reset", {"job_id": good, "new_settings": body}, 400)["message"]
    assert api.call("get", job_id=good)["settings"]["name"] == "edge"


@pytest.mark.error
@pytest.mark.parametrize(
    "task, message",
    [
        ({"condition_task": {"op": "LIKE", "left": "1", "right": "1"}}, "is not one of EQUAL_TO"),
        ({"for_each_task": {"inputs": "[1", "task": {"task_key": "b", **OK}}}, "is not a JSON array"),
        ({"for_each_task": {"inputs": "{}", "task": {"task_key": "b", **OK}}}, "must be a JSON array"),
        ({"for_each_task": {"inputs": str([0] * 5001), "task": {"task_key": "b", **OK}}}, "5000 is the maximum"),
        ({"run_job_task": {"job_id": 987654}}, "Job 987654 not found"),
        ({"run_job_task": {"job_id": "x"}}, "job_id"),
        ({"alert_task": {"alert_id": "none"}}, "Alert 'none' does not exist"),
        ({"sql_task": {"warehouse_id": "its id"}}, "must name one of: file, query, alert, dashboard"),
        ({"sql_task": {"warehouse_id": "its id", "file": {"path": "/no.sql"}}}, "'/no.sql' not found"),
        ({"spark_python_task": {"python_file": "/no.py"}}, "'/no.py' not found"),
        ({"pipeline_task": {"pipeline_id": "none"}}, "'none' does not exist"),
        (WRONG | {"condition_task": {"op": "EQUAL_TO", "left": "{{tasks.x.values.y}}", "right": ""}}, "did not set"),
    ],
)
def test_a_task_that_cannot_run_fails_with_the_reason(api, task, message):
    if "sql_task" in task:
        task = {"sql_task": {**task["sql_task"], "warehouse_id": api.warehouse}}
    run = api.run(task)
    assert (run["state"]["result_state"], outcomes(run)) == ("FAILED", ["FAILED"])
    assert message in why(run)


@pytest.mark.workflow
def test_values_of_the_run(api):
    def same(left: str, right: str, **more) -> dict:
        return {"condition_task": {"op": "EQUAL_TO", "left": left, "right": right}, **more}

    run = api.run(
        same("{{job.name}} {{job.start_time.iso_date}}", f"edge {time.strftime('%Y-%m-%d', time.gmtime())}"),
        same("{{tasks.t0.result_state}}", "success", depends_on=[{"task_key": "t0"}]),
        same("{{job.run_id}} {{run_id}}", "{{run_id}} {{job.run_id}}"),
        same("{{job.id}}", "{{job_id}}"),
        # A reference that does not exist stays as it is.
        same("{{no.such.reference}}", "{{no.such.reference}}"),
        same("{{job.parameters.day}}", "monday"),
        parameters=[{"name": "day", "default": "monday"}],
    )
    assert [task["condition_task"]["outcome"] for task in run["tasks"]] == ["true"] * 6
    assert run["tasks"][4]["condition_task"]["left"] == "{{no.such.reference}}"
    assert run["tasks"][3]["condition_task"]["left"] == str(run["job_id"])


@pytest.mark.workflow
def test_the_input_of_an_iteration_can_have_fields(api):
    inner = {"condition_task": {"op": "EQUAL_TO", "left": "{{input.city.name}}", "right": "Oslo"}, "task_key": "in"}
    inputs = '[{"city": {"name": "Oslo"}}, {"city": "Rome"}]'
    run = api.run({"for_each_task": {"inputs": inputs, "task": inner, "concurrency": 2}})
    found = api.call("runs/get", run_id=run["tasks"][0]["run_id"])["iterations"]
    assert [one["state"].get("result_state") for one in found] == ["SUCCESS", "FAILED"]
    assert "no 'city.name'" in found[1]["state"]["state_message"]
    one = api.call("runs/get", run_id=found[0]["run_id"])
    assert one["tasks"][0]["condition_task"]["left"] == "Oslo"


@pytest.mark.workflow
@pytest.mark.parametrize(
    "run_if, expected",
    [
        ("ALL_SUCCESS", None),
        ("ALL_DONE", "SUCCESS"),
        ("AT_LEAST_ONE_SUCCESS", "SUCCESS"),
        ("ALL_FAILED", None),
        ("AT_LEAST_ONE_FAILED", "SUCCESS"),
        ("NONE_FAILED", None),
    ],
)
def test_run_if_after_one_success_and_one_failure(api, run_if, expected):
    bad = {"run_job_task": {"job_id": 987654}}
    last = {**OK, "run_if": run_if, "depends_on": [{"task_key": "t0"}, {"task_key": "t1"}]}
    run = api.run(OK, bad, last)
    assert outcomes(run) == ["SUCCESS", "FAILED", expected]
    if expected is None:
        assert run["tasks"][2]["state"]["life_cycle_state"] == "SKIPPED"


@pytest.mark.workflow
def test_a_cancel_stops_the_job_inside_too(api):
    # Each query is short, because a query blocks the server until its end.
    inner = {"task_key": "in", **api.sql_file("SELECT count(*) FROM range(10000000) a(i) WHERE i % 7 = 3")}
    many = {"for_each_task": {"inputs": str(list(range(3000))), "task": inner}}
    child = api.create(many)
    parent = api.create({"run_job_task": {"job_id": child}}, many)
    run_id = api.call("run-now", {"job_id": parent})["run_id"]
    while not api.call("runs/list", job_id=child).get("runs"):
        time.sleep(0.05)
    assert "still active" in api.call("runs/delete", {"run_id": run_id}, 400)["message"]
    assert "still active" in api.call("runs/repair", {"run_id": run_id, "rerun_all_failed_tasks": True}, 400)["message"]
    assert [run["run_id"] for run in api.call("runs/list", active_only=True, job_id=parent)["runs"]] == [run_id]
    assert not api.call("runs/list", completed_only=True, job_id=parent).get("runs")
    api.call("runs/cancel", {"run_id": run_id})
    assert outcomes(api.ended(run_id)) == ["CANCELED", "CANCELED"]
    inside = api.ended(api.call("runs/list", job_id=child)["runs"][0]["run_id"])
    assert inside["state"]["result_state"] == "CANCELED"
    assert inside["status"]["termination_details"]["code"] == "USER_CANCELED"


@pytest.mark.error
def test_a_job_has_a_time_limit(api):
    slow = api.sql_file(SLOW)
    run = api.run(
        *[{**slow, "depends_on": [{"task_key": f"t{i - 1}"}] if i else []} for i in range(30)], timeout_seconds=1
    )
    assert run["state"]["result_state"] == "TIMEDOUT"
    assert outcomes(run)[-1] == "TIMEDOUT"


@pytest.mark.crud
def test_runs_in_a_list(api):
    first = api.run(OK)
    second = api.run(OK)
    body = {"run_name": "once", "tasks": [{"task_key": "a", **OK}]}
    once = api.ended(api.call("runs/submit", body)["run_id"])

    def listed(**query) -> list:
        return [run["run_id"] for run in api.call("runs/list", **query).get("runs") or []]

    assert listed() == [once["run_id"], second["run_id"], first["run_id"]]
    assert listed(run_type="SUBMIT_RUN") == [once["run_id"]]
    assert listed(run_type="JOB_RUN", job_id=first["job_id"]) == [first["run_id"]]
    assert listed(start_time_from=once["start_time"] + 1) == []
    assert listed(start_time_to=first["start_time"] - 1) == []
    assert listed(active_only=True) == []
    assert "cannot both be true" in api.call("runs/list", None, 400, active_only=True, completed_only=True)["message"]
    page = api.call("runs/list", limit=2)
    assert page["has_more"]
    assert [run["run_id"] for run in api.call("runs/list", page_token=page["next_page_token"])["runs"]] == [
        first["run_id"]
    ]


@pytest.mark.error
def test_runs_that_do_not_exist(api):
    for path in ("runs/cancel", "runs/delete", "runs/repair"):
        assert "Run 1 not found" in api.call(path, {"run_id": 1}, 404)["message"]
    for path in ("runs/get", "runs/get-output", "runs/export"):
        assert "Run 1 not found" in api.call(path, None, 404, run_id=1)["message"]
    for path, body in (("run-now", {"job_id": 1}), ("delete", {"job_id": 1}), ("update", {"job_id": 1})):
        assert "Job 1 not found" in api.call(path, body, 404)["message"]
    assert "is required" in api.call("runs/cancel-all", {}, 400)["message"]
    job = api.create(OK)
    assert "no task 'x'" in api.call("run-now", {"job_id": job, "only": ["x"]}, 400)["message"]


@pytest.mark.error
def test_a_repair_needs_something_to_repair(api):
    run = api.run(OK)

    def repair(status: int, **body) -> str:
        return api.call("runs/repair", {"run_id": run["run_id"], **body}, status).get("message", "")

    assert "must select a task" in repair(400, rerun_all_failed_tasks=True)
    assert "no task 'x'" in repair(400, rerun_tasks=["x"])
    assert "must be left out" in repair(400, rerun_tasks=["t0"], latest_repair_id=5)
    repair_id = api.call("runs/repair", {"run_id": run["run_id"], "rerun_tasks": ["t0"]})["repair_id"]
    api.ended(run["run_id"])
    assert "latest_repair_id must be" in repair(400, rerun_tasks=["t0"])
    api.call("delete", {"job_id": run["job_id"]})
    assert "not found" in repair(404, rerun_tasks=["t0"], latest_repair_id=repair_id)


@pytest.mark.crud
def test_an_update_can_remove_fields(api):
    job = api.create(OK, OK, description="old", tags={"a": "b"})
    api.call("update", {"job_id": job, "fields_to_remove": ["description", "tasks/t1", "tasks/none", "nothing"]})
    settings = api.call("get", job_id=job)["settings"]
    assert [task["task_key"] for task in settings["tasks"]] == ["t0"]
    assert "description" not in settings and settings["tags"] == {"a": "b"}
    api.call("reset", {"job_id": job, "new_settings": {"name": "new", "tasks": [{"task_key": "z", **OK}]}})
    assert api.call("get", job_id=job)["settings"]["name"] == "new"


@pytest.mark.error
def test_a_dashboard_task_names_the_widget_that_failed(api):
    task = {"sql_task": {"warehouse_id": api.warehouse, "dashboard": {"dashboard_id": "none"}}}
    assert "none" in why(api.run(task))
    query = api.client.post("/api/2.0/sql/queries", json={"query": {"display_name": "q", "query_text": "SELECT 1"}})
    alert = {"display_name": "a", "query_id": query.json()["id"], "condition": {"op": "EQUAL", "operand": {}}}
    made = api.client.post("/api/2.0/sql/alerts", json={"alert": alert}).json()
    api.client.delete(f"/api/2.0/sql/queries/{query.json()['id']}")
    run = api.run({"sql_task": {"warehouse_id": api.warehouse, "alert": {"alert_id": made["id"]}}})
    assert outcomes(run) == ["FAILED"]


@pytest.mark.crud
def test_the_parameters_of_a_wheel():
    """`run-now` replaces the values of the task, and a plain list has no names."""

    def merged(wheel: dict, defaults=None, **now) -> tuple:
        task = Task(task_key="w", python_wheel_task={"package_name": "p", "entry_point": "e", **wheel})
        found, argv = jobs._with_run_parameters(task, defaults or {}, RunNowRequest(job_id=1, **now))
        assert argv == []
        return found.python_wheel_task.parameters, found.python_wheel_task.named_parameters

    named = {"named_parameters": {"a": "1", "b": "1"}}
    assert merged(named, {"b": "2", "c": "2"}, job_parameters={"c": "3"}) == (None, {"a": "1", "b": "2", "c": "3"})
    assert merged(named, python_named_params={"a": "9"}) == (None, {"a": "9", "b": "1"})
    assert merged({"parameters": ["x"]}, {"b": "2"}) == (["x"], {})
    assert merged(named, python_params=["y"]) == (["y"], None)


@pytest.mark.crud
def test_the_libraries_of_a_task():
    libraries = [
        {"pypi": {"package": "one", "repo": "https://example.com/simple"}},
        {"pypi": {"package": "two", "repo": "https://example.com/simple"}},
        {"maven": {"coordinates": "a:b:1"}},
        {"whl": "/Workspace/x.whl"},
    ]
    task = Task(task_key="t", libraries=libraries)
    assert jobs._pypi_libraries(task) == (["one", "two"], ["https://example.com/simple"])
    assert jobs._maven_packages(task) == ["a:b:1"]
    assert jobs._maven_packages(Task(task_key="t")) is None


@pytest.mark.workflow
@pytest.mark.parametrize("end, expected", [("stop", "CANCELED"), ("time", "TIMEDOUT"), ("fail", "FAILED")])
def test_a_pipeline_task_ends_with_its_update(monkeypatch, end, expected):
    """A cancel or a timeout of the task stops the update."""

    async def run() -> jobs._Outcome:
        stopped = asyncio.Event()
        record = {"update_id": "u", "state": "RUNNING"}

        async def work() -> None:
            if end == "fail":
                record["state"] = "FAILED"
                return
            await stopped.wait()
            record["state"] = "CANCELED"

        async def start(pipeline_id: str, body: dict) -> SimpleNamespace:
            assert (pipeline_id, body) == ("p", {"full_refresh": True, "cause": "JOB_TASK"})
            handle = SimpleNamespace(stop=stopped.set)
            return SimpleNamespace(task=asyncio.create_task(work()), record=record, handle=handle)

        monkeypatch.setattr(pipelines, "start", start)
        monkeypatch.setattr(pipelines, "report", lambda *_: ("the log", "the reason"))
        monkeypatch.setitem(jobs._stop_handles, 5, SimpleNamespace(stopped=end == "stop"))
        token = jobs._current_run.set({"run_id": 5})
        try:
            limit = 1 if end == "time" else None
            pipeline = {"pipeline_id": "p", "full_refresh": True}
            return await jobs._execute_pipeline_task(
                Task(task_key="t", pipeline_task=pipeline, timeout_seconds=limit), None
            )
        finally:
            jobs._current_run.reset(token)

    outcome = asyncio.run(run())
    assert outcome.result_state.value == expected
    assert outcome.logs == "the log"
    if end == "fail":
        assert outcome.message == "The update u failed. the reason"


@pytest.mark.error
def test_a_pipeline_task_without_a_pipeline():
    with pytest.raises(DatabricksError, match="needs a pipeline_id"):
        asyncio.run(jobs._execute_pipeline_task(Task(task_key="t", pipeline_task={}), None))
