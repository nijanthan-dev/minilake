"""Jobs with conditions, loops, jobs in jobs, alerts and repairs, through the real SDK.

Each task here runs in MiniLake itself, so no test needs Docker.
"""

import json
import time
from datetime import timedelta
from uuid import uuid4

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound
from databricks.sdk.errors.sdk import OperationFailed
from databricks.sdk.service import jobs, sql
from databricks.sdk.service.workspace import ImportFormat

State = jobs.RunResultState
Op = jobs.ConditionTaskOp


@pytest.fixture
def warehouse(workspace_client: WorkspaceClient) -> str:
    return workspace_client.warehouses.create(name="flow", cluster_size="Small").id


@pytest.fixture
def sql_file(workspace_client: WorkspaceClient, warehouse: str):
    """Make a SQL task from a text."""

    def make(text: str, **parameters: str) -> jobs.SqlTask:
        path = f"/Shared/flow-{uuid4().hex[:8]}.sql"
        workspace_client.workspace.upload(path, text.encode(), format=ImportFormat.AUTO, overwrite=True)
        return jobs.SqlTask(warehouse_id=warehouse, file=jobs.SqlTaskFile(path=path), parameters=parameters or None)

    return make


@pytest.fixture
def run(workspace_client: WorkspaceClient):
    """Run tasks as a new job, and return the finished run, also when it failed."""

    def start(*tasks: jobs.Task, parameters=None, **now) -> jobs.Run:
        definitions = [jobs.JobParameterDefinition(name=k, default=v) for k, v in (parameters or {}).items()]
        job = workspace_client.jobs.create(name="flow", tasks=list(tasks), parameters=definitions or None)
        return finished(workspace_client, workspace_client.jobs.run_now(job.job_id, **now).run_id)

    return start


def finished(client: WorkspaceClient, run_id: int) -> jobs.Run:
    try:
        client.jobs.wait_get_run_job_terminated_or_skipped(run_id, timeout=timedelta(seconds=60))
    except OperationFailed:
        pass
    return client.jobs.get_run(run_id)


def results(found: jobs.Run) -> dict:
    return {task.task_key: task.state.result_state for task in found.tasks}


def check(key: str, left: str, op: Op, right: str, **more) -> jobs.Task:
    return jobs.Task(task_key=key, condition_task=jobs.ConditionTask(op=op, left=left, right=right), **more)


def after(key: str, outcome=None) -> list:
    return [jobs.TaskDependency(task_key=key, outcome=outcome)]


@pytest.mark.workflow
def test_condition_chooses_the_branch(run):
    found = run(
        check("big", "{{job.parameters.rows}}", Op.GREATER_THAN, "10"),
        check("yes", "1", Op.EQUAL_TO, "1", depends_on=after("big", "true")),
        check("no", "1", Op.EQUAL_TO, "1", depends_on=after("big", "false")),
        check("after_no", "1", Op.EQUAL_TO, "1", depends_on=after("no"), run_if=jobs.RunIf.ALL_DONE),
        check("join", "1", Op.EQUAL_TO, "1", depends_on=after("yes") + after("no")),
        parameters={"rows": "5"},
        job_parameters={"rows": "50"},
    )
    assert results(found) == {
        "big": State.SUCCESS,
        "yes": State.SUCCESS,
        "no": State.EXCLUDED,
        "after_no": State.EXCLUDED,
        "join": State.SUCCESS,
    }
    assert found.state.result_state is State.SUCCESS
    assert found.tasks[0].condition_task.outcome == "true"
    assert (found.job_parameters[0].default, found.job_parameters[0].value) == ("5", "50")
    assert found.status.termination_details.code is jobs.TerminationCodeCode.SUCCESS


@pytest.mark.workflow
@pytest.mark.parametrize(
    ("left", "op", "right", "outcome"),
    [
        ("12.0", Op.EQUAL_TO, "12", "false"),
        ("12.0", Op.GREATER_THAN_OR_EQUAL, "12", "true"),
        ("a", Op.NOT_EQUAL, "b", "true"),
    ],
)
def test_condition_operators(run, left, op, right, outcome):
    assert run(check("c", left, op, right)).tasks[0].condition_task.outcome == outcome


@pytest.mark.error
def test_condition_needs_numbers(run):
    found = run(check("c", "many", Op.LESS_THAN, "10"))
    assert found.tasks[0].state.result_state is State.FAILED
    assert "many" in found.tasks[0].state.state_message
    assert found.status.termination_details.code is jobs.TerminationCodeCode.RUN_EXECUTION_ERROR


@pytest.mark.workflow
def test_for_each_runs_the_task_for_each_input(workspace_client, run, sql_file):
    table = f"loop_{uuid4().hex[:8]}"
    nested = jobs.Task(
        task_key="insert",
        sql_task=sql_file(f"INSERT INTO {table} VALUES (:n, :name)", n="{{input.n}}", name="{{input.name}}"),
    )
    inputs = json.dumps([{"n": 1, "name": "it's"}, {"n": 2, "name": "two"}, {"n": 3, "name": "three"}])
    found = run(
        jobs.Task(task_key="create", sql_task=sql_file(f"CREATE TABLE {table} (n INT, name STRING)")),
        jobs.Task(
            task_key="loop",
            depends_on=after("create"),
            for_each_task=jobs.ForEachTask(inputs=inputs, concurrency=2, task=nested),
        ),
        jobs.Task(task_key="read", depends_on=after("loop"), sql_task=sql_file(f"SELECT name FROM {table} ORDER BY n")),
    )
    assert found.state.result_state is State.SUCCESS
    loop = found.tasks[1]
    assert loop.for_each_task.stats.task_run_stats.succeeded_iterations == 3
    iterations = workspace_client.jobs.get_run(loop.run_id).iterations
    assert [i.task_key for i in iterations] == ["insert"] * 3
    logs = workspace_client.jobs.get_run_output(found.tasks[2].run_id).logs
    assert "it's" in logs and "three" in logs


@pytest.mark.error
def test_for_each_with_a_failed_iteration(run, sql_file):
    nested = jobs.Task(task_key="q", sql_task=sql_file("SELECT CAST(:v AS INT) + 1", v="{{input}}"))
    loop = jobs.ForEachTask(inputs='["1", "x"]', task=nested)
    found = run(jobs.Task(task_key="loop", for_each_task=loop))
    assert found.state.result_state is State.FAILED
    assert "1 of 2 iterations failed" in found.tasks[0].state.state_message


@pytest.mark.workflow
def test_job_in_a_job(workspace_client, run):
    child = workspace_client.jobs.create(
        name="child",
        parameters=[jobs.JobParameterDefinition(name="limit", default="1")],
        tasks=[check("c", "{{job.parameters.limit}}", Op.EQUAL_TO, "7")],
    ).job_id
    found = run(jobs.Task(task_key="call", run_job_task=jobs.RunJobTask(job_id=child, job_parameters={"limit": "7"})))
    assert found.state.result_state is State.SUCCESS
    output = workspace_client.jobs.get_run_output(found.tasks[0].run_id)
    child_run = workspace_client.jobs.get_run(output.run_job_output.run_id)
    assert (child_run.job_id, child_run.tasks[0].condition_task.outcome) == (child, "true")
    assert child_run.trigger is jobs.TriggerType.RUN_JOB_TASK


@pytest.mark.error
@pytest.mark.parametrize("limit, runs", [(None, 2), (10, 4)])
def test_a_job_that_runs_itself_ends(workspace_client, limit, runs):
    """The second run is above the default limit of one run at a time. With a higher limit, the depth ends it."""
    tasks = [check("c", "1", Op.EQUAL_TO, "1")]
    job_id = workspace_client.jobs.create(name="self", tasks=tasks, max_concurrent_runs=limit).job_id
    call = jobs.Task(task_key="again", run_job_task=jobs.RunJobTask(job_id=job_id))
    workspace_client.jobs.update(job_id, new_settings=jobs.JobSettings(tasks=[call]), fields_to_remove=["tasks/c"])
    found = finished(workspace_client, workspace_client.jobs.run_now(job_id).run_id)
    assert found.state.result_state is State.FAILED
    assert len(list(workspace_client.jobs.list_runs(job_id=job_id))) == runs


@pytest.mark.workflow
def test_alert_task_runs_a_v2_alert(workspace_client, run, warehouse):
    alert = workspace_client.alerts_v2.create_alert(
        sql.AlertV2(
            display_name="total is high",
            query_text="SELECT * FROM (VALUES (1), (2), (:extra)) t(n)",
            parameters=[sql.AlertV2Parameter(name="extra", value="3", type="INT")]
            if hasattr(sql, "AlertV2Parameter")
            else None,
            warehouse_id=warehouse,
            schedule=sql.CronSchedule(quartz_cron_schedule="0 0 8 * * ?", timezone_id="UTC"),
            evaluation=sql.AlertV2Evaluation(
                source=sql.AlertV2OperandColumn(name="n", aggregation=sql.Aggregation.SUM),
                comparison_operator=sql.ComparisonOperator.GREATER_THAN,
                threshold=sql.AlertV2Operand(value=sql.AlertV2OperandValue(double_value=50)),
            ),
        )
    )
    for extra, state in (("10", sql.AlertEvaluationState.OK), ("100", sql.AlertEvaluationState.TRIGGERED)):
        task = jobs.AlertTask(alert_id=alert.id, warehouse_id=warehouse, parameters={"extra": extra})
        found = run(jobs.Task(task_key="a", alert_task=task))
        assert found.state.result_state is State.SUCCESS, found.tasks[0].state.state_message
        assert workspace_client.alerts_v2.get_alert(alert.id).evaluation.state is state
        output = workspace_client.jobs.get_run_output(found.tasks[0].run_id).alert_output
        assert output.alert_state.value == state.value


@pytest.mark.workflow
def test_repair_runs_only_what_failed(workspace_client, run, sql_file):
    table = f"repair_{uuid4().hex[:8]}"
    found = run(
        check("ok", "1", Op.EQUAL_TO, "1"),
        jobs.Task(task_key="read", depends_on=after("ok"), sql_task=sql_file(f"SELECT * FROM {table}")),
        check("last", "1", Op.EQUAL_TO, "1", depends_on=after("read")),
    )
    assert results(found) == {"ok": State.SUCCESS, "read": State.FAILED, "last": None}
    warehouse = found.tasks[1].sql_task.warehouse_id
    workspace_client.statement_execution.execute_statement(f"CREATE TABLE {table} AS SELECT 1 AS n", warehouse)

    repair = workspace_client.jobs.repair_run(found.run_id, rerun_all_failed_tasks=True)
    again = finished(workspace_client, found.run_id)
    assert set(results(again).values()) == {State.SUCCESS}
    assert again.tasks[0].run_id == found.tasks[0].run_id and again.tasks[1].run_id != found.tasks[1].run_id
    assert (again.tasks[0].attempt_number, again.tasks[1].attempt_number) == (0, 1)
    original, latest = again.repair_history
    assert (original.type, original.state.result_state) == (jobs.RepairHistoryItemType.ORIGINAL, State.FAILED)
    assert (latest.type, latest.id, latest.state.result_state) == (
        jobs.RepairHistoryItemType.REPAIR,
        repair.response.repair_id,
        State.SUCCESS,
    )
    with pytest.raises(BadRequest, match="latest_repair_id"):
        workspace_client.jobs.repair_run(found.run_id, rerun_tasks=["ok"])
    with pytest.raises(BadRequest, match="no_such_task"):
        workspace_client.jobs.repair_run(
            found.run_id, rerun_tasks=["no_such_task"], latest_repair_id=repair.response.repair_id
        )


@pytest.mark.workflow
def test_run_only_some_tasks(run):
    found = run(check("a", "1", Op.EQUAL_TO, "1"), check("b", "1", Op.EQUAL_TO, "1", depends_on=after("a")), only=["b"])
    assert results(found) == {"b": State.SUCCESS}


@pytest.mark.workflow
def test_cancel_all_runs_of_a_job(workspace_client, sql_file):
    slow = sql_file("SELECT count(*) FROM range(300000000) a(i) WHERE i % 7 = 3")
    tasks = [jobs.Task(task_key="t0", sql_task=slow)]
    tasks += [jobs.Task(task_key=f"t{n}", sql_task=slow, depends_on=after(f"t{n - 1}")) for n in range(1, 40)]
    job_id = workspace_client.jobs.create(name="slow", tasks=tasks).job_id
    run_id = workspace_client.jobs.run_now(job_id).run_id
    time.sleep(0.3)
    running = workspace_client.jobs.get_run(run_id)
    assert len(running.tasks) == 40 and running.tasks[39].state.life_cycle_state is jobs.RunLifeCycleState.BLOCKED
    workspace_client.jobs.cancel_all_runs(job_id=job_id)
    assert finished(workspace_client, run_id).state.result_state is State.CANCELED


@pytest.mark.error
def test_wrong_flow_tasks_are_rejected(workspace_client, run):
    with pytest.raises(BadRequest, match="inputs"):
        loop = jobs.ForEachTask(inputs="", task=check("c", "1", Op.EQUAL_TO, "1"))
        run(jobs.Task(task_key="loop", for_each_task=loop))
    with pytest.raises(NotFound):
        workspace_client.jobs.cancel_all_runs(job_id=987654)
