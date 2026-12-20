"""Jobs that start by themselves, retries, and the queue of a job, through the real SDK.

Each task here runs in MiniLake itself, so no test needs Docker.
"""

import io
import time
from uuid import uuid4

import pytest
import requests
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound
from databricks.sdk.errors.platform import NotImplemented
from databricks.sdk.service import catalog, jobs, sql
from databricks.sdk.service.workspace import ImportFormat

State, Life, Why = jobs.RunResultState, jobs.RunLifeCycleState, jobs.TriggerType
PAUSED = jobs.PauseStatus.PAUSED
EACH_SECOND = jobs.CronSchedule(quartz_cron_expression="* * * * * ?", timezone_id="UTC")
OK = jobs.Task(task_key="ok", condition_task=jobs.ConditionTask(op=jobs.ConditionTaskOp.EQUAL_TO, left="1", right="1"))


def until(find, seconds: float = 20):
    """Wait for a value that counts as true."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if found := find():
            return found
        time.sleep(0.1)
    raise AssertionError("It did not happen in time")


@pytest.fixture
def new_job(workspace_client: WorkspaceClient):
    """Make jobs, and delete them after the test so that they start no more runs."""
    made = []

    def make(*tasks: jobs.Task, **settings) -> int:
        job_id = workspace_client.jobs.create(name="triggered", tasks=list(tasks or (OK,)), **settings).job_id
        made.append(job_id)
        return job_id

    yield make
    for job_id in made:
        try:
            workspace_client.jobs.delete(job_id)
        except NotFound:
            pass


@pytest.fixture
def runs(workspace_client: WorkspaceClient):
    """The runs of a job, oldest first."""

    def find(job_id: int, ended: bool = True) -> list[jobs.BaseRun]:
        found = list(workspace_client.jobs.list_runs(job_id=job_id, completed_only=ended, expand_tasks=True))
        return sorted(found, key=lambda run: run.run_id)

    return find


@pytest.fixture
def warehouse(workspace_client: WorkspaceClient) -> str:
    return workspace_client.warehouses.create(name=f"t-{uuid4().hex[:8]}", cluster_size="Small").id


@pytest.fixture
def space(workspace_client: WorkspaceClient):
    """A schema with a managed volume: (catalog, schema, path of the volume)."""
    name = f"trig_{uuid4().hex[:8]}"
    workspace_client.catalogs.create(name=name)
    workspace_client.schemas.create(name="s", catalog_name=name)
    workspace_client.volumes.create(name, "s", "v", catalog.VolumeType.MANAGED)
    yield name, "s", f"/Volumes/{name}/s/v"
    workspace_client.catalogs.delete(name, force=True)


@pytest.fixture
def run_sql(workspace_client: WorkspaceClient, warehouse: str):
    def run(text: str):
        done = workspace_client.statement_execution.execute_statement(statement=text, warehouse_id=warehouse)
        assert done.status.state is sql.StatementState.SUCCEEDED, done.status.error
        return done.result.data_array if done.result else None

    return run


def sql_task(client: WorkspaceClient, warehouse: str, text: str, key: str = "q", **more) -> jobs.Task:
    path = f"/Shared/trigger-{uuid4().hex[:8]}.sql"
    client.workspace.upload(path, text.encode(), format=ImportFormat.AUTO, overwrite=True)
    parameters = more.pop("parameters", None)
    task = jobs.SqlTask(warehouse_id=warehouse, file=jobs.SqlTaskFile(path=path), parameters=parameters)
    return jobs.Task(task_key=key, sql_task=task, **more)


def settings_of(job_id: int, client: WorkspaceClient) -> dict:
    found = requests.get(f"{client.config.host}/_minilake/jobs/triggers", timeout=10).json()["triggers"]
    return next(entry for entry in found if entry["job_id"] == job_id)


@pytest.mark.workflow
def test_schedule_starts_runs_until_it_is_paused(workspace_client: WorkspaceClient, new_job, runs):
    job_id = new_job(schedule=EACH_SECOND)
    found = until(lambda: len(runs(job_id)) >= 2 and runs(job_id))
    assert {run.trigger for run in found} == {Why.PERIODIC}
    assert found[0].state.result_state is State.SUCCESS
    assert settings_of(job_id, workspace_client)["next_time"] > 0

    paused = jobs.CronSchedule(quartz_cron_expression="* * * * * ?", timezone_id="UTC", pause_status=PAUSED)
    workspace_client.jobs.update(job_id, new_settings=jobs.JobSettings(schedule=paused))
    time.sleep(1)  # a run can start at the time of the update
    count = len(runs(job_id, ended=False))
    time.sleep(2.5)
    assert len(runs(job_id, ended=False)) == count
    assert workspace_client.jobs.get(job_id).settings.schedule.pause_status is PAUSED


@pytest.mark.workflow
def test_periodic_trigger_waits_for_its_interval(workspace_client: WorkspaceClient, new_job, runs):
    unit = jobs.PeriodicTriggerConfigurationTimeUnit.HOURS
    job_id = new_job(trigger=jobs.TriggerSettings(periodic=jobs.PeriodicTriggerConfiguration(interval=2, unit=unit)))
    state = until(lambda: settings_of(job_id, workspace_client).get("next_time"))
    assert 7100 < state / 1000 - time.time() <= 7200
    assert runs(job_id, ended=False) == []


@pytest.mark.workflow
def test_file_arrival(workspace_client: WorkspaceClient, new_job, runs, space):
    volume = space[2]
    workspace_client.files.upload(f"{volume}/in/old.json", io.BytesIO(b"{}"))
    task = jobs.Task(
        task_key="where",
        condition_task=jobs.ConditionTask(
            op=jobs.ConditionTaskOp.EQUAL_TO, left="{{job.trigger.file_arrival.location}}", right=f"{volume}/in/"
        ),
    )
    arrival = jobs.FileArrivalTriggerConfiguration(url=f"{volume}/in/")
    job_id = new_job(task, trigger=jobs.TriggerSettings(file_arrival=arrival))
    time.sleep(1.5)
    assert runs(job_id, ended=False) == [], "a file from before the trigger must not start a run"

    workspace_client.files.upload(f"{volume}/in/sub/new.json", io.BytesIO(b"{}"))
    (run,) = until(lambda: runs(job_id))
    assert run.trigger is Why.FILE_ARRIVAL
    assert run.tasks[0].condition_task.outcome == "true"

    workspace_client.files.upload(f"{volume}/in/sub/new.json", io.BytesIO(b"{ }"), overwrite=True)
    workspace_client.files.upload(f"{volume}/in/_temporary/part.json", io.BytesIO(b"{}"))
    time.sleep(1.5)
    assert len(runs(job_id, ended=False)) == 1, "new content of an old file, and hidden files, do not count"


@pytest.mark.workflow
def test_table_update(workspace_client: WorkspaceClient, new_job, runs, space, run_sql):
    schema = ".".join(space[:2])
    for name in ("a", "b"):
        run_sql(f"CREATE TABLE {schema}.{name} (id INT)")
    names = [f"{schema}.a", f"{schema}.b"]

    def job(condition: jobs.Condition) -> int:
        update = jobs.TableUpdateTriggerConfiguration(table_names=names, condition=condition)
        return new_job(trigger=jobs.TriggerSettings(table_update=update))

    one, both = job(jobs.Condition.ANY_UPDATED), job(jobs.Condition.ALL_UPDATED)
    time.sleep(1.5)
    run_sql(f"SELECT * FROM {schema}.a")
    time.sleep(1)
    assert runs(one, ended=False) == [], "a table that is only read is not updated"

    run_sql(f"INSERT INTO {schema}.a VALUES (1)")
    assert until(lambda: runs(one))[0].trigger is Why.TABLE
    assert runs(both, ended=False) == []
    run_sql(f"UPDATE {schema}.b SET id = 2")
    assert until(lambda: runs(both))[0].trigger is Why.TABLE


@pytest.mark.workflow
def test_a_job_starts_after_another_job(workspace_client: WorkspaceClient, new_job, runs):
    first = new_job()
    monitored = jobs.JobCompletionTriggerConfigurationMonitoredJob(workspace_id="0", job_id=str(first))
    second = new_job(
        triggers=[jobs.TriggerConfiguration(job_completion=jobs.JobCompletionTriggerConfiguration(jobs=[monitored]))]
    )
    time.sleep(1)
    workspace_client.jobs.run_now_and_wait(first)
    assert until(lambda: runs(second))[0].trigger is Why.JOB_COMPLETION


@pytest.mark.workflow
def test_several_triggers_with_parameters(workspace_client: WorkspaceClient, new_job, runs, space):
    task = jobs.Task(
        task_key="which",
        condition_task=jobs.ConditionTask(
            op=jobs.ConditionTaskOp.EQUAL_TO, left="{{job.parameters.from}}", right="files"
        ),
    )
    job_id = new_job(
        task,
        parameters=[jobs.JobParameterDefinition(name="from", default="a person")],
        triggers=[
            jobs.TriggerConfiguration(
                schedule=jobs.CronTriggerConfiguration(quartz_cron_expression="* * * * * ?", timezone_id="UTC"),
                pause_status=PAUSED,
            ),
            jobs.TriggerConfiguration(
                file_arrival=jobs.FileArrivalTriggerConfiguration(url=space[2]),
                overrides=jobs.TriggerConfigurationOverrides(job_parameters={"from": "files"}),
            ),
        ],
    )
    time.sleep(1.5)
    workspace_client.files.upload(f"{space[2]}/one.txt", io.BytesIO(b"1"))
    (run,) = until(lambda: runs(job_id))
    assert (run.trigger, run.tasks[0].condition_task.outcome) == (Why.FILE_ARRIVAL, "true")


@pytest.mark.workflow
def test_sql_condition(workspace_client: WorkspaceClient, new_job, runs, space, run_sql, warehouse):
    table = f"{space[0]}.s.backlog"
    run_sql(f"CREATE TABLE {table} (id INT)")

    def schedule(text: str, mode: jobs.SqlConditionTriggerMode) -> jobs.CronSchedule:
        query = workspace_client.queries.create(
            query=sql.CreateQueryRequestQuery(
                display_name=f"c-{uuid4().hex[:8]}", query_text=text, warehouse_id=warehouse
            )
        )
        condition = jobs.SqlConditionConfiguration(warehouse_id=warehouse, sql_query_id=query.id, trigger_mode=mode)
        return jobs.CronSchedule("* * * * * ?", "UTC", sql_condition=condition)

    Mode = jobs.SqlConditionTriggerMode
    rows = new_job(schedule=schedule(f"SELECT id FROM {table}", Mode.QUERY_RETURNS_ROWS))
    value = new_job(schedule=schedule(f"SELECT count(*) FROM {table}", Mode.RESULT_VALUE_CHANGES))
    time.sleep(3)
    assert runs(rows, ended=False) == runs(value, ended=False) == []
    run_sql(f"INSERT INTO {table} VALUES (1)")
    until(lambda: runs(rows))
    until(lambda: runs(value))
    time.sleep(2)
    assert len(runs(value, ended=False)) == 1, "the value changed once"


@pytest.mark.workflow
def test_continuous_job_runs_again_until_it_is_paused(workspace_client: WorkspaceClient, new_job, runs):
    job_id = new_job(continuous=jobs.Continuous())
    found = until(lambda: len(runs(job_id)) >= 3 and runs(job_id))
    assert {run.trigger for run in found} == {Why.CONTINUOUS}
    ends = [(run.start_time, run.end_time) for run in found]
    assert all(end <= start for (_, end), (start, _) in zip(ends, ends[1:], strict=False)), "one run at a time"
    workspace_client.jobs.update(job_id, new_settings=jobs.JobSettings(continuous=jobs.Continuous(pause_status=PAUSED)))
    time.sleep(1)
    count = len(runs(job_id, ended=False))
    time.sleep(1.5)
    assert len(runs(job_id, ended=False)) == count


@pytest.mark.workflow
def test_continuous_job_waits_longer_after_a_failure(workspace_client: WorkspaceClient, new_job, runs, warehouse):
    job_id = new_job(sql_task(workspace_client, warehouse, "SELECT * FROM no_such_table"), continuous=jobs.Continuous())
    until(lambda: runs(job_id))
    time.sleep(3)
    assert len(runs(job_id, ended=False)) == 1


@pytest.mark.workflow
def test_retries_until_the_task_succeeds(workspace_client: WorkspaceClient, new_job, space, run_sql, warehouse):
    table = f"{space[0]}.s.late"
    task = sql_task(
        workspace_client, warehouse, f"SELECT * FROM {table}", max_retries=20, min_retry_interval_millis=400
    )
    run_id = workspace_client.jobs.run_now(new_job(task)).run_id

    def waiting() -> bool:
        found = workspace_client.jobs.get_run(run_id).tasks
        return bool(found) and found[0].state.life_cycle_state is Life.WAITING_FOR_RETRY

    until(waiting)
    run_sql(f"CREATE TABLE {table} (id INT)")
    run = until(lambda: (r := workspace_client.jobs.get_run(run_id)).end_time and r)
    (last,) = run.tasks
    assert (run.state.result_state, last.attempt_number > 0) == (State.SUCCESS, True)


@pytest.mark.workflow
def test_retries_end_with_the_last_failure(workspace_client: WorkspaceClient, new_job, warehouse, runs):
    broken = sql_task(workspace_client, warehouse, "SELECT * FROM no_such_table", max_retries=2)
    job_id = new_job(broken)
    run_id = workspace_client.jobs.run_now(job_id).run_id
    (run,) = until(lambda: runs(job_id))
    (task,) = run.tasks
    assert (run.run_id, task.attempt_number, task.state.result_state) == (run_id, 2, State.FAILED)
    # Each try has its own run, and the output of the first one is still there.
    first = workspace_client.jobs.get_run_output(task.run_id - 2)
    assert "no_such_table" in first.error
    assert workspace_client.jobs.get_run(task.run_id - 2).tasks[0].attempt_number == 0


@pytest.mark.workflow
def test_cancel_ends_the_wait_for_a_retry(workspace_client: WorkspaceClient, new_job, warehouse):
    broken = sql_task(
        workspace_client, warehouse, "SELECT * FROM no_such_table", max_retries=-1, min_retry_interval_millis=60_000
    )
    run_id = workspace_client.jobs.run_now(new_job(broken)).run_id
    until(lambda: (t := workspace_client.jobs.get_run(run_id).tasks) and t[0].attempt_number == 1)
    workspace_client.jobs.cancel_run(run_id)
    run = until(lambda: (r := workspace_client.jobs.get_run(run_id)).end_time and r, 5)
    assert run.state.result_state is State.CANCELED


@pytest.mark.workflow
def test_retries_in_a_loop(workspace_client: WorkspaceClient, new_job, warehouse, runs):
    nested = sql_task(workspace_client, warehouse, "SELECT * FROM no_such_table", key="n", max_retries=1)
    loop = jobs.Task(task_key="loop", for_each_task=jobs.ForEachTask(inputs="[1, 2]", task=nested))
    job_id = new_job(loop)
    workspace_client.jobs.run_now(job_id)
    (run,) = until(lambda: runs(job_id))
    iterations = workspace_client.jobs.get_run(run.tasks[0].run_id).iterations
    assert [i.attempt_number for i in iterations] == [1, 1]


# A task that runs until the test cancels it: it waits for a retry that comes after an hour.
def waiting_task(client: WorkspaceClient, warehouse: str) -> jobs.Task:
    text = "SELECT * FROM no_such_table"
    return sql_task(client, warehouse, text, max_retries=1, min_retry_interval_millis=3_600_000)


@pytest.mark.workflow
def test_a_run_above_the_limit_is_skipped(workspace_client: WorkspaceClient, new_job, warehouse):
    job_id = new_job(waiting_task(workspace_client, warehouse))
    first, second = (workspace_client.jobs.run_now(job_id).run_id for _ in range(2))
    skipped = workspace_client.jobs.get_run(second)
    assert (skipped.state.life_cycle_state, skipped.state.result_state) == (
        Life.SKIPPED,
        State.MAXIMUM_CONCURRENT_RUNS_REACHED,
    )
    assert skipped.status.termination_details.code is jobs.TerminationCodeCode.MAX_CONCURRENT_RUNS_EXCEEDED
    workspace_client.jobs.cancel_run(first)


@pytest.mark.workflow
def test_queue(workspace_client: WorkspaceClient, new_job, warehouse):
    job_id = new_job(waiting_task(workspace_client, warehouse), queue=jobs.QueueSettings(enabled=True))
    first, second, third = (workspace_client.jobs.run_now(job_id).run_id for _ in range(3))

    def life(run_id: int) -> Life:
        return workspace_client.jobs.get_run(run_id).state.life_cycle_state

    assert (life(second), life(third)) == (Life.QUEUED, Life.QUEUED)
    workspace_client.jobs.cancel_run(first)
    until(lambda: life(second) is Life.RUNNING)
    assert life(third) is Life.QUEUED
    workspace_client.jobs.cancel_all_runs(all_queued_runs=True)
    until(lambda: life(third) is Life.TERMINATED)
    assert life(second) is Life.RUNNING, "only the queue was canceled"
    workspace_client.jobs.cancel_all_runs(job_id=job_id)
    until(lambda: life(second) is Life.TERMINATED)


@pytest.mark.workflow
def test_max_concurrent_runs(workspace_client: WorkspaceClient, new_job, warehouse):
    job_id = new_job(waiting_task(workspace_client, warehouse), max_concurrent_runs=2)
    ids = [workspace_client.jobs.run_now(job_id).run_id for _ in range(3)]
    states = [workspace_client.jobs.get_run(run_id).state.life_cycle_state for run_id in ids]
    assert [state is Life.SKIPPED for state in states] == [False, False, True]
    workspace_client.jobs.cancel_all_runs(job_id=job_id)


@pytest.mark.error
@pytest.mark.parametrize(
    "settings, reason",
    [
        ({"schedule": {"quartz_cron_expression": "0 9 * * ?", "timezone_id": "UTC"}}, "6 or 7 fields"),
        ({"schedule": {"quartz_cron_expression": "0 0 9 * * ?", "timezone_id": "Mars"}}, "not a time zone"),
        ({"schedule": {"quartz_cron_expression": "0 0 9 1 1 ? 2020", "timezone_id": "UTC"}}, "never starts"),
        ({"trigger": {"periodic": {"interval": 0, "unit": "HOURS"}}}, "above 0"),
        ({"trigger": {"periodic": {"interval": 1, "unit": "YEARS"}}}, "must be one of"),
        ({"trigger": {"file_arrival": {"url": "s3://unknown/in"}}}, "external location"),
        ({"trigger": {"table_update": {"table_names": ["orders"]}}}, "full table name"),
        (
            {"trigger": {"table_update": {"table_names": ["a.b.c"], "wait_after_last_change_seconds": 5}}},
            "at least 60",
        ),
        ({"continuous": {}, "max_concurrent_runs": 2}, "max_concurrent_runs"),
        ({"triggers": [{"continuous": {}}, {"periodic": {"interval": 1, "unit": "DAYS"}}]}, "other triggers"),
        ({"triggers": [{"pause_status": "PAUSED"}]}, "exactly one of"),
        ({"triggers": [{"periodic": {"interval": 1, "unit": "DAYS"}}] * 6}, "at most 5"),
        (
            {
                "schedule": {"quartz_cron_expression": "0 0 9 * * ?", "timezone_id": "UTC"},
                "continuous": {"pause_status": "PAUSED"},
            },
            "only one of",
        ),
    ],
)
def test_wrong_triggers(workspace_client: WorkspaceClient, settings: dict, reason: str):
    body = {"name": "wrong", "tasks": [OK.as_dict()], **settings}
    with pytest.raises(BadRequest, match=reason):
        workspace_client.api_client.do("POST", "/api/2.2/jobs/create", body=body)


@pytest.mark.error
def test_model_trigger_is_not_supported(workspace_client: WorkspaceClient):
    body = {"name": "m", "tasks": [OK.as_dict()], "trigger": {"model": {"condition": "MODEL_CREATED"}}}
    with pytest.raises(NotImplemented, match="model update"):
        workspace_client.api_client.do("POST", "/api/2.2/jobs/create", body=body)


@pytest.mark.error
def test_a_cloud_folder_shows_its_problem(workspace_client: WorkspaceClient, new_job):
    """MiniLake cannot see a bucket. The job is correct, so it is saved, and the trigger says why it waits."""
    name = f"loc_{uuid4().hex[:8]}"
    workspace_client.storage_credentials.create(
        name=name, aws_iam_role=catalog.AwsIamRoleRequest(role_arn="arn:aws:iam::123456789012:role/test")
    )
    workspace_client.external_locations.create(name=name, url=f"s3://{name.replace('_', '-')}/in", credential_name=name)
    try:
        arrival = jobs.FileArrivalTriggerConfiguration(url=f"s3://{name.replace('_', '-')}/in/day")
        job_id = new_job(trigger=jobs.TriggerSettings(file_arrival=arrival))
        assert "cannot see files" in until(lambda: settings_of(job_id, workspace_client).get("error"))
    finally:
        workspace_client.external_locations.delete(name)
        workspace_client.storage_credentials.delete(name)
