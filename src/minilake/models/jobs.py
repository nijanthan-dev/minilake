"""Jobs API Pydantic models."""

from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field, model_validator


class RunLifeCycleState(str, Enum):
    """Run life-cycle state (matches real Databricks Jobs API)."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    TERMINATING = "TERMINATING"
    TERMINATED = "TERMINATED"
    SKIPPED = "SKIPPED"
    INTERNAL_ERROR = "INTERNAL_ERROR"
    BLOCKED = "BLOCKED"
    QUEUED = "QUEUED"
    WAITING_FOR_RETRY = "WAITING_FOR_RETRY"


class RunResultState(str, Enum):
    """Run result state, populated once life_cycle_state is TERMINATED."""

    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    TIMEDOUT = "TIMEDOUT"
    CANCELED = "CANCELED"
    UPSTREAM_FAILED = "UPSTREAM_FAILED"
    SUCCESS_WITH_FAILURES = "SUCCESS_WITH_FAILURES"
    EXCLUDED = "EXCLUDED"
    MAXIMUM_CONCURRENT_RUNS_REACHED = "MAXIMUM_CONCURRENT_RUNS_REACHED"


class RunIf(str, Enum):
    """Condition controlling whether a task runs, based on its direct
    dependencies' outcomes (matches real Databricks Jobs API)."""

    ALL_SUCCESS = "ALL_SUCCESS"
    ALL_DONE = "ALL_DONE"
    AT_LEAST_ONE_SUCCESS = "AT_LEAST_ONE_SUCCESS"
    ALL_FAILED = "ALL_FAILED"
    AT_LEAST_ONE_FAILED = "AT_LEAST_ONE_FAILED"
    NONE_FAILED = "NONE_FAILED"


class TaskDependency(BaseModel):
    """A reference to an upstream task this task depends on."""

    task_key: str
    outcome: Optional[str] = None


class NotebookTask(BaseModel):
    """Executes a Databricks-source Python notebook stored in the workspace."""

    notebook_path: str
    base_parameters: Optional[Dict[str, str]] = None
    source: Optional[str] = None  # WORKSPACE or GIT


class SparkPythonTask(BaseModel):
    """Executes a Python file stored in the workspace."""

    python_file: str
    parameters: Optional[List[str]] = None
    source: Optional[str] = None  # WORKSPACE or GIT


class PythonWheelTask(BaseModel):
    """Calls an entry point of a Python wheel. The wheel comes with the environment of the task."""

    package_name: str
    entry_point: str
    parameters: Optional[List[str]] = None
    named_parameters: Optional[Dict[str, str]] = None


class JobEnvironment(BaseModel):
    """A serverless environment that tasks share. A task names it in `environment_key`.

    The spec stays a plain dict: `serverless.py` reads it, and unknown fields come back unchanged.
    """

    environment_key: str
    spec: Optional[Dict[str, Any]] = None

    class Config:
        extra = "allow"


class SqlTaskFile(BaseModel):
    """A .sql file stored in the workspace, referenced by a sql_task."""

    path: str
    source: Optional[str] = None  # WORKSPACE or GIT


class SqlTaskQuery(BaseModel):
    """A saved SQL query, referenced by ID. Resolved through the Queries API."""

    query_id: str


class SqlTaskAlert(BaseModel):
    """An alert, referenced by ID. Running it re-runs the query it watches and
    evaluates the alert's condition against the result."""

    alert_id: str
    pause_subscriptions: Optional[bool] = None

    class Config:
        extra = "allow"


class SqlTaskDashboard(BaseModel):
    """A legacy SQL dashboard, referenced by ID. The task runs the query of each widget."""

    dashboard_id: str

    class Config:
        extra = "allow"


class SqlTask(BaseModel):
    """Runs a SQL statement or file against a warehouse.

    All four sources run for real against minilake's own SQL engine: a file is a
    .sql file in the workspace, a query is a saved query's text, an alert is the
    query it watches plus a condition evaluated over the first row, and a
    dashboard is the queries of its widgets.
    """

    warehouse_id: str
    file: Optional[SqlTaskFile] = None
    query: Optional[SqlTaskQuery] = None
    alert: Optional[SqlTaskAlert] = None
    dashboard: Optional[SqlTaskDashboard] = None
    parameters: Optional[Dict[str, str]] = None

    class Config:
        extra = "allow"


class NewClusterSpec(BaseModel):
    """Minimal cluster spec, only the field minilake actually acts on."""

    # Real Databricks syntax: a value like "{{secrets/my-scope/my-key}}" is
    # resolved to the real secret value and injected as a real env var for
    # this task's execution (see services/jobs.py's _resolve_secret_env_vars).
    spark_env_vars: Optional[Dict[str, str]] = None

    class Config:
        extra = "allow"


class MavenLibrary(BaseModel):
    """A Maven coordinate, as in a Databricks task's `libraries[].maven`."""

    coordinates: str
    repo: Optional[str] = None
    exclusions: Optional[List[str]] = None


class PypiLibrary(BaseModel):
    """A pip requirement, as in a Databricks task's `libraries[].pypi`."""

    package: str
    repo: Optional[str] = None


class Library(BaseModel):
    """A library of a task or of its cluster. `maven` coordinates become `spark-submit --packages` (what a script
    needs to use a format the base Spark image doesn't ship, Delta being the common case);
    `pypi` requirements are `pip install`ed and put on `PYTHONPATH`. `jar`/`whl` are
    accepted for request compatibility but ignored at run time."""

    maven: Optional[MavenLibrary] = None
    pypi: Optional[PypiLibrary] = None

    class Config:
        extra = "allow"


class Task(BaseModel):
    """A single task in a job. The task types below execute for real (python_wheel_task
    needs an environment); other task types are accepted but SKIPPED at run time
    (see FEATURES.md)."""

    task_key: str
    notebook_task: Optional[NotebookTask] = None
    spark_python_task: Optional[SparkPythonTask] = None
    sql_task: Optional[SqlTask] = None
    python_wheel_task: Optional[PythonWheelTask] = None
    # These stay plain dicts: `services/job_flow.py` reads them, and they come back unchanged.
    condition_task: Optional[Dict[str, Any]] = None
    for_each_task: Optional[Dict[str, Any]] = None
    run_job_task: Optional[Dict[str, Any]] = None
    pipeline_task: Optional[Dict[str, Any]] = None
    dbt_task: Optional[Dict[str, Any]] = None
    alert_task: Optional[Dict[str, Any]] = None
    dashboard_task: Optional[Dict[str, Any]] = None
    environment_key: Optional[str] = None
    libraries: Optional[List[Library]] = None
    depends_on: Optional[List[TaskDependency]] = None
    run_if: Optional[RunIf] = RunIf.ALL_SUCCESS
    timeout_seconds: Optional[int] = None
    # -1 means that the task is tried again until it succeeds.
    max_retries: Optional[int] = None
    min_retry_interval_millis: Optional[int] = None
    retry_on_timeout: Optional[bool] = None
    new_cluster: Optional[NewClusterSpec] = None

    class Config:
        extra = "allow"


class JobCluster(BaseModel):
    """A cluster that several tasks share. A task names it in `job_cluster_key`."""

    job_cluster_key: str
    new_cluster: Optional[NewClusterSpec] = None

    class Config:
        extra = "allow"


# What a job without `tasks` has at its top level, in the format of the Jobs API 2.0.
_TASK_TYPE_FIELDS = (
    "notebook_task",
    "spark_python_task",
    "sql_task",
    "spark_jar_task",
    "spark_submit_task",
    "python_wheel_task",
    "run_job_task",
    "pipeline_task",
    "dbt_task",
)
_SINGLE_TASK_FIELDS = (*_TASK_TYPE_FIELDS, "new_cluster", "existing_cluster_id", "libraries", "environment_key")


def single_task_to_tasks(data: Any) -> Any:
    """Convert the old format, with one task at the top level, into a list with one task."""
    if not isinstance(data, dict) or data.get("tasks") or not any(data.get(f) for f in _TASK_TYPE_FIELDS):
        return data
    task = {"task_key": "main", **{f: data[f] for f in _SINGLE_TASK_FIELDS if f in data}}
    return {**{k: v for k, v in data.items() if k not in _SINGLE_TASK_FIELDS}, "tasks": [task]}


class JobSettings(BaseModel):
    """Job definition."""

    name: Optional[str] = "Untitled"
    tasks: Optional[List[Task]] = None
    job_clusters: Optional[List[JobCluster]] = None
    environments: Optional[List[JobEnvironment]] = None
    tags: Optional[Dict[str, str]] = None
    max_concurrent_runs: Optional[int] = None
    timeout_seconds: Optional[int] = None

    class Config:
        extra = "allow"

    _convert_single_task = model_validator(mode="before")(single_task_to_tasks)


class CreateJobRequest(JobSettings):
    """Request body for POST /jobs/create (same shape as JobSettings)."""


class CreateJobResponse(BaseModel):
    job_id: int


class JobInfo(BaseModel):
    """Job metadata, as returned by get/list."""

    job_id: int
    created_time: Optional[int] = None
    creator_user_name: Optional[str] = None
    settings: Optional[JobSettings] = None

    class Config:
        extra = "allow"


class ListJobsResponse(BaseModel):
    jobs: List[JobInfo] = Field(default_factory=list)
    has_more: bool = False
    next_page_token: Optional[str] = None
    prev_page_token: Optional[str] = None


class UpdateJobRequest(BaseModel):
    job_id: int
    new_settings: Optional[JobSettings] = None
    fields_to_remove: Optional[List[str]] = None


class ResetJobRequest(BaseModel):
    job_id: int
    new_settings: JobSettings


class DeleteJobRequest(BaseModel):
    job_id: int


class RunNowRequest(BaseModel):
    """Request body for POST /jobs/run-now. Parameter fields replace those of the
    tasks (see `_with_run_parameters` in services/jobs.py). An
    idempotency token makes retries return the original run instead of starting
    another one."""

    job_id: int
    notebook_params: Optional[Dict[str, str]] = None
    python_params: Optional[List[str]] = None
    python_named_params: Optional[Dict[str, str]] = None
    sql_params: Optional[Dict[str, str]] = None
    job_parameters: Optional[Dict[str, str]] = None
    idempotency_token: Optional[str] = Field(default=None, max_length=64)
    only: Optional[List[str]] = None

    class Config:
        extra = "allow"


class RunNowResponse(BaseModel):
    run_id: int
    number_in_job: Optional[int] = 1


class RepairRunRequest(BaseModel):
    """Request body for POST /jobs/runs/repair. The parameter fields are those of run-now."""

    run_id: int
    latest_repair_id: Optional[int] = None
    rerun_tasks: Optional[List[str]] = None
    rerun_all_failed_tasks: bool = False
    rerun_dependent_tasks: bool = False

    class Config:
        extra = "allow"


class CancelAllRunsRequest(BaseModel):
    job_id: Optional[int] = None
    all_queued_runs: bool = False


class SubmitRunRequest(BaseModel):
    """Request body for POST /jobs/runs/submit: a one-shot run.

    Carries its tasks inline instead of naming a job_id. `idempotency_token` is
    honoured: repeating a submit with the same token returns the original run_id
    rather than starting a second one, which is the whole point of the field.
    """

    tasks: Optional[List[Task]] = None
    job_clusters: Optional[List[JobCluster]] = None
    environments: Optional[List[JobEnvironment]] = None
    run_name: Optional[str] = None
    idempotency_token: Optional[str] = None
    timeout_seconds: Optional[int] = None

    class Config:
        extra = "allow"

    _convert_single_task = model_validator(mode="before")(single_task_to_tasks)


class SubmitRunResponse(BaseModel):
    run_id: int


class RunState(BaseModel):
    life_cycle_state: RunLifeCycleState
    result_state: Optional[RunResultState] = None
    state_message: Optional[str] = None


class RunTaskInfo(BaseModel):
    task_key: str
    run_id: Optional[int] = None
    state: Optional[RunState] = None
    notebook_task: Optional[NotebookTask] = None
    spark_python_task: Optional[SparkPythonTask] = None
    sql_task: Optional[SqlTask] = None
    python_wheel_task: Optional[PythonWheelTask] = None
    condition_task: Optional[Dict[str, Any]] = None
    pipeline_task: Optional[Dict[str, Any]] = None
    dbt_task: Optional[Dict[str, Any]] = None
    attempt_number: Optional[int] = None
    start_time: Optional[int] = None
    end_time: Optional[int] = None

    class Config:
        extra = "allow"


class RunInfo(BaseModel):
    """A job run, as returned by run-now (after get_run) and runs/get."""

    run_id: int
    job_id: Optional[int] = None
    run_name: Optional[str] = None
    state: RunState
    start_time: Optional[int] = None
    end_time: Optional[int] = None
    tasks: Optional[List[RunTaskInfo]] = None
    run_page_url: Optional[str] = None

    class Config:
        extra = "allow"


class ListRunsResponse(BaseModel):
    runs: List[RunInfo] = Field(default_factory=list)
    has_more: bool = False
    next_page_token: Optional[str] = None
    prev_page_token: Optional[str] = None


class NotebookOutput(BaseModel):
    result: Optional[str] = None
    truncated: bool = False


class RunOutputResponse(BaseModel):
    notebook_output: Optional[NotebookOutput] = None
    logs: Optional[str] = None
    logs_truncated: Optional[bool] = False
    error: Optional[str] = None
    error_trace: Optional[str] = None

    class Config:
        extra = "allow"


class CancelRunRequest(BaseModel):
    run_id: int


class DeleteRunRequest(BaseModel):
    run_id: int
