"""Jobs API endpoints: real execution via sibling Docker containers.

notebook_task and spark_python_task are executed for real: the referenced
workspace file is run inside a fresh container spawned from a real Spark image
(see `minilake.docker_executor`), as a Databricks notebook or as a plain Python
script. A task with a serverless environment runs in an image of that environment
instead (see `minilake.serverless`), and there python_wheel_task runs too. SQL tasks and
alerts run in MiniLake's own SQL engine. Conditions, loops and jobs in jobs run in this module.
`run_triggers` starts the runs of schedules, triggers and continuous jobs (see `job_triggers.py`).
Other task types are accepted but marked SKIPPED at run time (documented limitation).
"""

import asyncio
import functools
import logging
import re
import time
from collections import defaultdict, deque
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from fastapi import APIRouter, Query, Request
from fastapi.responses import FileResponse
from pydantic import ValidationError

from minilake import dbt_runner, docker_executor, notebook_export, notebook_source, serverless, table_changes
from minilake.config import settings as minilake_settings
from minilake.errors import DatabricksError, invalid_fields_error
from minilake.models.jobs import (
    CancelAllRunsRequest,
    CancelRunRequest,
    CreateJobRequest,
    CreateJobResponse,
    DeleteJobRequest,
    DeleteRunRequest,
    JobInfo,
    Library,
    ListJobsResponse,
    ListRunsResponse,
    NewClusterSpec,
    RepairRunRequest,
    ResetJobRequest,
    RunIf,
    RunInfo,
    RunLifeCycleState,
    RunNowRequest,
    RunNowResponse,
    RunOutputResponse,
    RunResultState,
    RunState,
    RunTaskInfo,
    SqlTask,
    SubmitRunRequest,
    SubmitRunResponse,
    Task,
    UpdateJobRequest,
    single_task_to_tasks,
)
from minilake.notebook_source import UnsupportedNotebookError
from minilake.serverless_image.dbruntime import find_notebook
from minilake.services import identity, job_flow, job_triggers, lineage, workspace

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.2/jobs", tags=["jobs"])
router_files = APIRouter(prefix="/_minilake/jobs", tags=["jobs"])
routers = [router, router_files]

_state: Dict[str, Any] = {
    "jobs": {},  # job_id (int) -> {job_id, created_time, creator_user_name, settings: dict}
    "runs": {},  # run_id (int) -> {..., "_cancel_requested": bool}
    "task_outputs": {},  # task run_id (int) -> {logs, error}
    "submit_tokens": {},  # idempotency_token (str) -> run_id, for runs/submit
    "run_now_tokens": {},  # idempotency_token (str) -> run_id, for jobs/run-now
    "triggers": {},  # job_id (int) -> the state of each of its triggers, see `job_triggers.Watch`
    "next_job_id": 1,
    "next_run_id": 1,
}

# Run ID -> what stops the processes and containers of that run, while the run is active.
_stop_handles: Dict[int, docker_executor.StopHandle] = {}

# Job ID -> the look at its triggers that is not complete yet, for example because its query is slow.
_looks: Dict[int, "asyncio.Task[None]"] = {}

# The run that the current asyncio task works for.
_current_run: ContextVar[Optional[Dict[str, Any]]] = ContextVar("current_run", default=None)


def _next_job_id() -> int:
    job_id = _state["next_job_id"]
    _state["next_job_id"] += 1
    return job_id


def _next_run_id() -> int:
    run_id = _state["next_run_id"]
    _state["next_run_id"] += 1
    return run_id


def _run_page_url(request: Request, job_id: Optional[int], run_id: int) -> str:
    r"""Build a run_page_url for a run.

    The real Jobs API always populates this field on `runs/get`/`runs/list`
    responses, and the Databricks CLI relies on it: it prints `Run URL: %s`
    from this field, and both `bundle run`'s log tailer and the VS Code
    extension's Bundle Resource Explorer parse a run id out of that printed
    URL (regex `/runs?/(\d+)/`) to start polling `runs/get`. Leaving it unset
    means the CLI never finds a run id to poll, and the extension's run
    status monitor sits at "unknown" until its 60s watchdog trips and shows
    "Timeout while fetching run status", even though the run itself already
    finished successfully.
    """
    base = str(request.base_url).rstrip("/")
    return f"{base}/#job/{job_id}/run/{run_id}"


def _with_run_parameters(task: Task, job_defaults: Dict[str, str], params: RunNowRequest) -> Tuple[Task, List[str]]:
    """The task with the parameters of this run, and the argv that does not belong to the task.

    A run-now value replaces the value of the job. Job parameters replace task parameters of
    the same name. A Python task has a plain list without names, so it does not get the defaults
    of the job parameters, only the values that run-now sends, as `name=value`.
    """
    job_params = params.job_parameters or {}
    if task.for_each_task is not None:
        return task, []  # each iteration adds the parameters to the task inside
    if task.run_job_task is not None:
        child = {
            **task.run_job_task,
            "job_parameters": {**(task.run_job_task.get("job_parameters") or {}), **job_params},
        }
        return task.model_copy(update={"run_job_task": child}), []
    if task.notebook_task is not None:
        values = {**(task.notebook_task.base_parameters or {}), **job_defaults, **job_params}
        values.update(params.notebook_params or {})
        notebook_task = task.notebook_task.model_copy(update={"base_parameters": values})
        return task.model_copy(update={"notebook_task": notebook_task}), list(params.python_params or [])
    if task.sql_task is not None:
        values = {**(task.sql_task.parameters or {}), **job_defaults, **job_params, **(params.sql_params or {})}
        sql_task = task.sql_task.model_copy(update={"parameters": values})
        return task.model_copy(update={"sql_task": sql_task}), []
    if task.python_wheel_task is not None:
        wheel = task.python_wheel_task
        named = {**(wheel.named_parameters or {}), **job_defaults, **job_params, **(params.python_named_params or {})}
        if wheel.parameters is not None and not params.python_named_params:
            named = {}  # a plain list has no names, as in a Python task
        sent = {"named_parameters": named}
        if params.python_params is not None:
            sent = {"parameters": params.python_params, "named_parameters": None}
        return task.model_copy(update={"python_wheel_task": wheel.model_copy(update=sent)}), []
    if task.spark_python_task is not None and params.python_params is not None:
        python_task = task.spark_python_task.model_copy(update={"parameters": params.python_params})
        task = task.model_copy(update={"spark_python_task": python_task})
    return task, [f"{k}={v}" for d in (params.notebook_params, job_params) for k, v in (d or {}).items()]


def _task_graph_error(tasks: List[Task]) -> Optional[str]:
    """Return a validation error for a task graph that cannot be scheduled."""
    task_keys = set()
    for task in tasks:
        if task.task_key in task_keys:
            return f"Task key '{task.task_key}' is not unique."
        task_keys.add(task.task_key)

    dependencies_by_key: Dict[str, set] = {}
    dependents_by_key: Dict[str, List[str]] = defaultdict(list)
    for task in tasks:
        dependencies = {dependency.task_key for dependency in (task.depends_on or [])}
        for dependency_key in dependencies:
            if dependency_key not in task_keys:
                return f"Task '{task.task_key}' depends on unknown task '{dependency_key}'."
            dependents_by_key[dependency_key].append(task.task_key)
        dependencies_by_key[task.task_key] = dependencies

    ready = deque(task_key for task_key, dependencies in dependencies_by_key.items() if not dependencies)
    visited = 0
    while ready:
        task_key = ready.popleft()
        visited += 1
        for dependent_key in dependents_by_key[task_key]:
            dependencies = dependencies_by_key[dependent_key]
            dependencies.remove(task_key)
            if not dependencies:
                ready.append(dependent_key)

    if visited != len(tasks):
        return "Task dependencies contain a cycle."
    return None


def _validate(settings: Dict[str, Any]) -> List[Task]:
    """The tasks of a job or of a submitted run, or the error that Databricks gives for them."""
    tasks, environments = _tasks_from_settings(settings), settings.get("environments")
    git_folder = "/" if settings.get("git_source") else None
    error = _task_graph_error(tasks)
    try:
        for task in tasks:
            error = error or job_flow.check_flow_task(
                task.task_key, task.model_dump(exclude_none=True), git_folder is not None
            )
            if error:
                break
            job_flow.in_git_folder(task, git_folder)
            serverless.check_task(task, environments)
            if task.for_each_task:
                serverless.check_task(Task(**task.for_each_task["task"]), environments)
    except serverless.ServerlessError as e:
        error = error or str(e)
    if error:
        raise DatabricksError("INVALID_PARAMETER_VALUE", error)
    return tasks


# What a submitted run carries itself, because it has no job.
_SUBMITTED_FIELDS = ("tasks", "job_clusters", "environments", "timeout_seconds", "git_source")

# The arrays that `jobs/update` merges, with the field that identifies an entry.
_ARRAY_KEYS = {"tasks": "task_key", "job_clusters": "job_cluster_key", "environments": "environment_key"}


def _merge_by_key(existing: List[dict], sent: List[dict], key: str) -> List[dict]:
    """The sent entries replace those with the same key. The other entries stay."""
    sent_keys = {entry.get(key) for entry in sent}
    return [entry for entry in existing if entry.get(key) not in sent_keys] + sent


def _page(
    entries: List[Any], limit: Optional[int], offset: int, page_token: Optional[str], max_limit: int
) -> Tuple[List[Any], Optional[str], Optional[str]]:
    """(entries of the page, next token, previous token). A token is an offset.

    Without a limit and without a token, the page has everything: the web UI and the MCP tools
    read the full list in one request.
    """
    if limit is not None and not 1 <= limit <= max_limit:
        message = f"limit must be between 1 and {max_limit}"
        raise DatabricksError("INVALID_PARAMETER_VALUE", message)
    if page_token:
        if not page_token.isdecimal():
            message = f"Invalid page_token '{page_token}'"
            raise DatabricksError("INVALID_PARAMETER_VALUE", message)
        offset = int(page_token)
        limit = limit or 20
    if limit is None:
        return entries[offset:], None, None
    end = offset + limit
    next_token = str(end) if end < len(entries) else None
    return entries[offset:end], next_token, str(max(offset - limit, 0)) if offset else None


def _tasks_from_settings(settings: Dict[str, Any]) -> List[Task]:
    return [Task(**task) for task in (settings.get("tasks") or [])]


# ============================================================================
# Jobs CRUD
# ============================================================================


@router.post("/create", response_model=CreateJobResponse)
async def create_job(req: CreateJobRequest) -> CreateJobResponse:
    """Create a new job."""
    settings = req.model_dump(exclude_none=True)
    _validate(settings)
    job_triggers.check(settings)
    job_id = _next_job_id()
    now_ms = int(time.time() * 1000)
    _state["jobs"][job_id] = {
        "job_id": job_id,
        "created_time": now_ms,
        "creator_user_name": "minilake-user",
        "settings": settings,
    }
    logger.info(f"Created job {job_id}: {req.name}")
    return CreateJobResponse(job_id=job_id)


def _job_or_404(job_id: int) -> Dict[str, Any]:
    if job_id not in _state["jobs"]:
        raise DatabricksError("NOT_FOUND", f"Job {job_id} not found")
    return _state["jobs"][job_id]


@router.get("/get", response_model=JobInfo)
async def get_job(job_id: int = Query(...)) -> JobInfo:
    """Get a job by ID."""
    return JobInfo(**_job_or_404(job_id))


@router.get("/list", response_model=ListJobsResponse)
async def list_jobs(
    name: Optional[str] = Query(None),
    limit: Optional[int] = Query(None),
    offset: int = Query(0, ge=0),
    page_token: Optional[str] = Query(None),
) -> ListJobsResponse:
    """List jobs, newest first, optionally filtered by their exact name (case insensitive)."""
    jobs = [
        job
        for job in reversed(_state["jobs"].values())
        if name is None or (job["settings"].get("name") or "").lower() == name.lower()
    ]
    page, next_token, prev_token = _page(jobs, limit, offset, page_token, max_limit=100)
    return ListJobsResponse(
        jobs=[JobInfo(**job) for job in page],
        has_more=next_token is not None,
        next_page_token=next_token,
        prev_page_token=prev_token,
    )


@router.post("/update")
async def update_job(req: UpdateJobRequest) -> dict:
    """Partially update a job's settings."""
    job = _job_or_404(req.job_id)
    new_settings = dict(job["settings"])
    if req.new_settings is not None:
        # Merge only the top-level fields the request actually sent. A plain dump also
        # carries model defaults (name="Untitled"), which would overwrite stored values the
        # caller never touched. exclude_unset is not used because it would also strip the
        # nested defaults (e.g. a task's run_if) that create_job stores.
        sent = req.new_settings.model_dump(exclude_none=True, include=req.new_settings.model_fields_set)
        for field, key in _ARRAY_KEYS.items():
            if field in sent:
                sent[field] = _merge_by_key(new_settings.get(field) or [], sent[field], key)
        new_settings.update(sent)
    for field in req.fields_to_remove or []:
        array, _, name = field.partition("/")
        if name and array in _ARRAY_KEYS:
            entries = new_settings.get(array) or []
            new_settings[array] = [entry for entry in entries if entry.get(_ARRAY_KEYS[array]) != name]
        else:
            new_settings.pop(field, None)
    _save_settings(job, new_settings)
    return {}


@router.post("/reset")
async def reset_job(req: ResetJobRequest) -> dict:
    """Replace a job's settings entirely."""
    job = _job_or_404(req.job_id)
    _save_settings(job, req.new_settings.model_dump(exclude_none=True))
    return {}


def _save_settings(job: Dict[str, Any], settings: Dict[str, Any]) -> None:
    _validate(settings)
    job_triggers.check(settings)
    job["settings"] = settings
    if not _is_continuous(settings):
        _stop_continuous_runs(job["job_id"])


def _is_continuous(settings: Dict[str, Any]) -> bool:
    """Whether the job starts again by itself each time it ends."""
    return any(trigger.kind == "continuous" and not trigger.paused for trigger in job_triggers.triggers_of(settings))


def _stop_continuous_runs(job_id: int) -> None:
    """End the run of a job that is not continuous now. Nothing else would end it."""
    for run in _active_runs(job_id):
        if run["trigger"] == "CONTINUOUS":
            _cancel(run["run_id"])


@router.post("/delete")
async def delete_job(req: DeleteJobRequest) -> dict:
    """Delete a job."""
    _job_or_404(req.job_id)
    _stop_continuous_runs(req.job_id)
    del _state["jobs"][req.job_id]
    _state["triggers"].pop(req.job_id, None)
    return {}


# ============================================================================
# Runs: real execution
# ============================================================================


def _store_output(
    task_run_id: int,
    logs: Optional[str],
    error: Optional[str],
    notebook_result: Optional[str] = None,
    details: Optional[Dict[str, Any]] = None,
) -> None:
    """Keep the output of a task, unless a reset removed its run in the meantime."""
    run = _current_run.get()
    if run is None or _state["runs"].get(run["run_id"]) is run:
        output = {"logs": logs, "error": error, **(details or {})}
        if notebook_result is not None:
            result = notebook_result.encode()
            limit = notebook_source.MAX_RESULT_BYTES
            output["notebook_output"] = {
                "result": result[:limit].decode(errors="ignore"),
                "truncated": len(result) > limit,
            }
        _state.setdefault("task_outputs", {})[task_run_id] = output


def _read_sql_task_file(sql_path, display_path: str) -> str:
    """Read workspace SQL and report file and decoding failures."""
    try:
        if not sql_path.is_file():
            raise DatabricksError("INVALID_PARAMETER_VALUE", f"Workspace SQL path '{display_path}' is not a file")
        return sql_path.read_text(encoding="utf-8")
    except DatabricksError:
        raise
    except (OSError, UnicodeError) as e:
        raise DatabricksError(
            "INVALID_PARAMETER_VALUE", f"Unable to read workspace SQL file '{display_path}': {e}"
        ) from e


def _resolve_sql_task(sql_task: SqlTask) -> tuple[str, Optional[str], Optional[str]]:
    """Return the SQL and default namespace a sql_task should run, from its source.

    `file` reads a .sql file out of the workspace; `query` and `alert` read the
    saved query's execution context straight out of the Queries API's own state,
    which is the same object `w.queries.create()` writes. An alert runs the query
    it watches: evaluating its condition is the caller's job (see `_evaluate_alert`).
    """
    from minilake.services import alerts, saved_queries

    if sql_task.file is not None:
        try:
            sql_path = workspace.resolve_workspace_path(sql_task.file.path)
        except DatabricksError:
            sql_path = None
        if sql_path is None or not sql_path.exists():
            raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Workspace file '{sql_task.file.path}' not found")
        return _read_sql_task_file(sql_path, sql_task.file.path), None, None

    if sql_task.query is not None:
        return saved_queries.resolve_query_for_execution(sql_task.query.query_id)

    if sql_task.alert is not None:
        alert = alerts.get_alert_or_404(sql_task.alert.alert_id)
        query_id = (alert.get("query_id") or "").strip()
        if not query_id:
            raise DatabricksError("INVALID_PARAMETER_VALUE", f"Alert '{sql_task.alert.alert_id}' has no query_id")
        return saved_queries.resolve_query_for_execution(query_id)

    raise DatabricksError("INVALID_PARAMETER_VALUE", "sql_task must name one of: file, query, alert, dashboard")


@dataclass
class _Outcome:
    """How a task ended that ran in this process. A task that failed raises DatabricksError."""

    logs: Optional[str] = None
    message: Optional[str] = None
    result_state: RunResultState = RunResultState.SUCCESS
    # What `runs/get` and `runs/get-output` show in addition.
    shown: Dict[str, Any] = field(default_factory=dict)
    output: Dict[str, Any] = field(default_factory=dict)


@dataclass
class _Context:
    """What the tasks of one run share."""

    references: job_flow.References
    job_defaults: Dict[str, str]
    params: RunNowRequest
    argv: List[str]
    environments: Optional[List[Dict[str, Any]]]
    job_clusters: Dict[str, Any]
    task_run_id: int = 0


async def _execute_sql_task(task: Task, context: _Context) -> _Outcome:
    """Run the file, the query, the alert or the dashboard of a sql_task in minilake's own SQL engine."""
    from minilake.services import sql_statements, sql_warehouses

    sql_task = task.sql_task
    if sql_task.warehouse_id not in sql_warehouses._state["warehouses"]:
        raise DatabricksError("NOT_FOUND", f"Warehouse '{sql_task.warehouse_id}' not found")
    if sql_task.alert is not None:
        return await _evaluate_alert(sql_task.alert.alert_id, sql_task.warehouse_id, sql_task.parameters)
    if sql_task.dashboard is not None:
        return await _refresh_sql_dashboard(sql_task.dashboard.dashboard_id, sql_task.warehouse_id)

    sql_text, catalog, schema_name = _resolve_sql_task(sql_task)
    for key, value in (sql_task.parameters or {}).items():
        sql_text = sql_text.replace(f"{{{{{key}}}}}", value)
    parameters = [{"name": name, "value": value} for name, value in (sql_task.parameters or {}).items()]
    sql_text = sql_statements.bind_parameters(sql_text, parameters)
    columns, rows = await sql_statements._execute_sql_real(sql_task.warehouse_id, sql_text, catalog, schema_name)
    return _Outcome(f"columns={columns}\nrows={rows}")


async def _evaluate_alert(
    alert_id: str, warehouse_id: Optional[str], parameters: Optional[Dict[str, str]] = None
) -> _Outcome:
    """Run the query of an alert, and compare the result with its condition.

    The task succeeds whether or not the alert fires: a triggered alert is a real
    outcome, not a failure. Which way it went is recorded in the run output.
    """
    from minilake.services import alerts, alerts_v2

    if alerts_v2.has(alert_id):
        evaluation = await alerts_v2.evaluate(alert_id, warehouse_id, parameters)
    else:
        evaluation = await alerts.evaluate_alert(alert_id, warehouse_id)
    return _Outcome(
        logs=f"alert_state={evaluation.state}\ntriggered={evaluation.triggered}\n{evaluation.message}",
        message=f"Alert {evaluation.state}",
        output={"alert_output": {"alert_state": evaluation.state}},
    )


async def _execute_alert_task(task: Task, context: _Context) -> _Outcome:
    from minilake.services import alerts_v2

    settings = task.alert_task
    alert_id = settings.get("alert_id") or alerts_v2.id_for_path(settings["workspace_path"])
    if not alerts_v2.has(alert_id):
        raise DatabricksError("NOT_FOUND", f"Alert '{alert_id}' does not exist.")
    return await _evaluate_alert(alert_id, settings.get("warehouse_id"), settings.get("parameters"))


def _dashboard_outcome(results: Dict[str, Any], output: Callable[[Dict[str, str]], Dict[str, Any]]) -> _Outcome:
    """The end of a dashboard refresh: it fails when the query of one dataset fails."""
    errors = {name: result.message for name, result in results.items() if isinstance(result, DatabricksError)}
    lines = [f"{name}: {errors.get(name) or f'{result} rows'}" for name, result in results.items()]
    message = f"{len(errors)} of {len(results)} datasets failed. {next(iter(errors.values()))}" if errors else None
    state = RunResultState.FAILED if errors else RunResultState.SUCCESS
    return _Outcome("\n".join(lines), message, state, output=output(errors))


async def _execute_dashboard_task(task: Task, context: _Context) -> _Outcome:
    """Run the query of every dataset of a dashboard. Nobody gets a mail."""
    from minilake.services import dashboards

    settings = task.dashboard_task
    results = await dashboards.refresh(settings.get("dashboard_id") or "", settings.get("warehouse_id"))

    def output(errors: Dict[str, str]) -> Dict[str, Any]:
        snapshot = {"widget_error_details": [{"message": message} for message in errors.values()]}
        return {"dashboard_output": {"page_snapshots": [snapshot]}}

    return _dashboard_outcome(results, output)


async def _refresh_sql_dashboard(dashboard_id: str, warehouse_id: str) -> _Outcome:
    """Run the query of every widget of a legacy SQL dashboard."""
    from minilake.services import preview_sql, sql_statements

    preview_sql.dashboard_or_404(dashboard_id)
    results: Dict[str, Any] = {}
    for name, sql in preview_sql.dashboard_queries(dashboard_id):
        try:
            results[name] = len((await sql_statements._execute_sql_real(warehouse_id, sql, None, None))[1])
        except DatabricksError as e:
            results[name] = e

    def output(errors: Dict[str, str]) -> Dict[str, Any]:
        widgets = [
            {"widget_title": name, "status": "FAILED", "error": {"message": errors[name]}}
            if name in errors
            else {"widget_title": name, "status": "SUCCESS"}
            for name in results
        ]
        return {"sql_output": {"dashboard_output": {"warehouse_id": warehouse_id, "widgets": widgets}}}

    return _dashboard_outcome(results, output)


async def _execute_condition_task(task: Task, context: _Context) -> _Outcome:
    """Compare two values. The tasks after this one depend on the outcome "true" or "false"."""
    outcome = "true" if job_flow.condition_is_met(task.condition_task) else "false"
    return _Outcome(outcome, shown={"condition_task": {**task.condition_task, "outcome": outcome}})


# As on Databricks. The limit also ends a job that runs itself.
_MAX_NESTED_JOBS = 3


async def _execute_run_job_task(task: Task, context: _Context) -> _Outcome:
    """Run another job, and wait for its end."""
    parent = _current_run.get() or {}
    depth = parent.get("_depth", 0) + 1
    if depth > _MAX_NESTED_JOBS:
        message = f"A run_job_task can start jobs in jobs to a depth of {_MAX_NESTED_JOBS}"
        raise DatabricksError("INVALID_PARAMETER_VALUE", message)
    try:
        request = RunNowRequest(**task.run_job_task)
    except ValidationError as e:
        raise invalid_fields_error(e) from e
    run_id, execution = _start_job_run(request, _depth=depth, trigger="RUN_JOB_TASK")
    handle = _stop_handles.get(parent.get("run_id"))
    while not execution.done():
        await asyncio.wait({execution}, timeout=0.2)
        if handle is not None and handle.stopped and not execution.done():
            _cancel(run_id)
    child = _state["runs"].get(run_id) or {}
    state = child.get("state") or {}
    result_state = RunResultState(state.get("result_state") or "CANCELED")
    if result_state == RunResultState.SUCCESS_WITH_FAILURES:
        result_state = RunResultState.SUCCESS
    if result_state == RunResultState.MAXIMUM_CONCURRENT_RUNS_REACHED:
        result_state = RunResultState.FAILED
    return _Outcome(
        logs=f"job_id={request.job_id}\nrun_id={run_id}\nresult_state={result_state.value}",
        message=state.get("state_message"),
        result_state=result_state,
        output={"run_job_output": {"run_id": run_id}},
    )


async def _execute_for_each_task(task: Task, context: _Context) -> _Outcome:
    """Run the task inside once for each input, with at most `concurrency` at the same time."""
    loop = task.for_each_task
    inputs = job_flow.loop_inputs(loop)
    nested = Task(**loop["task"])
    limit = asyncio.Semaphore(max(1, min(int(loop.get("concurrency") or 1), 100)))
    run = _current_run.get() or {}
    handle = _stop_handles.get(run.get("run_id"))

    async def iterate(value: Any) -> RunTaskInfo:
        async with limit:
            run_id = _next_run_id()
            if handle is not None and handle.stopped:
                return _task_info(nested, run_id, *_stopped_result(run))
            return await _execute_with_retries(nested, context, run_id, {"input": value})

    iterations = await asyncio.gather(*(iterate(value) for value in inputs))
    succeeded = sum(i.state.result_state == RunResultState.SUCCESS for i in iterations)
    failed = [i for i in iterations if i.state.result_state in _FAILED_STATES]
    stats = {
        "total_iterations": len(inputs),
        "scheduled_iterations": len(inputs),
        "active_iterations": 0,
        "completed_iterations": len(iterations),
        "succeeded_iterations": succeeded,
        "failed_iterations": len(failed),
    }
    result_state, message = RunResultState.SUCCESS, None
    if handle is not None and handle.stopped:
        result_state, message = _stopped_result(run)
    elif failed:
        result_state = RunResultState.FAILED
        message = f"{len(failed)} of {len(inputs)} iterations failed. The first reason: {failed[0].state.state_message}"
    shown = {
        "for_each_task": {**loop, "stats": {"task_run_stats": stats}},
        "iterations": [i.model_dump(exclude_none=True) for i in iterations],
    }
    return _Outcome(f"{succeeded} of {len(inputs)} iterations succeeded", message, result_state, shown)


async def _execute_pipeline_task(task: Task, context: _Context) -> _Outcome:
    """Start an update of a pipeline, and wait for its end."""
    from minilake.services import pipelines

    request = dict(task.pipeline_task)
    pipeline_id = request.pop("pipeline_id", None)
    if not pipeline_id:
        raise DatabricksError("INVALID_PARAMETER_VALUE", "pipeline_task needs a pipeline_id")
    update = await pipelines.start(pipeline_id, {**request, "cause": "JOB_TASK"})
    handle = _stop_handles.get((_current_run.get() or {}).get("run_id"))
    limit = time.monotonic() + task.timeout_seconds if task.timeout_seconds else None
    timed_out = False
    while not update.task.done():
        await asyncio.wait({update.task}, timeout=0.2)
        timed_out = timed_out or (limit is not None and time.monotonic() > limit)
        if timed_out or (handle is not None and handle.stopped):
            update.handle.stop()
    update_id, state = update.record["update_id"], update.record["state"]
    logs, reason = pipelines.report(pipeline_id, update_id)
    result_state, message = RunResultState.SUCCESS, None
    if timed_out:
        result_state, message = RunResultState.TIMEDOUT, "Task execution timed out"
    elif state == "CANCELED":
        result_state, message = RunResultState.CANCELED, f"The update {update_id} was canceled"
    elif state != "COMPLETED":
        result_state, message = RunResultState.FAILED, f"The update {update_id} failed. {reason or ''}".strip()
    return _Outcome(logs, message, result_state)


async def _execute_dbt_task(task: Task, context: _Context) -> _Outcome:
    """Run dbt in a serverless container, with the Spark in there as its SQL warehouse."""
    from minilake.services import unity_catalog

    dbt, task_run_id, run = task.dbt_task, context.task_run_id, _current_run.get() or {}
    project = workspace.resolve_workspace_path(dbt["project_directory"])
    if not project.is_dir():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"'{dbt['project_directory']}' is not a workspace folder")
    if not serverless.is_available():
        raise DatabricksError("INVALID_STATE", "A dbt_task needs Docker, because dbt runs in a serverless container")
    try:
        environment = serverless.engine_environment(task, context.environments)
    except serverless.ServerlessError as e:
        raise DatabricksError("INVALID_PARAMETER_VALUE", str(e)) from e
    plan = {
        "commands": dbt["commands"],
        "profiles_directory": dbt.get("profiles_directory"),
        "warehouse_id": dbt.get("warehouse_id"),
        "catalog": dbt.get("catalog") or unity_catalog.DEFAULT_CATALOG_NAME,
        "schema": dbt.get("schema") or "default",
    }
    handle = _stop_handles.get(run.get("run_id"))
    result = await dbt_runner.run(environment, project, plan, task_run_id, task.timeout_seconds or None, handle)
    output = {}
    if dbt_runner.artifacts(task_run_id).exists():
        output["dbt_output"] = {"artifacts_link": f"{router_files.prefix}/dbt-artifacts/{task_run_id}"}
    result_state, message = _container_result(result, run)
    return _Outcome(result.logs, message, result_state, output=output)


_LOCAL_EXECUTORS: Dict[str, Callable[[Task, _Context], Awaitable[_Outcome]]] = {
    "sql_task": _execute_sql_task,
    "alert_task": _execute_alert_task,
    "dashboard_task": _execute_dashboard_task,
    "condition_task": _execute_condition_task,
    "run_job_task": _execute_run_job_task,
    "for_each_task": _execute_for_each_task,
    "pipeline_task": _execute_pipeline_task,
    "dbt_task": _execute_dbt_task,
}


def _local_executor(task: Task) -> Optional[Callable[[Task, _Context], Awaitable[_Outcome]]]:
    """What runs this task in this process. None: it needs a container, or cannot run."""
    return next((run for kind, run in _LOCAL_EXECUTORS.items() if getattr(task, kind) is not None), None)


_SECRET_TEMPLATE_RE = re.compile(r"\{\{secrets/([^/]+)/([^}]+)\}\}")


def _resolve_secret_env_vars(spark_env_vars: Optional[Dict[str, str]]) -> Optional[Dict[str, str]]:
    """Resolve `{{secrets/scope/key}}` references (real Databricks cluster-spec
    syntax) in env var values to real stored secret values. Raises
    DatabricksError if a referenced secret doesn't exist: fails loudly
    rather than silently injecting an empty/missing value."""
    if not spark_env_vars:
        return None

    from minilake.services import secrets

    resolved = {}
    for key, value in spark_env_vars.items():
        match = _SECRET_TEMPLATE_RE.fullmatch(value.strip())
        if match:
            scope, secret_key = match.group(1), match.group(2)
            resolved[key] = secrets.resolve_secret_value(scope, secret_key)
        else:
            resolved[key] = value
    return resolved


def _on_its_cluster(task: Task, job_clusters: Dict[str, Any]) -> Task:
    """The task with the settings of the job cluster or the existing cluster that it names.

    MiniLake uses two of them: the environment variables, and the libraries of an existing cluster.
    """
    from minilake.services import clusters, libraries

    fields = task.model_extra or {}
    if task.new_cluster is not None:
        return task
    if shared := job_clusters.get(fields.get("job_cluster_key")):
        return task.model_copy(update={"new_cluster": NewClusterSpec(**shared)})
    if existing := clusters._state["clusters"].get(fields.get("existing_cluster_id")):
        installed = [Library(**library) for library in libraries.for_task(existing["cluster_id"])]
        spec = NewClusterSpec(spark_env_vars=existing.get("spark_env_vars"))
        return task.model_copy(update={"new_cluster": spec, "libraries": [*(task.libraries or []), *installed]})
    return task


def _maven_packages(task: Task) -> Optional[List[str]]:
    """Maven coordinates from a task's `libraries`, for `spark-submit --packages`.

    This is how a script gets a format the base Spark image doesn't ship: Delta above all
    (`io.delta:delta-spark_2.12:3.2.1`, see docker_executor.DEFAULT_DELTA_PACKAGE). Only
    `maven` entries are honoured; other library kinds are accepted and ignored.
    """
    if not task.libraries:
        return None
    coordinates = [lib.maven.coordinates for lib in task.libraries if lib.maven]
    return coordinates or None


def _pypi_libraries(task: Task) -> Tuple[List[str], List[str]]:
    """(pip requirement specs, index URLs) from a task's `libraries[].pypi`."""
    packages: List[str] = []
    index_urls: List[str] = []
    for lib in task.libraries or []:
        if lib.pypi is None:
            continue
        packages.append(lib.pypi.package)
        if lib.pypi.repo and lib.pypi.repo not in index_urls:
            index_urls.append(lib.pypi.repo)
    return packages, index_urls


def _find_notebook(notebook_path: str) -> Optional[Path]:
    """The file of a notebook, or None.

    `databricks bundle` names a notebook without its extension but uploads the file with it.
    The formats that cannot run are found too, so their error is better than "not found".
    """
    return next(filter(None, map(find_notebook, workspace.workspace_candidates(notebook_path))), None)


def _task_with_values(task: Task, references: job_flow.References, own: Dict[str, Any]) -> Task:
    """The task, with the dynamic values in its parameters."""
    changed = {}
    for kind, names in job_flow.PARAMETER_FIELDS.items():
        settings = getattr(task, kind)
        if isinstance(settings, dict):
            values = {name: references.resolve(settings[name], own) for name in names if name in settings}
            changed[kind] = {**settings, **values}
        elif settings is not None:
            values = {name: references.resolve(getattr(settings, name), own) for name in names}
            changed[kind] = settings.model_copy(update=values)
    return task.model_copy(update=changed)


_FAILED_STATES = (RunResultState.FAILED, RunResultState.TIMEDOUT)


def _task_info(
    task: Task,
    run_id: int,
    result_state: Optional[RunResultState],
    message: Optional[str] = None,
    life_cycle_state: str = "TERMINATED",
    start_time: Optional[int] = None,
    **shown: Any,
) -> RunTaskInfo:
    """What `runs/get` says about a task: its settings, its state and its times."""
    now = int(time.time() * 1000)
    ended = life_cycle_state in ("TERMINATED", "SKIPPED")
    start_time = start_time or now
    times = {"start_time": start_time}
    if ended:
        times |= {"end_time": now, "execution_duration": now - start_time}
    return RunTaskInfo(
        **{**task.model_dump(exclude_none=True), **shown},
        **times,
        run_id=run_id,
        attempt_number=0,
        state=RunState(life_cycle_state=life_cycle_state, result_state=result_state, state_message=message),
    )


# How many failed tries of a run stay visible. A task can be tried again without a limit.
_KEPT_ATTEMPTS = 100


async def _execute_with_retries(
    task: Task,
    context: _Context,
    task_run_id: int,
    own: Dict[str, Any],
    show: Callable[[RunTaskInfo], None] = lambda info: None,
    attempt: int = 0,
    retry_again: Callable[[int], bool] = lambda attempt: False,
) -> RunTaskInfo:
    """Execute a task, and again after a failure if its settings say so. Each try has its own run ID.

    `show` gets the state of the task between two tries. `retry_again` decides for a continuous job.
    """
    run = _current_run.get() or {}
    tries = 0
    while True:
        own = {**own, "task.execution_count": attempt + 1, "task_retry_count": attempt}
        info = await _execute_task(task, context, task_run_id, own)
        info = info.model_copy(update={"attempt_number": attempt})
        result = info.state.result_state
        wanted = task.max_retries or 0
        is_failure = result == RunResultState.FAILED or (
            result == RunResultState.TIMEDOUT and bool(task.retry_on_timeout) and not run.get("_timed_out")
        )
        again = wanted < 0 or tries < wanted or retry_again(tries)
        handle = _stop_handles.get(run.get("run_id"))
        if not is_failure or not again or run.get("_cancel_requested") or (handle is not None and handle.stopped):
            return info
        attempts = run.setdefault("_attempts", [])
        attempts.append(info.model_dump(exclude_none=True))
        for old in attempts[:-_KEPT_ATTEMPTS]:
            _forget_outputs([old])
        del attempts[:-_KEPT_ATTEMPTS]
        tries, attempt, task_run_id = tries + 1, attempt + 1, _next_run_id()
        logger.info(f"Task '{task.task_key}' failed. Try {tries + 1} is run {task_run_id}")

        def shown(life_cycle_state: str, message: Optional[str] = None) -> RunTaskInfo:
            waiting = _task_info(task, task_run_id, None, message, life_cycle_state)  # noqa: B023
            return waiting.model_copy(update={"attempt_number": attempt})  # noqa: B023

        # Without a pause, a task that fails at once and has no limit would keep MiniLake busy.
        pause = max((task.min_retry_interval_millis or 0) / 1000, 1 if wanted < 0 else 0)
        if pause:
            show(shown("WAITING_FOR_RETRY", info.state.state_message))
            end = time.monotonic() + pause
            while (left := end - time.monotonic()) > 0 and not (handle is not None and handle.stopped):
                await asyncio.sleep(min(left, 0.2))
            if handle is not None and handle.stopped:
                stopped = _task_info(task, task_run_id, *_stopped_result(run))
                return stopped.model_copy(update={"attempt_number": attempt})
        show(shown("RUNNING"))


def _lineage_origin(task: Task) -> Dict[str, Any]:
    """What the lineage of this task says about where it comes from."""
    run = _current_run.get() or {}
    notebook = task.notebook_task and _find_notebook_id(task.notebook_task.notebook_path)
    job = {"job_id": str(run.get("job_id")), "job_run_id": str(run.get("run_id"))}
    return lineage.entity("JOB", run.get("job_id"), run.get("run_id"), job_info=job, notebook_id=notebook)


def _find_notebook_id(path: str) -> Optional[str]:
    try:
        return str(workspace._object_id(workspace._normalize(path)))
    except DatabricksError:
        return None


async def _execute_task(task: Task, context: _Context, task_run_id: int, own: Dict[str, Any]) -> RunTaskInfo:
    """Execute a single task for real. Returns its terminal RunTaskInfo.

    `own` has the dynamic values of only this task, such as the input of an iteration.
    """
    start_time = int(time.time() * 1000)
    task_values = context.references.task_values

    def ended(result_state: Optional[RunResultState], message: Optional[str] = None, **shown: Any) -> RunTaskInfo:
        return _task_info(task, task_run_id, result_state, message, start_time=start_time, **shown)

    def failed(message: str) -> RunTaskInfo:
        _store_output(task_run_id, None, message)
        return ended(RunResultState.FAILED, message)

    lineage.origin.set(_lineage_origin(task))
    task = _on_its_cluster(task, context.job_clusters)
    task, run_argv = _with_run_parameters(task, context.job_defaults, context.params)
    argv = context.argv + run_argv
    own = {"task.name": task.task_key, "task_key": task.task_key, "task.run_id": task_run_id, **own}
    try:
        task = _task_with_values(task, context.references, own)
        if execute := _local_executor(task):
            outcome = await execute(task, replace(context, task_run_id=task_run_id))
            error = outcome.message if outcome.result_state in _FAILED_STATES else None
            _store_output(task_run_id, outcome.logs, error, details=outcome.output)
            return ended(outcome.result_state, outcome.message, **outcome.shown)
    except DatabricksError as e:
        return failed(e.message)

    script_path = None
    if task.notebook_task is not None:
        script_ref = task.notebook_task.notebook_path
        static_args = [f"{k}={v}" for k, v in (task.notebook_task.base_parameters or {}).items()]
    elif task.spark_python_task is not None:
        script_ref = task.spark_python_task.python_file
        static_args = list(task.spark_python_task.parameters or [])
    else:
        script_ref = None
        static_args = []

    if script_ref is not None:
        try:
            script_path = (
                _find_notebook(script_ref) if task.notebook_task else workspace.resolve_workspace_path(script_ref)
            )
        except DatabricksError:
            script_path = None
        if script_path is None or not script_path.exists():
            return failed(f"Workspace file '{script_ref}' not found")

    try:
        environment = serverless.environment_for(
            task, context.environments, script_path if task.notebook_task else None
        )
    except serverless.ServerlessError as e:
        return failed(str(e))

    if script_path is None and (task.python_wheel_task is None or environment is None):
        # A task type that MiniLake does not know, or a wheel without an environment: SKIPPED, not faked.
        logger.info(f"Task '{task.task_key}' has no executable task type: skipping")
        return ended(None, life_cycle_state="SKIPPED")

    try:
        env_vars = task.new_cluster.spark_env_vars if task.new_cluster else None
        resolved_env = _resolve_secret_env_vars(env_vars)
    except DatabricksError as e:
        return failed(e.message)

    logger.info(f"Running task '{task.task_key}' (run {task_run_id})")
    run = _current_run.get() or {}
    common = {
        "timeout_seconds": task.timeout_seconds or None,  # 0 means no limit, as on Databricks
        "env": resolved_env,
        "handle": _stop_handles.get(run.get("run_id")),
    }
    try:
        if environment is not None:
            result = await _run_serverless(task, environment, script_path, static_args + argv, common, task_values)
        else:
            pypi_packages, pypi_index_urls = _pypi_libraries(task)
            run_task = docker_executor.run_python_task
            names = None if task.notebook_task else notebook_source.databricks_names(script_path)
            if task.notebook_task or names:
                run_task = functools.partial(docker_executor.run_notebook_task, task_values=task_values, names=names)
            result = await run_task(
                str(script_path),
                args=static_args + argv,
                packages=_maven_packages(task),
                pypi_packages=pypi_packages,
                pypi_index_urls=pypi_index_urls,
                **common,
            )
    except (docker_executor.InvalidLibraryError, UnsupportedNotebookError) as e:
        return failed(str(e))

    output = result.notebook_output or {}
    _store_output(task_run_id, result.logs, result.error, output.get("result"))
    if output.get("task_values"):
        task_values[task.task_key] = output["task_values"]
    return ended(*_container_result(result, run))


def _container_result(
    result: docker_executor.ExecutionResult, run: Dict[str, Any]
) -> Tuple[RunResultState, Optional[str]]:
    """How a task ended that ran in a container."""
    if result.timed_out:
        return RunResultState.TIMEDOUT, "Task execution timed out"
    if result.stopped:
        return _stopped_result(run)
    if result.error:
        return RunResultState.FAILED, result.error
    if result.exit_code == 0:
        return RunResultState.SUCCESS, None
    return RunResultState.FAILED, f"Task exited with code {result.exit_code}"


async def _run_serverless(
    task: Task,
    environment: serverless.Environment,
    script_path: Optional[Path],
    args: List[str],
    common: Dict[str, Any],
    task_values: Dict[str, Dict[str, Any]],
) -> docker_executor.ExecutionResult:
    """Run a notebook, a Python file or a wheel in its serverless environment."""
    if task.python_wheel_task is not None:
        wheel = task.python_wheel_task
        named = [f"--{name}={value}" for name, value in (wheel.named_parameters or {}).items()]
        command = ["wheel", wheel.package_name, wheel.entry_point, *(wheel.parameters or []), *named]
        return await serverless.run_task(environment, command, **common)
    names = None if task.notebook_task else notebook_source.databricks_names(script_path)
    if names == []:
        return await serverless.run_task(environment, ["script", str(script_path), *args], **common)
    with docker_executor.notebook_run(str(script_path), "connect", task_values=task_values, names=names) as run:
        result = await serverless.run_task(environment, ["script", str(run.launcher), *args], **common)
        result.notebook_output = notebook_source.read_output(run.folder)
        return result


def _stopped_result(run: Dict[str, Any]) -> Tuple[RunResultState, str]:
    """The result of a run that was stopped, and of its tasks that did not finish."""
    if run.get("_timed_out"):
        return RunResultState.TIMEDOUT, "Run timed out"
    return RunResultState.CANCELED, "Run canceled"


def _run_if_satisfied(run_if: RunIf, dep_results: List[RunTaskInfo]) -> bool:
    """Evaluate a task's run_if condition against its *direct* dependencies'
    real outcomes (matches real Databricks semantics, not transitive)."""
    if not dep_results:
        return True
    result_states = [r.state.result_state for r in dep_results if r.state]
    life_cycles = [r.state.life_cycle_state for r in dep_results if r.state]
    total = len(dep_results)
    # A task that a condition excluded counts as a task that succeeded.
    succeeded = sum(1 for s in result_states if s in (RunResultState.SUCCESS, RunResultState.EXCLUDED))
    failed = sum(1 for s in result_states if s in (RunResultState.FAILED, RunResultState.TIMEDOUT))
    done = sum(1 for lc in life_cycles if lc in (RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED))

    if run_if == RunIf.ALL_DONE:
        return done == total
    if run_if == RunIf.AT_LEAST_ONE_SUCCESS:
        return succeeded >= 1
    if run_if == RunIf.ALL_FAILED:
        return failed == total
    if run_if == RunIf.AT_LEAST_ONE_FAILED:
        return failed >= 1
    if run_if == RunIf.NONE_FAILED:
        return failed == 0 and RunLifeCycleState.TERMINATED in life_cycles
    return succeeded == total  # ALL_SUCCESS (default)


def _end_unfinished_tasks(run: Dict[str, Any]) -> None:
    """Give the tasks that did not end the state of their run, which did."""
    for task in run.get("tasks") or []:
        if task["state"]["life_cycle_state"] not in ("TERMINATED", "SKIPPED"):
            task.update(state=dict(run["state"]), end_time=run["end_time"])


def _is_excluded(task: Task, results: Dict[str, RunTaskInfo]) -> bool:
    """Whether a condition before this task had the other outcome, or excluded all tasks before it."""
    dependencies = task.depends_on or []
    excluded = [results[d.task_key].state.result_state == RunResultState.EXCLUDED for d in dependencies]
    if dependencies and all(excluded):
        return True
    for dependency in dependencies:
        outcome = (results[dependency.task_key].condition_task or {}).get("outcome")
        if dependency.outcome and outcome and dependency.outcome.lower() != outcome:
            return True
    return False


async def _execute_run(
    run_id: int, argv: List[str], params: Optional[RunNowRequest] = None, rerun: Optional[List[str]] = None
) -> None:
    """Background coroutine: real DAG scheduler.

    Tasks with no unmet dependencies run concurrently (via asyncio.gather),
    matching how Databricks actually schedules independent tasks in parallel.
    Each task's run_if is evaluated against its *direct* dependencies' real
    outcomes before it runs; a task whose condition isn't met is SKIPPED.
    A repair gives the tasks to `rerun`. The other tasks keep their results.
    """
    run = _state["runs"].get(run_id)
    if run is None:
        return
    run["state"] = {"life_cycle_state": "RUNNING", "result_state": None, "state_message": None}
    if rerun is None:
        run["start_time"] = int(time.time() * 1000)
    _current_run.set(run)
    handle = _stop_handles.setdefault(run_id, docker_executor.StopHandle())

    try:
        await _execute_run_tasks(run_id, argv, params or RunNowRequest(job_id=0), rerun)
    except Exception as e:
        import traceback

        diagnostic = docker_executor.redact_url_credentials(traceback.format_exc())
        message = docker_executor.redact_url_credentials(f"Run execution failed: {type(e).__name__}: {e}")
        logger.error("Run %s failed unexpectedly: %s", run_id, diagnostic)
        run["end_time"] = int(time.time() * 1000)
        run["state"] = {
            "life_cycle_state": "TERMINATED",
            "result_state": RunResultState.FAILED.value,
            "state_message": message,
        }
        _store_output(run_id, None, diagnostic)
        _end_unfinished_tasks(run)
    finally:
        # After a reset, a new run can have the same ID.
        if _stop_handles.get(run_id) is handle:
            del _stop_handles[run_id]


async def _execute_run_tasks(run_id: int, argv: List[str], params: RunNowRequest, rerun: Optional[List[str]]) -> None:
    """Run the shared DAG scheduler after the outer run boundary is established."""
    run = _state["runs"][run_id]
    # A submitted run carries its own tasks (no job_id); a triggered run reads them
    # from the job. Everything downstream (the DAG, run_if, cancellation) is shared.
    job = _state["jobs"].get(run["job_id"])
    task_source = run.get("_tasks")
    if task_source is None:
        task_source = (job["settings"].get("tasks") if job else []) or []
    tasks = [Task(**t) for t in task_source]
    # A submitted run carries these fields itself, like its tasks.
    settings = job["settings"] if job else {field: run.get(f"_{field}") for field in _SUBMITTED_FIELDS}
    graph_error = _task_graph_error(tasks)
    if settings.get("git_source") and not graph_error:
        from minilake.services import repos

        try:
            folder, snapshot = await repos.job_folder(settings["git_source"])
            run["git_source"] = {**settings["git_source"], "git_snapshot": snapshot}
            tasks = [job_flow.in_git_folder(task, folder) for task in tasks]
        except DatabricksError as e:
            graph_error = e.message
    if graph_error:
        end_ms = int(time.time() * 1000)
        run["tasks"] = [
            RunTaskInfo(
                task_key=task.task_key,
                state=RunState(life_cycle_state="SKIPPED", state_message=graph_error),
            ).model_dump(exclude_none=True)
            for task in tasks
        ]
        run["end_time"] = end_ms
        run["state"] = {
            "life_cycle_state": "TERMINATED",
            "result_state": RunResultState.FAILED.value,
            "state_message": graph_error,
        }
        logger.warning("Run %s cannot start its tasks: %s", run_id, graph_error)
        return

    if params.only:
        tasks = [task for task in tasks if task.task_key in params.only]
    task_by_key = {t.task_key: t for t in tasks}
    deps_by_key = {t.task_key: [d.task_key for d in (t.depends_on or []) if d.task_key in task_by_key] for t in tasks}
    tasks = [
        t.model_copy(update={"depends_on": [d for d in t.depends_on or [] if d.task_key in task_by_key] or None})
        for t in tasks
    ]
    task_by_key = {t.task_key: t for t in tasks}

    earlier = {t["task_key"]: RunTaskInfo(**t) for t in run.get("tasks") or []} if rerun is not None else {}
    results: Dict[str, RunTaskInfo] = {key: earlier[key] for key in earlier if key in task_by_key and key not in rerun}
    job_defaults = {p["name"]: str(p.get("default") or "") for p in settings.get("parameters") or []}
    context = _Context(
        references=job_flow.References(run, {**job_defaults, **(params.job_parameters or {})}),
        job_defaults=job_defaults,
        params=params,
        argv=argv,
        environments=settings.get("environments"),
        job_clusters={c["job_cluster_key"]: c.get("new_cluster") for c in settings.get("job_clusters") or []},
    )
    # `runs/get` shows every task from the start, so a client can follow the run.
    waiting = {
        key: _task_info(task, _next_run_id(), None, life_cycle_state="BLOCKED" if deps_by_key[key] else "PENDING")
        for key, task in task_by_key.items()
        if key not in results
    }

    def publish() -> None:
        run["tasks"] = [(results.get(key) or waiting[key]).model_dump(exclude_none=True) for key in task_by_key]

    def finish(task_key: str, info: RunTaskInfo) -> None:
        results[task_key] = info
        context.references.results[task_key] = info.state.model_dump()
        publish()

    for key, info in results.items():
        context.references.results[key] = info.state.model_dump()
    publish()
    handle = _stop_handles[run_id]

    def is_stopped() -> bool:
        return bool(run.get("_cancel_requested") or run.get("_timed_out") or handle.stopped)

    def time_out() -> None:
        run["_timed_out"] = True
        handle.stop()

    def first_attempt(task_key: str) -> int:
        """A repair counts on from the last try."""
        return (earlier[task_key].attempt_number or 0) + 1 if task_key in earlier else 0

    def is_kept_alive(task_key: str, tries: int) -> bool:
        """Whether a continuous job with ON_FAILURE tries a task again: while another task is in its first try."""
        others = [info for key, info in waiting.items() if key != task_key and key not in results]
        return (
            run.get("_retry_mode") == "ON_FAILURE"
            and tries < _CONTINUOUS_RETRIES
            and any(info.state.life_cycle_state == "RUNNING" and not info.attempt_number for info in others)
        )

    async def run_one(task_key: str) -> None:
        task, task_run_id = task_by_key[task_key], waiting[task_key].run_id
        dep_results = [results[d] for d in deps_by_key[task_key] if d in results]

        if is_stopped():
            finish(task_key, _task_info(task, task_run_id, *_stopped_result(run)))
        elif _is_excluded(task, results):
            message = "A condition before this task excluded it"
            finish(task_key, _task_info(task, task_run_id, RunResultState.EXCLUDED, message, "SKIPPED"))
        elif not _run_if_satisfied(task.run_if or RunIf.ALL_SUCCESS, dep_results):
            finish(task_key, _task_info(task, task_run_id, None, life_cycle_state="SKIPPED"))
        else:

            def show(info: RunTaskInfo) -> None:
                waiting[task_key] = info
                publish()

            attempt = first_attempt(task_key)
            running = _task_info(task, task_run_id, None, life_cycle_state="RUNNING")
            show(running.model_copy(update={"attempt_number": attempt}))
            retry = functools.partial(is_kept_alive, task_key)
            finish(task_key, await _execute_with_retries(task, context, task_run_id, {}, show, attempt, retry))

    timeout_seconds = settings.get("timeout_seconds")
    timer = asyncio.get_running_loop().call_later(timeout_seconds, time_out) if timeout_seconds else None
    pending = set(waiting)
    unschedulable = False
    try:
        while pending:
            ready = [k for k in pending if all(d in results for d in deps_by_key[k])]
            if not ready:
                # Defensive fallback in case the graph changes after validation.
                unschedulable = True
                for k in pending:
                    message = "Unresolvable dependency or cycle"
                    finish(k, _task_info(task_by_key[k], waiting[k].run_id, None, message, "SKIPPED"))
                break
            outcomes = await asyncio.gather(*(run_one(k) for k in ready), return_exceptions=True)
            for outcome in outcomes:
                if isinstance(outcome, asyncio.CancelledError):
                    raise RuntimeError("A job task was cancelled unexpectedly") from outcome
                if isinstance(outcome, Exception):
                    raise outcome
            pending -= set(ready)
    finally:
        if timer is not None:
            timer.cancel()

    task_results = [results[t.task_key] for t in tasks]
    run["end_time"] = int(time.time() * 1000)

    any_failed = any(t.state and t.state.result_state in _FAILED_STATES for t in task_results)
    # The leaf tasks, which no other task depends on, decide the result of the run.
    leaf_keys = set(task_by_key) - {d for dependencies in deps_by_key.values() for d in dependencies}
    good = (RunResultState.SUCCESS, RunResultState.EXCLUDED)
    leaves_succeeded = all(results[k].state.result_state in good for k in leaf_keys)

    if is_stopped():
        result_state, message = _stopped_result(run)
        run["state"] = {
            "life_cycle_state": "TERMINATED",
            "result_state": result_state.value,
            "state_message": message,
        }
    elif any_failed and leaves_succeeded:
        run["state"] = {
            "life_cycle_state": "TERMINATED",
            "result_state": RunResultState.SUCCESS_WITH_FAILURES.value,
            "state_message": "One or more tasks failed, but all leaf tasks succeeded",
        }
    elif any_failed or unschedulable:
        run["state"] = {
            "life_cycle_state": "TERMINATED",
            "result_state": RunResultState.FAILED.value,
            "state_message": "One or more tasks failed",
        }
    else:
        run["state"] = {
            "life_cycle_state": "TERMINATED",
            "result_state": RunResultState.SUCCESS.value,
            "state_message": None,
        }
    logger.info(f"Run {run_id} terminated: {run['state']}")


def _run_for_token(tokens: Dict[str, int], token: str) -> Optional[int]:
    """The run that this idempotency token started, or None. An error if that run was deleted."""
    run_id = tokens.get(token)
    if run_id is not None and run_id not in _state["runs"]:
        raise DatabricksError("NOT_FOUND", f"Run {run_id} for idempotency token was deleted")
    return run_id


def _new_run(run_id: int, **fields: Any) -> Dict[str, Any]:
    run = {
        "run_id": run_id,
        "state": {"life_cycle_state": "PENDING", "result_state": None, "state_message": None},
        "start_time": int(time.time() * 1000),
        "end_time": None,
        "tasks": [],
        "trigger": "ONE_TIME",
        "_cancel_requested": False,
        **fields,
    }
    _state["runs"][run_id] = run
    return run


# How often a continuous job with the task retry mode ON_FAILURE tries a task again.
_CONTINUOUS_RETRIES = 3


def _active_runs(job_id: int) -> List[Dict[str, Any]]:
    return [run for run in _state["runs"].values() if run["job_id"] == job_id and _is_active(run)]


async def _run_in_turn(run_id: int, req: RunNowRequest) -> None:
    """Execute a run that can be in the queue of its job. The oldest run in the queue goes first."""
    run = _state["runs"][run_id]
    while run["state"]["life_cycle_state"] == "QUEUED":
        job = _state["jobs"].get(run["job_id"])
        others = [other for other in _active_runs(run["job_id"]) if other is not run]
        waiting = [other for other in others if other["state"]["life_cycle_state"] == "QUEUED"]
        if run["_cancel_requested"] or job is None or _state["runs"].get(run_id) is not run:
            run["end_time"] = int(time.time() * 1000)
            run["state"] = {
                "life_cycle_state": "TERMINATED",
                "result_state": RunResultState.CANCELED.value,
                "state_message": "Run canceled while it was in the queue",
            }
            return
        limit = _concurrent_limit(job["settings"])
        if len(others) - len(waiting) < limit and all(run_id < other["run_id"] for other in waiting):
            run["queue_duration"] = int(time.time() * 1000) - run["start_time"]
            break
        await asyncio.sleep(0.1)
    await _execute_run(run_id, [], req)


def _concurrent_limit(settings: Dict[str, Any]) -> int:
    limit = settings.get("max_concurrent_runs")
    return 1 if limit is None else limit


async def _nothing() -> None:
    """What a run does that Databricks skips."""


def _start_job_run(req: RunNowRequest, **fields: Any) -> Tuple[int, "asyncio.Task[None]"]:
    """Start a run of a job in the background. With too many active runs, it waits in the queue or is skipped."""
    if req.job_id not in _state["jobs"]:
        raise DatabricksError("NOT_FOUND", f"Job {req.job_id} not found")
    settings = _state["jobs"][req.job_id]["settings"]
    tasks = _validate(settings)
    if unknown := set(req.only or []) - {task.task_key for task in tasks}:
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"The job has no task '{sorted(unknown)[0]}'")
    run_id = _next_run_id()
    params = req.model_dump(exclude_none=True)
    active, limit = len(_active_runs(req.job_id)), _concurrent_limit(settings)
    run = _new_run(run_id, job_id=req.job_id, run_name=settings.get("name"), _params=params, **fields)
    if active >= limit and (settings.get("queue") or {}).get("enabled") and limit:
        run["state"]["life_cycle_state"] = "QUEUED"
        run["state"]["state_message"] = f"The job already has {limit} active run(s), its max_concurrent_runs"
    elif active >= limit:
        run["end_time"] = run["start_time"]
        run["state"] = {
            "life_cycle_state": "SKIPPED",
            "result_state": RunResultState.MAXIMUM_CONCURRENT_RUNS_REACHED.value,
            "state_message": f"The job already has {active} active run(s), and its max_concurrent_runs is {limit}",
        }
        logger.warning(f"Skipped run {run_id}: {run['state']['state_message']}")
        return run_id, asyncio.create_task(_nothing())
    return run_id, asyncio.create_task(_run_in_turn(run_id, req))


# ============================================================================
# Runs that start by themselves
# ============================================================================

_LOOK_INTERVAL_SECONDS = 0.5
# The pause before a continuous job starts again after a failure: 10 seconds, then twice as long each time.
_FIRST_BACKOFF_SECONDS, _LONGEST_BACKOFF_SECONDS = 10, 3600
# A job that runs each minute makes 1440 runs a day. Older runs that a trigger started are removed.
_KEPT_TRIGGERED_RUNS = 200


async def run_triggers() -> None:
    """Start the runs of schedules, triggers and continuous jobs, for as long as MiniLake runs."""
    while True:
        await asyncio.sleep(_LOOK_INTERVAL_SECONDS)
        for job_id, job in list(_state["jobs"].items()):
            settings = job["settings"]
            if not any(settings.get(name) is not None for name in ("schedule", "trigger", "triggers", "continuous")):
                continue
            if job_id not in _looks or _looks[job_id].done():
                _looks[job_id] = asyncio.create_task(_look_at_triggers(job))
        for job_id in [job_id for job_id, look in _looks.items() if look.done() and job_id not in _state["jobs"]]:
            del _looks[job_id]


async def _look_at_triggers(job: Dict[str, Any]) -> None:
    job_id, now = job["job_id"], time.time()
    try:
        triggers = job_triggers.triggers_of(job["settings"])
        watch = job_triggers.Watch(triggers, _state["triggers"].get(job_id, []))
        _state["triggers"][job_id] = watch.states
        if triggers and triggers[0].kind == "continuous":
            if not triggers[0].paused:
                _keep_running(job_id, triggers[0], watch.states[0], now)
            return
        start = await watch.fired(now, _results_since)
        if start is None or _state["jobs"].get(job_id) is not job:
            return
        request = RunNowRequest(job_id=job_id, job_parameters=start.job_parameters or None)
        _start_job_run(request, trigger=start.trigger, _trigger_details=start.details)
    except DatabricksError as e:
        # For example a job from an older version, which saved any trigger. The next look gives the same error.
        failed = [{"key": "", "error": e.message}]
        if _state["triggers"].get(job_id) != failed:
            logger.warning(f"The trigger of job {job_id} could not start a run: {e.message}")
            _state["triggers"][job_id] = failed
    except Exception:
        logger.exception(f"The trigger of job {job_id} failed")
    _forget_old_runs(job_id)


def _keep_running(job_id: int, trigger: job_triggers.Trigger, state: Dict[str, Any], now: float) -> None:
    """Start the next run of a continuous job if it has no active run."""
    if _active_runs(job_id):
        return
    last = _state["runs"].get(state.get("run_id"))
    if last is not None and state.get("counted") != last["run_id"]:
        state["counted"] = last["run_id"]
        failed = last["state"].get("result_state") in _FAILED_STATES
        state["failures"] = state.get("failures", 0) + 1 if failed else 0
        pause = min(_FIRST_BACKOFF_SECONDS * 2 ** min(state["failures"] - 1, 20), _LONGEST_BACKOFF_SECONDS)
        state["next"] = now + pause if failed else now
    if now < state.get("next", 0):
        return
    mode = trigger.config.get("task_retry_mode")
    state["run_id"], _ = _start_job_run(
        RunNowRequest(job_id=job_id), trigger="CONTINUOUS", _retry_mode=mode, _trigger_details={}
    )
    _forget_old_runs(job_id)


def _results_since(job_id: int, since: float) -> List[str]:
    """The results of the runs of a job that ended after a time."""
    runs = [run for run in _state["runs"].values() if run["job_id"] == job_id and not _is_active(run)]
    ended = [run["state"] for run in runs if (run.get("end_time") or 0) > since * 1000]
    # A run that was skipped did not run.
    results = [state.get("result_state") for state in ended if state["life_cycle_state"] == "TERMINATED"]
    return ["SUCCESS" if result == "SUCCESS_WITH_FAILURES" else result for result in results]


def _forget_old_runs(job_id: int) -> None:
    started = [run for run in _state["runs"].values() if run["job_id"] == job_id and "_trigger_details" in run]
    for run in [run for run in started if not _is_active(run)][:-_KEPT_TRIGGERED_RUNS]:
        _remove_run(run["run_id"])


def _remove_run(run_id: int) -> None:
    run = _state["runs"].pop(run_id)
    _state["task_outputs"].pop(run_id, None)
    _forget_outputs([*(run.get("tasks") or []), *run.get("_attempts", [])])


def _forget_outputs(tasks: List[Dict[str, Any]]) -> None:
    entries = [entry for task in tasks for entry in (task, *(task.get("iterations") or []))]
    ids = [entry["run_id"] for entry in entries if entry.get("run_id")]
    for entry_id in ids:
        _state["task_outputs"].pop(entry_id, None)
    dbt_runner.forget(ids)


@router_files.get("/triggers")
async def list_trigger_states() -> Dict[str, Any]:
    """What MiniLake knows about the triggers of the jobs: the next start, and why a trigger cannot work."""
    shown = []
    for job_id, job in _state["jobs"].items():
        states = {state["key"]: state for state in _state["triggers"].get(job_id, [])}
        try:
            triggers = job_triggers.triggers_of(job["settings"])
        except DatabricksError as e:
            shown.append({"job_id": job_id, "job_name": job["settings"].get("name"), "error": e.message})
            continue
        for trigger in triggers:
            state = states.get(trigger.key, {})
            times = {name: state.get(key) for name, key in (("next_time", "next"), ("last_fired_time", "last_fired"))}
            shown.append(
                {
                    "job_id": job_id,
                    "job_name": job["settings"].get("name"),
                    "type": trigger.kind,
                    "pause_status": "PAUSED" if trigger.paused else "UNPAUSED",
                    **{name: int(value * 1000) for name, value in times.items() if value},
                    **({"error": state["error"]} if state.get("error") else {}),
                }
            )
    return {"is_running": minilake_settings.job_triggers, "triggers": shown}


@router.post("/run-now", response_model=RunNowResponse)
async def run_now(req: RunNowRequest) -> RunNowResponse:
    """Trigger a job run. Executes tasks for real in the background."""
    token = req.idempotency_token
    if token:
        existing_run_id = _run_for_token(_state["run_now_tokens"], token)
        if existing_run_id is not None:
            logger.info(f"Run-now with idempotency token reused run {existing_run_id}")
            return RunNowResponse(run_id=existing_run_id, number_in_job=existing_run_id)

    run_id, _ = _start_job_run(req)
    if token:
        # There is no await between checking the token and recording the new run,
        # so retries are serialized by the single-process event loop.
        _state["run_now_tokens"][token] = run_id
    return RunNowResponse(run_id=run_id, number_in_job=run_id)


@router.post("/runs/submit", response_model=SubmitRunResponse)
async def submit_run(req: SubmitRunRequest) -> SubmitRunResponse:
    """Submit a one-shot run: execute tasks without creating a job first.

    This is the path `databricks bundle run` and most CI code take. It reuses the
    same DAG scheduler `run-now` uses: the only difference is where the task list
    comes from.
    """
    if not req.tasks:
        raise DatabricksError("INVALID_PARAMETER_VALUE", "tasks is required and must not be empty")

    token = req.idempotency_token
    if token:
        existing = _run_for_token(_state["submit_tokens"], token)
        if existing is not None:
            logger.info(f"Submit with idempotency_token '{token}' reused run {existing}")
            return SubmitRunResponse(run_id=existing)

    settings = req.model_dump(exclude_none=True)
    _validate(settings)

    run_id = _next_run_id()
    _new_run(
        run_id,
        job_id=None,
        run_name=req.run_name or f"submit-{run_id}",
        **{f"_{field}": settings.get(field) for field in _SUBMITTED_FIELDS},
    )
    if token:
        _state["submit_tokens"][token] = run_id

    asyncio.create_task(_execute_run(run_id, []))

    logger.info(f"Submitted run {run_id} with {len(req.tasks)} task(s)")
    return SubmitRunResponse(run_id=run_id)


_TERMINATION_CODES = {
    "SUCCESS": ("SUCCESS", "SUCCESS"),
    "SUCCESS_WITH_FAILURES": ("SUCCESS_WITH_FAILURES", "SUCCESS"),
    "CANCELED": ("USER_CANCELED", "SUCCESS"),
    "EXCLUDED": ("SUCCESS", "SUCCESS"),
}


def _status(state: Dict[str, Any]) -> Dict[str, Any]:
    """The newer form of a state: `status` takes the place of `state` in the API 2.2."""
    life_cycle_state = state["life_cycle_state"]
    if life_cycle_state not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
        return {"state": life_cycle_state}
    result_state = state.get("result_state")
    result_state = getattr(result_state, "value", result_state)
    if life_cycle_state == "INTERNAL_ERROR":
        code, kind = "INTERNAL_ERROR", "INTERNAL_ERROR"
    elif result_state == "MAXIMUM_CONCURRENT_RUNS_REACHED":
        code, kind = "MAX_CONCURRENT_RUNS_EXCEEDED", "CLIENT_ERROR"
    elif result_state is None:
        code, kind = "SKIPPED", "SUCCESS"
    else:
        code, kind = _TERMINATION_CODES.get(result_state, ("RUN_EXECUTION_ERROR", "CLIENT_ERROR"))
    details = {"code": code, "type": kind, "message": state.get("state_message")}
    return {"state": "TERMINATED", "termination_details": details}


def _repair_history(run: Dict[str, Any]) -> Optional[List[Dict[str, Any]]]:
    """The original run and its repairs. The last one has the state of the run now."""
    if not run.get("_repair"):
        return None
    return [*run["_earlier_repairs"], _repair_snapshot(run)]


def _repair_snapshot(run: Dict[str, Any]) -> Dict[str, Any]:
    entry = run.get("_repair") or {"type": "ORIGINAL", "start_time": run["start_time"]}
    ids = [task["run_id"] for task in run.get("tasks") or [] if task.get("run_id")]
    return {**entry, "end_time": run.get("end_time"), "state": dict(run["state"]), "task_run_ids": ids}


def _job_parameters(run: Dict[str, Any]) -> Optional[List[Dict[str, Any]]]:
    job = _state["jobs"].get(run["job_id"])
    declared = (job["settings"].get("parameters") if job else None) or []
    given = (run.get("_params") or {}).get("job_parameters") or {}
    names = {p["name"]: p.get("default") for p in declared} | {name: None for name in given if name not in declared}
    defaults = {p["name"]: p.get("default") for p in declared}
    return [
        {"name": name, "default": defaults.get(name), "value": given.get(name, defaults.get(name))} for name in names
    ] or None


def _run_view(request: Request, run: Dict[str, Any], with_tasks: bool = True) -> RunInfo:
    """A run, as `runs/get` and `runs/list` show it."""
    run_id, end_time = run["run_id"], run.get("end_time")
    tasks = [RunTaskInfo(**{**t, "status": _status(t["state"])}) for t in run.get("tasks") or []]
    for task in tasks:
        # Databricks has the iterations only in the run of the loop itself.
        (task.model_extra or {}).pop("iterations", None)
    params = {k: v for k, v in (run.get("_params") or {}).items() if k.endswith("_params")}
    return RunInfo(
        run_id=run_id,
        job_id=run["job_id"],
        job_run_id=run_id,
        number_in_job=run_id,
        original_attempt_run_id=run_id,
        run_name=run.get("run_name"),
        run_type="SUBMIT_RUN" if run["job_id"] is None else "JOB_RUN",
        trigger=run.get("trigger"),
        format="MULTI_TASK",
        creator_user_name=identity.USER_NAME,
        state=RunState(**run["state"]),
        status=_status(run["state"]),
        start_time=run.get("start_time"),
        end_time=end_time,
        run_duration=end_time - run["start_time"] if end_time else None,
        job_parameters=_job_parameters(run),
        overriding_parameters=params or None,
        repair_history=_repair_history(run),
        queue_duration=run.get("queue_duration"),
        tasks=tasks if with_tasks else None,
        run_page_url=_run_page_url(request, run["job_id"], run_id),
        git_source=run.get("git_source"),
    )


def _find_task_run(run_id: int) -> Optional[Tuple[Dict[str, Any], Dict[str, Any]]]:
    """The run that has a task with this run ID, and that task."""
    for run in _state["runs"].values():
        for task in (*(run.get("tasks") or []), *run.get("_attempts", [])):
            if task.get("run_id") == run_id:
                return run, task
            for iteration in task.get("iterations") or []:
                if iteration.get("run_id") == run_id:
                    return run, iteration
    return None


@router.get("/runs/get", response_model=RunInfo)
async def get_run(request: Request, run_id: int = Query(...)) -> RunInfo:
    """Get a run's current status and task results. A task of a run has a run ID too."""
    if run_id in _state["runs"]:
        return _run_view(request, _state["runs"][run_id])
    if found := _find_task_run(run_id):
        run, task = found
        shown = {**run, "state": task["state"], "start_time": task.get("start_time") or run["start_time"]}
        info = _run_view(request, {**shown, "end_time": task.get("end_time"), "tasks": [task], "_repair": None})
        iterations = [{**i, "status": _status(i["state"])} for i in task.get("iterations") or []]
        return info.model_copy(update={"run_id": run_id, "iterations": iterations or None})
    raise DatabricksError("NOT_FOUND", f"Run {run_id} not found")


@router.get("/runs/list", response_model=ListRunsResponse)
async def list_runs(
    request: Request,
    job_id: Optional[int] = Query(None),
    active_only: Optional[bool] = Query(None),
    completed_only: Optional[bool] = Query(None),
    start_time_from: Optional[int] = Query(None),
    start_time_to: Optional[int] = Query(None),
    run_type: Optional[str] = Query(None),
    expand_tasks: Optional[bool] = Query(None),
    limit: Optional[int] = Query(None),
    offset: int = Query(0, ge=0),
    page_token: Optional[str] = Query(None),
) -> ListRunsResponse:
    """List runs, latest start first, optionally filtered by job, activity and start time."""
    if active_only and completed_only:
        raise DatabricksError("INVALID_PARAMETER_VALUE", "active_only and completed_only cannot both be true")
    runs = []
    for run in sorted(_state["runs"].values(), key=lambda r: (r["start_time"], r["run_id"]), reverse=True):
        if start_time_from is not None and run["start_time"] < start_time_from:
            continue
        if start_time_to is not None and run["start_time"] > start_time_to:
            continue
        if job_id is not None and run["job_id"] != job_id:
            continue
        if run_type and run_type.rsplit(".", 1)[-1] != ("SUBMIT_RUN" if run["job_id"] is None else "JOB_RUN"):
            continue
        life_cycle_state = run["state"]["life_cycle_state"]
        is_active = life_cycle_state not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")
        if active_only and not is_active:
            continue
        if completed_only and is_active:
            continue
        runs.append(run)
    # A limit of 0 means the maximum here, but not for jobs/list.
    page, next_token, prev_token = _page(runs, 25 if limit == 0 else limit, offset, page_token, max_limit=25)
    return ListRunsResponse(
        runs=[_run_view(request, run, with_tasks=expand_tasks is not False) for run in page],
        has_more=next_token is not None,
        next_page_token=next_token,
        prev_page_token=prev_token,
    )


def _cancel(run_id: int) -> None:
    _state["runs"][run_id]["_cancel_requested"] = True
    if run_id in _stop_handles:
        _stop_handles[run_id].stop()


def _is_active(run: Dict[str, Any]) -> bool:
    return run["state"]["life_cycle_state"] not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")


@router.post("/runs/cancel-all")
async def cancel_all_runs(req: CancelAllRunsRequest) -> dict:
    """Cancel the active runs of a job. `all_queued_runs` without a job cancels what waits in all queues."""
    if req.job_id is None and not req.all_queued_runs:
        raise DatabricksError("INVALID_PARAMETER_VALUE", "job_id or all_queued_runs is required")
    if req.job_id is not None and req.job_id not in _state["jobs"]:
        raise DatabricksError("NOT_FOUND", f"Job {req.job_id} not found")
    for run_id, run in list(_state["runs"].items()):
        is_queued = run["state"]["life_cycle_state"] == "QUEUED"
        if run["job_id"] == req.job_id and _is_active(run) if req.job_id is not None else is_queued:
            _cancel(run_id)
    return {}


@router.post("/runs/repair")
async def repair_run(req: RepairRunRequest) -> Dict[str, int]:
    """Run some tasks of a finished run again. The other tasks keep their results."""
    run = _state["runs"].get(req.run_id)
    if run is None:
        raise DatabricksError("NOT_FOUND", f"Run {req.run_id} not found")
    if _is_active(run):
        raise DatabricksError("INVALID_STATE", f"Run {req.run_id} is still active, so it cannot be repaired")
    latest = (run.get("_repair") or {}).get("id")
    if req.latest_repair_id != latest:
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"latest_repair_id must be {latest or 'left out'}")
    job = _state["jobs"].get(run["job_id"])
    if run["job_id"] is not None and job is None:
        raise DatabricksError("NOT_FOUND", f"Job {run['job_id']} not found")
    params = RunNowRequest(**{"job_id": 0, **(run.get("_params") or {}), **(req.model_extra or {})})
    tasks = run["_tasks"] if job is None else job["settings"].get("tasks") or []
    tasks = [t for t in tasks if not params.only or t["task_key"] in params.only]
    keys = {t["task_key"] for t in tasks}
    dependencies = {
        t["task_key"]: [d["task_key"] for d in t.get("depends_on") or [] if d["task_key"] in keys] for t in tasks
    }
    done = run.get("tasks") or []
    again = job_flow.rerun_keys(
        done, dependencies, req.rerun_tasks or [], req.rerun_all_failed_tasks, req.rerun_dependent_tasks
    )
    # A task that the job got after this run has no result yet.
    again += [key for key in dependencies if key not in again and key not in {t["task_key"] for t in done}]
    if not again:
        raise DatabricksError("INVALID_PARAMETER_VALUE", "rerun_tasks or rerun_all_failed_tasks must select a task")
    run["_earlier_repairs"] = [*run.get("_earlier_repairs", []), _repair_snapshot(run)]
    repair_id = _next_run_id()
    run.update(
        state={"life_cycle_state": "PENDING", "result_state": None, "state_message": None},
        end_time=None,
        _params=params.model_dump(exclude_none=True),
        _repair={"type": "REPAIR", "id": repair_id, "start_time": int(time.time() * 1000)},
        _cancel_requested=False,
        _timed_out=False,
    )
    asyncio.create_task(_execute_run(req.run_id, [], params, rerun=again))
    logger.info(f"Repairing run {req.run_id}: {', '.join(again)}")
    return {"repair_id": repair_id}


@router.post("/runs/cancel")
async def cancel_run(req: CancelRunRequest) -> dict:
    """Cancel a run: stop its processes and containers, and start no more tasks.

    A SQL task that already runs finishes first."""
    if req.run_id not in _state["runs"]:
        raise DatabricksError("NOT_FOUND", f"Run {req.run_id} not found")
    _cancel(req.run_id)
    return {}


@router.post("/runs/delete")
async def delete_run(req: DeleteRunRequest) -> dict:
    """Delete a run's history. Fails if the run is still active."""
    if req.run_id not in _state["runs"]:
        raise DatabricksError("NOT_FOUND", f"Run {req.run_id} not found")
    if _is_active(_state["runs"][req.run_id]):
        raise DatabricksError("INVALID_STATE", f"Run {req.run_id} is still active")
    _remove_run(req.run_id)
    return {}


@router_files.get("/dbt-artifacts/{task_run_id}")
async def get_dbt_artifacts(task_run_id: int) -> FileResponse:
    """The files that dbt wrote in a dbt_task, as an archive. The output of the task has the link."""
    archive = dbt_runner.artifacts(task_run_id)
    if not archive.exists():
        raise DatabricksError("NOT_FOUND", f"The task run {task_run_id} has no dbt artifacts")
    return FileResponse(archive, media_type="application/gzip", filename=f"dbt-artifacts-{task_run_id}.tar.gz")


@router.get("/runs/get-output", response_model=RunOutputResponse)
async def get_run_output(request: Request, run_id: int = Query(...)) -> RunOutputResponse:
    """Get the real stdout/stderr/error captured for a run (or a single task run)."""
    task_outputs = _state.get("task_outputs", {})

    if run_id in task_outputs:
        out = task_outputs[run_id]
        if dbt := out.get("dbt_output"):
            link = f"{str(request.base_url).rstrip('/')}{dbt['artifacts_link']}"
            out = {**out, "dbt_output": {**dbt, "artifacts_link": link}}
        return RunOutputResponse(**out)

    if run_id in _state["runs"]:
        run = _state["runs"][run_id]
        logs_parts = []
        error_parts = []
        tasks = run.get("tasks", [])
        # Databricks gives the exit value only for one task at a time.
        only = task_outputs.get(tasks[0].get("run_id"), {}) if len(tasks) == 1 else {}
        for task in tasks:
            task_run_id = task.get("run_id")
            out = task_outputs.get(task_run_id)
            if out:
                if out.get("logs"):
                    logs_parts.append(out["logs"])
                if out.get("error"):
                    error_parts.append(out["error"])
        return RunOutputResponse(
            logs="\n".join(logs_parts) or None,
            error="\n".join(error_parts) or None,
            **{key: value for key, value in only.items() if key not in ("logs", "error")},
        )

    raise DatabricksError("NOT_FOUND", f"Run {run_id} not found")


@router.get("/runs/export")
async def export_run(run_id: int = Query(...)) -> Dict[str, Any]:
    """The notebook of a task run as an HTML page, with its output. The VS Code extension shows this page."""
    tasks = [task for run in _state["runs"].values() for task in run.get("tasks") or []]
    tasks = [task for task in tasks if task.get("run_id") == run_id] or (_state["runs"].get(run_id) or {}).get("tasks")
    if not tasks:
        raise DatabricksError("NOT_FOUND", f"Run {run_id} not found")
    if len(tasks) > 1 or not tasks[0].get("notebook_task"):
        message = "Only the run of one notebook task can be exported"
        raise DatabricksError("INVALID_PARAMETER_VALUE", message)
    path = tasks[0]["notebook_task"]["notebook_path"]
    output = _state.get("task_outputs", {}).get(tasks[0]["run_id"]) or {}
    result = (output.get("notebook_output") or {}).get("result")
    text = "\n".join(part for part in (output.get("logs"), result, output.get("error")) if part)
    name = path.rsplit("/", 1)[-1]
    notebook = _find_notebook(path)
    # A notebook that was deleted after the run still has its output.
    content = notebook.read_bytes() if notebook else b"# Databricks notebook source"
    page = notebook_export.to_html(content, name, text)
    return {"views": [{"content": page.decode(), "name": name, "type": "NOTEBOOK"}]}


# ============================================================================
# State Management
# ============================================================================


def restore_state(data: Dict[str, Any]) -> None:
    """Restore state from snapshot, converting JSON object IDs back to integers."""
    global _state
    restored = data.copy()
    # JSON object keys are always strings. These registries are indexed by
    # numeric IDs at runtime, so restore their key types before serving API calls.
    for registry in ("jobs", "runs", "task_outputs", "triggers"):
        if registry in restored:
            restored[registry] = {int(key): value for key, value in restored[registry].items()}
    for job in restored.get("jobs", {}).values():
        job["settings"] = single_task_to_tasks(job["settings"])
    for run in restored.get("runs", {}).values():
        if run["state"]["life_cycle_state"] not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            run["end_time"] = int(time.time() * 1000)
            run["state"] = {
                "life_cycle_state": "INTERNAL_ERROR",
                "result_state": RunResultState.FAILED.value,
                "state_message": "MiniLake was restarted while the run was active",
            }
            _end_unfinished_tasks(run)
    _state.update(restored)


async def reset() -> None:
    """Reset jobs/runs state, and stop the active runs."""
    for handle in _stop_handles.values():
        handle.stop()
    _stop_handles.clear()
    for look in _looks.values():
        look.cancel()
    _looks.clear()
    table_changes.forget_all()
    dbt_runner.forget_all()
    _state.clear()
    _state.update(jobs={}, runs={}, task_outputs={}, submit_tokens={}, run_now_tokens={}, triggers={})
    _state.update(next_job_id=1, next_run_id=1)
