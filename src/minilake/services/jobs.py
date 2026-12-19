"""Jobs API endpoints: real execution via sibling Docker containers.

notebook_task and spark_python_task are executed for real: the referenced
workspace file is run inside a fresh container spawned from a real Spark image
(see `minilake.docker_executor`), as a Databricks notebook or as a plain Python
script. A task with a serverless environment runs in an image of that environment
instead (see `minilake.serverless`), and there python_wheel_task runs too. Other task
types are accepted but marked SKIPPED at run time (documented limitation).
"""

import asyncio
import functools
import json
import logging
import re
import time
from collections import defaultdict, deque
from contextvars import ContextVar
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, Query, Request

from minilake import docker_executor, notebook_export, notebook_source, serverless
from minilake.errors import DatabricksError
from minilake.models.jobs import (
    CancelRunRequest,
    CreateJobRequest,
    CreateJobResponse,
    DeleteJobRequest,
    DeleteRunRequest,
    JobInfo,
    ListJobsResponse,
    ListRunsResponse,
    NewClusterSpec,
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
from minilake.services import workspace

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.2/jobs", tags=["jobs"])

_state: Dict[str, Any] = {
    "jobs": {},  # job_id (int) -> {job_id, created_time, creator_user_name, settings: dict}
    "runs": {},  # run_id (int) -> {..., "_cancel_requested": bool}
    "task_outputs": {},  # task run_id (int) -> {logs, error}
    "submit_tokens": {},  # idempotency_token (str) -> run_id, for runs/submit
    "run_now_tokens": {},  # idempotency_token (str) -> run_id, for jobs/run-now
    "next_job_id": 1,
    "next_run_id": 1,
}

# Run ID -> what stops the processes and containers of that run, while the run is active.
_stop_handles: Dict[int, docker_executor.StopHandle] = {}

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


def _validate_tasks(tasks: List[Task], environments: Optional[List[Dict[str, Any]]]) -> None:
    error = _task_graph_error(tasks)
    try:
        for task in tasks:
            serverless.check_task(task, environments)
    except serverless.ServerlessError as e:
        error = error or str(e)
    if error:
        raise DatabricksError(error_code="INVALID_PARAMETER_VALUE", message=error, status_code=400)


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
        raise DatabricksError(error_code="INVALID_PARAMETER_VALUE", message=message, status_code=400)
    if page_token:
        if not page_token.isdecimal():
            message = f"Invalid page_token '{page_token}'"
            raise DatabricksError(error_code="INVALID_PARAMETER_VALUE", message=message, status_code=400)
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
    _validate_tasks(req.tasks or [], [e.model_dump() for e in req.environments or []])
    job_id = _next_job_id()
    now_ms = int(time.time() * 1000)
    _state["jobs"][job_id] = {
        "job_id": job_id,
        "created_time": now_ms,
        "creator_user_name": "minilake-user",
        "settings": req.model_dump(exclude_none=True),
    }
    logger.info(f"Created job {job_id}: {req.name}")
    return CreateJobResponse(job_id=job_id)


@router.get("/get", response_model=JobInfo)
async def get_job(job_id: int = Query(...)) -> JobInfo:
    """Get a job by ID."""
    if job_id not in _state["jobs"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Job {job_id} not found",
            status_code=404,
        )
    return JobInfo(**_state["jobs"][job_id])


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
    if req.job_id not in _state["jobs"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Job {req.job_id} not found",
            status_code=404,
        )
    job = _state["jobs"][req.job_id]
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
    _validate_tasks(_tasks_from_settings(new_settings), new_settings.get("environments"))
    job["settings"] = new_settings
    return {}


@router.post("/reset")
async def reset_job(req: ResetJobRequest) -> dict:
    """Replace a job's settings entirely."""
    if req.job_id not in _state["jobs"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Job {req.job_id} not found",
            status_code=404,
        )
    new_settings = req.new_settings.model_dump(exclude_none=True)
    _validate_tasks(_tasks_from_settings(new_settings), new_settings.get("environments"))
    _state["jobs"][req.job_id]["settings"] = new_settings
    return {}


@router.post("/delete")
async def delete_job(req: DeleteJobRequest) -> dict:
    """Delete a job."""
    if req.job_id not in _state["jobs"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Job {req.job_id} not found",
            status_code=404,
        )
    del _state["jobs"][req.job_id]
    return {}


# ============================================================================
# Runs: real execution
# ============================================================================


def _store_output(
    task_run_id: int, logs: Optional[str], error: Optional[str], notebook_result: Optional[str] = None
) -> None:
    """Keep the output of a task, unless a reset removed its run in the meantime."""
    run = _current_run.get()
    if run is None or _state["runs"].get(run["run_id"]) is run:
        output = {"logs": logs, "error": error}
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
            raise DatabricksError(
                error_code="INVALID_PARAMETER_VALUE",
                message=f"Workspace SQL path '{display_path}' is not a file",
                status_code=400,
            )
        return sql_path.read_text(encoding="utf-8")
    except DatabricksError:
        raise
    except (OSError, UnicodeError) as e:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message=f"Unable to read workspace SQL file '{display_path}': {e}",
            status_code=400,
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
            raise DatabricksError(
                error_code="RESOURCE_DOES_NOT_EXIST",
                message=f"Workspace file '{sql_task.file.path}' not found",
                status_code=404,
            )
        return _read_sql_task_file(sql_path, sql_task.file.path), None, None

    if sql_task.query is not None:
        return saved_queries.resolve_query_for_execution(sql_task.query.query_id)

    if sql_task.alert is not None:
        alert = alerts.get_alert_or_404(sql_task.alert.alert_id)
        query_id = (alert.get("query_id") or "").strip()
        if not query_id:
            raise DatabricksError(
                error_code="INVALID_PARAMETER_VALUE",
                message=f"Alert '{sql_task.alert.alert_id}' has no query_id",
                status_code=400,
            )
        return saved_queries.resolve_query_for_execution(query_id)

    raise DatabricksError(
        error_code="INVALID_PARAMETER_VALUE",
        message="sql_task must name one of: file, query, alert",
        status_code=400,
    )


async def _execute_sql_task(task: Task, task_run_id: int, now_ms: int) -> RunTaskInfo:
    """Execute sql_task.file for real against minilake's own SQL engine.

    No container is spawned: this is a real SQL statement, and minilake
    already has a real SQL engine (DuckDB): running it through the exact
    same path as the SQL Statement Execution API is the most honest
    implementation, not a simplification.
    """
    from minilake.services import sql_statements, sql_warehouses

    sql_task = task.sql_task
    warehouse_id = sql_task.warehouse_id

    if warehouse_id not in sql_warehouses._state["warehouses"]:
        _store_output(task_run_id, None, f"Warehouse '{warehouse_id}' not found")
        return RunTaskInfo(
            task_key=task.task_key,
            run_id=task_run_id,
            sql_task=sql_task,
            state=RunState(
                life_cycle_state="TERMINATED",
                result_state=RunResultState.FAILED,
                state_message=f"Warehouse '{warehouse_id}' not found",
            ),
            start_time=now_ms,
            end_time=int(time.time() * 1000),
        )

    if sql_task.alert is not None:
        return await _execute_alert_task(task, task_run_id, now_ms, warehouse_id)

    try:
        sql_text, catalog, schema_name = _resolve_sql_task(sql_task)
    except DatabricksError as e:
        _store_output(task_run_id, None, e.message)
        return RunTaskInfo(
            task_key=task.task_key,
            run_id=task_run_id,
            sql_task=sql_task,
            state=RunState(
                life_cycle_state="TERMINATED",
                result_state=RunResultState.FAILED,
                state_message=e.message,
            ),
            start_time=now_ms,
            end_time=int(time.time() * 1000),
        )

    for key, value in (sql_task.parameters or {}).items():
        sql_text = sql_text.replace(f"{{{{{key}}}}}", value)

    try:
        columns, rows = await sql_statements._execute_sql_real(warehouse_id, sql_text, catalog, schema_name)
        _store_output(task_run_id, f"columns={columns}\nrows={rows}", None)
        return RunTaskInfo(
            task_key=task.task_key,
            run_id=task_run_id,
            sql_task=sql_task,
            state=RunState(life_cycle_state="TERMINATED", result_state=RunResultState.SUCCESS),
            start_time=now_ms,
            end_time=int(time.time() * 1000),
        )
    except DatabricksError as e:
        _store_output(task_run_id, None, e.message)
        return RunTaskInfo(
            task_key=task.task_key,
            run_id=task_run_id,
            sql_task=sql_task,
            state=RunState(
                life_cycle_state="TERMINATED",
                result_state=RunResultState.FAILED,
                state_message=e.message,
            ),
            start_time=now_ms,
            end_time=int(time.time() * 1000),
        )


async def _execute_alert_task(task: Task, task_run_id: int, now_ms: int, warehouse_id: str) -> RunTaskInfo:
    """Run a `sql_task.alert`: re-run the watched query and evaluate the condition.

    The task succeeds whether or not the alert fires: a triggered alert is a real
    outcome, not a failure. Which way it went is recorded in the run output, where
    `runs/get-output` surfaces it.
    """
    from minilake.services import alerts

    sql_task = task.sql_task
    try:
        evaluation = await alerts.evaluate_alert(sql_task.alert.alert_id, warehouse_id)
    except DatabricksError as e:
        _store_output(task_run_id, None, e.message)
        return RunTaskInfo(
            task_key=task.task_key,
            run_id=task_run_id,
            sql_task=sql_task,
            state=RunState(
                life_cycle_state="TERMINATED",
                result_state=RunResultState.FAILED,
                state_message=e.message,
            ),
            start_time=now_ms,
            end_time=int(time.time() * 1000),
        )

    logs = f"alert_state={evaluation.state}\ntriggered={evaluation.triggered}\n{evaluation.message}"
    _store_output(task_run_id, logs, None)
    return RunTaskInfo(
        task_key=task.task_key,
        run_id=task_run_id,
        sql_task=sql_task,
        state=RunState(
            life_cycle_state="TERMINATED",
            result_state=RunResultState.SUCCESS,
            state_message=f"Alert {evaluation.state}",
        ),
        start_time=now_ms,
        end_time=int(time.time() * 1000),
    )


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


_TASK_VALUE_RE = re.compile(r"\{\{\s*tasks\.([\w-]+)\.values\.([\w-]+)\s*\}\}")


def _with_task_values(parameter: str, values: Dict[str, Dict[str, Any]]) -> str:
    """Replace `{{tasks.<task>.values.<name>}}` with the value that the earlier task set."""

    def value(match: "re.Match[str]") -> str:
        task, name = match.groups()
        if name not in values.get(task, {}):
            message = f"The task '{task}' did not set the value '{name}', which '{match.group(0)}' needs"
            raise DatabricksError(error_code="INVALID_PARAMETER_VALUE", message=message, status_code=400)
        found = values[task][name]
        return found if isinstance(found, str) else json.dumps(found)

    return _TASK_VALUE_RE.sub(value, parameter)


def _task_with_values(task: Task, values: Dict[str, Dict[str, Any]]) -> Task:
    """The task, with the values of earlier tasks in its parameters."""

    def replace(parameters: Any) -> Any:
        if isinstance(parameters, dict):
            return {name: replace(value) for name, value in parameters.items()}
        if isinstance(parameters, list):
            return [replace(value) for value in parameters]
        return _with_task_values(parameters, values) if isinstance(parameters, str) else parameters

    fields = {
        "notebook_task": ("base_parameters",),
        "spark_python_task": ("parameters",),
        "python_wheel_task": ("parameters", "named_parameters"),
        "sql_task": ("parameters",),
    }
    changed = {}
    for kind, names in fields.items():
        settings = getattr(task, kind)
        if settings is not None:
            changed[kind] = settings.model_copy(update={name: replace(getattr(settings, name)) for name in names})
    return task.model_copy(update=changed)


async def _execute_task(
    task: Task,
    argv: List[str],
    environments: Optional[List[Dict[str, Any]]] = None,
    task_values: Optional[Dict[str, Dict[str, Any]]] = None,
) -> RunTaskInfo:
    """Execute a single task for real. Returns its terminal RunTaskInfo.

    `task_values` has the values that the earlier tasks of the run set. The task adds its own.
    """
    task_values = {} if task_values is None else task_values
    now_ms = int(time.time() * 1000)
    task_run_id = _next_run_id()

    def ended(result_state: RunResultState, message: Optional[str]) -> RunTaskInfo:
        return RunTaskInfo(
            task_key=task.task_key,
            run_id=task_run_id,
            notebook_task=task.notebook_task,
            spark_python_task=task.spark_python_task,
            python_wheel_task=task.python_wheel_task,
            state=RunState(life_cycle_state="TERMINATED", result_state=result_state, state_message=message),
            start_time=now_ms,
            end_time=int(time.time() * 1000),
        )

    def failed(message: str) -> RunTaskInfo:
        _store_output(task_run_id, None, message)
        return ended(RunResultState.FAILED, message)

    try:
        task = _task_with_values(task, task_values)
    except DatabricksError as e:
        return failed(e.message)

    script_path = None
    if task.notebook_task is not None:
        script_ref = task.notebook_task.notebook_path
        static_args = [f"{k}={v}" for k, v in (task.notebook_task.base_parameters or {}).items()]
    elif task.spark_python_task is not None:
        script_ref = task.spark_python_task.python_file
        static_args = list(task.spark_python_task.parameters or [])
    elif task.sql_task is not None and (
        task.sql_task.file is not None or task.sql_task.query is not None or task.sql_task.alert is not None
    ):
        # Runs directly against minilake's own SQL engine, no container needed.
        return await _execute_sql_task(task, task_run_id, now_ms)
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
        environment = serverless.environment_for(task, environments, script_path if task.notebook_task else None)
    except serverless.ServerlessError as e:
        return failed(str(e))

    if script_path is None and (task.python_wheel_task is None or environment is None):
        # Unsupported task type (sql_task.dashboard, dbt_task, pipeline_task, a wheel
        # without an environment, ...): SKIPPED, not faked.
        logger.info(f"Task '{task.task_key}' has no executable task type: skipping")
        return RunTaskInfo(
            task_key=task.task_key,
            run_id=task_run_id,
            state=RunState(life_cycle_state="SKIPPED"),
            start_time=now_ms,
            end_time=now_ms,
        )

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
    if result.timed_out:
        return ended(RunResultState.TIMEDOUT, "Task execution timed out")
    if result.stopped:
        return ended(*_stopped_result(run))
    if result.error:
        return ended(RunResultState.FAILED, result.error)
    if result.exit_code == 0:
        return ended(RunResultState.SUCCESS, None)
    return ended(RunResultState.FAILED, f"Task exited with code {result.exit_code}")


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
    succeeded = sum(1 for s in result_states if s == RunResultState.SUCCESS)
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


async def _execute_run(run_id: int, argv: List[str], params: Optional[RunNowRequest] = None) -> None:
    """Background coroutine: real DAG scheduler.

    Tasks with no unmet dependencies run concurrently (via asyncio.gather),
    matching how Databricks actually schedules independent tasks in parallel.
    Each task's run_if is evaluated against its *direct* dependencies' real
    outcomes before it runs; a task whose condition isn't met is SKIPPED.
    """
    run = _state["runs"].get(run_id)
    if run is None:
        return
    run["state"] = {"life_cycle_state": "RUNNING", "result_state": None, "state_message": None}
    run["start_time"] = int(time.time() * 1000)
    _current_run.set(run)
    handle = _stop_handles.setdefault(run_id, docker_executor.StopHandle())

    try:
        await _execute_run_tasks(run_id, argv, params)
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
    finally:
        # After a reset, a new run can have the same ID.
        if _stop_handles.get(run_id) is handle:
            del _stop_handles[run_id]


async def _execute_run_tasks(run_id: int, argv: List[str], params: Optional[RunNowRequest]) -> None:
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
    settings = (
        job["settings"] if job else {k: run.get(f"_{k}") for k in ("job_clusters", "environments", "timeout_seconds")}
    )
    graph_error = _task_graph_error(tasks)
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
        logger.warning("Run %s rejected an invalid task graph: %s", run_id, graph_error)
        return

    task_by_key = {t.task_key: t for t in tasks}
    deps_by_key = {t.task_key: [d.task_key for d in (t.depends_on or [])] for t in tasks}

    results: Dict[str, RunTaskInfo] = {}
    task_values: Dict[str, Dict[str, Any]] = {}
    job_clusters = {c["job_cluster_key"]: c.get("new_cluster") for c in settings.get("job_clusters") or []}
    job_defaults = {p["name"]: str(p.get("default") or "") for p in settings.get("parameters") or []}
    handle = _stop_handles[run_id]

    def is_stopped() -> bool:
        return bool(run.get("_cancel_requested") or run.get("_timed_out") or handle.stopped)

    def time_out() -> None:
        run["_timed_out"] = True
        handle.stop()

    async def run_one(task_key: str) -> None:
        task = task_by_key[task_key]
        dep_results = [results[d] for d in deps_by_key[task_key] if d in results]

        if is_stopped():
            results[task_key] = RunTaskInfo(
                task_key=task_key,
                state=RunState(life_cycle_state="TERMINATED", result_state=_stopped_result(run)[0]),
            )
        elif not _run_if_satisfied(task.run_if or RunIf.ALL_SUCCESS, dep_results):
            results[task_key] = RunTaskInfo(task_key=task_key, state=RunState(life_cycle_state="SKIPPED"))
        else:
            shared_cluster = job_clusters.get((task.model_extra or {}).get("job_cluster_key"))
            if shared_cluster and task.new_cluster is None:
                task = task.model_copy(update={"new_cluster": NewClusterSpec(**shared_cluster)})
            task, run_argv = _with_run_parameters(task, job_defaults, params or RunNowRequest(job_id=0))
            results[task_key] = await _execute_task(task, argv + run_argv, settings.get("environments"), task_values)

    timeout_seconds = settings.get("timeout_seconds")
    timer = asyncio.get_running_loop().call_later(timeout_seconds, time_out) if timeout_seconds else None
    pending = set(task_by_key.keys())
    unschedulable = False
    try:
        while pending:
            ready = [k for k in pending if all(d in results for d in deps_by_key[k])]
            if not ready:
                # Defensive fallback in case the graph changes after validation.
                unschedulable = True
                for k in pending:
                    results[k] = RunTaskInfo(
                        task_key=k,
                        state=RunState(life_cycle_state="SKIPPED", state_message="Unresolvable dependency or cycle"),
                    )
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
    run["tasks"] = [t.model_dump(exclude_none=True) for t in task_results]
    run["end_time"] = int(time.time() * 1000)

    any_failed = any(
        t.state and t.state.result_state in (RunResultState.FAILED, RunResultState.TIMEDOUT) for t in task_results
    )
    # The leaf tasks, which no other task depends on, decide the result of the run.
    leaf_keys = set(task_by_key) - {d for dependencies in deps_by_key.values() for d in dependencies}
    leaves_succeeded = all(results[k].state.result_state == RunResultState.SUCCESS for k in leaf_keys)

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
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Run {run_id} for idempotency token was deleted",
            status_code=404,
        )
    return run_id


@router.post("/run-now", response_model=RunNowResponse)
async def run_now(req: RunNowRequest) -> RunNowResponse:
    """Trigger a job run. Executes tasks for real in the background."""
    token = req.idempotency_token
    if token:
        existing_run_id = _run_for_token(_state["run_now_tokens"], token)
        if existing_run_id is not None:
            logger.info(f"Run-now with idempotency token reused run {existing_run_id}")
            return RunNowResponse(run_id=existing_run_id, number_in_job=existing_run_id)

    if req.job_id not in _state["jobs"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Job {req.job_id} not found",
            status_code=404,
        )

    settings = _state["jobs"][req.job_id]["settings"]
    _validate_tasks(_tasks_from_settings(settings), settings.get("environments"))

    run_id = _next_run_id()
    now_ms = int(time.time() * 1000)
    _state["runs"][run_id] = {
        "run_id": run_id,
        "job_id": req.job_id,
        "run_name": _state["jobs"][req.job_id]["settings"].get("name"),
        "state": {"life_cycle_state": "PENDING", "result_state": None, "state_message": None},
        "start_time": now_ms,
        "end_time": None,
        "tasks": [],
        "_cancel_requested": False,
    }
    if token:
        # There is no await between checking the token and recording the new run,
        # so retries are serialized by the single-process event loop.
        _state["run_now_tokens"][token] = run_id

    asyncio.create_task(_execute_run(run_id, [], req))

    return RunNowResponse(run_id=run_id, number_in_job=run_id)


@router.post("/runs/submit", response_model=SubmitRunResponse)
async def submit_run(req: SubmitRunRequest) -> SubmitRunResponse:
    """Submit a one-shot run: execute tasks without creating a job first.

    This is the path `databricks bundle run` and most CI code take. It reuses the
    same DAG scheduler `run-now` uses: the only difference is where the task list
    comes from.
    """
    if not req.tasks:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message="tasks is required and must not be empty",
            status_code=400,
        )

    token = req.idempotency_token
    if token:
        existing = _run_for_token(_state["submit_tokens"], token)
        if existing is not None:
            logger.info(f"Submit with idempotency_token '{token}' reused run {existing}")
            return SubmitRunResponse(run_id=existing)

    environments = [e.model_dump(exclude_none=True) for e in req.environments or []]
    _validate_tasks(req.tasks, environments)

    run_id = _next_run_id()
    now_ms = int(time.time() * 1000)
    _state["runs"][run_id] = {
        "run_id": run_id,
        "job_id": None,
        "run_name": req.run_name or f"submit-{run_id}",
        "state": {"life_cycle_state": "PENDING", "result_state": None, "state_message": None},
        "start_time": now_ms,
        "end_time": None,
        "tasks": [],
        "_cancel_requested": False,
        "_tasks": [t.model_dump(exclude_none=True) for t in req.tasks],
        "_job_clusters": [c.model_dump(exclude_none=True) for c in req.job_clusters or []],
        "_environments": environments,
        "_timeout_seconds": req.timeout_seconds,
    }
    if token:
        _state["submit_tokens"][token] = run_id

    asyncio.create_task(_execute_run(run_id, []))

    logger.info(f"Submitted run {run_id} with {len(req.tasks)} task(s)")
    return SubmitRunResponse(run_id=run_id)


@router.get("/runs/get", response_model=RunInfo)
async def get_run(request: Request, run_id: int = Query(...)) -> RunInfo:
    """Get a run's current status and task results."""
    if run_id not in _state["runs"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Run {run_id} not found",
            status_code=404,
        )
    run = _state["runs"][run_id]
    return RunInfo(
        run_id=run["run_id"],
        job_id=run["job_id"],
        run_name=run.get("run_name"),
        state=RunState(**run["state"]),
        start_time=run.get("start_time"),
        end_time=run.get("end_time"),
        tasks=[RunTaskInfo(**t) for t in run.get("tasks", [])],
        run_page_url=_run_page_url(request, run["job_id"], run["run_id"]),
    )


@router.get("/runs/list", response_model=ListRunsResponse)
async def list_runs(
    request: Request,
    job_id: Optional[int] = Query(None),
    active_only: Optional[bool] = Query(None),
    completed_only: Optional[bool] = Query(None),
    start_time_from: Optional[int] = Query(None),
    start_time_to: Optional[int] = Query(None),
    limit: Optional[int] = Query(None),
    offset: int = Query(0, ge=0),
    page_token: Optional[str] = Query(None),
) -> ListRunsResponse:
    """List runs, latest start first, optionally filtered by job, activity and start time."""
    if active_only and completed_only:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message="active_only and completed_only cannot both be true",
            status_code=400,
        )
    runs = []
    for run in sorted(_state["runs"].values(), key=lambda r: (r["start_time"], r["run_id"]), reverse=True):
        if start_time_from is not None and run["start_time"] < start_time_from:
            continue
        if start_time_to is not None and run["start_time"] > start_time_to:
            continue
        if job_id is not None and run["job_id"] != job_id:
            continue
        life_cycle_state = run["state"]["life_cycle_state"]
        is_active = life_cycle_state not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")
        if active_only and not is_active:
            continue
        if completed_only and is_active:
            continue
        runs.append(
            RunInfo(
                run_id=run["run_id"],
                job_id=run["job_id"],
                run_name=run.get("run_name"),
                state=RunState(**run["state"]),
                start_time=run.get("start_time"),
                end_time=run.get("end_time"),
                tasks=[RunTaskInfo(**t) for t in run.get("tasks", [])],
                run_page_url=_run_page_url(request, run["job_id"], run["run_id"]),
            )
        )
    # A limit of 0 means the maximum here, but not for jobs/list.
    page, next_token, prev_token = _page(runs, 25 if limit == 0 else limit, offset, page_token, max_limit=25)
    return ListRunsResponse(
        runs=page, has_more=next_token is not None, next_page_token=next_token, prev_page_token=prev_token
    )


@router.post("/runs/cancel")
async def cancel_run(req: CancelRunRequest) -> dict:
    """Cancel a run: stop its processes and containers, and start no more tasks.

    A SQL task that already runs finishes first."""
    if req.run_id not in _state["runs"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Run {req.run_id} not found",
            status_code=404,
        )
    _state["runs"][req.run_id]["_cancel_requested"] = True
    if req.run_id in _stop_handles:
        _stop_handles[req.run_id].stop()
    return {}


@router.post("/runs/delete")
async def delete_run(req: DeleteRunRequest) -> dict:
    """Delete a run's history. Fails if the run is still active."""
    if req.run_id not in _state["runs"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Run {req.run_id} not found",
            status_code=404,
        )
    life_cycle_state = _state["runs"][req.run_id]["state"]["life_cycle_state"]
    if life_cycle_state in ("PENDING", "RUNNING", "TERMINATING"):
        raise DatabricksError(
            error_code="INVALID_STATE",
            message=f"Run {req.run_id} is still active",
            status_code=400,
        )
    del _state["runs"][req.run_id]
    return {}


@router.get("/runs/get-output", response_model=RunOutputResponse)
async def get_run_output(run_id: int = Query(...)) -> RunOutputResponse:
    """Get the real stdout/stderr/error captured for a run (or a single task run)."""
    task_outputs = _state.get("task_outputs", {})

    if run_id in task_outputs:
        out = task_outputs[run_id]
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
            notebook_output=only.get("notebook_output"),
        )

    raise DatabricksError(
        error_code="NOT_FOUND",
        message=f"Run {run_id} not found",
        status_code=404,
    )


@router.get("/runs/export")
async def export_run(run_id: int = Query(...)) -> Dict[str, Any]:
    """The notebook of a task run as an HTML page, with its output. The VS Code extension shows this page."""
    tasks = [task for run in _state["runs"].values() for task in run.get("tasks") or []]
    tasks = [task for task in tasks if task.get("run_id") == run_id] or (_state["runs"].get(run_id) or {}).get("tasks")
    if not tasks:
        raise DatabricksError(error_code="NOT_FOUND", message=f"Run {run_id} not found", status_code=404)
    if len(tasks) > 1 or not tasks[0].get("notebook_task"):
        message = "Only the run of one notebook task can be exported"
        raise DatabricksError(error_code="INVALID_PARAMETER_VALUE", message=message, status_code=400)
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


def get_state() -> Dict[str, Any]:
    """Get state for snapshotting."""
    return _state.copy()


def restore_state(data: Dict[str, Any]) -> None:
    """Restore state from snapshot, converting JSON object IDs back to integers."""
    global _state
    restored = data.copy()
    # JSON object keys are always strings. These registries are indexed by
    # numeric IDs at runtime, so restore their key types before serving API calls.
    for registry in ("jobs", "runs", "task_outputs"):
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
    _state.update(restored)


async def reset() -> None:
    """Reset jobs/runs state, and stop the active runs."""
    global _state
    for handle in _stop_handles.values():
        handle.stop()
    _stop_handles.clear()
    _state = {
        "jobs": {},
        "runs": {},
        "task_outputs": {},
        "submit_tokens": {},
        "run_now_tokens": {},
        "next_job_id": 1,
        "next_run_id": 1,
    }
