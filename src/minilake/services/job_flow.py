"""The parts of a job that decide what runs: dynamic values, conditions and loops.

These are plain functions on the settings and the results of tasks. `jobs.py` runs the tasks.
"""

import json
import posixpath
import re
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

from minilake import dbt_runner
from minilake.errors import DatabricksError

# The fields of each task type that can have a dynamic value, such as {{tasks.load.values.rows}}.
PARAMETER_FIELDS = {
    "notebook_task": ("base_parameters",),
    "spark_python_task": ("parameters",),
    "python_wheel_task": ("parameters", "named_parameters"),
    "sql_task": ("parameters",),
    "condition_task": ("left", "right"),
    "for_each_task": ("inputs",),
    "run_job_task": ("job_parameters", "notebook_params", "python_named_params", "python_params", "sql_params"),
    "alert_task": ("parameters",),
    "dashboard_task": ("filters",),
    "pipeline_task": ("parameters",),
    "dbt_task": ("commands",),
}
MAX_ITERATIONS = 5000
_REFERENCE = re.compile(r"\{\{\s*([A-Za-z_][\w-]*(?:\.[\w-]+)*)\s*\}\}")
_NUMERIC = {
    "GREATER_THAN": lambda left, right: left > right,
    "GREATER_THAN_OR_EQUAL": lambda left, right: left >= right,
    "LESS_THAN": lambda left, right: left < right,
    "LESS_THAN_OR_EQUAL": lambda left, right: left <= right,
}
_TIMES: Dict[str, Callable[[datetime], Any]] = {
    "iso_datetime": lambda t: t.isoformat(timespec="seconds").replace("+00:00", "Z"),
    "iso_date": lambda t: t.date().isoformat(),
    "timestamp_ms": lambda t: int(t.timestamp() * 1000),
    "year": lambda t: t.year,
    "month": lambda t: t.month,
    "day": lambda t: t.day,
    "hour": lambda t: t.hour,
    "minute": lambda t: t.minute,
    "second": lambda t: t.second,
}


def _invalid(message: str) -> DatabricksError:
    return DatabricksError("INVALID_PARAMETER_VALUE", message)


class References:
    """The dynamic values that a task of one run can name."""

    def __init__(self, run: Dict[str, Any], job_parameters: Dict[str, str]):
        self.run, self.job_parameters = run, job_parameters
        # What the tasks set with dbutils.jobs.taskValues. A repair of the run needs them again.
        self.task_values: Dict[str, Dict[str, Any]] = run.setdefault("_task_values", {})
        self.results: Dict[str, Dict[str, Any]] = {}

    def _find(self, parts: List[str], own: Dict[str, Any]) -> Any:
        """The value of a reference. None when it is not a reference, so the text stays."""
        match parts:
            case ["tasks", task, "values", name]:
                if name not in self.task_values.get(task, {}):
                    reference = "{{" + ".".join(parts) + "}}"
                    raise _invalid(f"The task '{task}' did not set the value '{name}', which '{reference}' needs")
                return self.task_values[task][name]
            case ["tasks", task, "result_state"] if task in self.results:
                state = self.results[task].get("result_state") or self.results[task]["life_cycle_state"]
                return str(getattr(state, "value", state)).lower()
            case ["job", "parameters", name]:
                return self.job_parameters.get(name)
            case ["job", "id"] | ["job_id"]:
                return self.run.get("job_id")
            case ["job", "run_id"] | ["run_id"]:
                return self.run["run_id"]
            case ["job", "name"]:
                return self.run.get("run_name")
            case ["job", "start_time", form] if form in _TIMES:
                return _TIMES[form](datetime.fromtimestamp(self.run["start_time"] / 1000, timezone.utc))
            case ["job", "trigger", "type"]:
                return self.run["trigger"].lower()
            case ["job", "trigger", "time", form] if form in _TIMES:
                return _TIMES[form](datetime.fromtimestamp(self.run["start_time"] / 1000, timezone.utc))
            case ["job", "trigger", kind, name]:
                return ((self.run.get("_trigger_details") or {}).get(kind) or {}).get(name)
            case ["input", *path] if "input" in own:
                value = own["input"]
                for key in path:
                    if not isinstance(value, dict) or key not in value:
                        raise _invalid(f"The input of this iteration has no '{'.'.join(path)}'")
                    value = value[key]
                return value
        return own.get(".".join(parts))

    def resolve(self, value: Any, own: Dict[str, Any]) -> Any:
        """The value with its references replaced. `own` has the values of only this task."""
        if isinstance(value, dict):
            return {name: self.resolve(item, own) for name, item in value.items()}
        if isinstance(value, list):
            return [self.resolve(item, own) for item in value]
        if not isinstance(value, str):
            return value

        def replace(match: "re.Match[str]") -> str:
            found = self._find(match[1].split("."), own)
            if found is None:
                return match[0]
            return found if isinstance(found, str) else json.dumps(found)

        return _REFERENCE.sub(replace, value)


def condition_is_met(task: Dict[str, Any]) -> bool:
    """Compare the two sides of a `condition_task`. (In)equality compares text, the others numbers."""
    op, left, right = task.get("op"), str(task.get("left", "")), str(task.get("right", ""))
    if op in ("EQUAL_TO", "NOT_EQUAL"):
        return (left == right) == (op == "EQUAL_TO")
    if op not in _NUMERIC:
        raise _invalid(f"condition_task.op '{op}' is not one of EQUAL_TO, NOT_EQUAL, {', '.join(_NUMERIC)}")
    try:
        return _NUMERIC[op](float(left), float(right))
    except ValueError:
        raise _invalid(f"condition_task compares numbers with {op}, and has '{left}' and '{right}'") from None


def loop_inputs(task: Dict[str, Any]) -> List[Any]:
    """The inputs of a `for_each_task`: a JSON array, in a text."""
    try:
        inputs = json.loads(task.get("inputs") or "")
    except ValueError:
        raise _invalid(f"for_each_task.inputs is not a JSON array: {task.get('inputs')}") from None
    if not isinstance(inputs, list):
        raise _invalid("for_each_task.inputs must be a JSON array")
    if len(inputs) > MAX_ITERATIONS:
        raise _invalid(f"for_each_task.inputs has {len(inputs)} entries, and {MAX_ITERATIONS} is the maximum")
    return inputs


def check_flow_task(task_key: str, task: Dict[str, Any], has_git_source: bool = False) -> Optional[str]:
    """Why a job cannot have this flow task, or None."""
    if (condition := task.get("condition_task")) is not None:
        missing = [field for field in ("op", "left", "right") if condition.get(field) is None]
        if missing:
            return f"Task '{task_key}': condition_task.{missing[0]} is required."
    if (loop := task.get("for_each_task")) is not None:
        nested = loop.get("task") or {}
        if not loop.get("inputs") or not nested.get("task_key"):
            return f"Task '{task_key}': for_each_task needs inputs, and a task with a task_key."
        if nested.get("for_each_task") is not None:
            return f"Task '{task_key}': a for_each_task cannot have another one inside."
    if (child := task.get("run_job_task")) is not None and not child.get("job_id"):
        return f"Task '{task_key}': run_job_task.job_id is required."
    if (alert := task.get("alert_task")) is not None and not (alert.get("alert_id") or alert.get("workspace_path")):
        return f"Task '{task_key}': alert_task.alert_id is required."
    if (pipeline := task.get("pipeline_task")) is not None and not pipeline.get("pipeline_id"):
        return f"Task '{task_key}': pipeline_task.pipeline_id is required."
    if (dbt := task.get("dbt_task")) is not None and (error := dbt_runner.task_error(dbt, has_git_source)):
        return f"Task '{task_key}': {error}"
    return None


def rerun_keys(
    tasks: List[Dict[str, Any]], dependencies: Dict[str, List[str]], named: List[str], failed: bool, dependents: bool
) -> List[str]:
    """The tasks that a repair runs again, in the order of the job."""
    if unknown := [key for key in named if key not in dependencies]:
        raise _invalid(f"The run has no task '{unknown[0]}'")
    states = {t["task_key"]: (t.get("state") or {}).get("result_state") for t in tasks}
    chosen = set(named)
    if failed:
        chosen |= {key for key in dependencies if states.get(key) not in ("SUCCESS", "EXCLUDED")}
    if dependents or failed:
        while more := {key for key, needs in dependencies.items() if key not in chosen and chosen & set(needs)}:
            chosen |= more
    return [key for key in dependencies if key in chosen]


# Files of a Git repository


def in_git_folder(task: Any, folder: Optional[str]) -> Any:
    """The task, with the paths of its files below this folder of the repository.

    As on Databricks, a job with a `git_source` looks there unless the task says WORKSPACE.
    """
    if task.for_each_task:
        nested = in_git_folder(type(task)(**task.for_each_task["task"]), folder)
        loop = {**task.for_each_task, "task": nested.model_dump(exclude_none=True)}
        return task.model_copy(update={"for_each_task": loop})
    if task.dbt_task is not None:
        settings = task.dbt_task
        if (settings.get("source") or ("GIT" if folder else "WORKSPACE")) == "GIT":
            path = _git_path(task, folder, settings.get("project_directory") or ".")
            return task.model_copy(update={"dbt_task": {**settings, "project_directory": path}})
        return task
    for owner, part, name in (
        (task, "notebook_task", "notebook_path"),
        (task, "spark_python_task", "python_file"),
        (task.sql_task, "file", "path"),
    ):
        settings = getattr(owner, part, None)
        if settings is None or (settings.source or ("GIT" if folder else "WORKSPACE")) != "GIT":
            continue
        path = _git_path(task, folder, getattr(settings, name))
        changed = owner.model_copy(update={part: settings.model_copy(update={name: path})})
        return changed if owner is task else task.model_copy(update={"sql_task": changed})
    return task


def _git_path(task: Any, folder: Optional[str], path: str) -> str:
    if folder is None:
        raise _invalid(f"Task '{task.task_key}' has the source GIT, and the job has no git_source")
    path = posixpath.normpath(path)
    if path.startswith(("/", "..")):
        raise _invalid(f"Task '{task.task_key}': '{path}' must be a path in the Git repository")
    return posixpath.normpath(f"{folder}/{path}")
