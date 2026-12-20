"""What starts a job by itself: schedules, file arrival, table updates, other jobs, and continuous jobs.

`check` refuses settings that Databricks refuses. `jobs.py` calls `Watch.fired` again and again for
each job that has a trigger, and starts a run when it returns one. The state of a trigger is a plain
dict in the state of the jobs, so it is in the snapshot: files that came while MiniLake was off still count.
"""

import asyncio
import json
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from minilake import external_tables, table_changes
from minilake.cron import Cron
from minilake.errors import DatabricksError

MAX_TRIGGERS = 5
MIN_WAIT_SECONDS = 60
_UNIT_SECONDS = {"MINUTES": 60, "HOURS": 3600, "DAYS": 86400, "WEEKS": 604800}
_LEGACY_FIELDS = ("schedule", "trigger", "continuous")
# The trigger types of `triggers` and of `trigger`, with the name that a run shows.
RUN_TRIGGERS = {
    "schedule": "PERIODIC",
    "periodic": "PERIODIC",
    "file_arrival": "FILE_ARRIVAL",
    "table_update": "TABLE",
    "job_completion": "JOB_COMPLETION",
    "continuous": "CONTINUOUS",
}


def _invalid(message: str) -> DatabricksError:
    return DatabricksError("INVALID_PARAMETER_VALUE", message)


@dataclass
class Trigger:
    """One trigger of a job, from the older fields or from `triggers`."""

    kind: str
    config: Dict[str, Any]
    paused: bool = False
    sql_condition: Optional[Dict[str, Any]] = None
    job_parameters: Dict[str, str] = field(default_factory=dict)

    @property
    def key(self) -> str:
        """What the state of a trigger belongs to. With other settings, a trigger starts again."""
        return json.dumps([self.kind, self.config, self.sql_condition], sort_keys=True)


def _of_entry(entry: Dict[str, Any]) -> Trigger:
    if entry.get("model") is not None:
        raise DatabricksError("NOT_IMPLEMENTED", "MiniLake has no trigger for a model update")
    kinds = [kind for kind in RUN_TRIGGERS if entry.get(kind) is not None]
    if len(kinds) != 1:
        raise _invalid(f"A trigger must have exactly one of {', '.join(RUN_TRIGGERS)}")
    return Trigger(
        kinds[0],
        entry[kinds[0]],
        entry.get("pause_status") == "PAUSED",
        entry.get("sql_condition"),
        (entry.get("overrides") or {}).get("job_parameters") or {},
    )


def triggers_of(settings: Dict[str, Any]) -> List[Trigger]:
    """The triggers of a job. Raises DatabricksError for a combination that Databricks refuses."""
    legacy = [name for name in _LEGACY_FIELDS if settings.get(name) is not None]  # `continuous: {}` is complete
    entries = settings.get("triggers")
    if len(legacy) > 1 or (legacy and entries):
        raise _invalid(f"A job can have only one of {', '.join((*_LEGACY_FIELDS, 'triggers'))}")
    if entries:
        if len(entries) > MAX_TRIGGERS:
            raise _invalid(f"A job can have at most {MAX_TRIGGERS} triggers")
        found = [_of_entry(entry) for entry in entries]
        if len(found) > 1 and any(trigger.kind == "continuous" for trigger in found):
            raise _invalid("A continuous trigger cannot be together with other triggers")
        return found
    if not legacy:
        return []
    value = settings[legacy[0]]
    if legacy[0] == "trigger":
        # A trigger with only a pause status is empty.
        return [_of_entry(value)] if set(value) - {"pause_status"} else []
    config = {name: item for name, item in value.items() if name not in ("pause_status", "sql_condition")}
    return [Trigger(legacy[0], config, value.get("pause_status") == "PAUSED", value.get("sql_condition"))]


def check(settings: Dict[str, Any]) -> None:
    """Raise DatabricksError if Databricks would not save a job with these triggers and limits."""
    limit = settings.get("max_concurrent_runs")
    if limit is not None and not 0 <= limit <= 1000:
        raise _invalid("max_concurrent_runs must be between 0 and 1000")
    for trigger in triggers_of(settings):
        _CHECKS[trigger.kind](trigger.config)
        if trigger.kind == "continuous" and (limit or 1) > 1:
            raise _invalid("A continuous job cannot have max_concurrent_runs above 1")
        if trigger.sql_condition is not None:
            if trigger.kind == "continuous":
                raise _invalid("A continuous job cannot have a sql_condition")
            _check_condition(trigger.sql_condition)
        for name in ("min_time_between_triggers_seconds", "wait_after_last_change_seconds"):
            seconds = trigger.config.get(name)
            if seconds and seconds < MIN_WAIT_SECONDS:  # 0 means that it is not set
                raise _invalid(f"{name} must be at least {MIN_WAIT_SECONDS}")


def _cron(config: Dict[str, Any]) -> Cron:
    expression, zone = config.get("quartz_cron_expression"), config.get("timezone_id")
    if not expression or not zone:
        raise _invalid("schedule needs quartz_cron_expression and timezone_id")
    try:
        return Cron(expression, zone)
    except ValueError as e:
        raise _invalid(f"Invalid schedule '{expression}': {e}") from e


def _check_schedule(config: Dict[str, Any]) -> None:
    if _cron(config).next_after(datetime.now(timezone.utc)) is None:
        raise _invalid(f"The schedule '{config['quartz_cron_expression']}' never starts a run")


def _check_periodic(config: Dict[str, Any]) -> None:
    if config.get("unit") not in _UNIT_SECONDS:
        raise _invalid(f"periodic.unit must be one of {', '.join(_UNIT_SECONDS)}")
    if not isinstance(config.get("interval"), int) or config["interval"] < 1:
        raise _invalid("periodic.interval must be a whole number above 0")


def _check_file_arrival(config: Dict[str, Any]) -> None:
    watched_folder(config.get("url") or "")


def _check_table_update(config: Dict[str, Any]) -> None:
    names = config.get("table_names") or []
    if not names:
        raise _invalid("table_update needs table_names")
    for name in names:
        if len(name.split(".")) != 3:
            raise _invalid(f"'{name}' is not a full table name, such as catalog.schema.table")
    if config.get("condition") not in (None, "ANY_UPDATED", "ALL_UPDATED"):
        raise _invalid("table_update.condition must be ANY_UPDATED or ALL_UPDATED")


def _check_job_completion(config: Dict[str, Any]) -> None:
    monitored = config.get("jobs") or []
    if not 1 <= len(monitored) <= 10 or not all(str(job.get("job_id") or "").isdecimal() for job in monitored):
        raise _invalid("job_completion needs 1 to 10 jobs, each with a job_id")
    if config.get("if_status") not in (None, "SUCCESS", "FAILED", "DONE"):
        raise _invalid("job_completion.if_status must be SUCCESS, FAILED or DONE")


def _check_continuous(config: Dict[str, Any]) -> None:
    if config.get("task_retry_mode") not in (None, "NEVER", "ON_FAILURE"):
        raise _invalid("continuous.task_retry_mode must be NEVER or ON_FAILURE")


_CHECKS = {
    "schedule": _check_schedule,
    "periodic": _check_periodic,
    "file_arrival": _check_file_arrival,
    "table_update": _check_table_update,
    "job_completion": _check_job_completion,
    "continuous": _check_continuous,
}


def _check_condition(condition: Dict[str, Any]) -> None:
    if not condition.get("warehouse_id") or bool(condition.get("sql_query_id")) == bool(condition.get("file")):
        raise _invalid("sql_condition needs a warehouse_id, and either a sql_query_id or a file")
    if condition.get("trigger_mode") not in (None, "QUERY_RETURNS_ROWS", "RESULT_VALUE_CHANGES"):
        raise _invalid("sql_condition.trigger_mode must be QUERY_RETURNS_ROWS or RESULT_VALUE_CHANGES")


def watched_folder(url: str) -> Optional[Path]:
    """The local folder that a file arrival trigger watches. None for a cloud store, which MiniLake cannot see."""
    from minilake.services import uc_storage
    from minilake.services.volume_paths import resolve_volume_path

    path = url.removeprefix("dbfs:")
    if path.startswith("/"):
        folder = resolve_volume_path(path)
        if folder is None:
            raise _invalid(f"'{url}' is not a path in a volume, such as /Volumes/catalog/schema/volume/folder")
        return folder
    locations = uc_storage._state["external_locations"].values()
    if not url or not any(uc_storage._inside(url, location["url"]) for location in locations):
        raise _invalid(f"'{url}' is not in a volume or in an external location of Unity Catalog")
    return external_tables.local_path(url)


def _files_in(folder: Path) -> List[str]:
    # Databricks ignores names with these first characters. Spark writes them while a write is not complete.
    return sorted(
        str(path.relative_to(folder))
        for path in folder.rglob("*")
        if path.is_file() and not any(part[0] in "._" for part in path.relative_to(folder).parts)
    )


@dataclass
class Start:
    """Why a trigger starts a run."""

    trigger: str
    job_parameters: Dict[str, str]
    # What {{job.trigger...}} gives in the run.
    details: Dict[str, Any]


class Watch:
    """The triggers of one job, and their state between two looks at them."""

    def __init__(self, triggers: List[Trigger], states: List[Dict[str, Any]]):
        self.triggers = triggers
        known = {state["key"]: state for state in states}
        self.states = [known.get(trigger.key) or {"key": trigger.key} for trigger in triggers]

    async def fired(self, now: float, completed_since: Any) -> Optional[Start]:
        """The first trigger that fires now. `completed_since(job_id, time)` gives the results of ended runs."""
        for trigger, state in zip(self.triggers, self.states, strict=True):
            if trigger.kind == "continuous":
                continue  # `jobs.py` starts its next run when the last one ends
            if trigger.paused:
                # What happens in a pause does not start a run later.
                state.clear()
                state["key"] = trigger.key
                continue
            if now < state.get("look_at", 0):
                continue
            started = time.monotonic()
            try:
                details = await self._look(trigger, state, now, completed_since)
                state.pop("error", None)
                if details is not None and trigger.sql_condition is not None:
                    details = details if await _condition_is_met(trigger.sql_condition, state) else None
            except DatabricksError as e:
                state["error"], details = e.message, None
            # A folder with very many files must not keep MiniLake busy.
            state["look_at"] = now + 20 * (time.monotonic() - started)
            if details is not None:
                state["last_fired"] = now
                return Start(RUN_TRIGGERS[trigger.kind], trigger.job_parameters, details)
        return None

    async def _look(
        self, trigger: Trigger, state: Dict[str, Any], now: float, completed_since: Any
    ) -> Optional[Dict[str, Any]]:
        """What fired, or None."""
        config = trigger.config
        if trigger.kind in ("schedule", "periodic"):
            due = state.get("next")
            if due is None or due <= now:
                # A time that passed while MiniLake was off does not start a run.
                state["next"] = _next_time(trigger, now, due)
            return {} if due is not None and due <= now < due + 30 else None

        if trigger.kind == "job_completion":
            since = state.setdefault("since", now)
            wanted = config.get("if_status") or "SUCCESS"
            for job in config["jobs"]:
                results = completed_since(int(job["job_id"]), since)
                if not any(wanted == "DONE" or (result == "SUCCESS") == (wanted == "SUCCESS") for result in results):
                    return None
            state["since"] = now
            return {}

        if trigger.kind == "file_arrival":
            folder = watched_folder(config["url"])
            if folder is None:
                raise _invalid(f"MiniLake cannot see files in '{config['url']}'. It watches volumes and local folders")
            files = await asyncio.to_thread(_files_in, folder)
            # A file that gets new content under its old name does not count, as on Databricks.
            new = set(files) - set(state.get("seen", files))
            state["seen"] = files
            details = {"file_arrival": {"location": config["url"]}}
        else:
            versions = {name: await asyncio.to_thread(table_changes.version, name) for name in config["table_names"]}
            seen = state.get("seen", versions)
            new = {name for name, found in versions.items() if found is not None and found != seen.get(name)}
            state["seen"] = {name: found if found is not None else seen.get(name) for name, found in versions.items()}

        if new:
            state["changed_at"] = now
            if trigger.kind == "table_update":
                state["updated"] = sorted({*state.get("updated", []), *new})
        if "changed_at" not in state:
            return None
        if trigger.kind == "table_update":
            if config.get("condition") == "ALL_UPDATED" and set(config["table_names"]) - set(state["updated"]):
                return None
            details = {"table_update": {"updated_tables": state["updated"]}}
        if now - state["changed_at"] < (config.get("wait_after_last_change_seconds") or 0):
            return None
        if now - state.get("last_fired", 0) < (config.get("min_time_between_triggers_seconds") or 0):
            return None
        del state["changed_at"]
        state.pop("updated", None)
        return details


def _next_time(trigger: Trigger, now: float, due: Optional[float]) -> Optional[float]:
    if trigger.kind == "schedule":
        found = _cron(trigger.config).next_after(datetime.fromtimestamp(now, timezone.utc))
        return found.timestamp() if found else None
    interval = trigger.config["interval"] * _UNIT_SECONDS[trigger.config["unit"]]
    start = due if due is not None else now
    return start + interval * ((now - start) // interval + 1)


async def _condition_is_met(condition: Dict[str, Any], state: Dict[str, Any]) -> bool:
    """Run the query of a `sql_condition`. The first value of RESULT_VALUE_CHANGES is only for the comparison."""
    from minilake.services import saved_queries, sql_statements, workspace

    namespace: tuple = (None, None)
    if query_id := condition.get("sql_query_id"):
        sql, *namespace = saved_queries.resolve_query_for_execution(query_id)  # type: ignore[assignment]
    else:
        path = workspace.resolve_workspace_path(condition["file"]["path"])
        if path is None or not path.is_file():
            raise _invalid(f"The file '{condition['file']['path']}' of the sql_condition does not exist")
        sql = path.read_text(encoding="utf-8")
    _, rows = await sql_statements._execute_sql_real(condition["warehouse_id"], sql, *namespace)
    if condition.get("trigger_mode") != "RESULT_VALUE_CHANGES":
        return bool(rows)
    if len(rows) != 1 or len(rows[0]) != 1:
        raise _invalid("The query of a sql_condition with RESULT_VALUE_CHANGES must return one row with one column")
    value = json.dumps(rows[0][0], default=str)
    before, state["value"] = state.get("value"), value
    return before is not None and before != value
