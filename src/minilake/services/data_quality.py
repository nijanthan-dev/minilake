"""Monitors of tables and the metrics that they compute.

Two APIs of Databricks show the same monitors: the older `quality-monitors`, which names a table, and
the newer `data-quality`, which uses the id of a table. A refresh runs on the real rows, and writes
the two tables with metrics (see `table_metrics.py`). `run_schedules` starts the refreshes of schedules.

A monitor of a schema (anomaly detection) is a record only.
"""

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, Body, Depends

from minilake import table_metrics
from minilake.cron import Cron
from minilake.errors import DatabricksError
from minilake.services import uc_tables, unity_catalog
from minilake.services.paging import Page
from minilake.services.records import Record, Records, State, invalid, not_found, now_ms, picked
from minilake.services.uc_governance import securable
from minilake.services.vector_search import _type_name

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.1/unity-catalog", tags=["data_quality"])
router_v1 = APIRouter(prefix="/api/data-quality/v1", tags=["data_quality"])
routers = [router, router_v1]

_state: State = {"refreshes": {}}  # the table name in lower case -> its refreshes, the oldest first
_MONITORS = uc_tables.MONITORS
_SCHEMA_MONITORS = Records(_state, "schema_monitors", "Monitor", "object_id")

_WAIT_SECONDS = 20.0
_KEPT_REFRESHES = 100
_ACTIVE_STATES = ("PENDING", "RUNNING")
# The refreshes that have not ended: their task, and the connection on which one computes now.
_tasks: Dict[int, "asyncio.Task[None]"] = {}
_computing: Dict[int, Any] = {}
_next_times: Dict[str, Tuple[Any, float]] = {}

_FIELDS = (
    "assets_dir",
    "baseline_table_name",
    "custom_metrics",
    "data_classification_config",
    "inference_log",
    "notifications",
    "output_schema_name",
    "schedule",
    "slicing_exprs",
    "snapshot",
    "time_series",
)
_KINDS = ("snapshot", "time_series", "inference_log")


def forget(full_name: str) -> None:
    """Remove the refreshes of a table, a schema or a catalog that was deleted."""
    name = full_name.lower()
    for table in [table for table in _state["refreshes"] if f"{table}.".startswith(f"{name}.")]:
        del _state["refreshes"][table]


# ---------------------------------------------------------------------------------- monitors


def _cron(schedule: Record) -> Cron:
    expression, zone = schedule.get("quartz_cron_expression"), schedule.get("timezone_id")
    if not expression or not zone:
        raise invalid("schedule needs quartz_cron_expression and timezone_id")
    try:
        return Cron(expression, zone)
    except ValueError as e:
        raise invalid(f"Invalid schedule '{expression}': {e}") from e


async def _checked(record: Record) -> Record:
    kinds = [kind for kind in _KINDS if record.get(kind) is not None]
    if len(kinds) != 1:
        raise invalid("A monitor needs exactly one of snapshot, time_series and inference_log")
    if not record.get("output_schema_name"):
        raise invalid("output_schema_name is required")
    record["output_schema_name"] = securable("SCHEMA", record["output_schema_name"])
    config = record[kinds[0]]
    if kinds[0] != "snapshot":
        needed = ["timestamp_col"]
        if kinds[0] == "inference_log":
            needed += ["prediction_col", "model_id_col"]
        if missing := [name for name in needed if not config.get(name)]:
            raise invalid(f"{kinds[0]} needs {missing[0]}")
        if not config.get("granularities"):
            raise invalid(f"{kinds[0]} needs granularities, such as ['1 day']")
        for granularity in config["granularities"]:
            table_metrics.interval(granularity)
        columns = [config[name] for name in (*needed, "label_col") if config.get(name)]
        await uc_tables.check_columns(await uc_tables.table_record(record["table_name"]), columns)
    if record.get("schedule"):
        _cron(record["schedule"])
    if record.get("baseline_table_name"):
        await uc_tables.table_record(record["baseline_table_name"])
    base = f"{record['output_schema_name']}.{record['table_name'].rsplit('.', 1)[-1]}"
    names = {f"{kind}_metrics_table_name": f"{base}_{kind}_metrics" for kind in ("profile", "drift")}
    return record | names


async def _create(table_name: str, body: Record) -> Record:
    table = await uc_tables.table_record(table_name)
    record = {"table_name": table["full_name"], "status": "MONITOR_STATUS_ACTIVE", "monitor_version": 0}
    _MONITORS.add(await _checked(record | picked(body, _FIELDS)))
    await _start_refresh(table["full_name"], "MANUAL")  # As on Databricks: a new monitor refreshes once.
    return _MONITORS.get(table_name)


async def _replace(table_name: str, body: Record) -> Record:
    before = _MONITORS.get(table_name)
    kept = {key: before[key] for key in ("table_name", "status", "assets_dir") if key in before}
    version = {"monitor_version": before["monitor_version"] + 1}
    return _MONITORS.put(await _checked(kept | version | picked(body, _FIELDS)))


# --------------------------------------------------------------------------------- refreshes


def _refreshes(table_name: str) -> List[Record]:
    return _state["refreshes"].setdefault(_MONITORS.get(table_name)["table_name"].lower(), [])


def _refresh(table_name: str, refresh_id: Any) -> Record:
    for record in _refreshes(table_name):
        if str(record["refresh_id"]) == str(refresh_id):
            return record
    raise not_found(f"Refresh '{refresh_id}' of the monitor of '{table_name}' does not exist.")


def _new_refresh_id(refreshes: List[Record]) -> int:
    """The time in milliseconds, or the next free number after it. The SDK needs a number."""
    return max([now_ms(), *(refresh["refresh_id"] + 1 for refresh in refreshes)])


async def _start_refresh(table_name: str, trigger: str) -> Record:
    """Start a refresh. Returns when it ends, or after some seconds, and then the refresh goes on."""
    refreshes = _refreshes(table_name)
    if any(r["state"] in _ACTIVE_STATES for r in refreshes):
        raise DatabricksError("INVALID_STATE", f"A refresh of the monitor of '{table_name}' already runs")
    record = {
        "refresh_id": _new_refresh_id(refreshes),
        "state": "PENDING",
        "start_time_ms": now_ms(),
        "trigger": trigger,
    }
    refreshes.append(record)
    del refreshes[:-_KEPT_REFRESHES]
    task = _tasks[record["refresh_id"]] = asyncio.create_task(_run_refresh(_MONITORS.get(table_name), record))
    task.add_done_callback(lambda _task: _tasks.pop(record["refresh_id"], None))
    await asyncio.wait({task}, timeout=_WAIT_SECONDS)
    return record


async def _run_refresh(monitor: Record, refresh: Record) -> None:
    from minilake.services.sql_statements import _uc_session

    def work(conn: Any) -> None:
        _computing[refresh["refresh_id"]] = conn
        try:
            if refresh["state"] != "CANCELED":
                refresh["state"] = "RUNNING"
                _compute(conn, monitor)
        finally:
            del _computing[refresh["refresh_id"]]

    message, state = "", "SUCCESS"
    try:
        async with _uc_session(None, None) as conn:
            await asyncio.to_thread(work, conn)
        if monitor.get("custom_metrics"):
            message = "MiniLake does not compute custom metrics"
    except Exception as e:
        state, message = "FAILED", e.message if isinstance(e, DatabricksError) else str(e)
        logger.warning(f"The refresh of a monitor failed: {type(e).__name__}")
    if refresh["state"] != "CANCELED":
        refresh["state"] = state
        if _MONITORS.has(monitor["table_name"]):
            failure = {"latest_monitor_failure_msg": message if state == "FAILED" else None}
            _MONITORS.put(_MONITORS.get(monitor["table_name"]) | failure)
    refresh["message"] = message
    refresh["end_time_ms"] = now_ms()


def _compute(conn: Any, monitor: Record) -> None:
    """Write the metrics of the table, and how they changed."""
    from minilake.services.sql_statements import _rewrite_sql_for_duckdb

    def source(table: str, log_type: str) -> table_metrics.Source:
        relation = f"temp.main.minilake_monitor_{log_type.lower()}"
        rows = _rewrite_sql_for_duckdb(f"SELECT * FROM {_sql_name(table)}", conn)
        conn.execute(f"CREATE OR REPLACE TEMP TABLE minilake_monitor_{log_type.lower()} AS {rows}")
        shown = conn.execute(f"DESCRIBE {relation}").fetchall()
        return table_metrics.Source(
            relation, [table_metrics.Column(r[0], r[1], _type_name(r[1])) for r in shown], log_type
        )

    config = monitor.get("time_series") or monitor.get("inference_log") or {}
    plan = table_metrics.Plan(
        version=monitor["monitor_version"],
        now=datetime.now(timezone.utc).replace(tzinfo=None),
        time_column=config.get("timestamp_col"),
        granularities=tuple(config.get("granularities") or ()),
        slices=tuple(monitor.get("slicing_exprs") or ()),
        model_column=config.get("model_id_col"),
        prediction=config.get("prediction_col"),
        label=config.get("label_col"),
        classification="CLASSIFICATION" in str(config.get("problem_type")),
    )
    profiles, drifts = (_sql_name(monitor[f"{kind}_metrics_table_name"]) for kind in ("profile", "drift"))
    try:
        rows = source(monitor["table_name"], "INPUT")
        baseline = source(monitor["baseline_table_name"], "BASELINE") if monitor.get("baseline_table_name") else None
        conn.execute("BEGIN")
        try:
            conn.execute(f"CREATE TABLE IF NOT EXISTS {profiles} ({table_metrics.PROFILE_COLUMNS})")
            conn.execute(f"CREATE TABLE IF NOT EXISTS {drifts} ({table_metrics.DRIFT_COLUMNS})")
            if plan.time_column:
                # Each refresh computes all windows again. The metrics of a snapshot stay, as a history.
                conn.execute(f"DELETE FROM {profiles}")
                conn.execute(f"DELETE FROM {drifts}")
            table_metrics.profile(conn, profiles, rows, plan)
            if baseline:
                table_metrics.profile(conn, profiles, baseline, plan)
            table_metrics.drift(conn, profiles, drifts, rows, plan, baseline)
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    finally:
        for log_type in ("input", "baseline"):
            conn.execute(f"DROP TABLE IF EXISTS temp.main.minilake_monitor_{log_type}")


def _sql_name(full_name: str) -> str:
    return ".".join(table_metrics.quoted(part) for part in full_name.split("."))


def _cancel(refresh: Record) -> Record:
    """Stop a refresh that has not ended. The thread ends by itself, because DuckDB stops the query."""
    if refresh["state"] in _ACTIVE_STATES:
        refresh["state"] = "CANCELED"
        if conn := _computing.get(refresh["refresh_id"]):
            conn.interrupt()
    return refresh


async def run_schedules() -> None:
    """Start the refreshes of the monitors that have a schedule, for as long as MiniLake runs."""
    while True:
        await asyncio.sleep(1)
        for monitor in _MONITORS.all():
            try:
                await _follow_schedule(monitor, time.time())
            except Exception as e:
                logger.warning(f"The schedule of a monitor could not start a refresh: {type(e).__name__}")


async def _follow_schedule(monitor: Record, now: float) -> None:
    name, schedule = monitor["table_name"], monitor.get("schedule")
    if not schedule or schedule.get("pause_status") == "PAUSED":
        _next_times.pop(name, None)
        return
    known, due = _next_times.get(name, (None, 0.0))
    if known == schedule and now < due:
        return
    after = _cron(schedule).next_after(datetime.fromtimestamp(now, timezone.utc))
    _next_times[name] = (schedule, after.timestamp() if after else float("inf"))
    if known == schedule and not any(r["state"] in _ACTIVE_STATES for r in _refreshes(name)):
        await _start_refresh(name, "SCHEDULE")


# ---------------------------------------------------------------- the API `quality-monitors`

_MONITOR = "/tables/{table_name}/monitor"


@router.post(_MONITOR, summary="Create a monitor of a table")
async def create_monitor(table_name: str, body: Record = Body(...)) -> Record:
    return await _create(table_name, body)


@router.get(_MONITOR, summary="Get the monitor of a table")
async def get_monitor(table_name: str) -> Record:
    return _MONITORS.get(table_name)


@router.put(_MONITOR, summary="Replace the monitor of a table")
async def update_monitor(table_name: str, body: Record = Body(...)) -> Record:
    return await _replace(table_name, body)


@router.delete(_MONITOR, summary="Delete the monitor of a table")
async def delete_monitor(table_name: str) -> Record:
    """The tables with the metrics stay, as on Databricks."""
    _state["refreshes"].pop(_MONITORS.remove(table_name)["table_name"].lower(), None)
    return {}


@router.get(_MONITOR + "/refreshes", summary="List the refreshes of a monitor")
async def list_refreshes(table_name: str) -> Dict[str, List[Record]]:
    return {"refreshes": _refreshes(table_name)[::-1]}


@router.post(_MONITOR + "/refreshes", summary="Compute the metrics of a monitor")
async def run_refresh(table_name: str) -> Record:
    return await _start_refresh(table_name, "MANUAL")


@router.get(_MONITOR + "/refreshes/{refresh_id}", summary="Get one refresh of a monitor")
async def get_refresh(table_name: str, refresh_id: str) -> Record:
    return _refresh(table_name, refresh_id)


@router.post(_MONITOR + "/refreshes/{refresh_id}/cancel", summary="Cancel one refresh of a monitor")
async def cancel_refresh(table_name: str, refresh_id: str) -> Record:
    _cancel(_refresh(table_name, refresh_id))
    return {}


# -------------------------------------------------------------------- the API `data-quality`

# The same setting has another name in the newer API.
_NEW_NAMES = {
    "timestamp_col": "timestamp_column",
    "prediction_col": "prediction_column",
    "label_col": "label_column",
    "model_id_col": "model_id_column",
}
_OLD_NAMES = {new: old for old, new in _NEW_NAMES.items()}


def _granularity(text: str) -> str:
    """`1 day` from `AGGREGATION_GRANULARITY_1_DAY`."""
    return text.removeprefix("AGGREGATION_GRANULARITY_").replace("_", " ").lower()


def _to_old(config: Record, schema_name: Optional[str]) -> Record:
    """The settings of the newer API in the form of the older one."""
    old = picked(config, ("assets_dir", "baseline_table_name", "custom_metrics", "slicing_exprs", "snapshot"))
    old |= {"output_schema_name": schema_name}
    for kind in ("time_series", "inference_log"):
        if config.get(kind) is not None:
            settings = {_OLD_NAMES.get(key, key): value for key, value in config[kind].items()}
            settings["granularities"] = [_granularity(g) for g in settings.get("granularities") or []]
            if settings.get("problem_type"):
                settings["problem_type"] = settings["problem_type"].replace("INFERENCE_PROBLEM_TYPE_", "PROBLEM_TYPE_")
            old[kind] = settings
    if schedule := config.get("schedule"):
        paused = str(schedule.get("pause_status", "")).removeprefix("CRON_SCHEDULE_PAUSE_STATUS_")
        old["schedule"] = schedule | ({"pause_status": paused} if paused else {})
    if config.get("notification_settings"):
        old["notifications"] = config["notification_settings"]
    return old


def _to_new(monitor: Record, schema_id: Optional[str]) -> Record:
    names = ("assets_dir", "baseline_table_name", "custom_metrics", "slicing_exprs", "snapshot", "monitor_version")
    new = picked(monitor, (*names, "profile_metrics_table_name", "drift_metrics_table_name"))
    new |= {
        "output_schema_id": schema_id,
        "monitored_table_name": monitor["table_name"],
        "status": monitor["status"].replace("MONITOR_STATUS_", "DATA_PROFILING_STATUS_"),
    }
    for kind in ("time_series", "inference_log"):
        if monitor.get(kind) is not None:
            settings = {_NEW_NAMES.get(key, key): value for key, value in monitor[kind].items()}
            words = [g.upper().replace(" ", "_") for g in settings.get("granularities") or []]
            settings["granularities"] = [f"AGGREGATION_GRANULARITY_{word}" for word in words]
            if settings.get("problem_type"):
                settings["problem_type"] = f"INFERENCE_{settings['problem_type']}"
            new[kind] = settings
    if schedule := monitor.get("schedule"):
        status = schedule.get("pause_status") or "UNPAUSED"
        new["schedule"] = schedule | {"pause_status": f"CRON_SCHEDULE_PAUSE_STATUS_{status}"}
    if monitor.get("notifications"):
        new["notification_settings"] = monitor["notifications"]
    if monitor.get("latest_monitor_failure_msg"):
        new["latest_monitor_failure_message"] = monitor["latest_monitor_failure_msg"]
    return new


async def _schemas() -> Dict[str, str]:
    """The name of each schema, by its id."""
    records = list(unity_catalog._state["schemas"].values())
    return {unity_catalog._securable_id("schema", record): record["full_name"] for record in records}


async def _table_name(object_id: str) -> str:
    for record in list(unity_catalog._state["tables"].values()):
        if record.get("table_id") == object_id:
            return record["full_name"]
    # A table that only SQL knows has no record yet.
    for schema in list(unity_catalog._state["schemas"].values()):
        listed = await unity_catalog.list_tables(schema["catalog_name"], schema["name"], page=Page())
        for table in listed["tables"]:
            if table.table_id == object_id:
                return table.full_name
    raise not_found(f"Table with the id '{object_id}' does not exist.")


def _kind(object_type: Any) -> str:
    if object_type not in ("table", "schema"):
        raise invalid("object_type must be table or schema")
    return object_type


async def _table_view(monitor: Record) -> Record:
    table = await uc_tables.table_record(monitor["table_name"])
    ids = {name.lower(): schema_id for schema_id, name in (await _schemas()).items()}
    config = _to_new(monitor, ids.get(monitor["output_schema_name"].lower()))
    return {"object_type": "table", "object_id": table["table_id"], "data_profiling_config": config}


async def _settings(body: Record) -> Record:
    config = body.get("data_profiling_config")
    if not config:
        raise invalid("A monitor of a table needs data_profiling_config")
    schemas = await _schemas()
    if config.get("output_schema_id") not in schemas:
        raise not_found(f"Schema with the id '{config.get('output_schema_id')}' does not exist.")
    return _to_old(config, schemas[config["output_schema_id"]])


@router_v1.post("/monitors", summary="Create a data quality monitor")
async def create_data_quality_monitor(body: Record = Body(...)) -> Record:
    """`object_type` is `table` (data profiling) or `schema` (a record: MiniLake looks for no anomalies)."""
    if _kind(body.get("object_type")) == "schema":
        if body.get("object_id") not in await _schemas():
            raise not_found(f"Schema with the id '{body.get('object_id')}' does not exist.")
        return _SCHEMA_MONITORS.add(picked(body, ("object_type", "object_id", "anomaly_detection_config")))
    name = await _table_name(str(body.get("object_id")))
    return await _table_view(await _create(name, await _settings(body)))


@router_v1.get("/monitors", summary="List the data quality monitors")
async def list_data_quality_monitors(page: Page = Depends()) -> Record:
    tables = [await _table_view(monitor) for monitor in _MONITORS.all()]
    return page.of("monitors", [*tables, *_SCHEMA_MONITORS.all()])


_ONE = "/monitors/{object_type}/{object_id}"


@router_v1.get(_ONE, summary="Get a data quality monitor")
async def get_data_quality_monitor(object_type: str, object_id: str) -> Record:
    if _kind(object_type) == "schema":
        return _SCHEMA_MONITORS.get(object_id)
    return await _table_view(_MONITORS.get(await _table_name(object_id)))


@router_v1.patch(_ONE, summary="Change a data quality monitor")
async def update_data_quality_monitor(
    object_type: str, object_id: str, update_mask: Optional[str] = None, body: Record = Body(...)
) -> Record:
    """`update_mask` names the fields to change, such as `data_profiling_config.schedule`."""
    before = await get_data_quality_monitor(object_type, object_id)
    after = _masked(before, body, update_mask)
    if object_type == "schema":
        return _SCHEMA_MONITORS.put(after)
    return await _table_view(await _replace(await _table_name(object_id), await _settings(after)))


def _masked(before: Any, change: Record, mask: Optional[str]) -> Record:
    """`before` with the fields of the mask from `change`. Without a mask: all fields that `change` has."""
    after = dict(before)
    if not mask or mask == "*":
        configs = {key: value for key, value in change.items() if key.endswith("_config") and value is not None}
        return after | {key: {**(after.get(key) or {}), **value} for key, value in configs.items()}
    for path in mask.split(","):
        target, given = after, change
        *parents, last = path.strip().split(".")
        for parent in parents:
            target[parent] = dict(target.get(parent) or {})
            target, given = target[parent], given.get(parent) or {}
        target.pop(last, None)
        if given.get(last) is not None:
            target[last] = given[last]
    return after


@router_v1.delete(_ONE, summary="Delete a data quality monitor")
async def delete_data_quality_monitor(object_type: str, object_id: str) -> Record:
    if _kind(object_type) == "schema":
        _SCHEMA_MONITORS.remove(object_id)
        return {}
    return await delete_monitor(await _table_name(object_id))


def _refresh_view(object_id: str, refresh: Record) -> Record:
    states = {"state": f"MONITOR_REFRESH_STATE_{refresh['state']}"}
    trigger = {"trigger": f"MONITOR_REFRESH_TRIGGER_{refresh['trigger']}"}
    return refresh | {"object_type": "table", "object_id": object_id} | states | trigger


async def _refreshed_table(object_type: str, object_id: str) -> str:
    if _kind(object_type) == "schema":
        raise invalid("Only a monitor of a table has refreshes")
    return await _table_name(object_id)


@router_v1.post(_ONE + "/refreshes", summary="Compute the metrics of a data quality monitor")
async def create_data_quality_refresh(object_type: str, object_id: str) -> Record:
    table = await _refreshed_table(object_type, object_id)
    return _refresh_view(object_id, await _start_refresh(table, "MANUAL"))


@router_v1.get(_ONE + "/refreshes", summary="List the refreshes of a data quality monitor")
async def list_data_quality_refreshes(object_type: str, object_id: str, page: Page = Depends()) -> Record:
    table = await _refreshed_table(object_type, object_id)
    return page.of("refreshes", [_refresh_view(object_id, r) for r in _refreshes(table)[::-1]])


@router_v1.get(_ONE + "/refreshes/{refresh_id}", summary="Get a refresh of a data quality monitor")
async def get_data_quality_refresh(object_type: str, object_id: str, refresh_id: str) -> Record:
    return _refresh_view(object_id, _refresh(await _refreshed_table(object_type, object_id), refresh_id))


@router_v1.post(_ONE + "/refreshes/{refresh_id}/cancel", summary="Cancel a refresh of a data quality monitor")
async def cancel_data_quality_refresh(object_type: str, object_id: str, refresh_id: str) -> Record:
    refresh = _cancel(_refresh(await _refreshed_table(object_type, object_id), refresh_id))
    return {"refresh": _refresh_view(object_id, refresh)}


@router_v1.delete(_ONE + "/refreshes/{refresh_id}", summary="Delete a refresh of a data quality monitor")
async def delete_data_quality_refresh(object_type: str, object_id: str, refresh_id: str) -> Record:
    table = await _refreshed_table(object_type, object_id)
    refresh = _refresh(table, refresh_id)
    if refresh["state"] in _ACTIVE_STATES:
        raise DatabricksError("INVALID_STATE", f"Refresh '{refresh_id}' runs. Cancel it first")
    _refreshes(table).remove(refresh)
    return {}
