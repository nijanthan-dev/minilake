"""Pipelines API: declarative pipelines that run on open source Spark.

An update runs in its own container with serverless environment 6, whose Spark has Declarative
Pipelines. `pipeline_sql.py` and `launchers/pipeline.py` add what only Databricks has. The tables
are Delta tables in Unity Catalog, so SQL, notebooks and jobs read them like all others.
"""

import asyncio
import json
import logging
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

from fastapi import APIRouter, Body, Depends

from minilake import docker_executor, launchers, pipeline_sql, serverless
from minilake.config import settings
from minilake.errors import DatabricksError
from minilake.models.unity_catalog import CreateSchemaRequest
from minilake.serverless_image import dbruntime
from minilake.services import identity, lineage, unity_catalog, workspace
from minilake.services.records import (
    Page,
    Record,
    Records,
    State,
    conflict,
    invalid,
    new_id,
    not_found,
    now_ms,
    picked,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.0/pipelines", tags=["pipelines"])

# `updates` has the newest update first, and `events` the newest event last.
_state: State = {"pipelines": {}, "updates": {}, "events": {}}
_PIPELINES = Records(_state, "pipelines", "Pipeline", "pipeline_id")
_active: Dict[str, "_Update"] = {}

ENVIRONMENT = "6"  # the Spark of this one has Declarative Pipelines
_ENDED = ("COMPLETED", "FAILED", "CANCELED")
_RUNNING = "Update is RUNNING."  # `launchers/pipeline.py` writes it
_MAX_EVENTS = 2000
_MAX_UPDATES = 50
_SPEC_FIELDS = (
    "budget_policy_id", "catalog", "channel", "clusters", "configuration", "continuous", "deployment", "development",
    "edition", "environment", "event_log", "filters", "libraries", "name", "notifications", "parent_path", "photon",
    "restart_window", "root_path", "schema", "serverless", "serverless_compute_id", "storage", "tags", "target",
    "testing", "trigger", "usage_policy_id",
)  # fmt: skip
_UPDATE_FIELDS = (
    "cause", "full_refresh", "full_refresh_selection", "parameters", "refresh_selection", "validate_only",
)  # fmt: skip
_NOT_LOCAL = {
    "ingestion_definition": "a managed connector of Lakeflow Connect",
    "gateway_definition": "an ingestion gateway",
}


class _Update:
    """An update that runs now."""

    def __init__(self, record: Record):
        self.record = record
        self.folder = _folder(record["pipeline_id"]) / "updates" / record["update_id"]
        self.handle = docker_executor.StopHandle()
        self.task: Optional["asyncio.Task[None]"] = None


def _folder(pipeline_id: str) -> Path:
    return settings.data_dir / "pipelines" / pipeline_id


def _time(milliseconds: int) -> str:
    moment = datetime.fromtimestamp(milliseconds / 1000, timezone.utc)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


# Pipelines


def _spec(body: Record, pipeline_id: str) -> Record:
    for field, what in _NOT_LOCAL.items():
        if body.get(field):
            raise DatabricksError("NOT_IMPLEMENTED", f"{field}: MiniLake cannot run {what}")
    if not body.get("name"):
        raise invalid("name is required")
    if body.get("schema") and body.get("target"):
        raise invalid("Give schema or target, not both")
    for library in body.get("libraries") or []:
        if not any(library.get(kind) for kind in ("notebook", "file", "glob", "jar", "maven", "whl")):
            raise invalid("A library needs one of: notebook, file, glob")
    if not all(isinstance(value, str) for value in (body.get("configuration") or {}).values()):
        raise invalid("The values of configuration must be strings")
    return {**picked(body, _SPEC_FIELDS), "id": pipeline_id}


def _check_name(name: str, body: Record, own_id: Optional[str] = None) -> None:
    same = [p for p in _PIPELINES.all() if p["spec"]["name"] == name and p["pipeline_id"] != own_id]
    if same and not body.get("allow_duplicate_names"):
        message = f"The pipeline name '{name}' is already used by another pipeline. Use allow_duplicate_names."
        raise conflict(message, code="RESOURCE_CONFLICT")


def _add(body: Record) -> Record:
    pipeline_id = new_id()
    spec = _spec(body, pipeline_id)
    _check_name(spec["name"], body)
    return _PIPELINES.add({"pipeline_id": pipeline_id, "spec": spec, "last_modified": now_ms()})


def _updates(pipeline_id: str) -> List[Record]:
    updates = _state.setdefault("updates", {}).setdefault(pipeline_id, [])
    if (active := _active.get(pipeline_id)) and active.record["state"] == "INITIALIZING":
        # The program in the container has written that the tables are next.
        if any(event["message"] == _RUNNING for event in _read_events(active.folder)):
            active.record["state"] = "RUNNING"
    return updates


def _summary(pipeline: Record) -> Record:
    """A pipeline in a list."""
    pipeline_id = pipeline["pipeline_id"]
    updates = _updates(pipeline_id)
    active = _active.get(pipeline_id)
    state = "IDLE"
    if active:
        state = {"RUNNING": "RUNNING", "STOPPING": "STOPPING"}.get(active.record["state"], "STARTING")
    newest = [
        {"update_id": u["update_id"], "state": u["state"], "creation_time": _time(u["creation_time"])}
        for u in updates[:5]
    ]
    failed = bool(updates) and updates[0]["state"] == "FAILED"
    return {
        "pipeline_id": pipeline_id,
        "name": pipeline["spec"]["name"],
        "state": state,
        "health": "UNHEALTHY" if failed else "HEALTHY",
        "creator_user_name": identity.USER_NAME,
        "run_as_user_name": identity.USER_NAME,
        "latest_updates": newest,
    }


@router.post("", summary="Create a pipeline")
async def create_pipeline(body: Record = Body(...)) -> Record:
    if body.get("dry_run"):
        spec = _spec(body, new_id())
        _check_name(spec["name"], body)
        return {"effective_settings": spec}
    pipeline = _add(body)
    if pipeline["spec"].get("continuous"):
        await start(pipeline["pipeline_id"], {})
    return {"pipeline_id": pipeline["pipeline_id"]}


_LIST_FILTER = re.compile(r"\s*(?:(notebook)\s*=|(name)\s+LIKE)\s*'((?:[^']|'')*)'\s*", re.IGNORECASE)


@router.get("", summary="List the pipelines")
async def list_pipelines(filter: Optional[str] = None, page: Page = Depends()) -> Record:  # noqa: A002
    found = sorted(_PIPELINES.all(), key=lambda p: p["pipeline_id"])
    if filter:
        match = _LIST_FILTER.fullmatch(filter)
        if not match:
            raise invalid("The filter is notebook='<path>' or name LIKE '<pattern>'")
        text = match[3].replace("''", "'")
        if match[1]:
            found = [p for p in found if {"path": text} in [x.get("notebook") for x in p["spec"].get("libraries", [])]]
        else:
            pattern = re.compile(re.escape(text).replace("%", ".*").replace("_", "."), re.DOTALL)
            found = [p for p in found if pattern.fullmatch(p["spec"]["name"])]
    if not 0 <= page.size <= 100:
        raise invalid("max_results must not be more than 100")
    page.size = page.size or 25
    return page.of("statuses", [_summary(p) for p in found])


@router.get("/{pipeline_id}", summary="Get a pipeline")
async def get_pipeline(pipeline_id: str) -> Record:
    pipeline = _PIPELINES.get(pipeline_id)
    return {**_summary(pipeline), "spec": pipeline["spec"], "last_modified": pipeline["last_modified"]}


@router.put("/{pipeline_id}", summary="Replace the settings of a pipeline")
async def update_pipeline(pipeline_id: str, body: Record = Body(...)) -> Record:
    pipeline = _PIPELINES.get(pipeline_id)
    expected = body.get("expected_last_modified")
    if expected and int(expected) != pipeline["last_modified"]:
        raise conflict("The pipeline has changed since expected_last_modified", code="RESOURCE_CONFLICT")
    spec = _spec(body, pipeline_id)
    _check_name(spec["name"], body, pipeline_id)
    _PIPELINES.put(pipeline | {"spec": spec, "last_modified": now_ms()})
    return {}


@router.post("/{pipeline_id}/clone", summary="Make a pipeline with the settings of another one")
async def clone_pipeline(pipeline_id: str, body: Record = Body(default={})) -> Record:
    spec = _PIPELINES.get(pipeline_id)["spec"]
    return {"pipeline_id": _add({**spec, **body})["pipeline_id"]}


@router.delete("/{pipeline_id}", summary="Delete a pipeline and its tables")
async def delete_pipeline(pipeline_id: str, cascade: bool = True) -> Record:
    _PIPELINES.get(pipeline_id)
    await _stop(pipeline_id)
    for record in _tables(pipeline_id):
        if cascade:
            await unity_catalog.delete_table(record["full_name"])
        else:
            del record["pipeline_id"], record["pipeline_dataset_type"]
    _PIPELINES.remove(pipeline_id)
    _updates(pipeline_id).clear()
    for store in ("updates", "events"):
        _state.setdefault(store, {}).pop(pipeline_id, None)
    await asyncio.to_thread(shutil.rmtree, _folder(pipeline_id), ignore_errors=True)
    return {}


@router.post("/{pipeline_id}/environment/apply", summary="Apply the environment of a pipeline")
async def apply_environment(pipeline_id: str) -> Record:
    """Each update gets a new container with this environment, so there is nothing to change."""
    _PIPELINES.get(pipeline_id)
    return {}


# Updates


def _update_view(update: Record) -> Record:
    return {k: v for k, v in update.items() if not k.startswith("_")}


@router.post("/{pipeline_id}/updates", summary="Start an update")
async def start_update(pipeline_id: str, body: Record = Body(default={})) -> Record:
    return {"update_id": (await start(pipeline_id, body)).record["update_id"]}


@router.get("/{pipeline_id}/updates", summary="List the updates")
async def list_updates(pipeline_id: str, until_update_id: Optional[str] = None, page: Page = Depends()) -> Record:
    _PIPELINES.get(pipeline_id)
    updates = [_update_view(u) for u in _updates(pipeline_id)]
    if until_update_id:
        ids = [u["update_id"] for u in updates]
        updates = updates[: ids.index(until_update_id) + 1] if until_update_id in ids else updates
    page.size = page.size or 25
    return page.of("updates", updates)


def _update(pipeline_id: str, update_id: str) -> Record:
    _PIPELINES.get(pipeline_id)
    for update in _updates(pipeline_id):
        if update["update_id"] == update_id:
            return update
    raise not_found(f"Update '{update_id}' does not exist.")


@router.get("/{pipeline_id}/updates/{update_id}", summary="Get an update")
async def get_update(pipeline_id: str, update_id: str) -> Record:
    return {"update": _update_view(_update(pipeline_id, update_id))}


@router.get("/{pipeline_id}/updates/{update_id}/graph/elements", summary="List the datasets and flows of an update")
async def list_graph_elements(pipeline_id: str, update_id: str, page: Page = Depends()) -> Record:
    graph = _update(pipeline_id, update_id).get("_graph") or {"datasets": {}, "flows": []}
    elements: List[Record] = []
    for name, dataset in graph["datasets"].items():
        shown = {"dataset_type": dataset["type"], "is_private": dataset["private"]}
        shown["input_flows"] = [flow["name"] for flow in graph["flows"] if flow["target"] == name]
        elements.append({"identifier": name, "dataset": shown})
    for flow in graph["flows"]:
        elements.append(
            {"identifier": flow["name"], "flow": {"flow_type": flow["type"], "output_dataset": flow["target"]}}
        )
    return page.of("graph_elements", elements)


@router.post("/{pipeline_id}/stop", summary="Stop the active update")
async def stop_pipeline(pipeline_id: str) -> Record:
    _PIPELINES.get(pipeline_id)
    if active := _active.get(pipeline_id):
        active.record["state"] = "STOPPING"
        active.handle.stop()
    return {}


async def _stop(pipeline_id: str) -> None:
    if active := _active.get(pipeline_id):
        active.handle.stop()
        if active.task:
            await asyncio.wait({active.task})


async def start(pipeline_id: str, body: Record) -> _Update:
    """Start an update in the background."""
    pipeline = _PIPELINES.get(pipeline_id)
    if active := _active.get(pipeline_id):
        message = f"An active update {active.record['update_id']} already exists for pipeline '{pipeline_id}'."
        raise conflict(message, code="RESOURCE_CONFLICT")
    for field in (
        "reset_checkpoint_selection",
        "rewind_spec",
        "replace_where_overrides",
        "test_only",
        "repair_requests",
    ):
        if body.get(field):
            raise DatabricksError("NOT_IMPLEMENTED", f"MiniLake cannot start an update with {field}")
    record = {
        "cause": "API_CALL",
        "full_refresh": False,
        "validate_only": False,
        **picked(body, _UPDATE_FIELDS),
        "pipeline_id": pipeline_id,
        "update_id": new_id(),
        "creation_time": now_ms(),
        "state": "CREATED",
    }
    update = _active[pipeline_id] = _Update(record)
    _updates(pipeline_id).insert(0, record)
    del _updates(pipeline_id)[_MAX_UPDATES:]
    _log(record, f"Update {record['update_id'][:6]} started by {record['cause']}.", "create_update")
    update.task = asyncio.create_task(_run(pipeline, update))
    return update


def _is_continuous(pipeline: Record, update: Record) -> bool:
    """A job and a validation wait for the end of the update, so they read all data once."""
    return bool(pipeline["spec"].get("continuous")) and not update["validate_only"] and update["cause"] != "JOB_TASK"


async def _follow(pipeline: Record, update: _Update) -> None:
    """Show that the update runs, and which tables a continuous pipeline has already."""
    while True:
        await asyncio.sleep(1)
        messages = [event["message"] for event in await asyncio.to_thread(_read_events, update.folder)]
        if "Update is RUNNING." in messages and update.record["state"] == "INITIALIZING":
            update.record["state"] = "RUNNING"
        if any(message.startswith("The tables have all data.") for message in messages):
            _take_graph(pipeline, update)
            return


def _take_graph(pipeline: Record, update: _Update) -> None:
    if (update.folder / "graph.json").exists():
        update.record["_graph"] = json.loads((update.folder / "graph.json").read_text(encoding="utf-8"))
        _mark_tables(pipeline["pipeline_id"], update.record["_graph"]["datasets"])


async def _run(pipeline: Record, update: _Update) -> None:
    record, run_folder = update.record, update.folder
    ids = {"dlt_pipeline_id": record["pipeline_id"], "dlt_update_id": record["update_id"]}
    lineage.origin.set(lineage.entity("PIPELINE", *ids.values(), dlt_pipeline_info=ids))
    state, error = "FAILED", None
    follow = asyncio.create_task(_follow(pipeline, update))
    try:
        record["state"] = "INITIALIZING"
        _log(record, "Update is INITIALIZING.")
        plan = await _plan(pipeline, record)
        await asyncio.to_thread(_prepare, run_folder, plan)
        environment = serverless.Environment(ENVIRONMENT, _dependencies(pipeline, plan))
        launcher = str(run_folder / launchers.PIPELINE.name)
        result = await serverless.run_task(
            environment, ["script", launcher, str(run_folder)], None, None, update.handle
        )
        if update.handle.stopped:
            state = "CANCELED"
        elif result.exit_code == 0 and not result.error:
            state = "COMPLETED"
        else:
            # The program wrote why it failed. Without its line, the container itself did not work.
            logged = any(event["level"] == "ERROR" for event in _read_events(run_folder))
            error = None if logged else result.error or (result.logs or "")[-2000:]
        _take_graph(pipeline, update)
    except DatabricksError as e:
        error = e.message
    except Exception as e:
        logger.exception("The update of a pipeline failed")
        error = str(e)
    finally:
        follow.cancel()
        _events(record["pipeline_id"]).extend(_shown_event(e, record) for e in _read_events(run_folder))
        if error:
            exceptions = [{"class_name": "PipelineError", "message": error}]
            _log(record, f"Update has FAILED: {error}", level="ERROR", error={"fatal": True, "exceptions": exceptions})
        record["state"] = state
        level = "ERROR" if state == "FAILED" else "INFO"
        _log(record, f"Update {record['update_id'][:6]} is {state}.", level=level)
        if _active.get(record["pipeline_id"]) is update:
            del _active[record["pipeline_id"]]
        await asyncio.to_thread(shutil.rmtree, run_folder, ignore_errors=True)


async def _plan(pipeline: Record, update: Record) -> Record:
    """What the program in the container needs to know."""
    spec, folder = pipeline["spec"], _folder(pipeline["pipeline_id"])
    catalog = spec.get("catalog") or unity_catalog.DEFAULT_CATALOG_NAME
    schema = spec.get("schema") or spec.get("target") or "default"
    configuration = {**(spec.get("configuration") or {}), **(update.get("parameters") or {})}
    sources, dependencies, root = await asyncio.to_thread(_sources, spec, configuration)
    if f"{catalog}.{schema}".lower() not in (name.lower() for name in unity_catalog._state["schemas"]):
        await unity_catalog.create_schema(CreateSchemaRequest(name=schema, catalog_name=catalog))
    return {
        "storage": str(folder / "storage"),
        "catalog": catalog,
        "schema": schema,
        "configuration": configuration,
        "root": str(root),
        "sources": sources,
        "dependencies": dependencies,
        "tables": [table["full_name"] for table in _tables(pipeline["pipeline_id"])],
        "dry": update["validate_only"],
        "continuous": _is_continuous(pipeline, update),
        "full_refresh_all": update["full_refresh"],
        "full_refresh": update.get("full_refresh_selection") or [],
        "refresh": update.get("refresh_selection") or [],
    }


def _dependencies(pipeline: Record, plan: Record) -> List[str]:
    environment = pipeline["spec"].get("environment") or {}
    return [*(environment.get("dependencies") or []), *plan["dependencies"]]


def _source_files(spec: Record) -> Iterable[Path]:
    """The files of the libraries, in their order."""
    for library in spec.get("libraries") or []:
        if notebook := library.get("notebook"):
            places = workspace.workspace_candidates(notebook["path"])
            file = next(filter(None, map(dbruntime.find_notebook, places)), None)
            if file is None:
                raise not_found(f"The notebook '{notebook['path']}' does not exist.")
            yield file
        elif file := library.get("file"):
            yield _existing(file["path"])
        elif glob := library.get("glob"):
            pattern = glob["include"]
            if not pattern.endswith("/**"):
                yield _existing(pattern)
                continue
            folder = _existing(pattern.removesuffix("/**"))
            yield from sorted(f for f in folder.rglob("*") if f.suffix in (".py", ".sql", ".ipynb") and f.is_file())
        else:
            raise DatabricksError(
                "NOT_IMPLEMENTED", "A pipeline cannot have jar, whl or maven libraries. Use environment.dependencies"
            )


def _existing(path: str) -> Path:
    for place in workspace.workspace_candidates(path):
        if place.exists():
            return place
    raise not_found(f"The path '{path}' does not exist.")


def _sources(spec: Record, configuration: Dict[str, str]) -> "tuple[List[Record], List[str], Path]":
    sources: List[Record] = []
    dependencies: List[str] = []
    for file in dict.fromkeys(_source_files(spec)):
        path, text = str(file), file.read_text(encoding="utf-8-sig")
        if file.suffix == ".sql" and not text.startswith("-- Databricks notebook source"):
            sources.append({"path": path, "sql": pipeline_sql.translate(text, file.name, configuration)})
            continue
        try:
            steps = dbruntime.load_notebook(path, str(settings.data_dir))
        except dbruntime.NotebookError as e:
            raise invalid(f"{file.name}: {e}") from e
        for step in steps:
            if step.kind == "python":
                # The empty lines give an error message the correct line number.
                sources.append({"path": path, "code": "\n" * (step.line - 1) + step.text})
            elif step.kind == "sql":
                sources.append({"path": path, "sql": pipeline_sql.translate(step.text, file.name, configuration)})
            elif step.kind == "pip":
                dependencies += step.text.removeprefix("install").split()
    if not sources:
        raise invalid("The pipeline has no source code. Give it libraries with a notebook, a file or a glob.")
    root = _existing(spec["root_path"]) if spec.get("root_path") else Path(sources[0]["path"]).parent
    return sources, dependencies, root


def _prepare(folder: Path, plan: Record) -> None:
    for needed in (folder, Path(plan["storage"])):
        docker_executor.ensure_writable_dir(needed)
    (folder / "run.json").write_text(json.dumps(plan), encoding="utf-8")
    shutil.copyfile(dbruntime.__file__, folder / "dbruntime.py")
    shutil.copyfile(launchers.PIPELINE, folder / launchers.PIPELINE.name)


def _tables(pipeline_id: str) -> List[Record]:
    return [t for t in unity_catalog._state["tables"].values() if t.get("pipeline_id") == pipeline_id]


def _mark_tables(pipeline_id: str, datasets: Dict[str, Record]) -> None:
    """Let Unity Catalog show which tables belong to the pipeline."""
    for record in unity_catalog._state["tables"].values():
        dataset = datasets.get(record["full_name"].lower())
        if dataset and dataset["type"] != "VIEW":
            record.update(pipeline_id=pipeline_id, pipeline_dataset_type=dataset["type"])


# Events


def _events(pipeline_id: str) -> List[Record]:
    events = _state.setdefault("events", {}).setdefault(pipeline_id, [])
    del events[:-_MAX_EVENTS]
    return events


def _log(update: Record, message: str, kind: str = "update_progress", level: str = "INFO", **more: Any) -> None:
    event = {"timestamp": _time(now_ms()), "event_type": kind, "level": level, "message": message, **more}
    _events(update["pipeline_id"]).append(_shown_event(event, update))


def _read_events(folder: Path) -> List[Record]:
    """What the program in the container wrote until now."""
    try:
        lines = (folder / "events.jsonl").read_text(encoding="utf-8").splitlines()
    except OSError:
        return []
    # The last line can be incomplete while the program writes it.
    return [json.loads(line) for line in lines if line.endswith("}")]


def _shown_event(event: Record, update: Record) -> Record:
    pipeline = _state["pipelines"].get(update["pipeline_id"]) or {"spec": {"name": None}}
    origin = {"pipeline_id": update["pipeline_id"], "pipeline_name": pipeline["spec"]["name"]}
    origin |= {"update_id": update["update_id"], "cloud": "AWS", **picked(event, ("flow_name", "dataset_name"))}
    shown = {k: v for k, v in event.items() if k not in ("flow_name", "dataset_name")}
    return {"id": new_id(), "maturity_level": "STABLE", "origin": origin, **shown}


_EVENT_CONDITION = re.compile(
    r"\s*(level|id|update_id|timestamp|event_type)\s*(=|<=|>=|<|>|in)\s*(\([^)]*\)|'[^']*')\s*(?:AND\b|$)",
    re.IGNORECASE,
)


def _filtered(events: List[Record], text: str) -> List[Record]:
    position = 0
    while position < len(text):
        match = _EVENT_CONDITION.match(text, position)
        if not match:
            raise invalid("The filter has conditions on level, id, update_id and timestamp, with AND between them")
        field, operator, values = match[1].lower(), match[2].lower(), re.findall(r"'([^']*)'", match[3])
        position = match.end()

        def value(event: Record, field: str = field) -> str:
            return event["origin"]["update_id"] if field == "update_id" else event[field]

        if operator in ("=", "in"):
            events = [e for e in events if value(e) in values]
        else:
            events = [e for e in events if _compare(value(e), operator, values[0])]
    return events


def _compare(left: str, operator: str, right: str) -> bool:
    return {"<": left < right, ">": left > right, "<=": left <= right, ">=": left >= right}[operator]


@router.get("/{pipeline_id}/events", summary="List the events")
async def list_events(
    pipeline_id: str,
    filter: Optional[str] = None,  # noqa: A002, the name in the API
    order_by: Optional[str] = None,
    page: Page = Depends(),
) -> Record:
    _PIPELINES.get(pipeline_id)
    events = list(_events(pipeline_id))
    if active := _active.get(pipeline_id):
        running = await asyncio.to_thread(_read_events, active.folder)
        # The same event keeps its ID in the next answer.
        events += [
            {**_shown_event(e, active.record), "id": f"{active.record['update_id']}-{n}"} for n, e in enumerate(running)
        ]
    events = sorted(_filtered(events, filter or ""), key=lambda e: e["timestamp"])
    if "asc" not in (order_by or "").lower():
        events.reverse()
    page.size = page.size or 25
    return page.of("events", events)


def report(pipeline_id: str, update_id: str) -> "tuple[str, Optional[str]]":
    """The messages of an update, and the first error."""
    events = [e for e in _events(pipeline_id) if e["origin"]["update_id"] == update_id]
    errors = (e["message"] for e in events if e["level"] == "ERROR")
    return "\n".join(f"{e['timestamp']} {e['message']}" for e in events), next(errors, None)


# State


def restore_state(data: State) -> None:
    _state.update(data)
    for updates in _state.get("updates", {}).values():
        for update in updates:
            if update["state"] not in _ENDED:
                update["state"] = "FAILED"
                _log(update, "MiniLake was restarted while the update was active.", level="ERROR")


async def reset() -> None:
    for update in _active.values():
        update.handle.stop()
    _active.clear()
    _state.clear()
    _state.update(pipelines={}, updates={}, events={})
    await asyncio.to_thread(shutil.rmtree, settings.data_dir / "pipelines", ignore_errors=True)
