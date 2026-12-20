"""AI/BI dashboards (`/api/2.0/lakeview`), for `w.lakeview`, bundles and `databricks_dashboard`.

A dashboard is a file in the workspace, `<name>.lvdash.json`, and its content is the JSON text
in `serialized_dashboard`. MiniLake draws no charts. A `dashboard_task` of a job does run the
SQL query of every dataset, so a wrong query fails the task. There is no scheduler: a schedule
and its subscriptions are stored, and nobody gets a mail.
"""

import json
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body, Depends

from minilake.errors import DatabricksError
from minilake.models.workspace import DeleteWorkspaceRequest, ObjectType
from minilake.services import identity, lineage, workspace
from minilake.services.accounts.store import Record, invalid, new_id, not_found, now_iso, require_version_etag
from minilake.services.accounts.store import version_etag as etag_of
from minilake.services.paging import Page
from minilake.services.records import Records, picked

router = APIRouter(prefix="/api/2.0/lakeview/dashboards", tags=["dashboards"])

_state: Dict[str, Dict[str, Record]] = {"dashboards": {}, "schedules": {}, "subscriptions": {}}
_DASHBOARDS = Records(_state, "dashboards", "Dashboard", "dashboard_id")
_SCHEDULES = Records(_state, "schedules", "Schedule", "schedule_id")
_SUBSCRIPTIONS = Records(_state, "subscriptions", "Subscription", "subscription_id")
_SUFFIX = ".lvdash.json"


def _view(record: Record, key: str) -> Record:
    """What a client sees: the etag in place of the version, and no fields of the server."""
    shown = {k: v for k, v in record.items() if not k.startswith("_") and k != "version"}
    return shown | {"etag": etag_of(record[key], record)}


def _changed(records: Records, record: Record, etag: Optional[str] = None) -> Record:
    """Store the next version. With an etag, a client says which version it read."""
    if etag:
        require_version_etag(records.label, record[records.key], record, etag)
    return records.put(record | {"version": record["version"] + 1, "update_time": now_iso()})


def _dashboard(dashboard_id: str, trashed: bool = False) -> Record:
    record = _DASHBOARDS.get(dashboard_id)
    if record["lifecycle_state"] != "ACTIVE" and not trashed:
        raise not_found(f"Dashboard '{dashboard_id}' is in the trash.")
    return record


def _checked_content(content: Optional[str]) -> str:
    try:
        if isinstance(json.loads(content or "{}"), dict):
            return content or "{}"
    except ValueError:
        pass
    raise invalid("serialized_dashboard must be the text of a JSON object")


def _write(path: str, content: str, overwrite: bool) -> str:
    return workspace.store_file(path, content.encode(), ObjectType.DASHBOARD, overwrite)


def _create(body: Record, **server: Any) -> Record:
    name = body.get("display_name") or "Untitled Dashboard"
    parent = (body.get("parent_path") or f"/Users/{identity.USER_NAME}").rstrip("/")
    content = _checked_content(body.get("serialized_dashboard"))
    now = now_iso()
    record = {
        "dashboard_id": new_id(),
        "display_name": name,
        "parent_path": parent,
        "path": _write(f"{parent}/{name}{_SUFFIX}", content, overwrite=False),
        "warehouse_id": body.get("warehouse_id"),
        "serialized_dashboard": content,
        "lifecycle_state": "ACTIVE",
        "create_time": now,
        "update_time": now,
        "version": 0,
        **server,
    }
    return _view(_DASHBOARDS.add(record), "dashboard_id")


@router.post("", summary="Create a dashboard")
async def create_dashboard(body: Record = Body(...), dataset_catalog: str = "", dataset_schema: str = "") -> Record:
    return _create(body, _catalog=dataset_catalog, _schema=dataset_schema)


@router.get("", summary="List the dashboards")
async def list_dashboards(show_trashed: bool = False, view: Optional[str] = None, page: Page = Depends()) -> Record:
    found = [d for d in _DASHBOARDS.all() if show_trashed or d["lifecycle_state"] == "ACTIVE"]
    basic = ("dashboard_id", "display_name", "lifecycle_state", "create_time", "update_time", "warehouse_id")
    return page.of("dashboards", [picked(d, basic) for d in found])


@router.post("/migrate", summary="Make a dashboard from a legacy SQL dashboard")
async def migrate_dashboard(body: Record = Body(...)) -> Record:
    """Each query of the old dashboard becomes a dataset. The widgets do not come along."""
    from minilake.services import preview_sql

    source = preview_sql.dashboard_or_404(body.get("source_dashboard_id") or "")
    datasets = [
        {"name": f"dataset_{number}", "displayName": name, "queryLines": sql.splitlines(keepends=True)}
        for number, (name, sql) in enumerate(preview_sql.dashboard_queries(source["id"]), start=1)
    ]
    content = json.dumps({"datasets": datasets, "pages": [{"name": "page_1", "displayName": source["name"]}]})
    fields = {"display_name": body.get("display_name") or source["name"], "parent_path": body.get("parent_path")}
    return _create(fields | {"serialized_dashboard": content})


@router.get("/{dashboard_id}", summary="Get a dashboard")
async def get_dashboard(dashboard_id: str) -> Record:
    return _view(_dashboard(dashboard_id, trashed=True), "dashboard_id")


@router.patch("/{dashboard_id}", summary="Update a dashboard")
async def update_dashboard(
    dashboard_id: str,
    body: Record = Body(...),
    dataset_catalog: Optional[str] = None,
    dataset_schema: Optional[str] = None,
) -> Record:
    record = dict(_dashboard(dashboard_id))
    if body.get("etag"):
        require_version_etag("Dashboard", dashboard_id, record, body["etag"])
    content = _checked_content(body.get("serialized_dashboard") or record["serialized_dashboard"])
    record |= picked(body, ("display_name", "warehouse_id")) | {"serialized_dashboard": content}
    record |= {k: v for k, v in (("_catalog", dataset_catalog), ("_schema", dataset_schema)) if v is not None}
    old_path, path = record["path"], f"{record['parent_path']}/{record['display_name']}{_SUFFIX}"
    record["path"] = _write(path, content, overwrite=path == old_path)
    if record["path"] != old_path:
        await _remove_file(old_path)
    return _view(_changed(_DASHBOARDS, record), "dashboard_id")


async def _remove_file(path: str) -> None:
    if workspace.resolve_workspace_path(path).exists():
        await workspace.delete_object(DeleteWorkspaceRequest(path=path))


@router.delete("/{dashboard_id}", summary="Move a dashboard to the trash")
async def trash_dashboard(dashboard_id: str) -> Record:
    record = _dashboard(dashboard_id)
    await _remove_file(record["path"])
    _changed(_DASHBOARDS, record | {"lifecycle_state": "TRASHED"})
    return {}


# -------------------------------------------------------------------------------- published

_PUBLISHED = "/{dashboard_id}/published"


@router.post(_PUBLISHED, summary="Publish a dashboard")
async def publish(dashboard_id: str, body: Record = Body(default={})) -> Record:
    record = _dashboard(dashboard_id)
    published = {
        "display_name": record["display_name"],
        "embed_credentials": bool(body.get("embed_credentials", True)),
        "warehouse_id": body.get("warehouse_id") or record.get("warehouse_id"),
        "revision_create_time": now_iso(),
    }
    _DASHBOARDS.put(record | {"_published": published, "_published_content": record["serialized_dashboard"]})
    return published


@router.get(_PUBLISHED, summary="Get the published version of a dashboard")
async def get_published(dashboard_id: str) -> Record:
    published = _dashboard(dashboard_id).get("_published")
    if not published:
        raise not_found(f"Dashboard '{dashboard_id}' is not published.")
    return published


@router.delete(_PUBLISHED, summary="Unpublish a dashboard")
async def unpublish(dashboard_id: str) -> Record:
    await get_published(dashboard_id)
    record = _dashboard(dashboard_id)
    _DASHBOARDS.put({k: v for k, v in record.items() if not k.startswith("_published")})
    return {}


@router.post("/{dashboard_id}/revert", summary="Set the draft back to the published version")
async def revert(dashboard_id: str, body: Record = Body(default={})) -> Record:
    record = _dashboard(dashboard_id)
    if "_published_content" not in record:
        raise invalid(f"Dashboard '{dashboard_id}' is not published")
    fields = {"serialized_dashboard": record["_published_content"], "etag": body.get("etag")}
    return {"dashboard": await update_dashboard(dashboard_id, fields)}


# ---------------------------------------------------------------- schedules and subscriptions

_SCHEDULE_PATH = "/{dashboard_id}/schedules"
_SUBSCRIPTION_PATH = _SCHEDULE_PATH + "/{schedule_id}/subscriptions"
_SCHEDULE_FIELDS = (
    "attachment",
    "cron_schedule",
    "custom_subject",
    "display_name",
    "filters",
    "pause_status",
    "warehouse_id",
)


def _schedule(dashboard_id: str, schedule_id: str) -> Record:
    record = _SCHEDULES.get(schedule_id)
    if record["dashboard_id"] != dashboard_id:
        raise not_found(f"Schedule '{schedule_id}' does not exist.")
    return record


def _checked_schedule(body: Record) -> Record:
    cron = body.get("cron_schedule") or {}
    if not cron.get("quartz_cron_expression") or not cron.get("timezone_id"):
        raise invalid("cron_schedule needs quartz_cron_expression and timezone_id")
    return {"pause_status": "UNPAUSED"} | picked(body, _SCHEDULE_FIELDS)


@router.post(_SCHEDULE_PATH, summary="Create a schedule of a dashboard")
async def create_schedule(dashboard_id: str, body: Record = Body(...)) -> Record:
    _dashboard(dashboard_id)
    now = now_iso()
    server = {"schedule_id": new_id(), "dashboard_id": dashboard_id, "create_time": now, "update_time": now}
    return _view(_SCHEDULES.add(_checked_schedule(body) | server | {"version": 0}), "schedule_id")


@router.get(_SCHEDULE_PATH, summary="List the schedules of a dashboard")
async def list_schedules(dashboard_id: str, page: Page = Depends()) -> Record:
    _dashboard(dashboard_id)
    return page.of("schedules", [_view(s, "schedule_id") for s in _SCHEDULES.all(dashboard_id=dashboard_id)])


@router.get(_SCHEDULE_PATH + "/{schedule_id}", summary="Get a schedule of a dashboard")
async def get_schedule(dashboard_id: str, schedule_id: str) -> Record:
    return _view(_schedule(dashboard_id, schedule_id), "schedule_id")


@router.put(_SCHEDULE_PATH + "/{schedule_id}", summary="Replace a schedule of a dashboard")
async def update_schedule(dashboard_id: str, schedule_id: str, body: Record = Body(...)) -> Record:
    before = _schedule(dashboard_id, schedule_id)
    kept = picked(before, ("schedule_id", "dashboard_id", "create_time", "version"))
    if body.get("etag"):
        require_version_etag("Schedule", schedule_id, before, body["etag"])
    return _view(_changed(_SCHEDULES, _checked_schedule(body) | kept), "schedule_id")


@router.delete(_SCHEDULE_PATH + "/{schedule_id}", summary="Delete a schedule and its subscriptions")
async def delete_schedule(dashboard_id: str, schedule_id: str, etag: Optional[str] = None) -> Record:
    record = _schedule(dashboard_id, schedule_id)
    if etag:
        require_version_etag("Schedule", schedule_id, record, etag)
    _SCHEDULES.remove(schedule_id)
    _SUBSCRIPTIONS.remove_where(lambda s: s["schedule_id"] == schedule_id)
    return {}


def _subscription(dashboard_id: str, schedule_id: str, subscription_id: str) -> Record:
    _schedule(dashboard_id, schedule_id)
    record = _SUBSCRIPTIONS.get(subscription_id)
    if record["schedule_id"] != schedule_id:
        raise not_found(f"Subscription '{subscription_id}' does not exist.")
    return record


@router.post(_SUBSCRIPTION_PATH, summary="Subscribe somebody to a schedule")
async def create_subscription(dashboard_id: str, schedule_id: str, body: Record = Body(...)) -> Record:
    _schedule(dashboard_id, schedule_id)
    kinds = picked(body.get("subscriber") or {}, ("user_subscriber", "destination_subscriber"))
    if len(kinds) != 1:
        raise invalid("subscriber needs exactly one of user_subscriber and destination_subscriber")
    now = now_iso()
    record = {
        "subscription_id": new_id(),
        "schedule_id": schedule_id,
        "dashboard_id": dashboard_id,
        "subscriber": kinds,
        "skip_notify": bool(body.get("skip_notify")),
        "create_time": now,
        "update_time": now,
        "version": 0,
    }
    return _view(_SUBSCRIPTIONS.add(record), "subscription_id")


@router.get(_SUBSCRIPTION_PATH, summary="List the subscriptions of a schedule")
async def list_subscriptions(dashboard_id: str, schedule_id: str, page: Page = Depends()) -> Record:
    _schedule(dashboard_id, schedule_id)
    found = _SUBSCRIPTIONS.all(schedule_id=schedule_id)
    return page.of("subscriptions", [_view(s, "subscription_id") for s in found])


@router.get(_SUBSCRIPTION_PATH + "/{subscription_id}", summary="Get a subscription of a schedule")
async def get_subscription(dashboard_id: str, schedule_id: str, subscription_id: str) -> Record:
    return _view(_subscription(dashboard_id, schedule_id, subscription_id), "subscription_id")


@router.delete(_SUBSCRIPTION_PATH + "/{subscription_id}", summary="Delete a subscription of a schedule")
async def delete_subscription(
    dashboard_id: str, schedule_id: str, subscription_id: str, etag: Optional[str] = None
) -> Record:
    record = _subscription(dashboard_id, schedule_id, subscription_id)
    if etag:
        require_version_etag("Subscription", subscription_id, record, etag)
    _SUBSCRIPTIONS.remove(subscription_id)
    return {}


# ------------------------------------------------------------------------------ in a job task


def _datasets(content: str) -> List[Dict[str, str]]:
    """The name and the SQL text of every dataset that has a query."""
    found = []
    for dataset in json.loads(content).get("datasets") or []:
        sql = "".join(dataset.get("queryLines") or []) or dataset.get("query") or ""
        if sql.strip():
            found.append({"name": dataset.get("displayName") or dataset.get("name") or "dataset", "sql": sql})
    return found


async def refresh(dashboard_id: str, warehouse_id: Optional[str] = None) -> Dict[str, Any]:
    """Run the query of every dataset. The result has the rows of each, or its error."""
    from minilake.services import sql_statements

    record = _dashboard(dashboard_id)
    lineage.origin.set(lineage.entity("DASHBOARD_V3", dashboard_id, dashboard_id=dashboard_id))
    warehouse = warehouse_id or record.get("warehouse_id") or ""
    results: Dict[str, Any] = {}
    for dataset in _datasets(record["serialized_dashboard"]):
        try:
            namespace = record.get("_catalog") or None, record.get("_schema") or None
            _, rows = await sql_statements._execute_sql_real(warehouse, dataset["sql"], *namespace)
            results[dataset["name"]] = len(rows)
        except DatabricksError as e:
            results[dataset["name"]] = e
    return results
