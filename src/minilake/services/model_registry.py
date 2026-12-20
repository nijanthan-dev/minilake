"""The model registry of a workspace: models, versions, stages, comments and webhooks.

This is the older registry. `uc_models.py` has the models of Unity Catalog. A webhook is a record:
MiniLake never sends a request to its URL.
"""

import asyncio
from typing import Any, Dict, List, Optional
from urllib.parse import quote

from fastapi import APIRouter, Body, Depends, Request

from minilake import mlflow_search
from minilake.services import identity
from minilake.services import mlflow_tracking as tracking
from minilake.services.mlflow_tracking import _pairs, _remove_tag, _required, _set
from minilake.services.records import Page, Record, Records, State, conflict, invalid, new_id, not_found, now_ms, picked

router = APIRouter(prefix="/api/2.0/mlflow", tags=["model_registry"])

_state: State = {"models": {}, "versions": {}, "requests": {}, "comments": {}, "webhooks": {}}
_MODELS = Records(_state, "models", "Registered Model", "name")
_VERSIONS = Records(_state, "versions", "Model Version", "key")
_REQUESTS = Records(_state, "requests", "Transition request", "id")
_COMMENTS = Records(_state, "comments", "Comment", "id")
_WEBHOOKS = Records(_state, "webhooks", "Webhook", "id")

_STAGES = {stage.lower(): stage for stage in ("None", "Staging", "Production", "Archived")}
_MODEL_ATTRIBUTES = ("name", "timestamp", "last_updated_timestamp", "creation_timestamp")
_VERSION_ATTRIBUTES = (
    "name",
    "version_number",
    "version",
    "run_id",
    "source_path",
    "source",
    "current_stage",
    "creation_timestamp",
    "last_updated_timestamp",
    "timestamp",
)


def _stage(body: Record, field: str = "stage") -> str:
    _required(body, field)
    stage = _STAGES.get(str(body[field]).lower())
    if stage is None:
        raise invalid(
            f"Invalid Model Version stage: {body[field]}. Value must be one of {', '.join(_STAGES.values())}."
        )
    return stage


def _touch(record: Record, **changes: Any) -> None:
    record.update(changes, last_updated_timestamp=now_ms())


# Models


def _versions(name: str) -> List[Record]:
    return sorted(_VERSIONS.all(model=name.lower()), key=lambda v: int(v["version"]))


def _model_view(model: Record) -> Record:
    latest = {v["current_stage"]: v for v in _versions(model["name"])}
    shown = {**model, "latest_versions": [_version_view(v) for v in latest.values()]}
    return shown | {"tags": _pairs(model["tags"])}


def _model(body: Record) -> Record:
    _required(body, "name")
    return _MODELS.get(body["name"])


@router.post("/registered-models/create", summary="Create a registered model in the workspace registry")
async def create_model(body: Record = Body(...)) -> Record:
    _required(body, "name")
    tags: Dict[str, str] = {}
    _set(tags, body.get("tags"))
    now = now_ms()
    model = {"name": body["name"], "description": body.get("description") or "", "user_id": identity.USER_NAME}
    model |= {"creation_timestamp": now, "last_updated_timestamp": now, "tags": tags}
    return {"registered_model": _model_view(_MODELS.add(model))}


@router.get("/registered-models/get", summary="Get a registered model")
async def get_model(name: str) -> Record:
    return {"registered_model": _model_view(_MODELS.get(name))}


@router.get("/databricks/registered-models/get", summary="Get a registered model with its id")
async def get_databricks_model(name: str) -> Record:
    model = _MODELS.get(name)
    details = {"id": model["name"], "permission_level": "CAN_MANAGE"}
    return {"registered_model_databricks": {**_model_view(model), **details}}


@router.get("/registered-models/list", summary="List the registered models")
async def list_models(page: Page = Depends()) -> Record:
    return page.of("registered_models", [_model_view(m) for m in sorted(_MODELS.all(), key=lambda m: m["name"])])


def _value(record: Record, kind: str, key: str) -> Any:
    if kind == "tag":
        return record["tags"].get(key)
    key = {"timestamp": "last_updated_timestamp", "source_path": "source", "version_number": "version"}.get(key, key)
    return int(record[key]) if key == "version" else record.get(key)


@router.get("/registered-models/search", summary="Search the registered models")
async def search_models(request: Request, filter: Optional[str] = None, page: Page = Depends()) -> Record:
    order = [*request.query_params.getlist("order_by"), "name"]
    found = mlflow_search.search(_MODELS.all(), filter, order, _value, _MODEL_ATTRIBUTES)
    return page.of("registered_models", [_model_view(model) for model in found])


@router.patch("/registered-models/update", summary="Change the description of a registered model")
async def update_model(body: Record = Body(...)) -> Record:
    model = _model(body)
    _touch(model, description=body.get("description") or "")
    return {"registered_model": _model_view(model)}


@router.post("/registered-models/rename", summary="Rename a registered model")
async def rename_model(body: Record = Body(...)) -> Record:
    old = _model(body)["name"]
    _required(body, "new_name")
    new = _MODELS.rename(old, body["new_name"])
    for version in _versions(old):
        _VERSIONS.remove(version["key"])
        _VERSIONS.put({**version, "name": new, "model": new.lower(), "key": f"{new}/{version['version']}"})
    for records in (_REQUESTS, _COMMENTS):
        for record in records.all(model=old.lower()):
            record["model"] = new.lower()
    _touch(_MODELS.get(new))
    return {"registered_model": _model_view(_MODELS.get(new))}


async def _fields(request: Request) -> Record:
    """The fields of a DELETE. The SDK sends them in the URL, and the MLflow client in the body."""
    body = await request.json() if await request.body() else {}
    return {**request.query_params, **body}


@router.delete("/registered-models/delete", summary="Delete a registered model and its versions")
async def delete_model(request: Request) -> Record:
    name = _model(await _fields(request))["name"]
    active = [v["version"] for v in _versions(name) if v["current_stage"] in ("Staging", "Production")]
    if active:
        raise invalid(f"The versions {', '.join(active)} of '{name}' are in an active stage. Archive them first.")
    for version in _versions(name):
        _delete_version(version)
    _MODELS.remove(name)
    return {}


@router.post("/registered-models/set-tag", summary="Set a tag of a registered model")
async def set_model_tag(body: Record = Body(...)) -> Record:
    _set(_model(body)["tags"], [body])
    return {}


@router.delete("/registered-models/delete-tag", summary="Delete a tag of a registered model")
async def delete_model_tag(request: Request) -> Record:
    body = await _fields(request)
    _remove_tag(_model(body)["tags"], body.get("key") or "")
    return {}


@router.get("/registered-models/get-latest-versions", summary="Get the newest versions")
@router.post("/registered-models/get-latest-versions", summary="Get the newest versions")
async def get_latest_versions(request: Request) -> Record:
    body = await _fields(request)
    if "stages" in request.query_params:
        body["stages"] = request.query_params.getlist("stages")
    latest = {v["current_stage"]: v for v in _versions(_model(body)["name"])}
    stages = [_stage({"stage": stage}) for stage in body.get("stages") or latest]
    return {"model_versions": [_version_view(latest[stage]) for stage in stages if stage in latest]}


# Versions


def _version_view(version: Record) -> Record:
    return {k: v for k, v in version.items() if k not in ("key", "model")} | {"tags": _pairs(version["tags"])}


def _version(body: Record) -> Record:
    _required(body, "name", "version")
    return _VERSIONS.get(f"{_MODELS.get(body['name'])['name']}/{body['version']}")


def _delete_version(version: Record) -> None:
    _VERSIONS.remove(version["key"])
    for records in (_REQUESTS, _COMMENTS):
        records.remove_where(lambda r: r["model"] == version["model"] and r["version"] == version["version"])


@router.post("/model-versions/create", summary="Create a version of a registered model")
async def create_version(body: Record = Body(...)) -> Record:
    model = _model(body)
    _required(body, "source")
    tags: Dict[str, str] = {}
    _set(tags, body.get("tags"))
    number = str(model.get("_last_version", 0) + 1)
    now = now_ms()
    version = {
        "key": f"{model['name']}/{number}",
        "model": model["name"].lower(),
        "name": model["name"],
        "version": number,
        **picked(body, ("source", "run_id", "run_link", "model_id")),
        "description": body.get("description") or "",
        "user_id": identity.USER_NAME,
        "current_stage": "None",
        "status": "READY",
        "creation_timestamp": now,
        "last_updated_timestamp": now,
        "tags": tags,
    }
    model["_last_version"] = int(number)
    _touch(model)
    return {"model_version": _version_view(_VERSIONS.add(version))}


@router.get("/model-versions/get", summary="Get a version of a registered model")
async def get_version(name: str, version: str) -> Record:
    return {"model_version": _version_view(_version({"name": name, "version": version}))}


@router.get("/model-versions/get-download-uri", summary="Get the location of the files of a version")
async def get_version_download_uri(name: str, version: str) -> Record:
    return {"artifact_uri": _version({"name": name, "version": version})["source"]}


@router.get("/model-versions/search", summary="Search the versions of the registered models")
async def search_versions(request: Request, filter: Optional[str] = None, page: Page = Depends()) -> Record:
    order = [*request.query_params.getlist("order_by"), "last_updated_timestamp DESC", "name", "version_number DESC"]
    found = mlflow_search.search(_VERSIONS.all(), filter, order, _value, _VERSION_ATTRIBUTES)
    return page.of("model_versions", [_version_view(version) for version in found])


@router.patch("/model-versions/update", summary="Change the description of a version")
async def update_version(body: Record = Body(...)) -> Record:
    version = _version(body)
    _touch(version, description=body.get("description") or "")
    return {"model_version": _version_view(version)}


@router.delete("/model-versions/delete", summary="Delete a version of a registered model")
async def delete_version(request: Request) -> Record:
    version = _version(await _fields(request))
    if version["current_stage"] in ("Staging", "Production"):
        raise invalid(f"The version is in the stage {version['current_stage']}. Move it to Archived or None first.")
    _delete_version(version)
    return {}


@router.post("/model-versions/set-tag", summary="Set a tag of a version")
async def set_version_tag(body: Record = Body(...)) -> Record:
    _set(_version(body)["tags"], [body])
    return {}


@router.delete("/model-versions/delete-tag", summary="Delete a tag of a version")
async def delete_version_tag(request: Request) -> Record:
    body = await _fields(request)
    _remove_tag(_version(body)["tags"], body.get("key") or "")
    return {}


@router.get("/model-versions/list-artifacts", summary="List the files of a version")
async def list_version_files(name: str, version: str, path: Optional[str] = None, page: Page = Depends()) -> Record:
    source = _version({"name": name, "version": version})["source"]
    return await asyncio.to_thread(tracking._list_files, source, path, page)


@router.get("/model-versions/get-signed-download-uri", summary="Get a link to a file of a version")
async def get_signed_download_uri(name: str, version: str, path: str, request: Request) -> Record:
    found = _version({"name": name, "version": version})
    record_id = quote(f"{found['name']}:{found['version']}")
    link = tracking._links(request, "versions", record_id, found["source"], [path])[0]
    return {"signed_uri": link["signed_uri"]}


# Stages


def _activity(kind: str, version: Record, to_stage: str, comment: Optional[str]) -> Record:
    now = now_ms()
    record = {"activity_type": kind, "id": new_id(), "user_id": identity.USER_NAME, "comment": comment or ""}
    stages = {"from_stage": version["current_stage"], "to_stage": to_stage}
    return record | stages | {"creation_timestamp": now, "last_updated_timestamp": now}


def _move(version: Record, stage: str, archive: Any) -> None:
    if str(archive).lower() == "true":
        if stage not in ("Staging", "Production"):
            raise invalid("archive_existing_versions is only for the stages Staging and Production")
        for other in _versions(version["name"]):
            if other["current_stage"] == stage and other is not version:
                _touch(other, current_stage="Archived")
    _touch(version, current_stage=stage)


@router.post("/model-versions/transition-stage", summary="Move a version to a stage")
async def transition_stage_oss(body: Record = Body(...)) -> Record:
    version = _version(body)
    _move(version, _stage(body), body.get("archive_existing_versions"))
    return {"model_version": _version_view(version)}


@router.post("/databricks/model-versions/transition-stage", summary="Move a version to a stage, with a comment")
async def transition_stage(body: Record = Body(...)) -> Record:
    version = _version(body)
    _move(version, _stage(body), body.get("archive_existing_versions"))
    return {"model_version_databricks": {**_version_view(version), "permission_level": "CAN_MANAGE"}}


def _open_requests(version: Record, stage: Optional[str] = None) -> List[Record]:
    return _REQUESTS.all(model=version["model"], version=version["version"], to_stage=stage)


def _request_view(request: Record) -> Record:
    return {k: v for k, v in request.items() if k not in ("model", "version", "activity_type", "from_stage")}


@router.post("/transition-requests/create", summary="Ask for a move to a stage")
async def create_transition_request(body: Record = Body(...)) -> Record:
    version, stage = _version(body), _stage(body)
    if _open_requests(version, stage):
        raise conflict(f"There is already a request to move this version to {stage}.", code="RESOURCE_ALREADY_EXISTS")
    request = _activity("REQUESTED_TRANSITION", version, stage, body.get("comment"))
    request |= {"model": version["model"], "version": version["version"], "available_actions": _ACTIONS}
    return {"request": _request_view(_REQUESTS.add(request))}


_ACTIONS = ["APPROVE_TRANSITION_REQUEST", "REJECT_TRANSITION_REQUEST", "CANCEL_TRANSITION_REQUEST"]


@router.get("/transition-requests/list", summary="List the open requests of a version")
async def list_transition_requests(name: str, version: str) -> Record:
    return {"requests": [_request_view(r) for r in _open_requests(_version({"name": name, "version": version}))]}


def _close_request(body: Record) -> tuple:
    version, stage = _version(body), _stage(body)
    found = _open_requests(version, stage)
    if not found:
        raise not_found(f"There is no request to move this version to {stage}.")
    _REQUESTS.remove(found[0]["id"])
    return version, stage


@router.post("/transition-requests/approve", summary="Approve a request and move the version")
async def approve_transition_request(body: Record = Body(...)) -> Record:
    version, stage = _close_request(body)
    activity = _activity("APPLIED_TRANSITION", version, stage, body.get("comment"))
    _move(version, stage, body.get("archive_existing_versions"))
    return {"activity": activity}


@router.post("/transition-requests/reject", summary="Reject a request")
async def reject_transition_request(body: Record = Body(...)) -> Record:
    version, stage = _close_request(body)
    return {"activity": _activity("REJECTED_REQUEST", version, stage, body.get("comment"))}


@router.delete("/transition-requests/delete", summary="Cancel a request")
async def delete_transition_request(request: Request) -> Record:
    body = await _fields(request)
    version, stage = _close_request(body)
    return {"activity": _activity("CANCELLED_REQUEST", version, stage, body.get("comment"))}


# Comments


def _comment_view(comment: Record) -> Record:
    return {k: v for k, v in comment.items() if k not in ("model", "version")}


@router.post("/comments/create", summary="Comment on a version")
async def create_comment(body: Record = Body(...)) -> Record:
    version = _version(body)
    _required(body, "comment")
    now = now_ms()
    comment = {"id": new_id(), "comment": body["comment"], "user_id": identity.USER_NAME}
    comment |= {"model": version["model"], "version": version["version"], "creation_timestamp": now}
    comment |= {"last_updated_timestamp": now, "available_actions": ["EDIT_COMMENT", "DELETE_COMMENT"]}
    return {"comment": _comment_view(_COMMENTS.add(comment))}


@router.patch("/comments/update", summary="Change a comment")
async def update_comment(body: Record = Body(...)) -> Record:
    _required(body, "id", "comment")
    comment = _COMMENTS.get(body["id"])
    _touch(comment, comment=body["comment"])
    return {"comment": _comment_view(comment)}


@router.delete("/comments/delete", summary="Delete a comment")
async def delete_comment(request: Request) -> Record:
    body = await _fields(request)
    _required(body, "id")
    _COMMENTS.remove(body["id"])
    return {}


# Webhooks

_WEBHOOK_FIELDS = ("events", "description", "model_name", "status", "http_url_spec", "job_spec")


def _webhook_view(webhook: Record) -> Record:
    # Databricks never shows the secrets of a webhook.
    shown = dict(webhook)
    for spec, secrets in (("http_url_spec", ("secret", "authorization")), ("job_spec", ("access_token",))):
        if spec in shown:
            shown[spec] = {k: v for k, v in shown[spec].items() if k not in secrets}
    return shown


@router.post("/registry-webhooks/create", summary="Create a webhook, which MiniLake keeps but never calls")
async def create_webhook(body: Record = Body(...)) -> Record:
    _required(body, "events")
    if bool(body.get("http_url_spec")) == bool(body.get("job_spec")):
        raise invalid("Give one of http_url_spec and job_spec")
    if body.get("model_name"):
        _MODELS.get(body["model_name"])
    now = now_ms()
    webhook = {"id": new_id(), "status": "ACTIVE", **picked(body, _WEBHOOK_FIELDS)}
    webhook |= {"creation_timestamp": now, "last_updated_timestamp": now}
    return {"webhook": _webhook_view(_WEBHOOKS.add(webhook))}


@router.get("/registry-webhooks/list", summary="List the webhooks")
async def list_webhooks(request: Request, model_name: Optional[str] = None, page: Page = Depends()) -> Record:
    events = set(request.query_params.getlist("events"))
    found = [w for w in _WEBHOOKS.all(model_name=model_name) if not events or events & set(w["events"])]
    return page.of("webhooks", [_webhook_view(webhook) for webhook in found])


@router.patch("/registry-webhooks/update", summary="Change a webhook")
async def update_webhook(body: Record = Body(...)) -> Record:
    _required(body, "id")
    webhook = _WEBHOOKS.get(body["id"])
    _touch(webhook, **picked(body, [field for field in _WEBHOOK_FIELDS if field != "model_name"]))
    return {"webhook": _webhook_view(webhook)}


@router.delete("/registry-webhooks/delete", summary="Delete a webhook")
async def delete_webhook(request: Request) -> Record:
    body = await _fields(request)
    _required(body, "id")
    _WEBHOOKS.remove(body["id"])
    return {}


@router.post("/registry-webhooks/test", summary="Test a webhook, without a request to its URL")
async def test_webhook(body: Record = Body(...)) -> Record:
    _required(body, "id")
    _WEBHOOKS.get(body["id"])
    return {"status_code": 0, "body": "MiniLake keeps webhooks, but it sends no request to their URL."}


tracking._LINKED["versions"] = lambda record_id: _VERSIONS.get("/".join(record_id.rsplit(":", 1)))["source"]
