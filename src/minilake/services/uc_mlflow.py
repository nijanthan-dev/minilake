"""The models of Unity Catalog in the form that the MLflow client uses, with `models:/main.sales.churn/1`.

The records are the ones of `uc_models.py`. The client sends and reads the files of a version
through the Files API, below `/Models/<catalog>/<schema>/<model>/<version>`.
"""

from typing import Any, Optional

from fastapi import APIRouter, Body, Depends, Request

from minilake import mlflow_search
from minilake.services import uc_models
from minilake.services.mlflow_tracking import _pairs, _remove_tag, _required, _set
from minilake.services.model_registry import _fields
from minilake.services.records import Page, Record, invalid

router = APIRouter(prefix="/api/2.0/mlflow/unity-catalog", tags=["uc_mlflow"])


def _name_parts(full_name: str) -> Record:
    parts = full_name.split(".")
    if len(parts) != 3 or not all(parts):
        raise invalid(f"'{full_name}' is not the name of a model in Unity Catalog. Use <catalog>.<schema>.<model>")
    return dict(zip(("catalog_name", "schema_name", "model_name"), parts))


def _times(record: Record) -> Record:
    return {"creation_timestamp": record["created_at"], "last_updated_timestamp": record["updated_at"]}


def _model_view(model: Record) -> Record:
    aliases = [{"alias": alias, "version": str(number)} for alias, number in model.get("_aliases", {}).items()]
    return {
        "name": model["full_name"],
        "user_id": model["owner"],
        "description": model.get("comment") or "",
        "aliases": aliases,
        "tags": _pairs(model.get("_tags", {})),
        **_times(model),
    }


def _version_view(version: Record) -> Record:
    model = uc_models._MODELS.get(version["model"])
    aliases = [alias for alias, number in model.get("_aliases", {}).items() if number == version["version"]]
    return {
        **{key: version[key] for key in ("source", "run_id", "storage_location", "status") if version.get(key)},
        **version.get("_mlflow", {}),
        "name": model["full_name"],
        "version": str(version["version"]),
        "user_id": version["created_by"],
        "description": version.get("comment") or "",
        "aliases": [{"alias": alias, "version": str(version["version"])} for alias in aliases],
        "tags": _pairs(version.get("_tags", {})),
        **_times(version),
    }


def _model(name: Optional[str]) -> Record:
    _required({"name": name}, "name")
    return uc_models._MODELS.get(name)


def _version(name: Optional[str], version: Any) -> Record:
    model = _model(name)
    return uc_models._VERSIONS.get(f"{model['full_name']}/{uc_models._number(version)}")


def _tagged(record: Record) -> dict:
    return record.setdefault("_tags", {})


@router.post("/registered-models/create", summary="Create a model in Unity Catalog")
async def create_model(body: Record = Body(...)) -> Record:
    _required(body, "name")
    parts = _name_parts(body["name"])
    name = parts.pop("model_name")
    await uc_models.create_registered_model({**parts, "name": name, "comment": body.get("description")})
    model = uc_models._MODELS.get(body["name"])
    _set(_tagged(model), body.get("tags"))
    return {"registered_model": _model_view(model)}


@router.get("/registered-models/get", summary="Get a model of Unity Catalog")
async def get_model(name: str) -> Record:
    return {"registered_model": _model_view(_model(name))}


@router.get("/registered-models/search", summary="List the models of Unity Catalog")
async def search_models(page: Page = Depends()) -> Record:
    models = sorted(uc_models._MODELS.all(), key=lambda model: model["full_name"])
    return page.of("registered_models", [_model_view(model) for model in models])


@router.patch("/registered-models/update", summary="Change the name or the description of a model")
async def update_model(body: Record = Body(...)) -> Record:
    model = _model(body.get("name"))
    if new_name := body.get("new_name"):
        new, old = _name_parts(new_name), _name_parts(model["full_name"])
        if new["catalog_name"] != old["catalog_name"] or new["schema_name"] != old["schema_name"]:
            raise invalid("A model cannot move to another schema")
    changes = {"comment": body.get("description"), "new_name": new_name and new_name.rsplit(".", 1)[-1]}
    changed = await uc_models.update_registered_model(model["full_name"], changes)
    return {"registered_model": _model_view(_model(changed["full_name"]))}


@router.delete("/registered-models/delete", summary="Delete a model and its versions")
async def delete_model(request: Request) -> Record:
    return await uc_models.delete_registered_model(_model((await _fields(request)).get("name"))["full_name"])


@router.post("/registered-models/set-tag", summary="Set a tag of a model")
async def set_model_tag(body: Record = Body(...)) -> Record:
    _set(_tagged(_model(body.get("name"))), [body])
    return {}


@router.delete("/registered-models/delete-tag", summary="Delete a tag of a model")
async def delete_model_tag(request: Request) -> Record:
    body = await _fields(request)
    _remove_tag(_tagged(_model(body.get("name"))), body.get("key") or "")
    return {}


@router.post("/registered-models/alias", summary="Set an alias of a model")
async def set_alias(body: Record = Body(...)) -> Record:
    _required(body, "name", "alias", "version")
    await uc_models.set_alias(body["name"], body["alias"], {"version_num": body["version"]})
    return {}


@router.delete("/registered-models/alias", summary="Delete an alias of a model")
async def delete_alias(request: Request) -> Record:
    body = await _fields(request)
    _required(body, "name", "alias")
    return await uc_models.delete_alias(body["name"], body["alias"])


@router.get("/registered-models/alias", summary="Get the version of an alias")
async def get_version_by_alias(name: str, alias: str) -> Record:
    found = await uc_models.get_model_version_by_alias(name, alias)
    return {"model_version": _version_view(_version(name, found["version"]))}


@router.get(
    "/registered-models:is-databricks-sdk-models-artifact-repository-enabled",
    summary="Tell the MLflow client to use the Files API for the files of a model",
)
async def files_api_is_enabled() -> Record:
    return {"is_databricks_sdk_models_artifact_repository_enabled": True}


@router.post("/model-versions/create", summary="Create a version, which waits for its files")
async def create_version(body: Record = Body(...)) -> Record:
    _required(body, "name", "source")
    request = {**_name_parts(_model(body["name"])["full_name"]), "comment": body.get("description")}
    made = await uc_models.create_model_version({**request, "source": body["source"], "run_id": body.get("run_id")})
    version = _version(body["name"], made["version"])
    version["status"] = "PENDING_REGISTRATION"
    version["_mlflow"] = {key: body[key] for key in ("run_tracking_server_id", "model_id") if body.get(key)}
    _set(_tagged(version), body.get("tags"))
    return {"model_version": _version_view(version)}


@router.post("/model-versions/finalize", summary="Make a version ready when its files are there")
async def finalize_version(body: Record = Body(...)) -> Record:
    version = _version(body.get("name"), body.get("version"))
    version["status"] = "READY"
    return {"model_version": _version_view(version)}


@router.get("/model-versions/get", summary="Get a version of a model")
async def get_version(name: str, version: str) -> Record:
    return {"model_version": _version_view(_version(name, version))}


@router.get("/model-versions/get-download-uri", summary="Get the location of the files of a version")
async def get_version_download_uri(name: str, version: str) -> Record:
    return {"artifact_uri": _version(name, version)["storage_location"]}


def _value(version: Record, kind: str, key: str) -> Any:
    if kind == "tag":
        return version.get("_tags", {}).get(key)
    return uc_models._MODELS.get(version["model"])["full_name"] if key == "name" else version.get(key)


@router.get("/model-versions/search", summary="Search the versions of models")
async def search_versions(filter: Optional[str] = None, page: Page = Depends()) -> Record:
    versions = sorted(uc_models._VERSIONS.all(), key=lambda version: -version["version"])
    found = mlflow_search.search(versions, filter, None, _value, ("name", "run_id"))
    return page.of("model_versions", [_version_view(version) for version in found])


@router.patch("/model-versions/update", summary="Change the description of a version")
async def update_version(body: Record = Body(...)) -> Record:
    version = _version(body.get("name"), body.get("version"))
    changes = {"comment": body.get("description")}
    await uc_models.update_model_version(_model(body["name"])["full_name"], version["version"], changes)
    return {"model_version": _version_view(_version(body["name"], version["version"]))}


@router.delete("/model-versions/delete", summary="Delete a version of a model")
async def delete_version(request: Request) -> Record:
    body = await _fields(request)
    version = _version(body.get("name"), body.get("version"))
    return await uc_models.delete_model_version(_model(body["name"])["full_name"], version["version"])


@router.post("/model-versions/set-tag", summary="Set a tag of a version")
async def set_version_tag(body: Record = Body(...)) -> Record:
    _set(_tagged(_version(body.get("name"), body.get("version"))), [body])
    return {}


@router.delete("/model-versions/delete-tag", summary="Delete a tag of a version")
async def delete_version_tag(request: Request) -> Record:
    body = await _fields(request)
    _remove_tag(_tagged(_version(body.get("name"), body.get("version"))), body.get("key") or "")
    return {}


@router.post("/model-versions/emit-lineage", summary="Accept the lineage of a version, which MiniLake does not keep")
async def emit_lineage(body: Record = Body(...)) -> Record:
    _version(body.get("name"), body.get("version"))
    return {}
