"""Registered models of Unity Catalog, their versions and their aliases.

MLflow creates a model version, through the routes in `uc_mlflow.py`, and the SDK has no call for it.
The route of open source Unity Catalog, `POST /models/versions`, does it too. The version gets a
real folder below the data folder. The Files API has it at `/Models/<catalog>/<schema>/<model>/<version>`.
"""

import asyncio
import shutil
from pathlib import Path
from typing import Any, List, Optional

from fastapi import APIRouter, Body, Depends

from minilake.config import settings
from minilake.services import grants, identity, unity_catalog
from minilake.services.records import (
    Page,
    Record,
    Records,
    State,
    conflict,
    invalid,
    new_id,
    not_found,
    picked,
    stamped,
)
from minilake.services.uc_governance import securable
from minilake.services.unity_catalog import METASTORE_ID

router = APIRouter(prefix="/api/2.1/unity-catalog/models", tags=["uc_models"])

_state: State = {"models": {}, "versions": {}}
_MODELS = Records(_state, "models", "Registered model", "full_name")
_VERSIONS = Records(_state, "versions", "Model version", "key")


def _versions(full_name: str) -> List[Record]:
    return sorted(_VERSIONS.all(model=full_name.lower()), key=lambda v: v["version"])


def _aliases(model: Record) -> List[Record]:
    names = {key: model[key] for key in ("catalog_name", "schema_name")} | {"model_name": model["name"]}
    return [{"alias_name": a, "version_num": v, **names} for a, v in model.get("_aliases", {}).items()]


def _model_view(model: Record) -> Record:
    return {k: v for k, v in model.items() if not k.startswith("_")} | {"aliases": _aliases(model)}


def _version_view(version: Record) -> Record:
    model = _MODELS.get(version["model"])
    aliases = [a for a in _aliases(model) if a["version_num"] == version["version"]]
    hidden = {"key", "model", "_tags", "_mlflow"}
    return {k: v for k, v in version.items() if k not in hidden} | {"aliases": aliases}


@router.post("", summary="Create a registered model")
async def create_registered_model(body: Record = Body(...)) -> Record:
    for field in ("catalog_name", "schema_name", "name"):
        if not body.get(field):
            raise invalid(f"{field} is required")
    schema = securable("SCHEMA", f"{body['catalog_name']}.{body['schema_name']}")
    catalog_name, schema_name = schema.split(".")
    full_name = f"{schema}.{body['name']}"
    record = {
        "owner": identity.USER_NAME,
        **picked(body, ("name", "comment", "owner", "storage_location")),
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "full_name": full_name,
        "metastore_id": METASTORE_ID,
        "id": new_id(),
    }
    record.setdefault("storage_location", str(settings.data_dir / "models" / record["id"]))
    return _model_view(_MODELS.add(stamped(record, created=True)))


@router.get("", summary="List the registered models")
async def list_registered_models(
    catalog_name: Optional[str] = None, schema_name: Optional[str] = None, page: Page = Depends()
) -> Record:
    found = _MODELS.all(catalog_name=catalog_name, schema_name=schema_name)
    return page.of("registered_models", [_model_view(m) for m in found])


# These paths come before `/{full_name}`, which would match them too.
@router.post("/versions", summary="Create a model version")
async def create_model_version(body: Record = Body(...)) -> Record:
    """Not in the API of Databricks, where MLflow does this. The same as in open source Unity Catalog."""
    for field in ("catalog_name", "schema_name", "model_name"):
        if not body.get(field):
            raise invalid(f"{field} is required")
    model = _MODELS.get(f"{body['catalog_name']}.{body['schema_name']}.{body['model_name']}")
    number = model.get("_last_version", 0) + 1
    record = {
        **picked(body, ("comment", "source", "run_id", "run_workspace_id", "model_version_dependencies")),
        **{field: model[field] for field in ("catalog_name", "schema_name", "metastore_id")},
        "model_name": model["name"],
        "model": model["full_name"].lower(),
        "key": f"{model['full_name']}/{number}",
        "version": number,
        "status": "READY",
        "id": new_id(),
        "storage_location": f"{model['storage_location'].rstrip('/')}/versions/{number}",
    }
    folder = settings.data_dir / "models" / model["id"]
    if record["storage_location"].startswith(str(folder)):
        await asyncio.to_thread((folder / "versions" / str(number)).mkdir, parents=True, exist_ok=True)
    _MODELS.put(model | {"_last_version": number})
    return _version_view(_VERSIONS.add(stamped(record, created=True)))


@router.get("/{full_name}", summary="Get a registered model")
async def get_registered_model(full_name: str) -> Record:
    return _model_view(_MODELS.get(full_name))


@router.patch("/{full_name}", summary="Update a registered model")
async def update_registered_model(full_name: str, body: Record = Body(...)) -> Record:
    model = _MODELS.get(full_name) | picked(body, ("comment", "owner"))
    new_name = body.get("new_name")
    if new_name and new_name != model["name"]:
        new_full_name = f"{model['catalog_name']}.{model['schema_name']}.{new_name.rsplit('.', 1)[-1]}"
        _MODELS.rename(full_name, new_full_name)
        for version in _versions(full_name):
            _VERSIONS.remove(version["key"])
            key = f"{new_full_name}/{version['version']}"
            name = new_full_name.rsplit(".", 1)[-1]
            _VERSIONS.put(version | {"key": key, "model": new_full_name.lower(), "model_name": name})
        grants.rename_grants("FUNCTION", model["full_name"], new_full_name)
        model |= {"name": new_full_name.rsplit(".", 1)[-1], "full_name": new_full_name}
    return _model_view(_MODELS.put(stamped(model)))


def files_of(path: str) -> Optional[Path]:
    """The folder or the file of a `/Models/...` path. None: the path is not one of a model."""
    if path != "/Models" and not path.startswith("/Models/"):
        return None
    parts = path.split("/")[2:]
    if len(parts) < 4:
        raise invalid("Use a path such as /Models/<catalog>/<schema>/<model>/<version>")
    version = _VERSIONS.get(f"{'.'.join(parts[:3])}/{_number(parts[3])}")
    root = (settings.data_dir / "models" / _MODELS.get(version["model"])["id"] / "versions" / parts[3]).resolve()
    found = root.joinpath(*parts[4:]).resolve()
    if not found.is_relative_to(root):
        raise invalid("Invalid path")
    return found


def _remove_model(model: Record) -> None:
    for version in _versions(model["full_name"]):
        _VERSIONS.remove(version["key"])
    _MODELS.remove(model["full_name"])
    shutil.rmtree(settings.data_dir / "models" / model["id"], ignore_errors=True)


def forget(prefix: str) -> None:
    """Remove the models of a catalog or a schema that was deleted."""
    for model in _MODELS.all():
        if model["full_name"].lower().startswith(prefix.lower() + "."):
            _remove_model(model)


@router.delete("/{full_name}", summary="Delete a registered model and its versions")
async def delete_registered_model(full_name: str) -> Record:
    model = _MODELS.get(full_name)
    await asyncio.to_thread(_remove_model, model)
    unity_catalog._delete_grants(model["full_name"], "FUNCTION")
    return {}


@router.put("/{full_name}/aliases/{alias}", summary="Set an alias of a registered model")
async def set_alias(full_name: str, alias: str, body: Record = Body(...)) -> Record:
    model = _MODELS.get(full_name)
    number = _number(body.get("version_num"))
    _VERSIONS.get(f"{full_name}/{number}")
    if alias.lower() == "latest":
        raise invalid("The alias 'latest' is reserved")
    _MODELS.put(model | {"_aliases": {**model.get("_aliases", {}), alias: number}})
    return next(a for a in _aliases(_MODELS.get(full_name)) if a["alias_name"] == alias)


def _number(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        raise invalid(f"'{value}' is not a version number") from None


@router.get("/{full_name}/aliases/{alias}", summary="Get the model version of an alias")
async def get_model_version_by_alias(full_name: str, alias: str) -> Record:
    number = _MODELS.get(full_name).get("_aliases", {}).get(alias)
    if number is None:
        raise not_found(f"The model '{full_name}' has no alias '{alias}'.")
    return _version_view(_VERSIONS.get(f"{full_name}/{number}"))


@router.delete("/{full_name}/aliases/{alias}", summary="Delete an alias")
async def delete_alias(full_name: str, alias: str) -> Record:
    model = _MODELS.get(full_name)
    _MODELS.put(model | {"_aliases": {a: v for a, v in model.get("_aliases", {}).items() if a != alias}})
    return {}


@router.get("/{full_name}/versions", summary="List the versions of a registered model")
async def list_model_versions(full_name: str, page: Page = Depends()) -> Record:
    _MODELS.get(full_name)
    return page.of("model_versions", [_version_view(v) for v in _versions(full_name)])


@router.get("/{full_name}/versions/{version}", summary="Get a model version")
async def get_model_version(full_name: str, version: int) -> Record:
    return _version_view(_VERSIONS.get(f"{full_name}/{version}"))


@router.patch("/{full_name}/versions/{version}", summary="Update a model version")
async def update_model_version(full_name: str, version: int, body: Record = Body(...)) -> Record:
    record = _VERSIONS.get(f"{full_name}/{version}") | picked(body, ("comment",))
    return _version_view(_VERSIONS.put(stamped(record)))


@router.delete("/{full_name}/versions/{version}", summary="Delete a model version")
async def delete_model_version(full_name: str, version: int) -> Record:
    model = _MODELS.get(full_name)
    used = [alias for alias, number in model.get("_aliases", {}).items() if number == version]
    if used:
        raise conflict(f"Version {version} has the alias '{used[0]}'. Delete the alias first.")
    record = _VERSIONS.remove(f"{full_name}/{version}")
    folder = settings.data_dir / "models" / model["id"] / "versions" / str(record["version"])
    await asyncio.to_thread(shutil.rmtree, folder, ignore_errors=True)
    return {}


async def reset() -> None:
    _state.clear()
    await asyncio.to_thread(shutil.rmtree, settings.data_dir / "models", ignore_errors=True)
