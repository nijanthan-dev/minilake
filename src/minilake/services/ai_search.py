"""AI Search, the newer form of the Vector Search API, as `w.ai_search` of the SDK calls it.

The endpoints and indexes are those of `vector_search.py`. Only the names, the paging and some fields differ.
"""

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body, Depends, Request

from minilake.services import vector_search as vs
from minilake.services.records import Page, Record, invalid, picked

router = APIRouter(prefix="/api/2.0/ai-search/workspaces/{workspace}/endpoints", tags=["ai_search"])

_INDEX = "/{endpoint}/indexes/{index}"
_CHANGES = ("budget_policy_id", "usage_policy_id", "custom_tags", "target_qps", "replica_count")
_MODEL = "embedding_model_endpoint"


def _time(milliseconds: int) -> str:
    return datetime.fromtimestamp(milliseconds / 1000, timezone.utc).isoformat().replace("+00:00", "Z")


def _endpoint_view(workspace: str, endpoint: Record) -> Record:
    same = ("id", "endpoint_type", "creator", "last_updated_user", "custom_tags", "effective_budget_policy_id")
    return {
        "name": f"workspaces/{workspace}/endpoints/{endpoint['name']}",
        **picked(endpoint, (*same, "endpoint_status", "scaling_info")),
        "create_time": _time(endpoint["creation_timestamp"]),
        "update_time": _time(endpoint["last_updated_timestamp"]),
        "index_count": endpoint["num_indexes"],
    }


def _renamed(spec: Record, old: str, new: str) -> Record:
    """The spec with another name for the field that holds the embedding model."""
    columns = spec.get("embedding_source_columns")
    if not columns:
        return spec
    changed = [{new if key == old else key: value for key, value in column.items()} for column in columns]
    return {**spec, "embedding_source_columns": changed}


def _index_view(workspace: str, index: Record) -> Record:
    specs = {
        key: _renamed(index[key], f"{_MODEL}_name", _MODEL)
        for key in ("delta_sync_index_spec", "direct_access_index_spec")
        if key in index
    }
    return {
        "name": f"workspaces/{workspace}/endpoints/{index['endpoint_name']}/indexes/{index['name']}",
        "endpoint": index["endpoint_name"],
        **picked(index, ("primary_key", "index_type", "index_subtype", "creator")),
        **specs,
        "status": {key: value for key, value in index["status"].items() if key != "failed_status"},
    }


def _index(endpoint: str, index: str) -> str:
    """The name of an index that is on this endpoint."""
    return str(vs._index_on(endpoint, index)["name"])


@router.post("", summary="Create an AI Search endpoint")
async def create_endpoint(workspace: str, endpoint_id: Optional[str] = None, body: Record = Body(...)) -> Record:
    return _endpoint_view(workspace, await vs.create_endpoint(body | {"name": endpoint_id}))


@router.get("", summary="List the AI Search endpoints")
async def list_endpoints(workspace: str, page: Page = Depends()) -> Record:
    found = (await vs.list_endpoints(Page()))["endpoints"]
    return page.of("endpoints", [_endpoint_view(workspace, endpoint) for endpoint in found])


@router.get("/{endpoint}", summary="Get an AI Search endpoint")
async def get_endpoint(workspace: str, endpoint: str) -> Record:
    return _endpoint_view(workspace, await vs.get_endpoint(endpoint))


@router.patch("/{endpoint}", summary="Change the fields of an endpoint that update_mask names")
async def update_endpoint(
    workspace: str, endpoint: str, update_mask: Optional[str] = None, body: Record = Body(...)
) -> Record:
    fields = [field for field in (update_mask or "").split(",") if field]
    if not fields:
        raise invalid("update_mask is required")
    if wrong := [field for field in fields if field not in _CHANGES]:
        raise invalid(f"The field '{wrong[0]}' of an endpoint cannot change. Use one of {', '.join(_CHANGES)}")
    if "target_qps" in fields and "replica_count" in fields:
        raise invalid("target_qps and replica_count cannot change together")
    if "target_qps" in fields:
        await vs.patch_endpoint(endpoint, {"target_qps": body.get("target_qps") or -1})
    if "custom_tags" in fields:
        await vs.set_tags(endpoint, body)
    if "budget_policy_id" in fields or "usage_policy_id" in fields:
        await vs.set_budget_policy(endpoint, body)
    return await get_endpoint(workspace, endpoint)


@router.delete("/{endpoint}", summary="Delete an AI Search endpoint")
async def delete_endpoint(endpoint: str) -> Record:
    return await vs.delete_endpoint(endpoint)


@router.post("/{endpoint}/metrics", summary="Get the metrics of an endpoint")
async def get_metrics(endpoint: str, body: Record = Body(...)) -> Record:
    """MiniLake does not measure its endpoints, so there are no series."""
    if not body.get("metrics"):
        raise invalid("metrics is required")
    await vs.get_metrics(endpoint)
    return {"series": []}


@router.post("/{endpoint}/indexes", summary="Create an AI Search index")
async def create_index(
    workspace: str, endpoint: str, request: Request, index_id: Optional[str] = None, body: Record = Body(...)
) -> Record:
    specs = {
        key: _renamed(body[key], _MODEL, f"{_MODEL}_name")
        for key in ("delta_sync_index_spec", "direct_access_index_spec")
        if body.get(key)
    }
    made = await vs._create_index({**body, **specs, "name": index_id, "endpoint_name": endpoint}, request)
    return _index_view(workspace, made)


@router.get("/{endpoint}/indexes", summary="List the AI Search indexes of an endpoint")
async def list_indexes(workspace: str, endpoint: str, request: Request, page: Page = Depends()) -> Record:
    found = vs._INDEXES.all(endpoint_name=vs._ENDPOINTS.get(endpoint)["name"])
    return page.of("indexes", [_index_view(workspace, vs._index_view(index, request)) for index in found])


@router.get(_INDEX, summary="Get an AI Search index")
async def get_index(workspace: str, endpoint: str, index: str, request: Request) -> Record:
    return _index_view(workspace, await vs.get_index_on(endpoint, index, request))


@router.delete(_INDEX, summary="Delete an AI Search index")
async def delete_index(endpoint: str, index: str) -> Record:
    return await vs.delete_index(_index(endpoint, index))


@router.post(_INDEX + ":sync", summary="Copy the source table to the index again")
async def sync_index(endpoint: str, index: str) -> Record:
    return await vs.sync_index(_index(endpoint, index))


@router.post(_INDEX + ":upsertData", summary="Add or replace rows of a direct access index")
async def upsert_data(endpoint: str, index: str, body: Record = Body(...)) -> Record:
    return await vs.upsert_data(_index(endpoint, index), body)


@router.post(_INDEX + ":removeData", summary="Delete rows of a direct access index")
async def remove_data(endpoint: str, index: str, body: Record = Body(...)) -> Record:
    return await vs._delete_rows(_index(endpoint, index), body.get("primary_keys") or [])


@router.post(_INDEX + ":query", summary="Search an index")
async def query_index(endpoint: str, index: str, body: Record = Body(...)) -> Record:
    """A filter is a JSON object here, for both types of endpoint."""
    query = {**body, "num_results": body.get("max_results")}
    manifest, rows, facets = await vs._search(await vs._ready(_index(endpoint, index)), query)
    return {"result": {"row_count": len(rows), "data_array": rows}, **vs._with_facets(manifest, facets)}


@router.post(_INDEX + ":scan", summary="Read the rows of an index by primary key")
async def scan_index(endpoint: str, index: str, body: Record = Body(...)) -> Record:
    name, size = _index(endpoint, index), int(body.get("page_size") or 10)
    rows: List[Dict[str, Any]] = await vs._scan(name, size + 1, body.get("page_token"))
    key = vs._INDEXES.get(name)["primary_key"]
    shown = [{column: vs._cell(value) for column, value in row.items()} for row in rows[:size]]
    more = {"next_page_token": str(rows[size - 1][key])} if len(rows) > size else {}
    return {"data": shown, **more}
