"""SQL Warehouses API endpoints."""

import logging
import time
import uuid
from typing import Any, Dict, Optional

from fastapi import APIRouter, Body, Depends
from pydantic import ValidationError

from minilake.app import get_duckdb_pool
from minilake.config import settings
from minilake.errors import DatabricksError, invalid_fields_error
from minilake.models.sql import (
    CreateWarehouseRequest,
    CreateWarehouseResponse,
    GetWarehouseResponse,
)
from minilake.services import identity
from minilake.services.records import Page, Record, Records, invalid, masked, picked

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.0/sql", tags=["sql_warehouses"])
overrides_router = APIRouter(prefix="/api/warehouses/v1/default-warehouse-overrides", tags=["sql_warehouses"])
routers = [router, overrides_router]

# In-memory warehouse state
_state: Dict[str, Any] = {"warehouses": {}, "config": {}, "default_overrides": {}}


# What Databricks stores when a client omits a field: anything else is drift on the next plan.
# None of these values changes how a statement executes here.
_DEFAULTS = {
    "cluster_size": "Small",
    "auto_stop_mins": 120,
    "min_num_clusters": 1,
    "max_num_clusters": 1,
    "enable_photon": True,
    "enable_serverless_compute": False,
    "spot_instance_policy": "COST_OPTIMIZED",
    "warehouse_type": "PRO",
}
_FIELDS = (
    *_DEFAULTS,
    "name",
    "comment",
    "channel",
    "instance_profile_arn",
    "max_dbu",
    "statement_timeout",
    "tags",
)


def _warehouse(warehouse_id: str) -> Dict[str, Any]:
    if warehouse_id not in _state["warehouses"]:
        raise DatabricksError("NOT_FOUND", f"Warehouse '{warehouse_id}' not found")
    return _state["warehouses"][warehouse_id]


def _view(warehouse: Dict[str, Any]) -> GetWarehouseResponse:
    """The warehouse, and how a client connects to it."""
    path = f"/sql/1.0/warehouses/{warehouse['id']}"
    protocol = "https" if settings.tls_enabled else "http"
    jdbc_url = (
        f"jdbc:spark://localhost:{settings.port}/default;transportMode=http;ssl={int(settings.tls_enabled)};"
        f"AuthMech=3;httpPath={path};"
    )
    running = warehouse["state"] == "RUNNING"
    return GetWarehouseResponse(
        **{"health": {"status": "HEALTHY"} if running else {}, "num_active_sessions": 0, "jdbc_url": jdbc_url}
        | warehouse
        | {
            "num_clusters": 1 if running else 0,
            "odbc_params": {
                "hostname": "localhost",
                "host": "localhost",
                "path": path,
                "port": settings.port,
                "protocol": protocol,
            },
        }
    )


@router.post("/warehouses", response_model=CreateWarehouseResponse)
async def create_warehouse(req: CreateWarehouseRequest) -> CreateWarehouseResponse:
    """Create a new SQL warehouse."""
    warehouse_id = str(uuid.uuid4())[:8]
    now_ms = int(time.time() * 1000)
    _state["warehouses"][warehouse_id] = {
        **_DEFAULTS,
        **picked(req.model_dump(), _FIELDS),
        "id": warehouse_id,
        "state": "RUNNING",
        "created_at": now_ms,
        "updated_at": now_ms,
        "creator_name": identity.USER_NAME,
    }

    # Pre-create a DuckDB connection for this warehouse
    pool = get_duckdb_pool()
    if pool:
        await pool.get_warehouse_connection(warehouse_id)

    logger.info(f"Created warehouse: {warehouse_id} ({req.name})")
    return CreateWarehouseResponse(id=warehouse_id)


@router.get("/warehouses", response_model=None)
async def list_warehouses(page: Page = Depends()) -> Record:
    """List the warehouses."""
    return page.of("warehouses", map(_view, _state["warehouses"].values()))


@router.get("/warehouses/{warehouse_id}", response_model=GetWarehouseResponse)
async def get_warehouse(warehouse_id: str) -> GetWarehouseResponse:
    """Get a warehouse by ID."""
    return _view(_warehouse(warehouse_id))


@router.post("/warehouses/{warehouse_id}/edit")
async def edit_warehouse(warehouse_id: str, body: Record = Body(...)) -> dict:
    """Change the fields that the request has."""
    warehouse = _warehouse(warehouse_id)
    changed = warehouse | picked(body, _FIELDS)
    try:
        _view(changed)
    except ValidationError as e:
        raise invalid_fields_error(e) from e
    warehouse.update(changed, updated_at=int(time.time() * 1000))
    return {}


@router.post("/warehouses/{warehouse_id}/start")
async def start_warehouse(warehouse_id: str) -> GetWarehouseResponse:
    """Start a warehouse."""
    _warehouse(warehouse_id)["state"] = "RUNNING"
    logger.info(f"Started warehouse: {warehouse_id}")
    return _view(_warehouse(warehouse_id))


@router.post("/warehouses/{warehouse_id}/stop")
async def stop_warehouse(warehouse_id: str) -> GetWarehouseResponse:
    """Stop a warehouse."""
    _warehouse(warehouse_id)["state"] = "STOPPED"
    logger.info(f"Stopped warehouse: {warehouse_id}")
    return _view(_warehouse(warehouse_id))


@router.delete("/warehouses/{warehouse_id}")
async def delete_warehouse(warehouse_id: str) -> dict[str, str]:
    """Delete a warehouse."""
    _warehouse(warehouse_id)

    # Close the DuckDB connection for this warehouse
    pool = get_duckdb_pool()
    if pool:
        await pool.close_warehouse(warehouse_id)

    del _state["warehouses"][warehouse_id]
    logger.info(f"Deleted warehouse: {warehouse_id}")
    return {"message": f"Warehouse '{warehouse_id}' deleted"}


# The settings of all warehouses, and the default warehouse of a user. They are records.

_CONFIG_FIELDS = (
    "channel",
    "config_param",
    "data_access_config",
    "enable_serverless_compute",
    "enabled_warehouse_types",
    "global_param",
    "google_service_account",
    "instance_profile_arn",
    "security_policy",
    "sql_configuration_parameters",
)


@router.get("/config/warehouses", response_model=None)
async def get_warehouse_config() -> Record:
    """Get the settings that all warehouses share."""
    return {"security_policy": "NONE", "enable_serverless_compute": True} | _state["config"]


@router.put("/config/warehouses")
async def set_warehouse_config(body: Record = Body(...)) -> dict:
    """Replace the settings that all warehouses share."""
    _state["config"] = picked(body, _CONFIG_FIELDS)
    return {}


_overrides = Records(_state, "default_overrides", "Default warehouse override", key="default_warehouse_override_id")
_OVERRIDE = ("type", "warehouse_id")


def _checked_override(record: Record) -> Record:
    if record.get("type") == "CUSTOM":
        _warehouse(record.get("warehouse_id") or "")
    elif record.get("type") != "LAST_SELECTED":
        raise invalid("type is CUSTOM or LAST_SELECTED")
    return record


@overrides_router.post("", response_model=None)
async def create_default_override(default_warehouse_override_id: str, body: Record = Body(...)) -> Record:
    """Choose the default warehouse of a user."""
    ids = {
        "name": f"default-warehouse-overrides/{default_warehouse_override_id}",
        "default_warehouse_override_id": default_warehouse_override_id,
    }
    return _overrides.add(_checked_override(picked(body, _OVERRIDE)) | ids)


@overrides_router.get("", response_model=None)
async def list_default_overrides(page: Page = Depends()) -> Record:
    """List the default warehouses of users."""
    return page.of("default_warehouse_overrides", _overrides.all())


@overrides_router.get("/{override_id}", response_model=None)
async def get_default_override(override_id: str) -> Record:
    """Get the default warehouse of a user."""
    return _overrides.get(override_id)


@overrides_router.patch("/{override_id}", response_model=None)
async def update_default_override(
    override_id: str, body: Record = Body(...), update_mask: Optional[str] = None, allow_missing: bool = False
) -> Record:
    """Change the default warehouse of a user."""
    if allow_missing and not _overrides.has(override_id):
        return await create_default_override(override_id, body)
    changed = masked(_overrides.get(override_id), body, update_mask, _OVERRIDE, whole_record=True)
    return _overrides.put(_checked_override(changed))


@overrides_router.delete("/{override_id}")
async def delete_default_override(override_id: str) -> dict:
    """Forget the default warehouse of a user."""
    _overrides.remove(override_id)
    return {}


# ============================================================================
# State Management
# ============================================================================


async def reset() -> None:
    """Reset warehouses state."""
    # Close all warehouse connections
    pool = get_duckdb_pool()
    if pool:
        await pool.reset_all()
    _state.update(warehouses={}, config={}, default_overrides={})
