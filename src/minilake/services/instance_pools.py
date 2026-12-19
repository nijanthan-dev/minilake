"""Instance Pools API endpoints (Databricks Instance Pools API 2.0).

`w.instance_pools.create/edit/get/list/delete` and Terraform's
`databricks_instance_pool` talk to these routes.

Nothing is ever provisioned: a pool is a record whose `stats` are permanently zero,
for the same reason clusters are a state machine: there is no cloud behind this and
no instances to keep warm. Pools exist here so that a cluster spec naming an
`instance_pool_id` resolves, and so that infrastructure code that creates a pool as a
setup step gets past it.

A pool in use by a cluster cannot be deleted, matching the real API.
"""

import logging
import uuid
from typing import Any, Dict, Optional

from fastapi import APIRouter
from fastapi import Query as QueryParam

from minilake.errors import DatabricksError
from minilake.models.instance_pools import (
    CreateInstancePoolRequest,
    CreateInstancePoolResponse,
    DeleteInstancePoolRequest,
    EditInstancePoolRequest,
    InstancePoolAndStats,
    InstancePoolStats,
    ListInstancePools,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.0/instance-pools", tags=["instance_pools"])

_state: Dict[str, Any] = {"pools": {}}


def _get_or_404(instance_pool_id: str) -> Dict[str, Any]:
    stored = _state["pools"].get(instance_pool_id)
    if stored is None:
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Instance pool '{instance_pool_id}' not found")
    return stored


def _reject_taken_name(name: Optional[str], exclude_id: Optional[str] = None) -> None:
    if any(p.get("instance_pool_name") == name and key != exclude_id for key, p in _state["pools"].items()):
        raise DatabricksError("RESOURCE_ALREADY_EXISTS", f"An instance pool named '{name}' already exists")


def _to_pool(stored: Dict[str, Any]) -> InstancePoolAndStats:
    return InstancePoolAndStats(**{**stored, "stats": InstancePoolStats()})


@router.post("/create", response_model=CreateInstancePoolResponse)
async def create_instance_pool(req: CreateInstancePoolRequest) -> CreateInstancePoolResponse:
    """Create an instance pool."""
    if not req.instance_pool_name:
        raise DatabricksError("INVALID_PARAMETER_VALUE", "instance_pool_name is required")
    _reject_taken_name(req.instance_pool_name)

    pool_id = uuid.uuid4().hex[:16]
    _state["pools"][pool_id] = {
        **req.model_dump(exclude_none=True),
        "instance_pool_id": pool_id,
        "state": "ACTIVE",
        "default_tags": {
            "DatabricksInstancePoolId": pool_id,
            "DatabricksInstancePoolCreatorId": "minilake-user",
            "Vendor": "Databricks",
        },
    }

    logger.info(f"Created instance pool: {pool_id} ({req.instance_pool_name})")
    return CreateInstancePoolResponse(instance_pool_id=pool_id)


@router.post("/edit")
async def edit_instance_pool(req: EditInstancePoolRequest) -> dict:
    """Edit an instance pool in place."""
    stored = _get_or_404(req.instance_pool_id)
    updates = req.model_dump(exclude_none=True)
    if req.instance_pool_name:
        _reject_taken_name(req.instance_pool_name, exclude_id=req.instance_pool_id)

    # The real API rejects a node_type_id change on an existing pool: the instances
    # it would have to replace are already allocated.
    new_node_type = updates.get("node_type_id")
    if new_node_type and stored.get("node_type_id") and new_node_type != stored["node_type_id"]:
        raise DatabricksError("INVALID_PARAMETER_VALUE", "node_type_id cannot be changed on an existing instance pool")

    stored.update(updates)
    logger.info(f"Edited instance pool: {req.instance_pool_id}")
    return {}


@router.get("/get", response_model=InstancePoolAndStats)
async def get_instance_pool(instance_pool_id: str = QueryParam(...)) -> InstancePoolAndStats:
    """Get an instance pool by ID."""
    return _to_pool(_get_or_404(instance_pool_id))


@router.get("/list", response_model=ListInstancePools)
async def list_instance_pools() -> ListInstancePools:
    """List instance pools."""
    return ListInstancePools(instance_pools=[_to_pool(p) for p in _state["pools"].values()])


@router.post("/delete")
async def delete_instance_pool(req: DeleteInstancePoolRequest) -> dict:
    """Delete an instance pool, unless a cluster still references it."""
    _get_or_404(req.instance_pool_id)

    from minilake.services import clusters

    in_use = [
        cluster_id
        for cluster_id, cluster in clusters._state["clusters"].items()
        if cluster.get("instance_pool_id") == req.instance_pool_id
    ]
    if in_use:
        raise DatabricksError(
            "INVALID_STATE", f"Instance pool '{req.instance_pool_id}' is in use by cluster(s): {', '.join(in_use)}"
        )

    del _state["pools"][req.instance_pool_id]
    logger.info(f"Deleted instance pool: {req.instance_pool_id}")
    return {}
