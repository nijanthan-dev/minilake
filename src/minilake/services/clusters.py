"""Clusters API endpoints.

Real, lightweight state-machine emulation (PENDING -> RUNNING,
TERMINATING -> TERMINATED, ...) with configurable delays, so local
Terraform plans / SDK scripts that create a cluster and poll for RUNNING
(as the real databricks-sdk's `create().result()` waiter does) exercise
real polling logic instead of getting an instant, faked answer.

No real Spark compute is started here (that's Jobs' job, via
docker_executor's sibling-container execution): this is metadata, state
transitions and the events of both. Commands on a cluster run in a Python
kernel of minilake, see command_execution.py.
"""

import asyncio
import logging
import time
import uuid
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, Query
from pydantic import ValidationError

from minilake.config import settings
from minilake.errors import DatabricksError, invalid_fields_error
from minilake.models.clusters import (
    CLUSTER_FIELDS,
    ChangeClusterOwnerRequest,
    ClusterEventsRequest,
    ClusterEventsResponse,
    ClusterIdRequest,
    ClusterInfo,
    CreateClusterRequest,
    CreateClusterResponse,
    EditClusterRequest,
    GetSparkVersionsResponse,
    ListClustersResponse,
    ListNodeTypesResponse,
    ListZonesResponse,
    NodeType,
    ResizeClusterRequest,
    RestartClusterRequest,
    SparkVersion,
    UpdateClusterRequest,
)
from minilake.services import command_execution, libraries
from minilake.services.paging import Page

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.1/clusters", tags=["clusters"])

_state: Dict[str, Any] = {"clusters": {}}
_transition_tokens: Dict[str, str] = {}


def _validate_references(policy_id: Any, instance_pool_id: Any) -> None:
    """Reject a cluster that names a policy or pool which does not exist.

    Both are real resources here now, so a typo should fail at create time rather
    than leaving a cluster pointing at nothing.
    """
    from minilake.services import cluster_policies, instance_pools

    if policy_id and policy_id not in cluster_policies._state["policies"]:
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"Cluster policy '{policy_id}' not found")
    if instance_pool_id and instance_pool_id not in instance_pools._state["pools"]:
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"Instance pool '{instance_pool_id}' not found")


def _get_or_404(cluster_id: str) -> dict:
    cluster = _state["clusters"].get(cluster_id)
    if cluster is None:
        raise DatabricksError("NOT_FOUND", f"Cluster '{cluster_id}' not found")
    return cluster


def _spec(req: CreateClusterRequest) -> Dict[str, Any]:
    """The cluster that a client describes, with None for each field that it leaves out."""
    from minilake.services import policy_compliance

    spec = {name: getattr(req, name, None) for name in CLUSTER_FIELDS}
    if req.policy_id and req.apply_policy_default_values:
        spec |= policy_compliance.with_defaults(spec)
    spec["driver_node_type_id"] = spec["driver_node_type_id"] or spec["node_type_id"]
    return spec


# The number of events to keep for each cluster.
_MAX_EVENTS = 500


def _event(cluster: dict, kind: str, **details: Any) -> None:
    """Add an event that `events` shows."""
    events = cluster.setdefault("_events", [])
    event = {"cluster_id": cluster["cluster_id"], "timestamp": int(time.time() * 1000), "type": kind}
    events.append(event | ({"details": details} if details else {}))
    del events[:-_MAX_EVENTS]


def _size(cluster: dict) -> Dict[str, Any]:
    return {k: cluster[k] for k in ("num_workers", "autoscale") if cluster.get(k) is not None}


def _schedule_transition(cluster_id: str, delay_seconds: float, target_state: str) -> None:
    """Schedule a transition that supersedes any earlier operation for the cluster."""
    token = str(uuid.uuid4())
    _transition_tokens[cluster_id] = token
    asyncio.create_task(_transition(cluster_id, token, delay_seconds, target_state))


async def _transition(cluster_id: str, token: str, delay_seconds: float, target_state: str) -> None:
    """Apply a delayed transition only if no newer lifecycle operation replaced it."""
    await asyncio.sleep(delay_seconds)
    if _transition_tokens.get(cluster_id) != token:
        return
    _transition_tokens.pop(cluster_id, None)
    cluster = _state["clusters"].get(cluster_id)
    if cluster is None:
        return
    cluster["state"] = target_state
    cluster["state_message"] = ""
    if target_state == "RUNNING":
        _event(cluster, "RUNNING", current_num_workers=cluster.get("num_workers"))
        cluster["start_time"] = int(time.time() * 1000)
    elif target_state == "TERMINATED":
        cluster["terminated_time"] = int(time.time() * 1000)
    logger.info(f"Cluster {cluster_id} transitioned to {target_state}")


def _to_info(cluster: dict) -> ClusterInfo:
    return ClusterInfo(**{k: v for k, v in cluster.items() if not k.startswith("_")})


@router.post("/create", response_model=CreateClusterResponse)
async def create_cluster(req: CreateClusterRequest) -> CreateClusterResponse:
    """Create a cluster. Starts in PENDING, transitions to RUNNING for real
    after MINILAKE_CLUSTER_START_DELAY seconds."""
    _validate_references(req.policy_id, req.instance_pool_id)

    cluster_id = str(uuid.uuid4())[:8]
    cluster = {
        **_spec(req),
        "cluster_id": cluster_id,
        "cluster_source": "API",
        "state": "PENDING",
        "state_message": "Starting cluster",
        "creator_user_name": "minilake-user",
        "start_time": int(time.time() * 1000),
        "terminated_time": None,
        "last_restarted_time": None,
        "default_tags": {},
    }
    _state["clusters"][cluster_id] = cluster
    _event(cluster, "CREATING", cluster_size=_size(cluster), user=cluster["creator_user_name"])
    _schedule_transition(cluster_id, settings.cluster_start_delay_seconds, "RUNNING")
    logger.info(f"Created cluster: {cluster_id} ({req.cluster_name})")
    return CreateClusterResponse(cluster_id=cluster_id)


@router.post("/edit", response_model=ClusterInfo)
async def edit_cluster(req: EditClusterRequest) -> ClusterInfo:
    """Edit a cluster's config in place."""
    cluster = _get_or_404(req.cluster_id)
    _validate_references(req.policy_id, req.instance_pool_id)
    updates = _spec(req)
    result = _to_info({**cluster, **updates})
    cluster.update(updates)
    _event(cluster, "EDITED", user="minilake-user")
    return result


@router.post("/update", response_model=ClusterInfo)
async def update_cluster(req: UpdateClusterRequest) -> ClusterInfo:
    """Partially update a cluster, honouring `update_mask`.

    A field in the mask that a cluster does not have is an error, so a typo does not become a
    setting that never took effect.
    """
    cluster = _get_or_404(req.cluster_id)

    if not req.update_mask:
        raise DatabricksError("INVALID_PARAMETER_VALUE", "update_mask is required")

    fields = [f.strip() for f in req.update_mask.split(",") if f.strip()]
    unknown = [f for f in fields if f not in CLUSTER_FIELDS and f != "*"]
    if unknown:
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"Unknown update_mask field(s): {', '.join(unknown)}")

    payload = req.cluster or {}
    updates = {f: payload[f] for f in (CLUSTER_FIELDS if "*" in fields else fields) if f in payload}
    _validate_references(updates.get("policy_id"), updates.get("instance_pool_id"))
    try:
        result = _to_info({**cluster, **updates})
    except ValidationError as e:
        raise invalid_fields_error(e) from e
    cluster.update(updates)
    _event(cluster, "EDITED", user="minilake-user")

    logger.info(f"Updated cluster {req.cluster_id} (fields: {', '.join(fields)})")
    return result


@router.post("/pin")
async def pin_cluster(req: ClusterIdRequest) -> dict:
    """Pin a cluster so it survives the 30-day retention sweep.

    Nothing here ever sweeps, so pinning changes no behaviour: it is recorded and
    reported back because Terraform tracks it as drift when it is not.
    """
    cluster = _get_or_404(req.cluster_id)
    cluster["pinned_by_user_name"] = "minilake-user"
    _event(cluster, "PINNED", user="minilake-user")
    return {}


@router.post("/unpin")
async def unpin_cluster(req: ClusterIdRequest) -> dict:
    """Unpin a cluster."""
    cluster = _get_or_404(req.cluster_id)
    if cluster.pop("pinned_by_user_name", None):
        _event(cluster, "UNPINNED", user="minilake-user")
    return {}


@router.post("/start", response_model=ClusterInfo)
async def start_cluster(req: ClusterIdRequest) -> ClusterInfo:
    """Start a terminated cluster. No-op if already RUNNING/PENDING."""
    cluster = _get_or_404(req.cluster_id)
    if cluster["state"] in ("RUNNING", "PENDING"):
        return _to_info(cluster)
    cluster["state"] = "PENDING"
    cluster["state_message"] = "Starting cluster"
    cluster["terminated_time"] = None
    _event(cluster, "STARTING", user="minilake-user")
    libraries.restarted(req.cluster_id)
    _schedule_transition(req.cluster_id, settings.cluster_start_delay_seconds, "RUNNING")
    return _to_info(cluster)


@router.post("/delete", response_model=ClusterInfo)
async def terminate_cluster(req: ClusterIdRequest) -> ClusterInfo:
    """Terminate a cluster (kept in state for history, like real Databricks)."""
    cluster = _get_or_404(req.cluster_id)
    if cluster["state"] in ("TERMINATED", "TERMINATING"):
        return _to_info(cluster)
    cluster["state"] = "TERMINATING"
    cluster["state_message"] = "Terminating cluster"
    _event(cluster, "TERMINATING", reason={"code": "USER_REQUEST", "type": "SUCCESS"})
    _schedule_transition(req.cluster_id, settings.cluster_terminate_delay_seconds, "TERMINATED")
    await command_execution.close_contexts(req.cluster_id)
    return _to_info(cluster)


@router.post("/permanent-delete")
async def permanent_delete_cluster(req: ClusterIdRequest) -> dict:
    """Permanently remove a cluster's record (unlike /delete, no history kept)."""
    _get_or_404(req.cluster_id)
    del _state["clusters"][req.cluster_id]
    libraries.forget(req.cluster_id)
    await command_execution.close_contexts(req.cluster_id)
    _transition_tokens.pop(req.cluster_id, None)
    return {}


@router.post("/restart", response_model=ClusterInfo)
async def restart_cluster(req: RestartClusterRequest) -> ClusterInfo:
    """Restart a running cluster: RESTARTING -> RUNNING after the start delay.

    Nothing happens if the cluster is not RUNNING, as on Databricks."""
    cluster = _get_or_404(req.cluster_id)
    if cluster["state"] != "RUNNING":
        return _to_info(cluster)
    cluster["state"] = "RESTARTING"
    cluster["state_message"] = "Restarting cluster"
    cluster["last_restarted_time"] = int(time.time() * 1000)
    _event(cluster, "RESTARTING", user="minilake-user")
    libraries.restarted(req.cluster_id)
    await command_execution.close_contexts(req.cluster_id)
    _schedule_transition(req.cluster_id, settings.cluster_start_delay_seconds, "RUNNING")
    return _to_info(cluster)


@router.post("/resize", response_model=ClusterInfo)
async def resize_cluster(req: ResizeClusterRequest) -> ClusterInfo:
    """Resize a cluster's worker count: RESIZING -> RUNNING after the start delay."""
    cluster = _get_or_404(req.cluster_id)
    if cluster["state"] != "RUNNING":
        raise DatabricksError(
            "INVALID_STATE", f"Cluster '{req.cluster_id}' is {cluster['state']}. Only a RUNNING cluster can be resized"
        )
    if req.num_workers is not None:
        cluster["num_workers"] = req.num_workers
    if req.autoscale is not None:
        cluster["autoscale"] = req.autoscale
    _event(cluster, "RESIZING", cluster_size=_size(cluster), user="minilake-user")
    cluster["state"] = "RESIZING"
    cluster["state_message"] = "Resizing cluster"
    _schedule_transition(req.cluster_id, settings.cluster_start_delay_seconds, "RUNNING")
    return _to_info(cluster)


@router.post("/change-owner")
async def change_owner(req: ChangeClusterOwnerRequest) -> dict:
    """Change a cluster's owner."""
    cluster = _get_or_404(req.cluster_id)
    cluster["creator_user_name"] = req.owner_username
    return {}


@router.get("/get", response_model=ClusterInfo)
async def get_cluster(cluster_id: str = Query(...)) -> ClusterInfo:
    """Get a cluster by ID."""
    return _to_info(_get_or_404(cluster_id))


@router.get("/list", response_model=ListClustersResponse, response_model_exclude_none=True)
async def list_clusters(
    states: Optional[List[str]] = Query(None, alias="filter_by.cluster_states"),
    sources: Optional[List[str]] = Query(None, alias="filter_by.cluster_sources"),
    is_pinned: Optional[bool] = Query(None, alias="filter_by.is_pinned"),
    policy_id: Optional[str] = Query(None, alias="filter_by.policy_id"),
    field: Optional[str] = Query(None, alias="sort_by.field"),
    direction: Optional[str] = Query(None, alias="sort_by.direction"),
    page: Page = Depends(),
) -> Dict[str, Any]:
    """List the clusters, active and terminated. None is removed after 30 days."""
    found = [
        cluster
        for cluster in _state["clusters"].values()
        if (not states or cluster["state"] in states)
        and (not sources or cluster.get("cluster_source", "API") in sources)
        and (is_pinned is None or bool(cluster.get("pinned_by_user_name")) == is_pinned)
        and (not policy_id or cluster.get("policy_id") == policy_id)
    ]
    if field:
        key = {"CLUSTER_NAME": "cluster_name", "DEFAULT": "start_time"}.get(field, "cluster_name")
        found.sort(key=lambda c: (c.get(key) is None, c.get(key) or ""), reverse=direction == "DESC")
    return page.of("clusters", [_to_info(cluster) for cluster in found])


@router.post("/events", response_model=ClusterEventsResponse, response_model_exclude_none=True)
async def cluster_events(req: ClusterEventsRequest) -> Dict[str, Any]:
    """What happened to a cluster, the newest event first."""
    cluster = _get_or_404(req.cluster_id)
    events = [
        event
        for event in cluster.get("_events", [])
        if (req.start_time or 0) <= event["timestamp"] <= (req.end_time or event["timestamp"])
        and (not req.event_types or event["type"] in req.event_types)
    ]
    if req.order != "ASC":
        events.reverse()
    size = req.page_size or req.limit or 50
    # The SDK before page tokens sends `offset`, and reads `next_page`.
    page = Page(page_size=size, page_token=req.page_token or str(req.offset or 0))
    answer = page.of("events", events) | {"total_count": len(events)}
    if "next_page_token" in answer:
        request = req.model_dump(exclude_none=True, exclude={"page_token", "page_size"})
        answer["next_page"] = request | {"offset": page.start + size, "limit": size}
    return answer


@router.get("/list-node-types", response_model=ListNodeTypesResponse)
async def list_node_types() -> ListNodeTypesResponse:
    """Static, plausible node type catalog (no real cloud provider behind this)."""
    return ListNodeTypesResponse(
        node_types=[
            NodeType(
                node_type_id="Standard_DS3_v2",
                memory_mb=14336,
                num_cores=4.0,
                description="Standard_DS3_v2",
                category="General Purpose",
            ),
            NodeType(
                node_type_id="Standard_DS4_v2",
                memory_mb=28672,
                num_cores=8.0,
                description="Standard_DS4_v2",
                category="General Purpose",
            ),
        ]
    )


@router.get("/list-zones", response_model=ListZonesResponse)
async def list_zones() -> ListZonesResponse:
    """Static zone list (local dev has no real availability zones)."""
    return ListZonesResponse(zones=["auto"], default_zone="auto")


@router.get("/spark-versions", response_model=GetSparkVersionsResponse)
async def spark_versions() -> GetSparkVersionsResponse:
    """Static Spark version catalog."""
    return GetSparkVersionsResponse(
        versions=[
            SparkVersion(key="13.3.x-scala2.12", name="13.3 LTS (Scala 2.12, Spark 3.4.1)"),
            SparkVersion(key="14.3.x-scala2.12", name="14.3 LTS (Scala 2.12, Spark 3.5.0)"),
        ]
    )


# ============================================================================
# State Management
# ============================================================================


def restore_state(data: Dict[str, Any]) -> None:
    global _state
    _state.update(data)
    # The timers that end a transition did not survive the restart.
    for cluster in _state["clusters"].values():
        if cluster["state"] == "TERMINATING":
            cluster.update(state="TERMINATED", state_message="", terminated_time=int(time.time() * 1000))
        elif cluster["state"] in ("PENDING", "RESTARTING", "RESIZING"):
            cluster.update(state="RUNNING", state_message="")


async def reset() -> None:
    global _state
    _state = {"clusters": {}}
    _transition_tokens.clear()
