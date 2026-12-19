"""The libraries of a cluster (`/api/2.0/libraries`), for `w.libraries` and `databricks_library`.

A cluster here has no machine, so an install is a record with the status that a client waits for.
The libraries still have a use: a job task with this cluster in `existing_cluster_id` gets them,
see `for_task`.
"""

from typing import Any, Dict, List

from fastapi import APIRouter, Body

from minilake.errors import DatabricksError
from minilake.services.paging import Page

router = APIRouter(prefix="/api/2.0/libraries", tags=["libraries"])

# The libraries of each cluster id: {"library": ..., "uninstall": True if the next restart removes it}.
_state: Dict[str, Any] = {"libraries": {}}

_KINDS = ("jar", "egg", "pypi", "maven", "cran", "whl", "requirements")


def _cluster(cluster_id: Any) -> Dict[str, Any]:
    from minilake.services import clusters

    return clusters._get_or_404(cluster_id)


def _checked(body: Dict[str, Any]) -> tuple[Dict[str, Any], List[Dict[str, Any]]]:
    cluster, libraries = _cluster(body.get("cluster_id")), body.get("libraries") or []
    for library in libraries:
        if len([kind for kind in _KINDS if library.get(kind)]) != 1:
            raise DatabricksError("INVALID_PARAMETER_VALUE", f"A library needs exactly one of {', '.join(_KINDS)}")
    return cluster, libraries


def _statuses(cluster_id: str) -> List[Dict[str, Any]]:
    running = _cluster(cluster_id)["state"] in ("RUNNING", "RESIZING")
    installed = "INSTALLED" if running else "PENDING"
    return [
        {
            "library": entry["library"],
            "status": "UNINSTALL_ON_RESTART" if entry.get("uninstall") else installed,
            "is_library_for_all_clusters": False,
        }
        for entry in _state["libraries"].get(cluster_id, [])
    ]


@router.get("/all-cluster-statuses", summary="List the libraries of every cluster")
async def all_cluster_statuses() -> Dict[str, Any]:
    found = [{"cluster_id": i, "library_statuses": _statuses(i)} for i in _state["libraries"]]
    return Page().of("statuses", found)


@router.get("/cluster-status", summary="List the libraries of one cluster")
async def cluster_status(cluster_id: str) -> Dict[str, Any]:
    return {"cluster_id": cluster_id, "library_statuses": _statuses(cluster_id)}


@router.post("/install", summary="Install libraries on a cluster")
async def install(body: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    cluster, libraries = _checked(body)
    entries = _state["libraries"].setdefault(cluster["cluster_id"], [])
    for library in libraries:
        entries[:] = [entry for entry in entries if entry["library"] != library]
        entries.append({"library": library})
    return {}


@router.post("/uninstall", summary="Remove libraries from a cluster at its next restart")
async def uninstall(body: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    cluster, libraries = _checked(body)
    for entry in _state["libraries"].get(cluster["cluster_id"], []):
        if entry["library"] in libraries:
            entry["uninstall"] = True
    if cluster["state"] == "TERMINATED":
        restarted(cluster["cluster_id"])
    return {}


def restarted(cluster_id: str) -> None:
    """Remove the libraries that waited for a restart of the cluster."""
    kept = [entry for entry in _state["libraries"].pop(cluster_id, []) if not entry.get("uninstall")]
    if kept:
        _state["libraries"][cluster_id] = kept


def forget(cluster_id: str) -> None:
    _state["libraries"].pop(cluster_id, None)


def for_task(cluster_id: str) -> List[Dict[str, Any]]:
    """What a job task on this cluster can import."""
    return [entry["library"] for entry in _state["libraries"].get(cluster_id, []) if not entry.get("uninstall")]
