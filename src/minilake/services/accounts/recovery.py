"""Disaster recovery: failover groups and stable URLs.

A failover changes which region is the primary one in the record. Nothing is copied
between workspaces. A stable URL is the address of this server, as every workspace is.
"""

from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Request
from pydantic import ValidationError

from minilake.models.accounts import FailoverGroupRequest, FailoverRequest, StableUrlRequest
from minilake.services.accounts.host import workspace_url
from minilake.services.accounts.store import (
    Account,
    Kind,
    Record,
    account,
    add_read_routes,
    already_exists,
    clean,
    conflict,
    delete_record,
    get_record,
    invalid,
    masked,
    new_id,
    now_iso,
    put_record,
    require_unused,
)
from minilake.services.scim import numeric_id

router = APIRouter()

_PREFIX = "/api/disaster-recovery/v1/accounts/{account_id}"
_GROUPS = Kind("failover_groups", "name", "Failover group")
_URLS = Kind("stable_urls", "name", "Stable URL")


def _require_new(acct: Account, kind: Kind, record_id: Optional[str]) -> str:
    if not record_id:
        raise invalid(f"An ID for the {kind.label.lower()} is required.")
    if record_id in acct[kind.store]:
        raise already_exists(kind, record_id)
    return record_id


# ----------------------------------------------------------------------- failover groups


def _check_group(acct: Account, account_id: str, group: Record) -> None:
    try:
        FailoverGroupRequest.model_validate(group)  # An update can clear or break a field.
    except ValidationError as error:
        wrong = {str(e["loc"][0]) for e in error.errors()}
        raise invalid(f"These fields are required, or have a wrong value: {', '.join(sorted(wrong))}.") from None
    if group["initial_primary_region"] not in group["regions"]:
        raise invalid("initial_primary_region must be one of the regions")
    for workspace_set in group["workspace_sets"]:
        unknown = [w for w in workspace_set.get("workspace_ids") or [] if str(w) not in acct["workspaces"]]
        if unknown:
            raise invalid(f"Workspaces {unknown} do not exist in this account.")
        names = [f"accounts/{account_id}/stable-urls/{i}" for i in acct[_URLS.store]]
        unknown = [n for n in workspace_set.get("stable_url_names") or [] if n not in names]
        if unknown:
            raise invalid(f"Stable URLs {unknown} do not exist in this account.")


@router.post(_PREFIX + "/failover-groups", response_model=None)
async def create_failover_group(
    account_id: str, req: FailoverGroupRequest, failover_group_id: Optional[str] = None, validate_only: bool = False
) -> Record:
    acct = account(account_id)
    group_id = _require_new(acct, _GROUPS, failover_group_id)
    group = clean(req)
    _check_group(acct, account_id, group)
    now = now_iso()
    group |= {
        "name": f"accounts/{account_id}/failover-groups/{group_id}",
        "effective_primary_region": group["initial_primary_region"],
        "state": "ACTIVE",
        "etag": new_id(),
        "create_time": now,
        "update_time": now,
    }
    return group if validate_only else put_record(acct, _GROUPS, group_id, group)


add_read_routes(router, _PREFIX + "/failover-groups", _GROUPS, list_key="failover_groups", delete=False)


def _require_etag(group: Record, etag: Optional[str]) -> None:
    if etag and etag != group["etag"]:
        raise conflict(f"The etag of {group['name']} is not the current one. Read it again.", code="ABORTED")


def _change_group(account_id: str, group_id: str, etag: Optional[str], changes: Record) -> Record:
    acct = account(account_id)
    _require_etag(get_record(acct, _GROUPS, group_id), etag)
    group = changes | {"etag": new_id(), "update_time": now_iso()}
    _check_group(acct, account_id, group)
    if group["effective_primary_region"] not in group["regions"]:
        raise invalid(f"{group['effective_primary_region']} is the primary region now. It must be one of the regions.")
    return put_record(acct, _GROUPS, group_id, group)


@router.patch(_PREFIX + "/failover-groups/{group_id}", response_model=None)
async def update_failover_group(
    account_id: str,
    group_id: str,
    body: Dict[str, Any],
    update_mask: Optional[str] = None,
    etag: Optional[str] = None,
) -> Record:
    allowed = {"regions", "workspace_sets", "unity_catalog_assets"}
    group = get_record(account(account_id), _GROUPS, group_id)
    changed = masked(group, body, update_mask, allowed, whole_record=True)
    return _change_group(account_id, group_id, etag or body.get("etag"), changed)


@router.post(_PREFIX + "/failover-groups/{group_id}/failover", response_model=None)
async def fail_over(account_id: str, group_id: str, req: FailoverRequest) -> Record:
    group = get_record(account(account_id), _GROUPS, group_id)
    region = req.target_primary_region
    if region not in group["regions"] or region == group["effective_primary_region"]:
        raise invalid(f"{region} must be a region of the group, and not the primary one.")
    return _change_group(account_id, group_id, req.etag, group | {"effective_primary_region": region})


@router.post(_PREFIX + "/failover-groups/{group_id}/refreshAssetReplicationConfig", response_model=None)
async def refresh_asset_types(account_id: str, group_id: str) -> Dict[str, Record]:
    """Add the asset types that a new group has. Every group here already has them, so nothing changes."""
    return {"failover_group": get_record(account(account_id), _GROUPS, group_id)}


@router.delete(_PREFIX + "/failover-groups/{group_id}")
async def delete_failover_group(account_id: str, group_id: str, etag: Optional[str] = None) -> dict:
    acct = account(account_id)
    _require_etag(get_record(acct, _GROUPS, group_id), etag)
    delete_record(acct, _GROUPS, group_id)
    return {}


# --------------------------------------------------------------------------- stable URLs


def _group_of(acct: Account, url_name: str) -> Any:
    for group in acct[_GROUPS.store].values():
        for workspace_set in group["workspace_sets"]:
            if url_name in (workspace_set.get("stable_url_names") or []):
                return group, workspace_set
    return None, None


def _url_view(acct: Account, stable_url: Record, request: Request) -> Record:
    """Add the failover group, and the workspace in the region that is primary now."""
    result = stable_url | {
        "url": f"{workspace_url(request)}/?o={stable_url['stable_workspace_id']}",
        "effective_workspace_id": stable_url["initial_workspace_id"],
    }
    group, workspace_set = _group_of(acct, stable_url["name"])
    if group:
        result["failover_group_name"] = group["name"]
        for workspace_id in workspace_set.get("workspace_ids") or []:
            workspace = acct["workspaces"].get(str(workspace_id), {})
            if workspace.get("aws_region") == group["effective_primary_region"]:
                result["effective_workspace_id"] = str(workspace_id)
    return result


@router.post(_PREFIX + "/stable-urls", response_model=None)
async def create_stable_url(
    account_id: str,
    req: StableUrlRequest,
    request: Request,
    stable_url_id: Optional[str] = None,
    validate_only: bool = False,
) -> Record:
    acct = account(account_id)
    url_id = _require_new(acct, _URLS, stable_url_id)
    if req.initial_workspace_id not in acct["workspaces"]:
        raise invalid(f"Workspace {req.initial_workspace_id} does not exist in this account.")
    record = clean(req) | {
        "name": f"accounts/{account_id}/stable-urls/{url_id}",
        "stable_workspace_id": numeric_id(),
    }
    return _url_view(acct, record if validate_only else put_record(acct, _URLS, url_id, record), request)


@router.get(_PREFIX + "/stable-urls", response_model=None)
async def list_stable_urls(account_id: str, request: Request) -> Dict[str, List[Record]]:
    acct = account(account_id)
    return {"stable_urls": [_url_view(acct, u, request) for u in acct[_URLS.store].values()]}


@router.get(_PREFIX + "/stable-urls/{url_id}", response_model=None)
async def get_stable_url(account_id: str, url_id: str, request: Request) -> Record:
    acct = account(account_id)
    return _url_view(acct, get_record(acct, _URLS, url_id), request)


@router.delete(_PREFIX + "/stable-urls/{url_id}")
async def delete_stable_url(account_id: str, url_id: str) -> dict:
    acct = account(account_id)
    group, _set = _group_of(acct, get_record(acct, _URLS, url_id)["name"])
    require_unused(_URLS, url_id, [group["name"]] if group else [])
    delete_record(acct, _URLS, url_id)
    return {}
