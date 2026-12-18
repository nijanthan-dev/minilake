"""Account-level API: principals and network records.

Databricks has two kinds of host. A workspace host serves `/api/2.0/...` for one
workspace. The account console serves `/api/2.0/accounts/{account_id}/...` for
everything above the workspaces. This module is the second one:

- Users, Groups and ServicePrincipals, through the same SCIM routes as the workspace
  (`scim.build_router`), in a directory of their own for each account.
- Network configurations, VPC endpoint registrations and private access settings:
  the Databricks records for private connectivity. A network names two lists of
  registered VPC endpoints: `rest_api` for the workspace API and `dataplane_relay`
  for the secure cluster connectivity relay.

These are records only. minilake makes no network and no connection, and it
does not look at AWS to check an ID. It does check that a network or a private access
setting names VPC endpoints that are registered in the same account, as the real API
does.

`GET /.well-known/databricks-config` tells a client what kind of host it talks to.
Newer SDKs and the Terraform provider read it, and the provider uses account-level
resources only on an account host. See `_is_account_host` for which hosts count.
"""

import logging
import time
import uuid
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Request

from minilake.config import settings
from minilake.errors import DatabricksError
from minilake.models.accounts import (
    CreateNetworkRequest,
    CreateVpcEndpointRequest,
    HostMetadata,
    PrivateAccessSettingsRequest,
)
from minilake.services import scim

logger = logging.getLogger(__name__)

_state: Dict[str, Any] = {"accounts": {}}

# Store name, ID field and the name used in error messages.
_NETWORKS = ("networks", "network_id", "Network")
_VPC_ENDPOINTS = ("vpc_endpoints", "vpc_endpoint_id", "VPC endpoint")
_PRIVATE_ACCESS = ("private_access_settings", "private_access_settings_id", "Private access settings")


def _account(account_id: str) -> Dict[str, Any]:
    """The state of one account. An account exists as soon as a client names it."""
    return _state["accounts"].setdefault(
        account_id,
        {"scim": scim.new_directory(), "networks": {}, "vpc_endpoints": {}, "private_access_settings": {}},
    )


def _directory(request: Request) -> scim.Directory:
    return _account(request.path_params["account_id"])["scim"]


router = APIRouter(tags=["accounts"])
router.include_router(scim.build_router("/api/2.0/accounts/{account_id}/scim/v2", _directory, "accounts"))


# ------------------------------------------------------------------------- host type


def _is_account_host(host: str) -> bool:
    """Match a Host header against the account hosts.

    A name that starts with `accounts.` counts, as `accounts.cloud.databricks.com` does.
    `MINILAKE_ACCOUNT_HOSTS` adds others, with or without a port: one server can then
    answer as a workspace on one port and as the account console on another.
    """
    host = host.lower()
    name = host.rsplit(":", 1)[0]
    extra = {h.strip().lower() for h in settings.account_hosts.split(",") if h.strip()}
    return name.startswith("accounts.") or host in extra or name in extra


@router.get("/.well-known/databricks-config", response_model=HostMetadata)
async def get_host_metadata(request: Request) -> HostMetadata:
    """Say that this host is an account console.

    A workspace host gets the same 501 as before. The SDKs fall back to their
    defaults then, which is what workspace clients already relied on.
    """
    if not _is_account_host(request.headers.get("host", "")):
        raise DatabricksError(
            error_code="NOT_IMPLEMENTED",
            message="minilake describes only account hosts here. See MINILAKE_ACCOUNT_HOSTS.",
            status_code=501,
        )
    return HostMetadata(host_type="account", cloud="AWS")


# --------------------------------------------------------------------------- helpers


def _get_or_404(account_id: str, kind: tuple, record_id: str) -> Dict[str, Any]:
    store, _id_field, label = kind
    record = _account(account_id)[store].get(record_id)
    if record is None:
        raise DatabricksError(
            error_code="RESOURCE_DOES_NOT_EXIST",
            message=f"{label} {record_id} does not exist in account {account_id}",
            status_code=404,
        )
    return record


def _put(account_id: str, kind: tuple, record_id: str, fields: Dict[str, Any]) -> Dict[str, Any]:
    """Store a record without its unset fields, as the real API returns it."""
    store, id_field, label = kind
    record = {k: v for k, v in fields.items() if v is not None}
    record |= {"account_id": account_id, id_field: record_id}
    _account(account_id)[store][record_id] = record
    logger.info(f"Stored {label} {record_id} in account {account_id}")
    return record


def _delete(account_id: str, kind: tuple, record_id: str) -> dict:
    _get_or_404(account_id, kind, record_id)
    store, _id_field, label = kind
    del _account(account_id)[store][record_id]
    logger.info(f"Deleted {label} {record_id} from account {account_id}")
    return {}


def _require_registered(account_id: str, endpoint_ids: Optional[List[str]]) -> None:
    """Reject a reference to a VPC endpoint that is not registered in this account."""
    registered = _account(account_id)["vpc_endpoints"]
    unknown = [e for e in endpoint_ids or [] if e not in registered]
    if unknown:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message=(
                f"VPC endpoints {unknown} are not registered in account {account_id}. "
                "Use the vpc_endpoint_id of a registered endpoint, not the AWS vpce- ID."
            ),
            status_code=400,
        )


def _reject_gcp(value: Optional[Dict[str, Any]], field: str) -> None:
    if value is not None:
        raise DatabricksError(
            error_code="NOT_IMPLEMENTED",
            message=f"minilake supports only the AWS form of this record, not {field}",
            status_code=501,
        )


# ------------------------------------------------------------------------- networks

_ACCOUNT = "/api/2.0/accounts/{account_id}"


@router.post(_ACCOUNT + "/networks", response_model=None)
async def create_network(account_id: str, req: CreateNetworkRequest) -> Dict[str, Any]:
    _reject_gcp(req.gcp_network_info, "gcp_network_info")
    if req.vpc_endpoints:
        _require_registered(account_id, req.vpc_endpoints.rest_api + req.vpc_endpoints.dataplane_relay)
    return _put(
        account_id,
        _NETWORKS,
        str(uuid.uuid4()),
        {
            **req.model_dump(exclude={"gcp_network_info"}),
            # No workspace uses this network, so nothing has checked the VPC yet.
            "vpc_status": "UNATTACHED",
            "creation_time": int(time.time() * 1000),
        },
    )


@router.get(_ACCOUNT + "/networks", response_model=None)
async def list_networks(account_id: str) -> List[Dict[str, Any]]:
    return list(_account(account_id)["networks"].values())


@router.get(_ACCOUNT + "/networks/{network_id}", response_model=None)
async def get_network(account_id: str, network_id: str) -> Dict[str, Any]:
    return _get_or_404(account_id, _NETWORKS, network_id)


@router.delete(_ACCOUNT + "/networks/{network_id}")
async def delete_network(account_id: str, network_id: str) -> dict:
    return _delete(account_id, _NETWORKS, network_id)


# --------------------------------------------------------------------- VPC endpoints


@router.post(_ACCOUNT + "/vpc-endpoints", response_model=None)
async def create_vpc_endpoint(account_id: str, req: CreateVpcEndpointRequest) -> Dict[str, Any]:
    _reject_gcp(req.gcp_vpc_endpoint_info, "gcp_vpc_endpoint_info")
    if not req.aws_vpc_endpoint_id:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message="aws_vpc_endpoint_id is required",
            status_code=400,
        )
    # The real API reads use_case and aws_endpoint_service_id from AWS. minilake does not
    # talk to AWS, so it leaves them out instead of guessing.
    return _put(
        account_id,
        _VPC_ENDPOINTS,
        str(uuid.uuid4()),
        {**req.model_dump(exclude={"gcp_vpc_endpoint_info"}), "state": "available"},
    )


@router.get(_ACCOUNT + "/vpc-endpoints", response_model=None)
async def list_vpc_endpoints(account_id: str) -> List[Dict[str, Any]]:
    return list(_account(account_id)["vpc_endpoints"].values())


@router.get(_ACCOUNT + "/vpc-endpoints/{vpc_endpoint_id}", response_model=None)
async def get_vpc_endpoint(account_id: str, vpc_endpoint_id: str) -> Dict[str, Any]:
    return _get_or_404(account_id, _VPC_ENDPOINTS, vpc_endpoint_id)


@router.delete(_ACCOUNT + "/vpc-endpoints/{vpc_endpoint_id}")
async def delete_vpc_endpoint(account_id: str, vpc_endpoint_id: str) -> dict:
    return _delete(account_id, _VPC_ENDPOINTS, vpc_endpoint_id)


# ---------------------------------------------------------- private access settings


@router.post(_ACCOUNT + "/private-access-settings", response_model=None)
async def create_private_access_settings(account_id: str, req: PrivateAccessSettingsRequest) -> Dict[str, Any]:
    _require_registered(account_id, req.allowed_vpc_endpoint_ids)
    return _put(account_id, _PRIVATE_ACCESS, str(uuid.uuid4()), req.model_dump(mode="json"))


@router.get(_ACCOUNT + "/private-access-settings", response_model=None)
async def list_private_access_settings(account_id: str) -> List[Dict[str, Any]]:
    return list(_account(account_id)["private_access_settings"].values())


@router.get(_ACCOUNT + "/private-access-settings/{pas_id}", response_model=None)
async def get_private_access_settings(account_id: str, pas_id: str) -> Dict[str, Any]:
    return _get_or_404(account_id, _PRIVATE_ACCESS, pas_id)


@router.put(_ACCOUNT + "/private-access-settings/{pas_id}", response_model=None)
async def replace_private_access_settings(
    account_id: str, pas_id: str, req: PrivateAccessSettingsRequest
) -> Dict[str, Any]:
    """Replace every field, as the real API does."""
    _get_or_404(account_id, _PRIVATE_ACCESS, pas_id)
    _require_registered(account_id, req.allowed_vpc_endpoint_ids)
    return _put(account_id, _PRIVATE_ACCESS, pas_id, req.model_dump(mode="json"))


@router.delete(_ACCOUNT + "/private-access-settings/{pas_id}")
async def delete_private_access_settings(account_id: str, pas_id: str) -> dict:
    return _delete(account_id, _PRIVATE_ACCESS, pas_id)


# ============================================================================
# State Management
# ============================================================================


def get_state() -> Dict[str, Any]:
    """Get state for snapshotting."""
    return _state.copy()


def restore_state(data: Dict[str, Any]) -> None:
    """Restore state from snapshot."""
    _state.update(data)


async def reset() -> None:
    """Forget every account."""
    global _state
    _state = {"accounts": {}}
