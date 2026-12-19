"""Workspaces, and the records that a workspace is made of.

Credentials, storage configurations, networks, VPC endpoints, private access settings and
encryption keys are Databricks records that describe something in AWS. minilake stores
them, checks that they name each other correctly, and builds nothing.

Every workspace is RUNNING at once, and every `workspace_url` is this server: minilake is
one workspace, and a second one is a second name for it.
"""

import uuid
from typing import Any, Callable, Dict, List, Optional

from fastapi import APIRouter, Request

from minilake.models.accounts import (
    CreateCredentialRequest,
    CreateNetworkRequest,
    CreateStorageConfigurationRequest,
    CreateVpcEndpointRequest,
    CreateWorkspaceRequest,
    CustomerManagedKeyRequest,
    PrivateAccessSettingsRequest,
)
from minilake.services.accounts.host import workspace_url
from minilake.services.accounts.store import (
    ACCOUNT,
    WORKSPACE_ID,
    WORKSPACES,
    Account,
    Kind,
    Record,
    account,
    add_read_routes,
    aws_only,
    clean,
    create_record,
    delete_record,
    get_record,
    invalid,
    masked,
    now_ms,
    put_record,
    require_unused,
)
from minilake.services.scim import numeric_id

router = APIRouter()

CREDENTIALS = Kind("credentials", "credentials_id", "Credential configuration")
STORAGE = Kind("storage_configurations", "storage_configuration_id", "Storage configuration")
KEYS = Kind("customer_managed_keys", "customer_managed_key_id", "Customer-managed key")
NETWORKS = Kind("networks", "network_id", "Network")
VPC_ENDPOINTS = Kind("vpc_endpoints", "vpc_endpoint_id", "VPC endpoint")
PRIVATE_ACCESS = Kind("private_access_settings", "private_access_settings_id", "Private access settings")
NETWORK_CONFIGS = Kind(
    "network_connectivity_configs", "network_connectivity_config_id", "Network connectivity configuration"
)

# The fields of a workspace that name another record of the account.
_REFERENCES = {
    "credentials_id": CREDENTIALS,
    "storage_configuration_id": STORAGE,
    "network_id": NETWORKS,
    "private_access_settings_id": PRIVATE_ACCESS,
    "managed_services_customer_managed_key_id": KEYS,
    "storage_customer_managed_key_id": KEYS,
    "network_connectivity_config_id": NETWORK_CONFIGS,
}
_UPDATABLE = {*_REFERENCES, "aws_region", "custom_tags", "expected_workspace_status"}


def _workspaces_using(kind: Kind) -> Callable[[Account, str], List[str]]:
    """A `users` callable for `add_read_routes`: the workspaces that name a record of this kind."""
    fields = [field for field, referenced in _REFERENCES.items() if referenced is kind]

    def users(acct: Account, record_id: str) -> List[str]:
        return [
            f"workspace {w['workspace_id']}"
            for w in acct["workspaces"].values()
            if any(w.get(field) == record_id for field in fields)
        ]

    return users


# ---------------------------------------------------------- credentials, storage and keys


def _workspaces_and_logs_using(kind: Kind) -> Callable[[Account, str], List[str]]:
    workspaces = _workspaces_using(kind)

    def users(acct: Account, record_id: str) -> List[str]:
        return workspaces(acct, record_id) + [
            f"log delivery configuration {c['config_id']}"
            for c in acct["log_delivery"].values()
            if c[kind.id_field] == record_id and c["status"] == "ENABLED"
        ]

    return users


@router.post(ACCOUNT + "/credentials", response_model=None)
async def create_credentials(account_id: str, req: CreateCredentialRequest) -> Record:
    return create_record(account_id, CREDENTIALS, req, creation_time=now_ms())


@router.post(ACCOUNT + "/storage-configurations", response_model=None)
async def create_storage_configuration(account_id: str, req: CreateStorageConfigurationRequest) -> Record:
    return create_record(account_id, STORAGE, req, creation_time=now_ms())


@router.post(ACCOUNT + "/customer-managed-keys", response_model=None)
async def create_customer_managed_key(account_id: str, req: CustomerManagedKeyRequest) -> Record:
    body = clean(req)
    aws_only(body, "azure_key_info", "gcp_key_info")
    if "aws_key_info" not in body:
        raise invalid("aws_key_info is required")
    key = body["aws_key_info"]
    # arn:aws:kms:<region>:<account>:key/<id>
    parts = key["key_arn"].split(":")
    if len(parts) < 6 or parts[2] != "kms":
        raise invalid(f"{key['key_arn']} is not the ARN of a KMS key")
    key.setdefault("key_region", parts[3])
    return create_record(account_id, KEYS, body, creation_time=now_ms())


add_read_routes(router, ACCOUNT + "/credentials", CREDENTIALS, users=_workspaces_and_logs_using(CREDENTIALS))
add_read_routes(router, ACCOUNT + "/storage-configurations", STORAGE, users=_workspaces_and_logs_using(STORAGE))
add_read_routes(router, ACCOUNT + "/customer-managed-keys", KEYS, users=_workspaces_using(KEYS))


# ------------------------------------------------------------------------------ networks


def _require_registered(account_id: str, endpoint_ids: Optional[List[str]]) -> None:
    """Reject a reference to a VPC endpoint that is not registered in this account."""
    registered = account(account_id)["vpc_endpoints"]
    unknown = [e for e in endpoint_ids or [] if e not in registered]
    if unknown:
        raise invalid(
            f"VPC endpoints {unknown} are not registered in account {account_id}. "
            "Use the vpc_endpoint_id of a registered endpoint, not the AWS vpce- ID."
        )


def _network_view(acct: Account, network: Record) -> Record:
    """Add the workspace that uses this network. minilake has no VPC to check, so it is valid."""
    user = next((w for w in acct["workspaces"].values() if w.get("network_id") == network["network_id"]), None)
    if user is None:
        return {**network, "vpc_status": "UNATTACHED"}
    return {**network, "vpc_status": "VALID", "workspace_id": user["workspace_id"]}


def _endpoint_users(acct: Account, endpoint_id: str) -> List[str]:
    networks = [
        f"network {n['network_id']}"
        for n in acct["networks"].values()
        if any(endpoint_id in ids for ids in (n.get("vpc_endpoints") or {}).values())
    ]
    return networks + [
        f"private access settings {p['private_access_settings_id']}"
        for p in acct["private_access_settings"].values()
        if endpoint_id in (p.get("allowed_vpc_endpoint_ids") or [])
    ]


@router.post(ACCOUNT + "/networks", response_model=None)
async def create_network(account_id: str, req: CreateNetworkRequest) -> Record:
    aws_only(clean(req), "gcp_network_info")
    if req.vpc_endpoints:
        _require_registered(account_id, req.vpc_endpoints.rest_api + req.vpc_endpoints.dataplane_relay)
    return _network_view(account(account_id), create_record(account_id, NETWORKS, req, creation_time=now_ms()))


@router.post(ACCOUNT + "/vpc-endpoints", response_model=None)
async def create_vpc_endpoint(account_id: str, req: CreateVpcEndpointRequest) -> Record:
    aws_only(clean(req), "gcp_vpc_endpoint_info")
    if not req.aws_vpc_endpoint_id:
        raise invalid("aws_vpc_endpoint_id is required")
    # The real API reads use_case and aws_endpoint_service_id from AWS. minilake does not
    # talk to AWS, so it leaves them out instead of guessing.
    return create_record(account_id, VPC_ENDPOINTS, req, state="available")


@router.post(ACCOUNT + "/private-access-settings", response_model=None)
async def create_private_access_settings(account_id: str, req: PrivateAccessSettingsRequest) -> Record:
    _require_registered(account_id, req.allowed_vpc_endpoint_ids)
    return create_record(account_id, PRIVATE_ACCESS, req)


@router.put(ACCOUNT + "/private-access-settings/{record_id}", response_model=None)
async def replace_private_access_settings(account_id: str, record_id: str, req: PrivateAccessSettingsRequest) -> Record:
    """Replace every field, as the real API does."""
    acct = account(account_id)
    get_record(acct, PRIVATE_ACCESS, record_id)
    _require_registered(account_id, req.allowed_vpc_endpoint_ids)
    return put_record(
        acct, PRIVATE_ACCESS, record_id, {**clean(req), "account_id": account_id, PRIVATE_ACCESS.id_field: record_id}
    )


add_read_routes(router, ACCOUNT + "/networks", NETWORKS, view=_network_view, users=_workspaces_using(NETWORKS))
add_read_routes(router, ACCOUNT + "/vpc-endpoints", VPC_ENDPOINTS, users=_endpoint_users)
add_read_routes(router, ACCOUNT + "/private-access-settings", PRIVATE_ACCESS, users=_workspaces_using(PRIVATE_ACCESS))


# ---------------------------------------------------------------------------- workspaces


def _check_references(acct: Account, workspace: Record) -> None:
    for field, kind in _REFERENCES.items():
        record_id = workspace.get(field)
        if record_id and record_id not in acct[kind.store]:
            raise invalid(f"{field}: {kind.label} {record_id} does not exist in this account.")


def _workspace_view(request: Request, workspace: Record) -> Record:
    return {**workspace, "workspace_url": workspace_url(request)}


def _set_status(workspace: Record) -> Record:
    """Take the status that the client waits for, so that it waits for nothing."""
    status = workspace.pop("expected_workspace_status", None) or "RUNNING"
    return workspace | {
        "workspace_status": status,
        "workspace_status_message": f"Workspace is {status.lower()}.",
    }


@router.post(ACCOUNT + "/workspaces", response_model=None)
async def create_workspace(account_id: str, req: CreateWorkspaceRequest, request: Request) -> Record:
    acct = account(account_id)
    body = clean(req)
    aws_only(body, "location", "cloud_resource_container", "gcp_managed_network_config", "gke_config")
    serverless = body["compute_mode"] == "SERVERLESS"
    required = ["aws_region"] if serverless else ["aws_region", "credentials_id", "storage_configuration_id"]
    missing = [f for f in required if not body.get(f)]
    if missing:
        raise invalid(f"{', '.join(missing)}: required for a {body['compute_mode']} workspace")
    _check_references(acct, body)
    body.setdefault("deployment_name", f"dbc-{uuid.uuid4().hex[:8]}-{uuid.uuid4().hex[:4]}")
    taken = [w for w in acct["workspaces"].values() if w.get("deployment_name") == body["deployment_name"]]
    if taken:
        raise invalid(f"Deployment name {body['deployment_name']} is used by workspace {taken[0]['workspace_id']}.")
    workspace_id = numeric_id()
    body |= {"account_id": account_id, "workspace_id": int(workspace_id), "creation_time": now_ms()}
    return _workspace_view(request, put_record(acct, WORKSPACES, workspace_id, _set_status(body)))


@router.get(ACCOUNT + "/workspaces", response_model=None)
async def list_workspaces(account_id: str, request: Request) -> List[Record]:
    return [_workspace_view(request, w) for w in account(account_id)["workspaces"].values()]


@router.get(ACCOUNT + "/workspaces/{workspace_id}", response_model=None)
async def get_workspace(account_id: str, workspace_id: str, request: Request) -> Record:
    return _workspace_view(request, get_record(account(account_id), WORKSPACES, workspace_id))


@router.patch(ACCOUNT + "/workspaces/{workspace_id}", response_model=None)
async def update_workspace(
    account_id: str, workspace_id: str, body: Dict[str, Any], request: Request, update_mask: Optional[str] = None
) -> Record:
    acct = account(account_id)
    workspace = get_record(acct, WORKSPACES, workspace_id)
    if not update_mask:
        # Older clients send the whole workspace, so take what can change and leave the rest.
        shown = _workspace_view(request, workspace)
        body = {k: v for k, v in body.items() if k in _UPDATABLE or shown.get(k) != v}
    updated = masked(workspace, body, update_mask, _UPDATABLE)
    _check_references(acct, updated)
    return _workspace_view(request, put_record(acct, WORKSPACES, workspace_id, _set_status(updated)))


def _recovery_records_using(acct: Account, workspace_id: str) -> List[str]:
    """The failover groups and the stable URLs that name a workspace."""
    groups = acct["failover_groups"].values()
    return [
        g["name"]
        for g in groups
        if any(workspace_id in map(str, s.get("workspace_ids") or []) for s in g["workspace_sets"])
    ] + [u["name"] for u in acct["stable_urls"].values() if u["initial_workspace_id"] == workspace_id]


@router.delete(ACCOUNT + "/workspaces/{workspace_id}", response_model=None)
async def delete_workspace(account_id: str, workspace_id: str, request: Request) -> Record:
    acct = account(account_id)
    if workspace_id == str(WORKSPACE_ID):
        raise invalid("This is the workspace of minilake itself. It cannot be deleted.")
    get_record(acct, WORKSPACES, workspace_id)
    require_unused(WORKSPACES, workspace_id, _recovery_records_using(acct, workspace_id))
    workspace = delete_record(acct, WORKSPACES, workspace_id)
    for config in acct[NETWORK_CONFIGS.store].values():
        if str(config.get("billing_workspace_id")) == workspace_id:
            del config["billing_workspace_id"]
    for store in ("metastore_assignments", "workspace_access", "workspace_networks"):
        acct[store].pop(workspace_id, None)
    return _workspace_view(request, workspace)
