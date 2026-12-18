"""Metastores of an account, the workspaces they are assigned to, and their storage credentials.

The catalogs in minilake belong to one built-in metastore. Other metastores, and the
assignment of a workspace to one, are records: they do not change what the workspace API
shows.
"""

from typing import Dict, List

from fastapi import APIRouter

from minilake.models.accounts import (
    CreateMetastoreRequest,
    MetastoreAssignmentRequest,
    StorageCredentialRequest,
    UpdateMetastoreRequest,
)
from minilake.services import identity
from minilake.services.accounts.store import (
    ACCOUNT,
    DEFAULT_CATALOG_NAME,
    METASTORE_ID,
    METASTORES,
    WORKSPACES,
    Account,
    Kind,
    Record,
    account,
    aws_only,
    clean,
    conflict,
    delete_record,
    get_record,
    invalid,
    new_id,
    not_found,
    now_ms,
    put_record,
)

router = APIRouter()

STORAGE_CREDENTIALS = Kind("storage_credentials", "id", "Storage credential")

# The role that Unity Catalog uses to assume a customer's role. Databricks publishes it, and
# the `databricks_aws_unity_catalog_assume_role_policy` data source writes it in a policy.
_UNITY_CATALOG_ROLE = "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL"


def _touched(fields: Record, created: bool = False) -> Record:
    stamp = {"updated_at": now_ms(), "updated_by": identity.USER_NAME}
    if created:
        stamp |= {"created_at": stamp["updated_at"], "created_by": identity.USER_NAME}
    return fields | stamp


# ---------------------------------------------------------------------------- metastores


def _metastore_view(acct: Account, metastore: Record) -> Dict[str, Record]:
    """Add the name of the root credential, which the record names by ID."""
    root = metastore.get("storage_root_credential_id")
    name = next((c["name"] for c in acct["storage_credentials"].values() if c["id"] == root), None)
    return {"metastore_info": metastore | ({"storage_root_credential_name": name} if name else {})}


def _require_root_credential(acct: Account, metastore_id: str, fields: Record) -> None:
    root = fields.get("storage_root_credential_id")
    if root and not any(
        c["id"] == root and c["metastore_id"] == metastore_id for c in acct["storage_credentials"].values()
    ):
        raise invalid(f"Storage credential {root} does not exist in metastore {metastore_id}.")


@router.post(ACCOUNT + "/metastores", response_model=None)
async def create_metastore(account_id: str, req: CreateMetastoreRequest) -> Dict[str, Record]:
    acct = account(account_id)
    metastore_id = new_id()
    info = clean(req.metastore_info)
    region = info.setdefault("region", "us-east-1")
    record = {
        "owner": identity.USER_NAME,
        "delta_sharing_scope": "INTERNAL",
        "privilege_model_version": "1.0",
        **info,
        "metastore_id": metastore_id,
        "cloud": "aws",
        "global_metastore_id": f"aws:{region}:{metastore_id}",
    }
    return _metastore_view(acct, put_record(acct, METASTORES, metastore_id, _touched(record, created=True)))


@router.get(ACCOUNT + "/metastores", response_model=None)
async def list_metastores(account_id: str) -> Dict[str, List[Record]]:
    acct = account(account_id)
    return {"metastores": [_metastore_view(acct, m)["metastore_info"] for m in acct["metastores"].values()]}


@router.get(ACCOUNT + "/metastores/{metastore_id}", response_model=None)
async def get_metastore(account_id: str, metastore_id: str) -> Dict[str, Record]:
    acct = account(account_id)
    return _metastore_view(acct, get_record(acct, METASTORES, metastore_id))


@router.put(ACCOUNT + "/metastores/{metastore_id}", response_model=None)
async def update_metastore(account_id: str, metastore_id: str, req: UpdateMetastoreRequest) -> Dict[str, Record]:
    """Change the fields that the body has. The real API also keeps the others."""
    acct = account(account_id)
    metastore = get_record(acct, METASTORES, metastore_id)
    changes = {k: v for k, v in clean(req.metastore_info).items() if k != "metastore_id"}
    _require_root_credential(acct, metastore_id, changes)
    return _metastore_view(acct, put_record(acct, METASTORES, metastore_id, _touched(metastore | changes)))


@router.delete(ACCOUNT + "/metastores/{metastore_id}")
async def delete_metastore(account_id: str, metastore_id: str, force: bool = False) -> dict:
    acct = account(account_id)
    get_record(acct, METASTORES, metastore_id)
    if metastore_id == METASTORE_ID:
        raise invalid("This is the metastore of minilake itself. It cannot be deleted.")
    assigned = [w for w, a in acct["metastore_assignments"].items() if a["metastore_id"] == metastore_id]
    credentials = [k for k, c in acct["storage_credentials"].items() if c["metastore_id"] == metastore_id]
    if (assigned or credentials) and not force:
        raise conflict(
            f"Metastore {metastore_id} is not empty. It has {len(assigned)} workspaces and "
            f"{len(credentials)} storage credentials. Use force to delete it.",
            code="METASTORE_NOT_EMPTY",
        )
    for workspace_id in assigned:
        del acct["metastore_assignments"][workspace_id]
    for key in credentials:
        del acct["storage_credentials"][key]
    delete_record(acct, METASTORES, metastore_id)
    return {}


# --------------------------------------------------------------------------- assignments


@router.get(ACCOUNT + "/metastores/{metastore_id}/workspaces", response_model=None)
async def list_metastore_workspaces(account_id: str, metastore_id: str) -> Dict[str, List[int]]:
    acct = account(account_id)
    get_record(acct, METASTORES, metastore_id)
    assignments = acct["metastore_assignments"].values()
    return {"workspace_ids": [a["workspace_id"] for a in assignments if a["metastore_id"] == metastore_id]}


@router.get(ACCOUNT + "/workspaces/{workspace_id}/metastore", response_model=None)
async def get_metastore_assignment(account_id: str, workspace_id: str) -> Dict[str, Record]:
    acct = account(account_id)
    get_record(acct, WORKSPACES, workspace_id)
    if workspace_id not in acct["metastore_assignments"]:
        raise not_found(f"Workspace {workspace_id} has no metastore.")
    return {"metastore_assignment": acct["metastore_assignments"][workspace_id]}


@router.post(ACCOUNT + "/workspaces/{workspace_id}/metastores/{metastore_id}")
@router.put(ACCOUNT + "/workspaces/{workspace_id}/metastores/{metastore_id}")
async def assign_metastore(
    account_id: str, workspace_id: str, metastore_id: str, req: MetastoreAssignmentRequest
) -> dict:
    """Assign a metastore. A workspace has one, so this takes the place of an earlier one."""
    acct = account(account_id)
    workspace = get_record(acct, WORKSPACES, workspace_id)
    get_record(acct, METASTORES, metastore_id)
    current = acct["metastore_assignments"].get(workspace_id, {})
    acct["metastore_assignments"][workspace_id] = {
        "workspace_id": workspace["workspace_id"],
        "metastore_id": metastore_id,
        "default_catalog_name": (
            (req.metastore_assignment or {}).get("default_catalog_name")
            or current.get("default_catalog_name")
            or DEFAULT_CATALOG_NAME
        ),
    }
    return {}


@router.delete(ACCOUNT + "/workspaces/{workspace_id}/metastores/{metastore_id}")
async def unassign_metastore(account_id: str, workspace_id: str, metastore_id: str) -> dict:
    acct = account(account_id)
    if acct["metastore_assignments"].get(workspace_id, {}).get("metastore_id") != metastore_id:
        raise not_found(f"Metastore {metastore_id} is not assigned to workspace {workspace_id}.")
    del acct["metastore_assignments"][workspace_id]
    return {}


# ------------------------------------------------------------------- storage credentials

_CREDENTIALS = ACCOUNT + "/metastores/{metastore_id}/storage-credentials"


def _credential_fields(req: StorageCredentialRequest, current: Record) -> Record:
    info = clean(req.credential_info)
    aws_only(info, "azure_managed_identity", "azure_service_principal", "databricks_gcp_service_account")
    if "aws_iam_role" in info:
        role = info["aws_iam_role"]
        if not role.get("role_arn"):
            raise invalid("aws_iam_role.role_arn is required")
        info["aws_iam_role"] = {
            "role_arn": role["role_arn"],
            "external_id": current.get("aws_iam_role", {}).get("external_id") or new_id(),
            "unity_catalog_iam_arn": _UNITY_CATALOG_ROLE,
        }
    if "cloudflare_api_token" in info:
        # The real API does not give the secret back either.
        info["cloudflare_api_token"] = {
            k: v for k, v in info["cloudflare_api_token"].items() if k != "secret_access_key"
        }
    return info


@router.post(_CREDENTIALS, response_model=None)
async def create_storage_credential(
    account_id: str, metastore_id: str, req: StorageCredentialRequest
) -> Dict[str, Record]:
    acct = account(account_id)
    get_record(acct, METASTORES, metastore_id)
    info = _credential_fields(req, {})
    name = info.get("name")
    if not name:
        raise invalid("credential_info.name is required")
    if not {"aws_iam_role", "cloudflare_api_token"} & set(info):
        raise invalid("credential_info needs aws_iam_role or cloudflare_api_token")
    key = f"{metastore_id}/{name}"
    if key in acct["storage_credentials"]:
        raise conflict(f"Storage Credential '{name}' already exists", code="STORAGE_CREDENTIAL_ALREADY_EXISTS")
    record = {
        "owner": identity.USER_NAME,
        "read_only": False,
        "isolation_mode": "ISOLATION_MODE_OPEN",
        **info,
        "full_name": name,
        "id": new_id(),
        "metastore_id": metastore_id,
        "used_for_managed_storage": False,
    }
    return {"credential_info": put_record(acct, STORAGE_CREDENTIALS, key, _touched(record, created=True))}


@router.get(_CREDENTIALS, response_model=None)
async def list_storage_credentials(account_id: str, metastore_id: str) -> Dict[str, List[Record]]:
    acct = account(account_id)
    get_record(acct, METASTORES, metastore_id)
    credentials = acct["storage_credentials"].values()
    return {"storage_credentials": [c for c in credentials if c["metastore_id"] == metastore_id]}


@router.get(_CREDENTIALS + "/{name}", response_model=None)
async def get_storage_credential(account_id: str, metastore_id: str, name: str) -> Dict[str, Record]:
    return {"credential_info": get_record(account(account_id), STORAGE_CREDENTIALS, f"{metastore_id}/{name}")}


@router.put(_CREDENTIALS + "/{name}", response_model=None)
async def update_storage_credential(
    account_id: str, metastore_id: str, name: str, req: StorageCredentialRequest
) -> Dict[str, Record]:
    acct = account(account_id)
    key = f"{metastore_id}/{name}"
    current = get_record(acct, STORAGE_CREDENTIALS, key)
    changes = {k: v for k, v in _credential_fields(req, current).items() if k != "name"}
    return {"credential_info": put_record(acct, STORAGE_CREDENTIALS, key, _touched(current | changes))}


@router.delete(_CREDENTIALS + "/{name}")
async def delete_storage_credential(account_id: str, metastore_id: str, name: str, force: bool = False) -> dict:
    acct = account(account_id)
    key = f"{metastore_id}/{name}"
    credential = get_record(acct, STORAGE_CREDENTIALS, key)
    metastore = acct["metastores"].get(metastore_id, {})
    if metastore.get("storage_root_credential_id") == credential["id"]:
        if not force:
            raise conflict(
                f"Storage credential '{name}' cannot be deleted because it is configured as this metastore's "
                "root credential. Please update the metastore's root credential before attempting deletion."
            )
        del metastore["storage_root_credential_id"]
    delete_record(acct, STORAGE_CREDENTIALS, key)
    return {}
