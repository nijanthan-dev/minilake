"""The records of every account, and the helpers that all account routes share."""

import base64
import logging
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional

from fastapi import APIRouter

from minilake.errors import DatabricksError
from minilake.services import scim, unity_catalog
from minilake.services.unity_catalog import DEFAULT_CATALOG_NAME, METASTORE_ID, WORKSPACE_ID

logger = logging.getLogger(__name__)

ACCOUNT = "/api/2.0/accounts/{account_id}"
ACCOUNT_V21 = "/api/2.1/accounts/{account_id}"

Record = Dict[str, Any]
# One account: {"scim": directory, "<kind>": {id: record}, ...}. A missing store is empty,
# so an account from an older snapshot works without a migration.
Account = Dict[str, Dict[str, Any]]

_state: Dict[str, Any] = {"accounts": {}}


@dataclass(frozen=True)
class Kind:
    """One kind of record: where it is stored, its ID field, its name in error messages."""

    store: str
    id_field: str
    label: str


WORKSPACES = Kind("workspaces", "workspace_id", "Workspace")
METASTORES = Kind("metastores", "metastore_id", "Metastore")
NETWORK_POLICIES = Kind("network_policies", "network_policy_id", "Network policy")
DEFAULT_NETWORK_POLICY = "default-policy"
# The account that the workspace says it is in. No client can choose this ID for an account.
WORKSPACE_ACCOUNT = "00000000-0000-0000-0000-0000000000a1"


def account(account_id: str) -> Account:
    """The state of one account. An account exists as soon as a client names it."""
    if account_id == WORKSPACE_ACCOUNT:
        return workspace_directory()
    accounts = _state["accounts"]
    if account_id not in accounts:
        accounts[account_id] = _opened(account_id, {})
    return accounts[account_id]


def _opened(account_id: str, stored: Dict[str, Any]) -> Account:
    """A new or a restored account, with the records that every account has.

    minilake is one workspace with one metastore. Each account has both from the start, so
    that a client can look them up and assign principals to the workspace.
    """
    acct: Account = defaultdict(dict, stored)
    if not acct["scim"]:
        acct["scim"] = scim.new_directory()
    if "workspaces" not in acct:
        acct["workspaces"] = {str(WORKSPACE_ID): _built_in_workspace(account_id)}
        metastore = unity_catalog._metastore_info().model_dump(exclude_none=True, exclude={"storage_root"})
        acct["metastores"] = {METASTORE_ID: metastore}
        acct["metastore_assignments"] = {
            str(WORKSPACE_ID): {
                "workspace_id": WORKSPACE_ID,
                "metastore_id": METASTORE_ID,
                "default_catalog_name": DEFAULT_CATALOG_NAME,
            }
        }
    acct[NETWORK_POLICIES.store].setdefault(
        DEFAULT_NETWORK_POLICY,
        {
            "account_id": account_id,
            "network_policy_id": DEFAULT_NETWORK_POLICY,
            "egress": {"network_access": {"restriction_mode": "FULL_ACCESS"}},
        },
    )
    return acct


def _built_in_workspace(account_id: str) -> Record:
    return {
        "account_id": account_id,
        "workspace_id": WORKSPACE_ID,
        "workspace_name": "minilake",
        "deployment_name": "minilake",
        "workspace_status": "RUNNING",
        "workspace_status_message": "Workspace is running.",
        "aws_region": "local",
        "pricing_tier": "ENTERPRISE",
        "compute_mode": "HYBRID",
        "creation_time": now_ms(),
    }


def workspace_directory() -> Account:
    """The principals of the workspace, their secrets and their access, in the form of an account.

    The workspace host has the routes for these too, without an account ID.
    """
    stored = _state.setdefault("workspace", {})
    return {
        "scim": scim._state.copy(),
        "service_principal_secrets": stored.setdefault("service_principal_secrets", {}),
        "workspace_access": stored.setdefault("workspace_access", {}),
        "workspaces": {str(WORKSPACE_ID): {"workspace_id": WORKSPACE_ID}},
    }


# ------------------------------------------------------------------------- IDs and times


def now_ms() -> int:
    return int(time.time() * 1000)


def now_iso(offset_seconds: float = 0) -> str:
    moment = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return moment.isoformat(timespec="seconds").replace("+00:00", "Z")


def new_id() -> str:
    return str(uuid.uuid4())


def as_int(value: Any) -> Optional[int]:
    """A numeric ID as an integer. None for the UUIDs that minilake 1.10 gave to principals."""
    return int(value) if str(value).isdecimal() else None


# -------------------------------------------------------------------------------- errors


def invalid(message: str) -> DatabricksError:
    return DatabricksError("INVALID_PARAMETER_VALUE", message)


def not_found(message: str) -> DatabricksError:
    return DatabricksError("RESOURCE_DOES_NOT_EXIST", message)


def conflict(message: str, code: str = "RESOURCE_CONFLICT", details: Optional[List[Record]] = None) -> DatabricksError:
    return DatabricksError(code, message, status_code=409, details=details)


def already_exists(kind: Kind, name: str) -> DatabricksError:
    return conflict(f"{kind.label} {name} already exists.", code="RESOURCE_ALREADY_EXISTS")


def version_etag(name: str, stored: Record) -> str:
    return base64.b64encode(f"{name}:{stored['version']}".encode()).decode()


def require_version_etag(label: str, name: str, stored: Record, etag: Optional[str]) -> None:
    """Reject a write with an old etag. The details have the new one, so a client can try again."""
    current = version_etag(name, stored)
    if etag != current:
        info = {
            "@type": "type.googleapis.com/google.rpc.ErrorInfo",
            "reason": "RESOURCE_CONFLICT",
            "domain": "databricks.com",
            "metadata": {"etag": current},
        }
        raise conflict(f"The etag of {label} {name} is not the current one. Read it again.", details=[info])


def aws_only(body: Record, *fields: str) -> None:
    """Reject the GCP and Azure forms of a record. minilake says that it is on AWS."""
    for field in fields:
        if body.get(field) is not None:
            raise DatabricksError("NOT_IMPLEMENTED", f"minilake supports only the AWS form of this record, not {field}")


# ------------------------------------------------------------------------------- records


def clean(body: Any) -> Record:
    """A request body as a record, without its unset fields, as the real API returns it."""
    if isinstance(body, dict):
        return {k: v for k, v in body.items() if v is not None}
    return body.model_dump(mode="json", exclude_none=True)


def get_record(acct: Account, kind: Kind, record_id: Any) -> Record:
    record = acct[kind.store].get(str(record_id))
    if record is None:
        raise not_found(f"{kind.label} {record_id} does not exist.")
    return record


def put_record(acct: Account, kind: Kind, record_id: str, fields: Record) -> Record:
    record = clean(fields)
    acct[kind.store][str(record_id)] = record
    logger.info(f"Stored {kind.label} {record_id}")
    return record


def create_record(account_id: str, kind: Kind, body: Any, **fields: Any) -> Record:
    """Store a new record under an ID of its own."""
    record_id = new_id()
    ids = {"account_id": account_id, kind.id_field: record_id}
    return put_record(account(account_id), kind, record_id, {**clean(body), **fields, **ids})


def delete_record(acct: Account, kind: Kind, record_id: Any) -> Record:
    record = get_record(acct, kind, record_id)
    del acct[kind.store][str(record_id)]
    logger.info(f"Deleted {kind.label} {record_id}")
    return record


def require_unused(kind: Kind, record_id: str, users: Iterable[Any]) -> None:
    """Reject the deletion of a record that another record names."""
    users = [str(u) for u in users]
    if users:
        raise conflict(f"{kind.label} {record_id} is in use by {', '.join(users)}.")


def dig(record: Any, path: str) -> Any:
    """The value at a path with dots, or None."""
    for part in path.split("."):
        record = record.get(part) if isinstance(record, dict) else None
    return record


def masked(
    record: Record, body: Record, mask: Optional[str], allowed: Iterable[str], whole_record: bool = False
) -> Record:
    """The record after a PATCH.

    Only the fields in `mask` change, and one that the body leaves out is cleared. Without
    a mask, or with `*`, the fields of the body change. A dot reaches into an object.

    Only the fields in `allowed` can change. With `whole_record`, a client without a mask
    sends the whole record back, and the other fields in it are ignored.
    """
    allowed = set(allowed)
    paths = [p.strip() for p in (mask or "").split(",") if p.strip()]
    if not paths or paths == ["*"]:
        paths = [k for k, v in body.items() if v is not None and (k in allowed or not whole_record)]
    refused = sorted({p.split(".")[0] for p in paths} - allowed)
    if refused:
        raise invalid(f"These fields cannot be updated: {', '.join(refused)}.")
    result = dict(record)
    for path in paths:
        *parents, leaf = path.split(".")
        target = result
        for parent in parents:
            target[parent] = dict(target.get(parent) or {})
            target = target[parent]
        value = dig(body, path)
        if value is None:
            target.pop(leaf, None)
        else:
            target[leaf] = value
    return result


def add_read_routes(
    router: APIRouter,
    path: str,
    kind: Kind,
    view: Callable[[Account, Record], Record] = lambda acct, record: record,
    list_key: Optional[str] = None,
    item_key: Optional[str] = None,
    users: Callable[[Account, str], Iterable[Any]] = lambda acct, record_id: (),
    list_all: bool = True,
    delete: bool = True,
) -> None:
    """Add list, get and delete for records that live directly under the account.

    `list_key` and `item_key` are the envelopes of the two answers. `users` names the
    records that use one, which then cannot be deleted.
    """

    async def list_(account_id: str) -> Any:
        acct = account(account_id)
        records: List[Record] = [view(acct, r) for r in acct[kind.store].values()]
        return {list_key: records} if list_key else records

    async def get(account_id: str, record_id: str) -> Any:
        acct = account(account_id)
        record = view(acct, get_record(acct, kind, record_id))
        return {item_key: record} if item_key else record

    async def delete_(account_id: str, record_id: str) -> Any:
        acct = account(account_id)
        record = view(acct, get_record(acct, kind, record_id))
        require_unused(kind, record_id, users(acct, record_id))
        delete_record(acct, kind, record_id)
        return record

    if list_all:
        router.add_api_route(path, list_, methods=["GET"], response_model=None)
    router.add_api_route(path + "/{record_id}", get, methods=["GET"], response_model=None)
    if delete:
        router.add_api_route(path + "/{record_id}", delete_, methods=["DELETE"], response_model=None)


# ============================================================================
# State Management
# ============================================================================


def get_state() -> Dict[str, Any]:
    """Get state for snapshotting."""
    return _state.copy()


def restore_state(data: Dict[str, Any]) -> None:
    """Restore state from snapshot."""
    _state.update(data)
    _state["accounts"] = {i: _opened(i, stored) for i, stored in data.get("accounts", {}).items()}


async def reset() -> None:
    """Forget every account."""
    _state.clear()
    _state["accounts"] = {}
