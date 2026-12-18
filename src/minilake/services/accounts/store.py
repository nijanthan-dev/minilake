"""The records of every account, and the helpers that all account routes share."""

import logging
import random
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional

from fastapi import APIRouter, Request

from minilake.errors import DatabricksError
from minilake.services import scim
from minilake.services.unity_catalog import DEFAULT_CATALOG_NAME, METASTORE_ID, METASTORE_NAME, WORKSPACE_ID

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


def account(account_id: str) -> Account:
    """The state of one account. An account exists as soon as a client names it.

    minilake is one workspace with one metastore. Each account has both from the start, so
    that a client can look them up and assign principals to the workspace.
    """
    acct = _state["accounts"].get(account_id)
    if not isinstance(acct, defaultdict):
        acct = _state["accounts"][account_id] = defaultdict(dict, acct or {})
        if not acct["scim"]:
            acct["scim"] = scim.new_directory()
        if "workspaces" not in acct:
            acct["workspaces"] = {str(WORKSPACE_ID): _built_in_workspace(account_id)}
            acct["metastores"] = {METASTORE_ID: _built_in_metastore()}
            acct["metastore_assignments"] = {
                str(WORKSPACE_ID): {
                    "workspace_id": WORKSPACE_ID,
                    "metastore_id": METASTORE_ID,
                    "default_catalog_name": DEFAULT_CATALOG_NAME,
                }
            }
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


def _built_in_metastore() -> Record:
    return {
        "metastore_id": METASTORE_ID,
        "name": METASTORE_NAME,
        "region": "local",
        "cloud": "local",
        "global_metastore_id": f"local:{METASTORE_ID}",
        "delta_sharing_scope": "INTERNAL",
        "privilege_model_version": "1.0",
    }


def scope(request: Request) -> Account:
    """The account that a path names, or the workspace for a path without an account.

    A few account routes have a twin on the workspace host that leaves out the account ID.
    Those work on the principals of the workspace.
    """
    account_id = request.path_params.get("account_id")
    if account_id:
        return account(account_id)
    local = _state.get("workspace")
    if not isinstance(local, defaultdict):
        local = _state["workspace"] = defaultdict(dict, local or {})
    return defaultdict(
        dict, {**local, "scim": scim.get_state(), "service_principal_secrets": local["service_principal_secrets"]}
    )


# ------------------------------------------------------------------------- IDs and times


def now_ms() -> int:
    return int(time.time() * 1000)


def now_iso(offset_seconds: float = 0) -> str:
    moment = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return moment.isoformat(timespec="seconds").replace("+00:00", "Z")


def new_id() -> str:
    return str(uuid.uuid4())


def numeric_id() -> str:
    """A 16-digit ID, as workspaces and principals have. It fits a JavaScript number."""
    return str(random.randint(10**15, 2**53 - 1))


def as_int(value: Any) -> Optional[int]:
    """A numeric ID as an integer. None for the UUIDs that minilake 1.10 gave to principals."""
    return int(value) if str(value).isdecimal() else None


# -------------------------------------------------------------------------------- errors


def invalid(message: str) -> DatabricksError:
    return DatabricksError(error_code="INVALID_PARAMETER_VALUE", message=message, status_code=400)


def not_found(message: str) -> DatabricksError:
    return DatabricksError(error_code="RESOURCE_DOES_NOT_EXIST", message=message, status_code=404)


def conflict(message: str, code: str = "RESOURCE_CONFLICT", etag: Optional[str] = None) -> DatabricksError:
    """A 409. With `etag`, the details carry the current one, so that a client can try again."""
    details = etag and [
        {
            "@type": "type.googleapis.com/google.rpc.ErrorInfo",
            "reason": "RESOURCE_CONFLICT",
            "domain": "databricks.com",
            "metadata": {"etag": etag},
        }
    ]
    return DatabricksError(error_code=code, message=message, status_code=409, details=details or None)


def aws_only(body: Record, *fields: str) -> None:
    """Reject the GCP and Azure forms of a record. minilake says that it is on AWS."""
    for field in fields:
        if body.get(field) is not None:
            raise DatabricksError(
                error_code="NOT_IMPLEMENTED",
                message=f"minilake supports only the AWS form of this record, not {field}",
                status_code=501,
            )


# ------------------------------------------------------------------------------- records


def clean(body: Any) -> Record:
    """A request body as a record, without its unset fields, as the real API returns it."""
    fields = body if isinstance(body, dict) else body.model_dump(mode="json")
    return {k: v for k, v in fields.items() if v is not None}


def get_record(acct: Account, kind: Kind, record_id: Any) -> Record:
    record = acct[kind.store].get(str(record_id))
    if record is None:
        raise not_found(f"{kind.label} {record_id} does not exist.")
    return record


def put_record(acct: Account, kind: Kind, record_id: str, fields: Record) -> Record:
    record = {k: v for k, v in fields.items() if v is not None}
    acct[kind.store][str(record_id)] = record
    logger.info(f"Stored {kind.label} {record_id}")
    return record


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


def masked(record: Record, body: Record, mask: Optional[str], allowed: Optional[Iterable[str]] = None) -> Record:
    """The record after a PATCH.

    Only the fields in `mask` change, and one that the body leaves out is cleared. Without
    a mask, or with `*`, the fields of the body change. A dot reaches into an object.
    """
    paths = [p.strip() for p in (mask or "").split(",") if p.strip()]
    if not paths or paths == ["*"]:
        paths = [k for k, v in body.items() if v is not None]
    if allowed is not None:
        refused = sorted({p.split(".")[0] for p in paths} - set(allowed))
        if refused:
            raise invalid(f"These fields cannot be updated: {', '.join(refused)}.")
    result = dict(record)
    for path in paths:
        *parents, leaf = path.split(".")
        source: Any = body
        target = result
        for parent in parents:
            source = source.get(parent) if isinstance(source, dict) else None
            target[parent] = dict(target.get(parent) or {})
            target = target[parent]
        value = source.get(leaf) if isinstance(source, dict) else None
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
    delete: bool = True,
) -> None:
    """Add list, get and delete for records that live directly under the account.

    `list_key` and `item_key` are the envelopes of the two answers. `users` names the
    records that use one, which then cannot be deleted.
    """

    async def list_(request: Request) -> Any:
        acct = scope(request)
        records: List[Record] = [view(acct, r) for r in acct[kind.store].values()]
        return {list_key: records} if list_key else records

    async def get(request: Request, record_id: str) -> Any:
        acct = scope(request)
        record = view(acct, get_record(acct, kind, record_id))
        return {item_key: record} if item_key else record

    async def delete_(request: Request, record_id: str) -> Any:
        acct = scope(request)
        record = view(acct, get_record(acct, kind, record_id))
        require_unused(kind, record_id, users(acct, record_id))
        delete_record(acct, kind, record_id)
        return record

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


async def reset() -> None:
    """Forget every account."""
    _state.clear()
    _state["accounts"] = {}
