"""Users, groups and service principals of the workspace, through the v2 API (`/api/2.0/identity`).

`w.workspace_iam_v2` calls these routes. The account API has the same routes below
`accounts/{account_id}`, and with `workspaces/{workspace_id}` for the access to a workspace. So
each route here calls the one of the account API, for the directory that the SCIM routes of the
workspace show. The names in an answer start below the account.
"""

import functools
import inspect
import re
from typing import Any, Callable, Optional

from fastapi import APIRouter, Body
from fastapi.routing import APIRoute

from minilake.services import scim
from minilake.services.accounts import identity
from minilake.services.accounts.store import WORKSPACE_ACCOUNT, account, as_int
from minilake.services.records import Record, invalid
from minilake.services.unity_catalog import WORKSPACE_ID

router = APIRouter(prefix="/api/2.0/identity", tags=["workspace_identity"])

_FIXED = {"account_id": WORKSPACE_ACCOUNT, "workspace_id": str(WORKSPACE_ID)}
_PARENT = re.compile(rf"accounts/{WORKSPACE_ACCOUNT}/(workspaces/{WORKSPACE_ID}/)?(?!workspaces/)")


def _local_names(value: Any) -> Any:
    if isinstance(value, list):
        return [_local_names(item) for item in value]
    if not isinstance(value, dict):
        return value
    return {
        key: _PARENT.sub("", item) if key in ("name", "parent") and isinstance(item, str) else _local_names(item)
        for key, item in value.items()
    }


def _for_workspace(endpoint: Callable[..., Any]) -> Callable[..., Any]:
    """The handler of an account route, with the account and the workspace filled in."""
    signature = inspect.signature(endpoint)
    fixed = {name: value for name, value in _FIXED.items() if name in signature.parameters}

    @functools.wraps(endpoint)
    async def handler(**arguments: Any) -> Any:
        return _local_names(await endpoint(**arguments, **fixed))

    free = [p for name, p in signature.parameters.items() if name not in fixed]
    handler.__signature__ = signature.replace(parameters=free)
    return handler


for _route in identity.router.routes:
    if not isinstance(_route, APIRoute) or not _route.path.startswith(identity._V2):
        continue
    _path = _route.path.removeprefix(identity._V2).replace("/workspaces/{workspace_id}", "")
    if "visibility-filters" not in _path:
        router.add_api_route(
            _path, _for_workspace(_route.endpoint), methods=sorted(_route.methods), response_model=None
        )


# ------------------------------------------------------------------ the workspace identity

_DETAIL = "/principals/{principal_id}/workspace-identity-detail"


@router.get(_DETAIL, response_model=None)
async def get_identity_detail(principal_id: str) -> Record:
    """Say if a principal is active in this workspace."""
    kind, principal = identity.find_principal(account(WORKSPACE_ACCOUNT), principal_id)
    return {
        "name": f"principals/{principal_id}/workspace-identity-detail",
        "principal_id": as_int(principal_id),
        "principal_type": identity._PRINCIPALS[kind].type,
        "assignment_type": "DIRECT",
        "workspace_identity_status": "ACTIVE" if principal.get("active", True) else "INACTIVE",
    }


@router.patch(_DETAIL, response_model=None)
async def update_identity_detail(
    principal_id: str, body: Record = Body(...), update_mask: Optional[str] = None
) -> Record:
    """Switch a principal on or off in this workspace."""
    if update_mask not in (None, "", "*", "workspace_identity_status"):
        raise invalid("Only workspace_identity_status can be updated.")
    if body.get("workspace_identity_status") not in ("ACTIVE", "INACTIVE"):
        raise invalid("workspace_identity_status is ACTIVE or INACTIVE")
    directory = account(WORKSPACE_ACCOUNT)
    kind, principal = identity.find_principal(directory, principal_id)
    if kind == "groups":
        raise invalid("A group is always active.")
    resource = identity._PRINCIPALS[kind].resource
    model = scim.validated(
        scim._config(resource)[0], principal | {"active": body["workspace_identity_status"] == "ACTIVE"}
    )
    scim.put_principal(directory["scim"], resource, principal_id, model)
    return await get_identity_detail(principal_id)
