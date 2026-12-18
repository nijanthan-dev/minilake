"""Principals through the v2 identity API, and their access to workspaces.

The v2 API shows the same users, groups and service principals as the SCIM routes, in
other words: a SCIM `displayName` is a `group_name` here. One store holds them, so a group
that one API creates is in the other.

Access to a workspace has two APIs too. `permissionassignments` knows USER and ADMIN, and
the v2 API knows a list of entitlements. One record holds the entitlements, and ADMIN
means that WORKSPACE_ADMIN is one of them.
"""

from typing import Any, Dict, Iterator, List, Optional, Tuple

from fastapi import APIRouter

from minilake.models.accounts import (
    ExternalIdRequest,
    GroupMemberRequest,
    WorkspaceAssignmentRequest,
    WorkspacePermissionsRequest,
)
from minilake.services import scim
from minilake.services.accounts.store import (
    ACCOUNT,
    WORKSPACES,
    Account,
    Kind,
    Record,
    account,
    add_read_routes,
    as_int,
    clean,
    conflict,
    get_record,
    invalid,
    masked,
    new_id,
    not_found,
    put_record,
)

router = APIRouter()

_V2 = "/api/2.0/identity/accounts/{account_id}"

# ---------------------------------------------------------------------------- principals

# For each kind of principal: the SCIM resource, the principal type, the envelope of one,
# and the v2 name of each SCIM attribute.
_PRINCIPALS = {
    "users": (
        "Users",
        "USER",
        "user",
        {
            "user_id": "id",
            "username": "userName",
            "external_id": "externalId",
            "full_name.given_name": "name.givenName",
            "full_name.family_name": "name.familyName",
        },
    ),
    "groups": (
        "Groups",
        "GROUP",
        "group",
        {"group_id": "id", "group_name": "displayName", "external_id": "externalId"},
    ),
    "service-principals": (
        "ServicePrincipals",
        "SERVICE_PRINCIPAL",
        "service_principal",
        {
            "service_principal_id": "id",
            "application_id": "applicationId",
            "display_name": "displayName",
            "external_id": "externalId",
        },
    ),
}
_STATUS = {"users": "account_user_status", "service-principals": "account_sp_status"}


def _dig(record: Any, path: str) -> Any:
    for part in path.split("."):
        record = record.get(part) if isinstance(record, dict) else None
    return record


def _plant(record: Record, path: str, value: Any) -> None:
    *parents, leaf = path.split(".")
    for parent in parents:
        record = record.setdefault(parent, {})
    record[leaf] = value


def _to_v2(kind: str, stored: Record, account_id: str) -> Record:
    parent = f"accounts/{account_id}"
    result: Record = {"account_id": account_id, "parent": parent, "name": f"{parent}/{kind}/{stored['id']}"}
    for field, attribute in _PRINCIPALS[kind][3].items():
        if (value := _dig(stored, attribute)) is not None:
            _plant(result, field, value)
    if kind in _STATUS:
        result[_STATUS[kind]] = "ACTIVE" if stored.get("active", True) else "INACTIVE"
    if kind == "users":
        result.setdefault("full_name", {})
    return result


def _to_scim(kind: str, body: Record, current: Record) -> Record:
    """Write the v2 fields on a SCIM record, and keep what the v2 API does not show."""
    result = {k: (dict(v) if isinstance(v, dict) else v) for k, v in current.items()}
    for field, attribute in _PRINCIPALS[kind][3].items():
        value = _dig(body, field)
        if value is not None:
            _plant(result, attribute, value)
        elif _dig(result, attribute) is not None:
            *parents, leaf = attribute.split(".")
            (result[parents[0]] if parents else result).pop(leaf)
    if kind in _STATUS:
        status = body.get(_STATUS[kind], "ACTIVE")
        if status not in ("ACTIVE", "INACTIVE"):
            raise invalid(f"{_STATUS[kind]} must be ACTIVE or INACTIVE")
        result["active"] = status == "ACTIVE"
    if kind == "users":
        name = result.get("name") or {}
        full = " ".join(n for n in (name.get("givenName"), name.get("familyName")) if n)
        if full:
            result["displayName"] = full
    return result


def _all_principals(acct: Account) -> Iterator[Tuple[str, Record]]:
    for kind, (resource, *_rest) in _PRINCIPALS.items():
        for record in acct["scim"][resource].values():
            yield kind, record


def find_principal(acct: Account, principal_id: str) -> Tuple[str, Record]:
    for kind, record in _all_principals(acct):
        if record["id"] == str(principal_id):
            return kind, record
    raise not_found(f"Principal {principal_id} does not exist in this account.")


def _add_principal_routes(kind: str) -> None:
    resource, _type, item_key, fields = _PRINCIPALS[kind]
    id_field = next(iter(fields))
    required = {"users": "username", "groups": "group_name", "service-principals": "display_name"}[kind]
    path = f"{_V2}/{kind}"

    async def create(account_id: str, body: Dict[str, Any]) -> Record:
        if not body.get(required):
            raise invalid(f"{required} is required")
        record = _to_scim(kind, {k: v for k, v in body.items() if k != id_field}, {})
        model, schema, _unique, _label = scim._RESOURCES[resource]
        return _to_v2(
            kind, scim._create(account(account_id)["scim"], resource, model(**record, schemas=[schema])), account_id
        )

    async def list_(account_id: str, filter: Optional[str] = None) -> Dict[str, List[Record]]:
        records = [_to_v2(kind, r, account_id) for r in account(account_id)["scim"][resource].values()]
        return {item_key + "s": [r for r in records if scim._matches_filter(r, filter)]}

    async def get(account_id: str, record_id: str) -> Record:
        return _to_v2(kind, scim._get_or_404(account(account_id)["scim"], resource, record_id), account_id)

    async def update(
        account_id: str, record_id: str, body: Dict[str, Any], update_mask: Optional[str] = None
    ) -> Record:
        directory = account(account_id)["scim"]
        stored = scim._get_or_404(directory, resource, record_id)
        allowed = {f.split(".")[0] for f in fields} - {id_field} | {_STATUS.get(kind, "external_id")}
        if not update_mask:
            body = {k: v for k, v in body.items() if k in allowed}
        record = _to_scim(kind, masked(_to_v2(kind, stored, account_id), body, update_mask, allowed), stored)
        unique = scim._RESOURCES[resource][2]
        scim._unique_check(directory, resource, record.get(unique), exclude_id=record_id)
        directory[resource][record_id] = record
        return _to_v2(kind, record, account_id)

    async def delete(account_id: str, record_id: str) -> dict:
        acct = account(account_id)
        scim._delete(acct["scim"], resource, record_id)
        return {}

    def by_external_id(account_id: str, external_id: str) -> Record:
        # The real API asks the identity provider and creates the principal. There is no
        # identity provider here, so only a principal that the account has is found.
        for record in account(account_id)["scim"][resource].values():
            if record.get("externalId") == external_id:
                return record
        raise not_found(f"No principal in {kind} has the external ID {external_id}.")

    async def resolve(account_id: str, req: ExternalIdRequest) -> Dict[str, Record]:
        return {item_key: _to_v2(kind, by_external_id(account_id, req.external_id), account_id)}

    async def get_external(account_id: str, external_id: str) -> Record:
        principal = by_external_id(account_id, external_id)
        record = _to_v2(kind, principal, account_id)
        shown = {k: v for k, v in record.items() if k not in (id_field, "external_id", "group_name", "parent")}
        return shown | {
            "name": f"accounts/{account_id}/external-{kind}/{external_id}",
            f"external_{id_field}": external_id,
            "internal_id": record[id_field],
            "display_name": principal.get("displayName") or principal.get("userName"),
        }

    router.add_api_route(path, create, methods=["POST"], response_model=None)
    router.add_api_route(path, list_, methods=["GET"], response_model=None)
    router.add_api_route(path + "/resolve-by-external-id", resolve, methods=["POST"], response_model=None)
    router.add_api_route(path + "/{record_id}", get, methods=["GET"], response_model=None)
    router.add_api_route(path + "/{record_id}", update, methods=["PATCH"], response_model=None)
    router.add_api_route(path + "/{record_id}", delete, methods=["DELETE"])
    router.add_api_route(f"{_V2}/external-{kind}/{{external_id}}", get_external, methods=["GET"], response_model=None)


for _kind in _PRINCIPALS:
    _add_principal_routes(_kind)


# ------------------------------------------------------------------------- group members

_MEMBERS = _V2 + "/groups/{group_id}/direct-members"


def _member_view(acct: Account, account_id: str, group_id: str, principal_id: str) -> Record:
    kind, principal = find_principal(acct, principal_id)
    parent = f"accounts/{account_id}/groups/{group_id}"
    result = {
        "name": f"{parent}/direct-members/{principal_id}",
        "parent": parent,
        "group_id": as_int(group_id),
        "principal_id": as_int(principal_id),
        "principal_type": _PRINCIPALS[kind][1],
        "display_name": principal.get("displayName") or principal.get("userName"),
        "external_id": principal.get("externalId"),
        "membership_source": "INTERNAL",
    }
    return clean(result)


def _member_ids(acct: Account, group: Record) -> List[str]:
    """The members that exist. SCIM keeps the ID of a deleted member, and nothing shows it."""
    known = {r["id"] for _kind, r in _all_principals(acct)}
    return [m["value"] for m in group.get("members") or [] if m.get("value") in known]


@router.post(_MEMBERS, response_model=None)
async def add_member(account_id: str, group_id: str, req: GroupMemberRequest) -> Record:
    acct = account(account_id)
    group = scim._get_or_404(acct["scim"], "Groups", group_id)
    principal_id = str(req.principal_id)
    find_principal(acct, principal_id)
    if principal_id == group_id:
        raise invalid("A group cannot be a member of itself.")
    if principal_id in _member_ids(acct, group):
        raise conflict(f"Principal {principal_id} is already in group {group_id}.", code="RESOURCE_ALREADY_EXISTS")
    group["members"] = [*(group.get("members") or []), {"value": principal_id}]
    return _member_view(acct, account_id, group_id, principal_id)


@router.get(_MEMBERS, response_model=None)
async def list_members(account_id: str, group_id: str) -> Dict[str, List[Record]]:
    acct = account(account_id)
    group = scim._get_or_404(acct["scim"], "Groups", group_id)
    return {"direct_group_members": [_member_view(acct, account_id, group_id, m) for m in _member_ids(acct, group)]}


def _require_member(acct: Account, group_id: str, principal_id: str) -> Record:
    group = scim._get_or_404(acct["scim"], "Groups", group_id)
    if principal_id not in _member_ids(acct, group):
        raise not_found(f"Principal {principal_id} is not in group {group_id}.")
    return group


@router.get(_MEMBERS + "/{principal_id}", response_model=None)
async def get_member(account_id: str, group_id: str, principal_id: str) -> Record:
    acct = account(account_id)
    _require_member(acct, group_id, principal_id)
    return _member_view(acct, account_id, group_id, principal_id)


@router.delete(_MEMBERS + "/{principal_id}")
async def remove_member(account_id: str, group_id: str, principal_id: str) -> dict:
    group = _require_member(account(account_id), group_id, principal_id)
    group["members"] = [m for m in group["members"] if m.get("value") != principal_id]
    return {}


def _parent_groups(acct: Account, principal_id: str) -> List[Record]:
    """Every group that has this principal, directly or through another group."""
    found: Dict[str, Record] = {}
    todo = [principal_id]
    while todo:
        member = todo.pop()
        for group in acct["scim"]["Groups"].values():
            if group["id"] not in found and any(m.get("value") == member for m in group.get("members") or []):
                found[group["id"]] = group
                todo.append(group["id"])
    return list(found.values())


@router.get(_V2 + "/principals/{principal_id}/transitive-parent-groups", response_model=None)
async def list_parent_groups(account_id: str, principal_id: str) -> Dict[str, List[Record]]:
    acct = account(account_id)
    find_principal(acct, principal_id)
    prefix = f"accounts/{account_id}/principals/{principal_id}/transitive-parent-groups"
    return {
        "transitive_parent_groups": [
            clean(
                {
                    "name": f"{prefix}/{group['id']}",
                    "account_id": account_id,
                    "group_id": group["id"],
                    "external_id": group.get("externalId"),
                }
            )
            for group in _parent_groups(acct, principal_id)
        ]
    }


# --------------------------------------------------------------------- workspace access

_ADMIN, _USER = "WORKSPACE_ADMIN", "WORKSPACE_ACCESS"
_PERMISSIONS = ACCOUNT + "/workspaces/{workspace_id}/permissionassignments"


def _access(acct: Account, workspace_id: str) -> Dict[str, List[str]]:
    """Principal ID -> entitlements, for the principals that the account still has."""
    get_record(acct, WORKSPACES, workspace_id)
    stored = acct["workspace_access"].setdefault(workspace_id, {})
    for gone in set(stored) - {r["id"] for _kind, r in _all_principals(acct)}:
        del stored[gone]
    return stored


def _require_access(acct: Account, workspace_id: str, principal_id: str) -> Dict[str, List[str]]:
    access = _access(acct, workspace_id)
    if principal_id not in access:
        raise not_found(f"Principal {principal_id} is not assigned to workspace {workspace_id}.")
    return access


def _permission_view(acct: Account, principal_id: str, entitlements: List[str]) -> Record:
    kind, principal = find_principal(acct, principal_id)
    name = {
        "users": ("user_name", "userName"),
        "groups": ("group_name", "displayName"),
        "service-principals": ("service_principal_name", "applicationId"),
    }[kind]
    return {
        "permissions": ["ADMIN" if _ADMIN in entitlements else "USER"],
        "principal": clean(
            {
                "principal_id": as_int(principal_id),
                "display_name": principal.get("displayName") or principal.get("userName"),
                name[0]: principal.get(name[1]),
            }
        ),
    }


@router.get(_PERMISSIONS + "/permissions", response_model=None)
async def list_workspace_permissions(account_id: str, workspace_id: str) -> Dict[str, List[Record]]:
    get_record(account(account_id), WORKSPACES, workspace_id)
    return {
        "permissions": [
            {"permission_level": "USER", "description": "Can access the workspace with basic privileges."},
            {"permission_level": "ADMIN", "description": "Can access the workspace and has admin privileges."},
        ]
    }


@router.get(_PERMISSIONS, response_model=None)
async def list_permission_assignments(account_id: str, workspace_id: str) -> Dict[str, List[Record]]:
    acct = account(account_id)
    access = _access(acct, workspace_id)
    return {"permission_assignments": [_permission_view(acct, p, e) for p, e in access.items()]}


@router.put(_PERMISSIONS + "/principals/{principal_id}", response_model=None)
async def assign_permissions(
    account_id: str, workspace_id: str, principal_id: str, req: WorkspacePermissionsRequest
) -> Record:
    """Give a principal access to a workspace. An empty list takes it away."""
    acct = account(account_id)
    find_principal(acct, principal_id)
    access = _access(acct, workspace_id)
    if not req.permissions:
        access.pop(principal_id, None)
        return {}
    others = [e for e in access.get(principal_id, []) if e not in (_ADMIN, _USER)]
    access[principal_id] = [_ADMIN if "ADMIN" in req.permissions else _USER, *others]
    return _permission_view(acct, principal_id, access[principal_id])


@router.delete(_PERMISSIONS + "/principals/{principal_id}")
async def unassign_permissions(account_id: str, workspace_id: str, principal_id: str) -> dict:
    del _require_access(account(account_id), workspace_id, principal_id)[principal_id]
    return {}


def _assignment_view(account_id: str, workspace_id: str, principal_id: str) -> Record:
    acct = account(account_id)
    kind, _principal = find_principal(acct, principal_id)
    access = _access(acct, workspace_id)
    parent = f"accounts/{account_id}/workspaces/{workspace_id}"
    direct = access.get(principal_id, [])
    inherited = [e for g in _parent_groups(acct, principal_id) for e in access.get(g["id"], [])]
    return {
        "name": f"{parent}/workspace-assignments/{principal_id}",
        "parent": parent,
        "account_id": account_id,
        "workspace_id": int(workspace_id),
        "principal_id": as_int(principal_id),
        "principal_type": _PRINCIPALS[kind][1],
        "entitlements": direct,
        "effective_entitlements": list(dict.fromkeys(direct + inherited)),
    }


def _add_assignment_routes(name: str) -> None:
    path = f"{_V2}/workspaces/{{workspace_id}}/{name}"

    async def create(account_id: str, workspace_id: str, req: WorkspaceAssignmentRequest) -> Record:
        acct = account(account_id)
        principal_id = str(req.principal_id)
        find_principal(acct, principal_id)
        access = _access(acct, workspace_id)
        if principal_id in access:
            raise conflict(
                f"Principal {principal_id} is already assigned to workspace {workspace_id}.",
                code="RESOURCE_ALREADY_EXISTS",
            )
        access[principal_id] = list(dict.fromkeys(req.entitlements or [_USER]))
        return _assignment_view(account_id, workspace_id, principal_id)

    async def list_(account_id: str, workspace_id: str) -> Dict[str, List[Record]]:
        access = _access(account(account_id), workspace_id)
        return {name.replace("-", "_"): [_assignment_view(account_id, workspace_id, p) for p in list(access)]}

    async def get(account_id: str, workspace_id: str, principal_id: str) -> Record:
        _require_access(account(account_id), workspace_id, principal_id)
        return _assignment_view(account_id, workspace_id, principal_id)

    async def update(
        account_id: str,
        workspace_id: str,
        principal_id: str,
        req: WorkspaceAssignmentRequest,
        update_mask: Optional[str] = None,
    ) -> Record:
        access = _require_access(account(account_id), workspace_id, principal_id)
        if update_mask not in (None, "", "*", "entitlements"):
            raise invalid("Only entitlements can be updated.")
        access[principal_id] = list(dict.fromkeys(req.entitlements or []))
        return _assignment_view(account_id, workspace_id, principal_id)

    async def delete(account_id: str, workspace_id: str, principal_id: str) -> dict:
        del _require_access(account(account_id), workspace_id, principal_id)[principal_id]
        return {}

    router.add_api_route(path, create, methods=["POST"], response_model=None)
    router.add_api_route(path, list_, methods=["GET"], response_model=None)
    router.add_api_route(path + "/{principal_id}", get, methods=["GET"], response_model=None)
    router.add_api_route(path + "/{principal_id}", update, methods=["PATCH"], response_model=None)
    router.add_api_route(path + "/{principal_id}", delete, methods=["DELETE"])


_add_assignment_routes("workspace-assignments")
_add_assignment_routes("workspace-assignment-details")


@router.get(_V2 + "/workspaces/{workspace_id}/workspace-access-details/{principal_id}", response_model=None)
async def get_access_detail(account_id: str, workspace_id: str, principal_id: str) -> Record:
    """Say if a principal can open a workspace, and if that comes from a group."""
    acct = account(account_id)
    kind, principal = find_principal(acct, principal_id)
    access = _access(acct, workspace_id)
    effective = _assignment_view(account_id, workspace_id, principal_id)["effective_entitlements"]
    groups = [g for g in _parent_groups(acct, principal_id) if g["id"] in access]
    if principal_id not in access and not groups:
        raise not_found(f"Principal {principal_id} has no access to workspace {workspace_id}.")
    return {
        "name": f"accounts/{account_id}/workspaces/{workspace_id}/workspace-access-details/{principal_id}",
        "account_id": account_id,
        "workspace_id": int(workspace_id),
        "principal_id": as_int(principal_id),
        "principal_type": _PRINCIPALS[kind][1],
        "access_type": "DIRECT" if principal_id in access else "INDIRECT",
        "permissions": ["ADMIN_PERMISSION" if _ADMIN in effective else "USER_PERMISSION"],
        "status": "ACTIVE" if principal.get("active", True) else "INACTIVE",
    }


# ----------------------------------------------------------- identity visibility filters

_FILTERS = Kind("identity_visibility_filters", "name", "Identity visibility filter")


@router.post(_V2 + "/identity-visibility-filters", response_model=None)
async def create_visibility_filter(
    account_id: str, body: Dict[str, Any], identity_visibility_filter_id: Optional[str] = None
) -> Record:
    acct = account(account_id)
    if body.get("principal_type") not in ("USER", "GROUP", "SERVICE_PRINCIPAL"):
        raise invalid("principal_type must be USER, GROUP or SERVICE_PRINCIPAL")
    if len([r for r in ("exact", "prefix", "regex") if body.get(r)]) != 1:
        raise invalid("Give exactly one of exact, prefix and regex.")
    filter_id = identity_visibility_filter_id or new_id()
    if filter_id in acct[_FILTERS.store]:
        raise conflict(f"Identity visibility filter {filter_id} already exists.", code="RESOURCE_ALREADY_EXISTS")
    name = f"accounts/{account_id}/identity-visibility-filters/{filter_id}"
    return put_record(acct, _FILTERS, filter_id, body | {"name": name})


add_read_routes(router, _V2 + "/identity-visibility-filters", _FILTERS, list_key="identity_visibility_filters")
