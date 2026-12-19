"""SCIM 2.0 endpoints for Users, Groups and Service Principals.

`w.users`, `w.groups` and `w.service_principals` in the databricks-sdk talk to these
routes, and so do `databricks users list`, the Terraform provider's
`databricks_user`/`databricks_group` resources, and any bundle that names a
`run_as` principal.

There is no authentication or access control behind any of this (see
`FEATURES.md`): identities are records, not credentials. Creating a user here does
not create a way to log in, and deleting one does not revoke anything. What it does
give you is a workspace whose principal directory behaves like the real one:
enough for code that reads it, resolves a group's members, or asserts on a
`run_as`.

The current user from `identity.py` is seeded into the Users store at reset, so
`Me` and `Users` never disagree about who is signed in.

The same routes also serve the account-level directory
(`/api/2.0/accounts/{account_id}/scim/v2/...`, see `services/accounts/`). `build_router`
makes one set of routes for a prefix; a `directory` callable picks the store the
request works on, so the workspace and each account keep separate principals.
"""

import logging
import random
import re
import uuid
from copy import deepcopy
from typing import Any, Callable, Dict, List, Optional, Tuple

from fastapi import APIRouter, Request
from fastapi import Query as QueryParam
from pydantic import ValidationError

from minilake.errors import DatabricksError
from minilake.models.scim import (
    GROUP_SCHEMA,
    SERVICE_PRINCIPAL_SCHEMA,
    USER_SCHEMA,
    ComplexValue,
    Group,
    ListResponse,
    Name,
    PatchRequest,
    ServicePrincipal,
    User,
)
from minilake.services import identity

logger = logging.getLogger(__name__)


def numeric_id() -> str:
    """A 16-digit ID, as principals and workspaces have. It fits a JavaScript number."""
    return str(random.randint(10**15, 2**53 - 1))


# A directory is {"Users": {id: record}, "Groups": {...}, "ServicePrincipals": {...}}.
Directory = Dict[str, Dict[str, Any]]


def new_directory() -> Directory:
    return {"Users": {}, "Groups": {}, "ServicePrincipals": {}}


_state: Dict[str, Any] = new_directory()

# Per-resource configuration: the model, its schema URN, the attribute that must be
# unique, and the human name used in error messages.
RESOURCES = {
    "Users": (User, USER_SCHEMA, "userName", "User"),
    "Groups": (Group, GROUP_SCHEMA, "displayName", "Group"),
    "ServicePrincipals": (ServicePrincipal, SERVICE_PRINCIPAL_SCHEMA, "applicationId", "Service principal"),
}


def _seed_current_user() -> None:
    """Put the identity service's user in the Users store.

    Without this, `Me` reports a user that `Users.list()` does not contain, which
    reads as a corrupt workspace to anything that cross-checks the two.
    """
    _state["Users"][identity.USER_ID] = {
        "id": identity.USER_ID,
        "userName": identity.USER_NAME,
        "displayName": identity.DISPLAY_NAME,
        "active": True,
        "emails": [{"value": "test@minilake.local", "type": "work", "primary": True}],
        "schemas": [USER_SCHEMA],
    }


_seed_current_user()


# SCIM lets a client narrow a response with `attributes` (return only these) or
# `excludedAttributes` (return everything but these). The Databricks Terraform provider
# reads a group with `?attributes=displayName,externalId,entitlements` and then maps the
# response into state field by field; handing it the full object instead makes it try to
# set a field it has no address for, and it fails with an opaque
# `Invalid address to set: []string{""}`. Honouring the parameter is what makes
# `databricks_group` work at all.
#
# `id` and `schemas` are always returned, as the spec requires. So is `applicationId`: the
# provider reads a service principal without asking for it, and needs it all the same.
_ALWAYS_RETURNED = {"id", "schemas", "applicationId"}


def _project(record: Dict[str, Any], attributes: Optional[str], excluded: Optional[str]) -> Dict[str, Any]:
    """Apply SCIM `attributes` / `excludedAttributes` to one resource."""
    if attributes:
        # A part such as `name.givenName` gives the whole attribute.
        wanted = {a.strip().split(".")[0].lower() for a in attributes.split(",")}
        return {k: v for k, v in record.items() if k.lower() in wanted or k in _ALWAYS_RETURNED}
    if excluded:
        unwanted = {a.strip().lower() for a in excluded.split(",")}
        return {k: v for k, v in record.items() if k.lower() not in unwanted or k in _ALWAYS_RETURNED}
    return record


def _config(resource: str) -> Tuple[Any, str, str, str]:
    return RESOURCES[resource]


def get_principal(store: Directory, resource: str, resource_id: str) -> Dict[str, Any]:
    stored = store[resource].get(resource_id)
    if stored is None:
        _model, _schema, _unique, label = _config(resource)
        raise DatabricksError(
            error_code="RESOURCE_DOES_NOT_EXIST",
            message=f"{label} with ID {resource_id} is not found",
            status_code=404,
        )
    return stored


# The real API's words. The Terraform provider compares them, so that `force = true` can
# take over a principal that already exists.
_UNIQUE_LABELS = {"userName": "username", "displayName": "name", "applicationId": "application ID"}


def _unique_check(store: Directory, resource: str, value: Optional[str], exclude_id: Optional[str] = None) -> None:
    """Reject a duplicate userName / displayName / applicationId, as SCIM does."""
    _model, _schema, unique_attr, label = _config(resource)
    if not value:
        return
    for stored in store[resource].values():
        other = stored.get(unique_attr) or ""
        same = other.lower() == value.lower() if unique_attr == "userName" else other == value
        if same and stored.get("id") != exclude_id:
            raise DatabricksError(
                error_code="RESOURCE_ALREADY_EXISTS",
                message=f"{label} with {_UNIQUE_LABELS[unique_attr]} {value} already exists.",
                status_code=409,
            )


# Multi-valued SCIM attributes. An entry in one of these is meaningless without a
# `value`, and the real API drops the empty ones rather than storing them.
_MULTI_VALUED = ("entitlements", "roles", "groups", "members", "emails")


def _prune_empty(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Drop valueless entries from multi-valued attributes.

    The Databricks Terraform provider posts `"entitlements": [{}]` when a group has
    none. Echoing that back breaks the provider on its own input: it maps each entry
    into state and an entry with no value has no address, which surfaces as
    `Invalid address to set: []string{""}`. Real Databricks drops the entry, so we do.
    """
    for attribute in _MULTI_VALUED:
        entries = payload.get(attribute)
        if not isinstance(entries, list):
            continue
        kept = [e for e in entries if not isinstance(e, dict) or any(v is not None for v in e.values())]
        if kept:
            payload[attribute] = kept
        else:
            payload.pop(attribute, None)
    return payload


def _dump(model: Any, resource: str) -> Dict[str, Any]:
    """Serialise an incoming model to its wire shape, dropping unset fields."""
    _model, schema, _unique, _label = _config(resource)
    payload = model.model_dump(by_alias=True, exclude_none=True)
    payload.setdefault("schemas", [schema])
    return _prune_empty(payload)


# --------------------------------------------------------------------- filtering


# `userName eq "alice"`: the only SCIM filter shape the CLI and Terraform emit.
# The value can be in double quotes, in single quotes or in none.
_FILTER_RE = re.compile(
    r"""^\s*(?P<attr>[A-Za-z_.]+)\s+(?P<op>eq|co|sw)\s+("(?P<double>[^"]*)"|'(?P<single>[^']*)'|(?P<bare>[^"'][^"]*))\s*$""",
    re.I,
)


def _values_at(stored: Dict[str, Any], path: str) -> List[Any]:
    """The values at a path such as `emails.value`, one for each entry of a list."""
    values: List[Any] = [stored]
    for part in path.lower().split("."):
        found = [v for item in values if isinstance(item, dict) for k, v in item.items() if k.lower() == part]
        values = [e for v in found for e in (v if isinstance(v, list) else [v])]
    values = [v.get("value") if isinstance(v, dict) else v for v in values]
    return [v for v in values if v is not None]


def matches_filter(stored: Dict[str, Any], scim_filter: Optional[str]) -> bool:
    if not scim_filter:
        return True
    match = _FILTER_RE.match(scim_filter)
    if not match:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message=(
                f'Unsupported SCIM filter: {scim_filter!r}. minilake supports `attribute eq "value"` (also co, sw).'
            ),
            status_code=400,
        )
    op = match["op"].lower()
    value = next(v for v in (match["double"], match["single"], match["bare"]) if v is not None).strip().lower()
    for actual in (str(v).lower() for v in _values_at(stored, match["attr"])):
        if actual == value or (op == "co" and value in actual) or (op == "sw" and actual.startswith(value)):
            return True
    return False


def _list(
    store: Directory,
    resource: str,
    scim_filter: Optional[str],
    start_index: Optional[int],
    count: Optional[int],
    sort_by: Optional[str],
    attributes: Optional[str] = None,
    excluded: Optional[str] = None,
    sort_order: Optional[str] = None,
) -> ListResponse:
    entries = [s for s in store[resource].values() if matches_filter(s, scim_filter)]

    if sort_by:
        descending = (sort_order or "").lower() == "descending"
        entries.sort(key=lambda s: str(s.get(sort_by, "")), reverse=descending)

    # SCIM's startIndex is 1-based, unlike every other paging scheme in this codebase.
    start = max(1, start_index or 1)
    page = entries[start - 1 :]
    if count is not None:
        page = page[: max(0, count)]

    return ListResponse(
        totalResults=len(entries),
        startIndex=start,
        itemsPerPage=len(page),
        Resources=[_project(r, attributes, excluded) for r in page],
    )


# ------------------------------------------------------------------------- PATCH


# `displayName`, `name.givenName`, `members[value eq "123"]` (Terraform drops one group member
# with it) or `emails[type eq "work"].value`.
_PATH_RE = re.compile(
    r'^(?P<attr>\w+)(\[\s*(?P<key>\w+)\s+eq\s+"?(?P<wanted>[^"\]]*)"?\s*\])?(\.(?P<part>\w+))?$',
    re.I,
)


def _wire_name(model: Any, name: str) -> Optional[str]:
    """The name of an attribute as it is on the wire. The case of a SCIM name has no meaning."""
    names = (field.alias or key for key, field in model.model_fields.items())
    return next((n for n in names if n.lower() == name.lower()), None)


def _apply_patch(stored: Dict[str, Any], req: PatchRequest, model: Any) -> Dict[str, Any]:
    """Build a PATCH result without mutating the stored resource.

    An operation has a path, or an object with a value for each path.
    """
    candidate = deepcopy(stored)
    operations = req.operations or []
    if not operations:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message="PATCH body must contain at least one operation",
            status_code=400,
        )

    for operation in operations:
        op = (operation.op or "").lower()
        value = operation.value

        if op not in {"add", "remove", "replace"}:
            raise DatabricksError(
                error_code="INVALID_PARAMETER_VALUE",
                message=f"Unsupported PATCH op '{operation.op}'",
                status_code=400,
            )

        if operation.path is not None:
            _patch_path(candidate, model, op, operation.path, value)
            continue

        if not isinstance(value, dict):
            raise DatabricksError(
                error_code="INVALID_PARAMETER_VALUE",
                message="A PATCH operation without a path must carry an object value",
                status_code=400,
            )
        for path, item in value.items():
            _patch_path(candidate, model, op, path, item)

    return candidate


def _patch_path(candidate: Dict[str, Any], model: Any, op: str, path: str, value: Any) -> None:
    """Apply one operation to the attribute, the entries or the part that a path names."""
    match = _PATH_RE.match(path)
    attr = _wire_name(model, match["attr"]) if match else None
    part = match["part"] if match else None
    if part:
        part = _wire_name(ComplexValue if match["key"] else Name, part)
    # Only entries of a list have a filter, and only `name` has parts without one.
    if (
        attr is None
        or (match["part"] and not part)
        or (match["key"] and attr not in _MULTI_VALUED)
        or (part and not match["key"] and attr != "name")
    ):
        raise _invalid_path(path)

    if match["key"]:
        key, wanted = match["key"].lower(), match["wanted"].lower()
        current = _entries(candidate.get(attr))
        found = [e for e in current if str(e.get(key)).lower() == wanted]
        if not found and (op == "replace" or (op == "add" and part)):
            raise _invalid_path(path)
        if part:
            for entry in found:
                _set_or_remove(entry, op, part, value)
        elif op == "add":
            candidate[attr] = _with_new(current, value)
        else:
            kept = [e for e in current if e not in found]
            candidate[attr] = kept if op == "remove" else _with_new(kept, value)
    elif part:
        whole = candidate.get(attr) if isinstance(candidate.get(attr), dict) else {}
        _set_or_remove(whole, op, part, value)
        candidate[attr] = whole or None
    elif op == "add" and attr in _MULTI_VALUED:
        candidate[attr] = _with_new(_entries(candidate.get(attr)), value)
    elif op == "remove":
        candidate.pop(attr, None)
    else:
        candidate[attr] = _entries(value) if attr in _MULTI_VALUED else _single_value(attr, value)


def _invalid_path(path: str) -> DatabricksError:
    return DatabricksError(
        error_code="INVALID_PARAMETER_VALUE",
        message=f"The PATCH path {path!r} is not supported, or it names nothing in this resource",
        status_code=400,
    )


def _set_or_remove(target: Dict[str, Any], op: str, key: str, value: Any) -> None:
    if op == "remove":
        target.pop(key, None)
    else:
        target[key] = value


def _with_new(current: List[Dict[str, Any]], value: Any) -> List[Dict[str, Any]]:
    """The entries with the new ones at the end. One that is there already is not repeated."""
    result = list(current)
    for entry in _entries(value):
        if entry not in result and entry.get("value") not in [e.get("value") for e in result if e.get("value")]:
            result.append(entry)
    return result


def _patch_resource(store: Directory, resource: str, resource_id: str, req: PatchRequest) -> Dict[str, Any]:
    """Commit a PATCH result only after all operations and uniqueness checks pass."""
    model, _schema, _unique, _label = _config(resource)
    record = _apply_patch(get_principal(store, resource, resource_id), req, model)
    return put_principal(store, resource, resource_id, validated(model, record))


def validated(model: Any, record: Dict[str, Any]) -> Any:
    """The record as an instance of its model, or a 400 that names the wrong fields."""
    try:
        return model.model_validate(record)
    except ValidationError as error:
        wrong = {str(e["loc"][0]) for e in error.errors()}
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message=f"These fields are required, or have a wrong value: {', '.join(sorted(wrong))}.",
            status_code=400,
        ) from None


def _single_value(attr: str, value: Any) -> Any:
    """Read `active` from each form that clients send, and return any other value as it is.

    The Terraform provider deactivates an account principal with `[{"value": "false"}]`.
    """
    if attr != "active":
        return value
    if isinstance(value, list) and len(value) == 1:
        value = value[0]
    if isinstance(value, dict):
        value = value.get("value")
    if isinstance(value, str) and value.lower() in {"true", "false"}:
        value = value.lower() == "true"
    if not isinstance(value, bool):
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message="active must be true or false",
            status_code=400,
        )
    return value


def _entries(value: Any) -> List[Dict[str, Any]]:
    """The entries of a multi-valued attribute. Clients also send one entry, or only its value."""
    if value is None:
        return []
    return [e if isinstance(e, dict) else {"value": e} for e in (value if isinstance(value, list) else [value])]


# ------------------------------------------------------------------------ routes


def build_router(prefix: str, directory: Callable[[Request], Directory], tag: str) -> APIRouter:
    """Make the SCIM routes under `prefix`, working on the store `directory` returns.

    Users, Groups and ServicePrincipals share one shape of CRUD; only the request
    model and the service-principal `applicationId` default differ.
    """
    router = APIRouter(prefix=prefix, tags=[tag])

    for resource, (model, _schema, _unique, _label) in RESOURCES.items():
        _add_routes(router, resource, model, directory)

    return router


def _add_routes(router: APIRouter, resource: str, model: Any, directory: Callable[[Request], Directory]) -> None:
    async def create(request: Request, body: model) -> Dict[str, Any]:  # type: ignore[valid-type]
        return create_principal(directory(request), resource, body)

    async def list_(
        request: Request,
        filter: Optional[str] = QueryParam(None),
        startIndex: Optional[int] = QueryParam(None),
        count: Optional[int] = QueryParam(None),
        sortBy: Optional[str] = QueryParam(None),
        sortOrder: Optional[str] = QueryParam(None),
        attributes: Optional[str] = QueryParam(None),
        excludedAttributes: Optional[str] = QueryParam(None),
    ) -> Dict[str, Any]:
        """List, honouring SCIM filtering and attribute projection."""
        return _list(
            directory(request), resource, filter, startIndex, count, sortBy, attributes, excludedAttributes, sortOrder
        ).model_dump(by_alias=True)

    async def get(
        request: Request,
        resource_id: str,
        attributes: Optional[str] = QueryParam(None),
        excludedAttributes: Optional[str] = QueryParam(None),
    ) -> Dict[str, Any]:
        """Get by ID, honouring SCIM attribute projection."""
        return _project(get_principal(directory(request), resource, resource_id), attributes, excludedAttributes)

    async def replace(request: Request, resource_id: str, body: model) -> Dict[str, Any]:  # type: ignore[valid-type]
        return _replace(directory(request), resource, resource_id, body)

    async def patch(request: Request, resource_id: str, req: PatchRequest) -> Dict[str, Any]:
        """Patch, for Groups, this is how members are added and removed."""
        return _patch_resource(directory(request), resource, resource_id, req)

    async def delete(request: Request, resource_id: str) -> dict:
        return delete_principal(directory(request), resource, resource_id)

    router.add_api_route(f"/{resource}", create, methods=["POST"], response_model=None)
    router.add_api_route(f"/{resource}", list_, methods=["GET"], response_model=None)
    router.add_api_route(f"/{resource}/{{resource_id}}", get, methods=["GET"], response_model=None)
    router.add_api_route(f"/{resource}/{{resource_id}}", replace, methods=["PUT"], response_model=None)
    router.add_api_route(f"/{resource}/{{resource_id}}", patch, methods=["PATCH"], response_model=None)
    router.add_api_route(f"/{resource}/{{resource_id}}", delete, methods=["DELETE"])


# The workspace directory. `_state` is rebound by `reset()`, so read it at call time.
router = build_router("/api/2.0/preview/scim/v2", lambda request: _state, "scim")


# ------------------------------------------------------------ shared CRUD helpers


def create_principal(store: Directory, resource: str, model: Any) -> Dict[str, Any]:
    payload = _dump(model, resource)
    if resource == "ServicePrincipals":
        # `applicationId` is client-assigned in the real API but optional; when it is
        # omitted we mint one, because everything downstream addresses a service
        # principal by it.
        payload.setdefault("applicationId", str(uuid.uuid4()))
    unique_attr = _config(resource)[2]
    if not payload.get(unique_attr):
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE", message=f"{unique_attr} is required", status_code=400
        )
    return _store(store, resource, payload)


def _store(store: Directory, resource: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    _model, _schema, unique_attr, _label = _config(resource)
    _unique_check(store, resource, payload.get(unique_attr))

    # A number, as on Databricks. The Terraform provider reads the ID of a principal as an
    # integer, for example in databricks_mws_permission_assignment. An ID from the client has no
    # effect, or it could take the place of another principal.
    resource_id = numeric_id()
    payload["id"] = resource_id
    store[resource][resource_id] = payload

    logger.info(f"Created {resource[:-1]}: {resource_id} ({payload.get(unique_attr)})")
    return payload


def put_principal(store: Directory, resource: str, resource_id: str, model: Any) -> Dict[str, Any]:
    """Store the new form of a principal that exists, after the uniqueness check."""
    _model, _schema, unique_attr, _label = _config(resource)
    stored_name = get_principal(store, resource, resource_id).get(unique_attr)
    record = _dump(model, resource) | {"id": resource_id}
    _unique_check(store, resource, record.get(unique_attr), exclude_id=resource_id)
    # Only a group can get another name. The real API ignores a new userName too.
    if stored_name and (resource != "Groups" or not record.get(unique_attr)):
        record[unique_attr] = stored_name
    store[resource][resource_id] = record
    logger.info(f"Updated {resource[:-1]}: {resource_id}")
    return record


def _replace(store: Directory, resource: str, resource_id: str, model: Any) -> Dict[str, Any]:
    return put_principal(store, resource, resource_id, model)


def delete_principal(store: Directory, resource: str, resource_id: str) -> dict:
    get_principal(store, resource, resource_id)
    if resource_id == identity.USER_ID:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE", message="The current user cannot be deleted", status_code=400
        )
    del store[resource][resource_id]
    for group in store["Groups"].values():
        # A snapshot of an earlier version can have members that are not a list of objects.
        members = _entries(group.get("members"))
        if any(member.get("value") == resource_id for member in members):
            group["members"] = [m for m in members if m.get("value") != resource_id]
    logger.info(f"Deleted {resource[:-1]}: {resource_id}")
    return {}


# ============================================================================
# State Management
# ============================================================================


def get_state() -> Dict[str, Any]:
    """Get state for snapshotting."""
    return _state.copy()


def restore_state(data: Dict[str, Any]) -> None:
    """Restore state from snapshot."""
    global _state
    _state.update(data)
    if identity.USER_ID not in _state["Users"]:
        # An earlier version could delete the current user.
        _seed_current_user()


async def reset() -> None:
    """Reset SCIM state, re-seeding the current user."""
    global _state
    _state = new_directory()
    _seed_current_user()
