"""Connections, tags, policies, bindings, secrets and lineage of Unity Catalog.

These are records. MiniLake has one user and no access control, so nothing here hides a row or
stops a query: a policy, a binding or an allowlist is stored and given back. A connection is
never opened. MiniLake keeps the value of a secret only in memory and in its own saved state.
"""

from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body, Depends, Request

from minilake.services import identity, unity_catalog
from minilake.services.records import (
    Page,
    Record,
    Records,
    add_routes,
    clean,
    conflict,
    invalid,
    masked,
    new_id,
    not_found,
    now_iso,
    now_ms,
    picked,
    stamped,
    stamped_iso,
)
from minilake.services.unity_catalog import METASTORE_ID, WORKSPACE_ID

UC = "/api/2.1/unity-catalog"

router = APIRouter(prefix=UC, tags=["uc_governance"])
router_other = APIRouter(prefix="/api", tags=["uc_governance"])
routers = [router, router_other]

_state: Dict[str, Dict[str, Any]] = {}


def _records(store: str, label: str, key: str = "name") -> Records:
    return Records(_state, store, label, key)


def securable(securable_type: Any, full_name: str) -> str:
    """Check that a Unity Catalog object exists. Returns its name as it is stored.

    The SDK can send `SecurableType.TABLE` or `tables`.
    """
    kind = str(securable_type).rsplit(".", 1)[-1].upper().rstrip("S")
    registry = f"{kind.lower()}s"
    if registry not in ("catalogs", "schemas", "tables", "volumes", "functions"):
        return full_name
    stored = unity_catalog._stored_name(registry, full_name)
    if kind != "TABLE" and stored not in unity_catalog._state[registry]:
        # A table can be in the SQL engine only, so that one is not checked here.
        raise not_found(f"{kind.capitalize()} '{full_name}' does not exist.")
    return stored


def forget(full_name: str) -> None:
    """Remove what belongs to an object that was deleted, and to the objects in it."""
    prefix = full_name.lower() + "."

    def belongs(name: Any) -> bool:
        return str(name).lower() == full_name.lower() or str(name).lower().startswith(prefix)

    _TAGS.remove_where(lambda r: belongs(r["entity_name"]))
    _POLICIES.remove_where(lambda r: belongs(r["on_securable_fullname"]))
    _SECRETS.remove_where(lambda r: belongs(r["full_name"]))
    _BINDINGS.remove_where(lambda r: belongs(r["name"]))


# ------------------------------------------------------------------------------ connections

_CONNECTIONS = _records("connections", "Connection")
# What a client may give, and must not get back.
_SECRET_OPTIONS = ("password", "token", "secret", "private_key", "privatekey", "credential", "passphrase")


def _connection_view(record: Record) -> Record:
    """A connection without the options that hold a secret, as Databricks does."""
    options = {
        key: value
        for key, value in (record.get("options") or {}).items()
        if not any(word in key.lower() for word in _SECRET_OPTIONS)
    }
    return {key: value for key, value in record.items() if key != "secrets"} | {"options": options}


def _new_connection(body: Record) -> Record:
    if not body.get("options"):
        raise invalid("options is required")
    host = body["options"].get("host")
    return {
        "owner": identity.USER_NAME,
        "read_only": True,
        "connection_id": new_id(),
        "metastore_id": METASTORE_ID,
        "full_name": body["name"],
        "securable_type": "CONNECTION",
        "credential_type": "USERNAME_PASSWORD" if "user" in body["options"] else "UNKNOWN_CREDENTIAL_TYPE",
        "provisioning_info": {"state": "ACTIVE"},
        **({"url": f"{body.get('connection_type', '').lower()}://{host}"} if host else {}),
    }


def _changed_connection(record: Record, before: Optional[Record]) -> Record:
    """An update without the password keeps the password."""
    kept = (before or {}).get("options") or {}
    secret = {k: v for k, v in kept.items() if any(word in k.lower() for word in _SECRET_OPTIONS)}
    return record | {"options": {**secret, **(record.get("options") or {})}}


add_routes(
    router,
    "/connections",
    _CONNECTIONS,
    "connections",
    ("comment", "connection_type", "environment_settings", "options", "owner", "properties", "read_only", "secrets"),
    required=("connection_type",),
    defaults=_new_connection,
    check=_changed_connection,
    view=lambda record: _connection_view(record) | {"full_name": record["name"]},
)

# ------------------------------------------------------------------------ artifact allowlists

_ALLOWLISTS = _records("artifact_allowlists", "Artifact allowlist", "artifact_type")


def _artifact_type(value: str) -> str:
    value = value.rsplit(".", 1)[-1].upper()
    if value not in ("INIT_SCRIPT", "LIBRARY_JAR", "LIBRARY_MAVEN"):
        raise invalid(f"'{value}' is not an artifact type: INIT_SCRIPT, LIBRARY_JAR or LIBRARY_MAVEN")
    return value


@router.get("/artifact-allowlists/{artifact_type}", summary="Get an artifact allowlist")
async def get_artifact_allowlist(artifact_type: str) -> Record:
    kind = _artifact_type(artifact_type)
    if not _ALLOWLISTS.has(kind):
        return {"artifact_matchers": [], "metastore_id": METASTORE_ID}
    return {key: value for key, value in _ALLOWLISTS.get(kind).items() if key != "artifact_type"}


@router.put("/artifact-allowlists/{artifact_type}", summary="Replace an artifact allowlist")
async def set_artifact_allowlist(artifact_type: str, body: Record = Body(...)) -> Record:
    kind = _artifact_type(artifact_type)
    matchers = body.get("artifact_matchers") or []
    if any(not m.get("artifact") or m.get("match_type") != "PREFIX_MATCH" for m in matchers):
        raise invalid("Each artifact matcher needs an artifact and the match_type PREFIX_MATCH")
    record = {"artifact_type": kind, "artifact_matchers": matchers, "metastore_id": METASTORE_ID}
    _ALLOWLISTS.put(stamped(record, created=not _ALLOWLISTS.has(kind)))
    return await get_artifact_allowlist(kind)


# --------------------------------------------------------------------------------------- tags

_TAG_POLICIES = _records("tag_policies", "Tag policy", "tag_key")
_TAGS = _records("tags", "Tag assignment", "id")
_WORKSPACE_TAGS = _records("workspace_tags", "Tag assignment", "id")

add_routes(
    router_other,
    "/2.1/tag-policies",
    _TAG_POLICIES,
    "tag_policies",
    ("description", "values"),
    item="/{name}",
    defaults=lambda body: {"id": new_id()},
    stamp=stamped_iso,
)


def _check_tag(key: Optional[str], value: Optional[str]) -> None:
    """A governed tag, which has a tag policy, takes only the values of its policy."""
    if not key:
        raise invalid("tag_key is required")
    if _TAG_POLICIES.has(key):
        allowed = [v["name"] for v in _TAG_POLICIES.get(key).get("values") or []]
        if allowed and value not in allowed:
            raise invalid(f"'{value}' is not an allowed value of the governed tag '{key}': {', '.join(allowed)}")


def _add_tag_routes(
    on: APIRouter, path: str, tags: Records, name_field: str, created: Any, named: Any = lambda kind, name: name
) -> None:
    """The tags of an object. The two APIs differ in one field name, and in what the server adds."""
    item = path + "/{entity_type}/{entity_name:path}/tags"

    def key(entity_type: str, entity_name: str, tag_key: str) -> str:
        return f"{entity_type}/{entity_name}/{tag_key}".lower()

    def view(record: Record) -> Record:
        return {name: value for name, value in record.items() if name != "id"}

    @on.post(path, summary="Put a tag on an object")
    async def create_tag(body: Record = Body(...)) -> Record:
        if not body.get("entity_type") or not body.get(name_field):
            raise invalid(f"entity_type and {name_field} are required")
        _check_tag(body.get("tag_key"), body.get("tag_value"))
        name = named(body["entity_type"], body[name_field])
        record = picked(body, ("entity_type", "tag_key", "tag_value")) | {name_field: name}
        return view(tags.add(created(record | {"id": key(body["entity_type"], name, body["tag_key"])})))

    @on.get(item, summary="List the tags of an object")
    async def list_tags(entity_type: str, entity_name: str, page: Page = Depends()) -> Record:
        prefix = key(entity_type, entity_name, "")
        return page.of("tag_assignments", [view(r) for r in tags.all() if r["id"].startswith(prefix)])

    @on.get(item + "/{tag_key}", summary="Get a tag of an object")
    async def get_tag(entity_type: str, entity_name: str, tag_key: str) -> Record:
        return view(tags.get(key(entity_type, entity_name, tag_key)))

    @on.patch(item + "/{tag_key}", summary="Change the value of a tag")
    async def update_tag(
        entity_type: str, entity_name: str, tag_key: str, body: Record = Body(...), update_mask: Optional[str] = None
    ) -> Record:
        record = tags.get(key(entity_type, entity_name, tag_key))
        record = masked(record, body, update_mask, ("tag_value",), whole_record=True)
        _check_tag(tag_key, record.get("tag_value"))
        return view(tags.put(created(record)))

    @on.delete(item + "/{tag_key}", summary="Remove a tag from an object")
    async def delete_tag(entity_type: str, entity_name: str, tag_key: str) -> Record:
        tags.remove(key(entity_type, entity_name, tag_key))
        return {}


def _tag_owner(entity_type: str, name: str) -> str:
    if entity_type.lower() == "columns":  # catalog.schema.table.column
        return name
    return securable(entity_type, name)


_add_tag_routes(
    router,
    "/entity-tag-assignments",
    _TAGS,
    "entity_name",
    lambda r: r | {"update_time": now_iso(), "updated_by": identity.USER_NAME},
    _tag_owner,
)
_add_tag_routes(router_other, "/2.0/entity-tag-assignments", _WORKSPACE_TAGS, "entity_id", lambda record: record)

# ------------------------------------------------------------------------------- ABAC policies

_POLICIES = _records("policies", "Policy", "key")
_POLICY_FIELDS = (
    "column_mask",
    "comment",
    "deny",
    "except_principals",
    "for_securable_type",
    "governed_tags",
    "grant",
    "match_columns",
    "policy_type",
    "row_filter",
    "service",
    "to_principals",
    "when_condition",
)
_POLICY = "/policies/{securable_type}/{full_name}"


def _policy_key(securable_type: str, full_name: str, name: str = "") -> str:
    return f"{securable_type.rsplit('.', 1)[-1]}/{full_name}/{name}".lower()


def _policy_view(record: Record) -> Record:
    return {key: value for key, value in record.items() if key != "key"}


def _checked_policy(record: Record) -> Record:
    for field in ("to_principals", "for_securable_type", "policy_type"):
        if not record.get(field):
            raise invalid(f"{field} is required")
    detail = record["policy_type"].removeprefix("POLICY_TYPE_").lower()
    if detail in ("row_filter", "column_mask") and not (record.get(detail) or {}).get("function_name"):
        raise invalid(f"A policy of type {record['policy_type']} needs {detail}.function_name")
    return record


@router.post("/policies", summary="Create an attribute-based access policy")
async def create_policy(body: Record = Body(...)) -> Record:
    for field in ("name", "on_securable_type", "on_securable_fullname"):
        if not body.get(field):
            raise invalid(f"{field} is required")
    full_name = securable(body["on_securable_type"], body["on_securable_fullname"])
    record = _checked_policy(picked(body, ("name", "on_securable_type", *_POLICY_FIELDS)))
    key = _policy_key(body["on_securable_type"], full_name, body["name"])
    record |= {"key": key, "id": new_id(), "on_securable_fullname": full_name}
    return _policy_view(_POLICIES.add(stamped(record, created=True)))


@router.get(_POLICY, summary="List the policies of an object")
async def list_policies(
    securable_type: str, full_name: str, include_inherited: bool = False, page: Page = Depends()
) -> Record:
    prefixes = [_policy_key(securable_type, full_name)]
    if include_inherited:
        parts = full_name.split(".")
        for size, kind in ((1, "CATALOG"), (2, "SCHEMA")):
            if len(parts) > size:
                prefixes.append(_policy_key(kind, ".".join(parts[:size])))
    found = [_policy_view(r) for r in _POLICIES.all() if r["key"].startswith(tuple(prefixes))]
    return page.of("policies", found)


@router.get(_POLICY + "/{name}", summary="Get a policy")
async def get_policy(securable_type: str, full_name: str, name: str) -> Record:
    return _policy_view(_POLICIES.get(_policy_key(securable_type, full_name, name)))


@router.patch(_POLICY + "/{name}", summary="Update a policy")
async def update_policy(
    securable_type: str, full_name: str, name: str, body: Record = Body(...), update_mask: Optional[str] = None
) -> Record:
    record = _POLICIES.get(_policy_key(securable_type, full_name, name))
    changed = _checked_policy(masked(record, body, update_mask, _POLICY_FIELDS, whole_record=True))
    if body.get("name") and body["name"] != record["name"]:
        _POLICIES.rename(record["key"], _policy_key(securable_type, full_name, body["name"]))
        changed |= {"name": body["name"], "key": _policy_key(securable_type, full_name, body["name"])}
    return _policy_view(_POLICIES.put(stamped(changed)))


@router.delete(_POLICY + "/{name}", summary="Delete a policy")
async def delete_policy(securable_type: str, full_name: str, name: str) -> Record:
    _POLICIES.remove(_policy_key(securable_type, full_name, name))
    return {}


# --------------------------------------------------------------------------- workspace bindings

_BINDINGS = _records("bindings", "Workspace binding", "id")


def _bindings(securable_type: str, name: str) -> Record:
    kind = securable_type.rsplit(".", 1)[-1].lower()
    name = securable(kind, name)
    key = f"{kind}/{name}".lower()
    return _BINDINGS.get(key) if _BINDINGS.has(key) else {"id": key, "name": name, "bindings": []}


def _change_bindings(record: Record, add: List[Record], remove: List[Record]) -> List[Record]:
    kept = {b["workspace_id"]: b for b in record["bindings"]}
    for binding in remove:
        kept.pop(binding["workspace_id"], None)
    for binding in add:
        kept[binding["workspace_id"]] = {"binding_type": "BINDING_TYPE_READ_WRITE", **clean(binding)}
    return _BINDINGS.put(record | {"bindings": list(kept.values())})["bindings"]


@router.get("/bindings/{securable_type}/{name}", summary="List the workspaces that can use an object")
async def get_bindings(securable_type: str, name: str, page: Page = Depends()) -> Record:
    return page.of("bindings", _bindings(securable_type, name)["bindings"])


@router.patch("/bindings/{securable_type}/{name}", summary="Change the workspaces that can use an object")
async def update_bindings(securable_type: str, name: str, body: Record = Body(...)) -> Record:
    record = _bindings(securable_type, name)
    return {"bindings": _change_bindings(record, body.get("add") or [], body.get("remove") or [])}


@router.get("/workspace-bindings/catalogs/{name}", summary="List the workspaces that can use a catalog")
async def get_catalog_bindings(name: str) -> Record:
    return {"workspaces": [b["workspace_id"] for b in _bindings("catalog", name)["bindings"]]}


@router.patch("/workspace-bindings/catalogs/{name}", summary="Change the workspaces that can use a catalog")
async def update_catalog_bindings(name: str, body: Record = Body(...)) -> Record:
    changes = [
        [{"workspace_id": w} for w in body.get(field) or []] for field in ("assign_workspaces", "unassign_workspaces")
    ]
    return {"workspaces": [b["workspace_id"] for b in _change_bindings(_bindings("catalog", name), *changes)]}


# ------------------------------------------------------------------------------- system schemas

# The schemas of the catalog `system`. MiniLake has no data for them.
_SYSTEM_SCHEMAS = ("access", "billing", "compute", "information_schema", "lakeflow", "query", "storage")
_SYSTEM = "/metastores/{metastore_id}/systemschemas"
_ENABLED = _records("system_schemas", "System schema", "schema")


def _system_schema(metastore_id: str, name: str) -> str:
    _own_metastore(metastore_id)
    if name not in _SYSTEM_SCHEMAS:
        raise not_found(f"System schema '{name}' does not exist.")
    return name


def _own_metastore(metastore_id: str) -> None:
    if metastore_id != METASTORE_ID and not _METASTORES.has(metastore_id):
        raise not_found(f"Metastore '{metastore_id}' does not exist.")


@router.get(_SYSTEM, summary="List the system schemas")
async def list_system_schemas(metastore_id: str, page: Page = Depends()) -> Record:
    _own_metastore(metastore_id)

    def state(name: str) -> str:
        if name == "information_schema":
            return "MANAGED"
        return "ENABLE_COMPLETED" if _ENABLED.has(name) else "AVAILABLE"

    return page.of("schemas", [{"schema": name, "state": state(name)} for name in _SYSTEM_SCHEMAS])


@router.put(_SYSTEM + "/{name}", summary="Enable a system schema")
async def enable_system_schema(metastore_id: str, name: str, body: Optional[Record] = Body(None)) -> Record:
    """MiniLake records this. The schema gets no tables."""
    _ENABLED.put({"schema": _system_schema(metastore_id, name)})
    return {}


@router.delete(_SYSTEM + "/{name}", summary="Disable a system schema")
async def disable_system_schema(metastore_id: str, name: str) -> Record:
    _ENABLED.remove(_system_schema(metastore_id, name))
    return {}


# ---------------------------------------------------------------------------------- metastores

_METASTORES = _records("metastores", "Metastore", "metastore_id")
_METASTORE_FIELDS = (
    "delta_sharing_organization_name",
    "delta_sharing_recipient_token_lifetime_in_seconds",
    "delta_sharing_scope",
    "external_access_enabled",
    "name",
    "owner",
    "privilege_model_version",
    "storage_root_credential_id",
)


def metastore(metastore_id: str) -> Record:
    """A metastore. The one of this workspace has its built-in values, and the changes to them."""
    if metastore_id != METASTORE_ID:
        if not _METASTORES.has(metastore_id):
            raise not_found(f"Metastore '{metastore_id}' not found.")
        return _METASTORES.get(metastore_id)
    changes = _METASTORES.get(metastore_id) if _METASTORES.has(metastore_id) else {}
    return unity_catalog._metastore_info().model_dump(exclude_none=True) | changes


@router.post("/metastores", summary="Create a metastore")
async def create_metastore(body: Record = Body(...)) -> Record:
    """Create a metastore. The workspace of MiniLake keeps its own one."""
    if not body.get("name"):
        raise invalid("name is required")
    record = {
        "owner": identity.USER_NAME,
        "privilege_model_version": "1.0",
        "delta_sharing_scope": "INTERNAL",
        "cloud": "aws",
        "region": "us-east-1",
        **picked(body, ("name", "region", "storage_root", "external_access_enabled")),
        "metastore_id": new_id(),
    }
    record["global_metastore_id"] = f"{record['cloud']}:{record['region']}:{record['metastore_id']}"
    return _METASTORES.add(stamped(record, created=True))


@router.get("/metastores", summary="List the metastores")
async def list_metastores(page: Page = Depends()) -> Record:
    others = [r for r in _METASTORES.all() if r["metastore_id"] != METASTORE_ID]
    return page.of("metastores", [metastore(METASTORE_ID), *others])


@router.get("/metastore_summary", summary="Get the metastore of this workspace")
async def metastore_summary() -> Record:
    return metastore(METASTORE_ID)


@router.get("/metastores/{metastore_id}", summary="Get a metastore")
async def get_metastore(metastore_id: str) -> Record:
    return metastore(metastore_id)


@router.patch("/metastores/{metastore_id}", summary="Update a metastore")
async def update_metastore(metastore_id: str, body: Record = Body(...)) -> Record:
    current = metastore(metastore_id)
    if body.get("new_name"):
        body = body | {"name": body["new_name"]}
    return _METASTORES.put(stamped(current | picked(body, _METASTORE_FIELDS)))


@router.delete("/metastores/{metastore_id}", summary="Delete a metastore")
async def delete_metastore(metastore_id: str, force: bool = False) -> Record:
    if metastore_id == METASTORE_ID:
        raise conflict("This metastore belongs to the workspace of MiniLake, so it cannot be deleted.")
    _METASTORES.remove(metastore_id)
    return {}


_ASSIGNMENT = "/workspaces/{workspace_id}/metastore"


def _assignment() -> Record:
    default = {"metastore_id": METASTORE_ID, "default_catalog_name": unity_catalog.DEFAULT_CATALOG_NAME}
    return {**default, **_state.get("assignment", {}), "workspace_id": WORKSPACE_ID}


@router.get("/current-metastore-assignment", summary="Get the metastore assignment of this workspace")
async def current_metastore_assignment() -> Record:
    return _assignment()


@router.put(_ASSIGNMENT, summary="Assign a metastore to the workspace")
@router.patch(_ASSIGNMENT, summary="Change the metastore assignment")
async def assign_metastore(workspace_id: int, body: Record = Body(...)) -> Record:
    """MiniLake has one workspace, and that one keeps its metastore. Its default catalog can change."""
    if workspace_id not in (0, WORKSPACE_ID):
        raise not_found(f"Workspace {workspace_id} does not exist.")
    if body.get("metastore_id") not in (None, METASTORE_ID):
        raise invalid(f"The workspace of MiniLake always uses the metastore {METASTORE_ID}")
    _state["assignment"] = _state.get("assignment", {}) | picked(body, ("default_catalog_name",))
    return {}


@router.delete(_ASSIGNMENT, summary="Remove the metastore from the workspace")
async def unassign_metastore(workspace_id: int, metastore_id: str = "") -> Record:
    raise conflict("The workspace of MiniLake always has its metastore, so it cannot be removed.")


# ------------------------------------------------------------------------------ resource quotas

# The limits that Databricks publishes: parent type -> quota name -> limit.
_QUOTAS = {
    "METASTORE": {"catalog-quota": 1000, "connection-quota": 1000},
    "CATALOG": {"schema-quota": 10000},
    "SCHEMA": {"table-quota": 10000, "volume-quota": 10000, "function-quota": 10000},
}


def _quota(parent_type: str, parent: str, name: str) -> Record:
    store = name.removesuffix("-quota") + "s"
    if store == "connections":
        count = len(_CONNECTIONS.all())
    else:
        names = unity_catalog._state[store]
        count = len(names) if parent_type == "METASTORE" else sum(n.rpartition(".")[0] == parent for n in names)
    return {
        "parent_securable_type": parent_type,
        "parent_full_name": parent,
        "quota_name": name,
        "quota_count": count,
        "quota_limit": _QUOTAS[parent_type][name],
        "last_refreshed_at": now_ms(),
    }


@router.get("/resource-quotas/all-resource-quotas", summary="List the resource quotas")
async def list_quotas(page: Page = Depends()) -> Record:
    parents = {
        "METASTORE": [METASTORE_ID],
        "CATALOG": list(unity_catalog._state["catalogs"]),
        "SCHEMA": list(unity_catalog._state["schemas"]),
    }
    return page.of(
        "quotas",
        [_quota(kind, parent, name) for kind, names in parents.items() for parent in names for name in _QUOTAS[kind]],
    )


@router.get("/resource-quotas/{parent_type}/{parent}/{quota_name}", summary="Get a resource quota")
async def get_quota(parent_type: str, parent: str, quota_name: str) -> Record:
    """The count is real. MiniLake does not enforce the limit."""
    kind = parent_type.rsplit(".", 1)[-1].upper()
    if quota_name not in _QUOTAS.get(kind, {}):
        raise not_found(f"Quota '{quota_name}' of {parent_type} does not exist.")
    return {"quota_info": _quota(kind, securable(kind, parent), quota_name)}


# ------------------------------------------------------------------------------------- secrets

_SECRETS = _records("secrets", "Secret", "full_name")


def _secret_view(record: Record, value: bool = False) -> Record:
    view = {key: item for key, item in record.items() if key != "value"}
    return view | ({"value": record.get("value"), "effective_value": record.get("value")} if value else {})


@router.post("/secrets", summary="Create a Unity Catalog secret")
async def create_uc_secret(body: Record = Body(...)) -> Record:
    for field in ("catalog_name", "schema_name", "name", "value"):
        if not body.get(field):
            raise invalid(f"{field} is required")
    schema = securable("SCHEMA", f"{body['catalog_name']}.{body['schema_name']}")
    record = {
        "owner": identity.USER_NAME,
        **picked(body, ("name", "comment", "expire_time", "owner", "value")),
        **dict(zip(("catalog_name", "schema_name"), schema.split("."))),
        "full_name": f"{schema}.{body['name']}",
        "metastore_id": METASTORE_ID,
        "created_by": identity.USER_NAME,
        "updated_by": identity.USER_NAME,
    }
    record["effective_owner"] = record["owner"]
    return _secret_view(_SECRETS.add(stamped_iso(record, created=True)))


@router.get("/secrets", summary="List the secrets of a schema")
async def list_uc_secrets(
    catalog_name: Optional[str] = None, schema_name: Optional[str] = None, page: Page = Depends()
) -> Record:
    found = _SECRETS.all(catalog_name=catalog_name, schema_name=schema_name)
    return page.of("secrets", [_secret_view(r) for r in found])


@router.get("/secrets/{full_name}", summary="Get a secret")
async def get_uc_secret(full_name: str, include_value: bool = False) -> Record:
    return _secret_view(_SECRETS.get(full_name), include_value)


@router.patch("/secrets/{full_name}", summary="Update a secret")
async def update_uc_secret(full_name: str, body: Record = Body(...), update_mask: Optional[str] = None) -> Record:
    fields = ("comment", "expire_time", "owner", "value")
    record = masked(_SECRETS.get(full_name), body, update_mask, fields, whole_record=True)
    record |= {"updated_by": identity.USER_NAME, "effective_owner": record.get("owner")}
    return _secret_view(_SECRETS.put(stamped_iso(record)))


@router.delete("/secrets/{full_name}", summary="Delete a secret")
async def delete_uc_secret(full_name: str) -> Record:
    _SECRETS.remove(full_name)
    return {}


# --------------------------------------------------------------- lineage of systems outside

_LINEAGE = "/2.0/lineage-tracking/external-lineage"
_EXTERNAL = _records("external_metadata", "External metadata")
_RELATIONS = _records("external_lineage", "External lineage relationship", "key")

add_routes(
    router_other,
    "/2.0/lineage-tracking/external-metadata",
    _EXTERNAL,
    "external_metadata",
    ("columns", "description", "entity_type", "owner", "properties", "system_type", "url"),
    item="/{name}",
    required=("entity_type", "system_type"),
    defaults=lambda body: {
        "id": new_id(),
        "owner": identity.USER_NAME,
        "metastore_id": METASTORE_ID,
        "created_by": identity.USER_NAME,
        "updated_by": identity.USER_NAME,
    },
    stamp=stamped_iso,
    removed=lambda record: _RELATIONS.remove_where(
        lambda r: record["name"] in (_external_name(r["source"]), _external_name(r["target"]))
    ),
)


def _external_name(entity: Record) -> Optional[str]:
    return (entity.get("external_metadata") or {}).get("name")


def _entity_key(entity: Any) -> str:
    """One text for a table, a path, a model version or external metadata."""
    entity = clean(entity or {})
    if not entity:
        raise invalid("source and target are required")
    kind = next(iter(entity))
    if kind == "external_metadata":
        _EXTERNAL.get(entity[kind].get("name"))
    return f"{kind}:{'/'.join(str(v) for _, v in sorted(clean(entity[kind]).items()))}".lower()


def _relation_key(body: Record) -> str:
    return f"{_entity_key(body.get('source'))}>{_entity_key(body.get('target'))}"


def _relation_view(record: Record) -> Record:
    return {name: value for name, value in record.items() if name != "key"}


@router_other.post(_LINEAGE, summary="Create an external lineage relationship")
async def create_external_lineage(body: Record = Body(...)) -> Record:
    record = {"id": new_id(), "key": _relation_key(body), **picked(body, ("columns", "properties", "source", "target"))}
    return _relation_view(_RELATIONS.add(record))


@router_other.patch(_LINEAGE, summary="Update an external lineage relationship")
async def update_external_lineage(body: Record = Body(...), update_mask: Optional[str] = None) -> Record:
    record = _RELATIONS.get(_relation_key(body))
    return _relation_view(_RELATIONS.put(masked(record, body, update_mask, ("columns", "properties"), True)))


def _nested(query: Any, root: str) -> Record:
    """The object that a query string holds, as in `object_info.table.name=main.sales.orders`."""
    found: Record = {}
    for name, value in query.items():
        first, *path = name.split(".")
        if first == root and path:
            target = found
            for part in path[:-1]:
                target = target.setdefault(part, {})
            target[path[-1]] = value
    return found


@router_other.delete(_LINEAGE, summary="Delete an external lineage relationship")
async def delete_external_lineage(request: Request) -> Record:
    _RELATIONS.remove(_relation_key(_nested(request.query_params, "external_lineage_relationship")))
    return {}


@router_other.get(_LINEAGE, summary="List the external lineage of an object")
async def list_external_lineage(request: Request, lineage_direction: str, page: Page = Depends()) -> Record:
    here, there = ("target", "source") if lineage_direction.endswith("UPSTREAM") else ("source", "target")
    key = _entity_key(_nested(request.query_params, "object_info"))
    found = []
    for record in _RELATIONS.all():
        if _entity_key(record[here]) == key:
            kind, entity = next(iter(clean(record[there]).items()))
            info = {"table": "table_info", "path": "file_info", "model_version": "model_info"}.get(kind, f"{kind}_info")
            lineage = {name: record[name] for name in ("id", "columns", "properties") if name in record}
            lineage |= {"source": record["source"], "target": record["target"]}
            found.append({info: entity, "external_lineage_info": lineage})
    return page.of("external_lineage_relationships", found)


# ------------------------------------------------------------------------ requests for access

_DESTINATIONS = _records("access_destinations", "Access request destination", "key")


def _destinations_key(securable_type: str, full_name: str) -> str:
    return f"{securable_type.rsplit('.', 1)[-1]}/{full_name}".lower()


@router_other.get("/3.0/rfa/destinations/{securable_type}/{full_name}", summary="Get where access requests go")
async def get_access_destinations(securable_type: str, full_name: str) -> Record:
    key = _destinations_key(securable_type, full_name)
    default = {"destinations": [], "are_any_destinations_hidden": False}
    record = _DESTINATIONS.get(key) if _DESTINATIONS.has(key) else default
    item = {"type": securable_type.rsplit(".", 1)[-1].upper(), "full_name": full_name}
    names = {"securable": item, "securable_type": item["type"], "full_name": full_name}
    return {**names, "destination_source_securable": item, **{k: v for k, v in record.items() if k != "key"}}


@router_other.patch("/3.0/rfa/destinations", summary="Change where access requests go")
async def update_access_destinations(body: Record = Body(...), update_mask: Optional[str] = None) -> Record:
    """MiniLake stores the destinations. It sends no message."""
    item = body.get("securable") or {}
    if not item.get("type") or not item.get("full_name"):
        raise invalid("securable.type and securable.full_name are required")
    name = securable(item["type"], item["full_name"])
    key = _destinations_key(item["type"], name)
    current = _DESTINATIONS.get(key) if _DESTINATIONS.has(key) else {"key": key}
    _DESTINATIONS.put(masked(current, body, update_mask, ("destinations", "url_configuration"), whole_record=True))
    return await get_access_destinations(item["type"], name)


@router_other.post("/3.0/rfa/requests", summary="Ask for access")
async def create_access_requests(body: Record = Body(...)) -> Record:
    """Each answer shows the request. Nobody gets it: MiniLake has one user, and no access control."""
    requests = body.get("requests") or []
    if not requests:
        raise invalid("requests is required")
    responses = []
    for wanted in requests:
        items = [p.get("securable") or {} for p in wanted.get("securable_permissions") or []]
        for item in items:
            securable(item.get("type"), item.get("full_name") or "")
        on_behalf_of = wanted.get("behalf_of") or {"id": identity.USER_NAME, "principal_type": "USER_PRINCIPAL"}
        destinations = [await get_access_destinations(item["type"], item["full_name"]) for item in items]
        responses.append({"behalf_of": on_behalf_of, "request_destinations": destinations})
    return {"responses": responses}


# ---------------------------------------------------------------------- quality monitors (v2)

_QUALITY = _records("quality_monitors", "Quality monitor", "key")
_QUALITY_PATH = "/2.0/quality-monitors"


def _quality_view(record: Record) -> Record:
    return {key: value for key, value in record.items() if key != "key"}


@router_other.post(_QUALITY_PATH, summary="Create a quality monitor")
async def create_quality_monitor(body: Record = Body(...)) -> Record:
    """MiniLake stores the monitor. It does not look for anomalies."""
    if not body.get("object_type") or not body.get("object_id"):
        raise invalid("object_type and object_id are required")
    record = picked(body, ("object_type", "object_id", "anomaly_detection_config"))
    return _quality_view(_QUALITY.add(record | {"key": f"{body['object_type']}/{body['object_id']}".lower()}))


@router_other.get(_QUALITY_PATH, summary="List the quality monitors")
async def list_quality_monitors(page: Page = Depends()) -> Record:
    return page.of("quality_monitors", [_quality_view(r) for r in _QUALITY.all()])


@router_other.get(_QUALITY_PATH + "/{object_type}/{object_id}", summary="Get a quality monitor")
async def get_quality_monitor(object_type: str, object_id: str) -> Record:
    return _quality_view(_QUALITY.get(f"{object_type}/{object_id}"))


@router_other.put(_QUALITY_PATH + "/{object_type}/{object_id}", summary="Replace a quality monitor")
async def update_quality_monitor(object_type: str, object_id: str, body: Record = Body(...)) -> Record:
    record = _QUALITY.get(f"{object_type}/{object_id}")
    return _quality_view(_QUALITY.put(record | {"anomaly_detection_config": body.get("anomaly_detection_config")}))


@router_other.delete(_QUALITY_PATH + "/{object_type}/{object_id}", summary="Delete a quality monitor")
async def delete_quality_monitor(object_type: str, object_id: str) -> Record:
    _QUALITY.remove(f"{object_type}/{object_id}")
    return {}
