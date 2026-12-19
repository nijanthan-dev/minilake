"""Storage credentials, service credentials and external locations of Unity Catalog.

These are records. MiniLake never opens a connection to a cloud account, so it checks the shape
of a request and not whether a role or a bucket exists. `validate` says so with the result SKIP.
"""

import re
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, Body

from minilake import external_tables
from minilake.models.unity_catalog import TemporaryCredentials
from minilake.services import grants, identity, unity_catalog
from minilake.services.accounts.store import clean, conflict, invalid, new_id, not_found, now_ms
from minilake.services.unity_catalog import METASTORE_ID

router = APIRouter(prefix="/api/2.1/unity-catalog", tags=["uc_storage"])

Record = Dict[str, Any]

# A storage credential and a service credential are one kind of object on Databricks, with a
# different `purpose`. The keys are lowercase, because names ignore case.
_state: Dict[str, Dict[str, Record]] = {"credentials": {}, "external_locations": {}}

# How each type of credential is checked: the fields it needs, and the secret it must not give back.
_TYPES: Dict[str, Tuple[Tuple[str, ...], Optional[str]]] = {
    "aws_iam_role": (("role_arn",), None),
    "azure_managed_identity": (("access_connector_id",), None),
    "azure_service_principal": (("directory_id", "application_id", "client_secret"), "client_secret"),
    "databricks_gcp_service_account": ((), None),
    "cloudflare_api_token": (("account_id", "access_key_id", "secret_access_key"), "secret_access_key"),
}
# The role that Databricks publishes, with which Unity Catalog assumes the role of a customer.
_UNITY_CATALOG_ROLE = "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL"
_URL = re.compile(r"(s3|s3a|abfss|gs|r2|file)://\S+|/\S*")
_NAME = re.compile(r"[^\s./\x00-\x1f\x7f]{1,255}")
_COMMON = ("name", "comment", "read_only", "owner", "isolation_mode")
_LOCATION = (
    *_COMMON,
    "url",
    "credential_name",
    "fallback",
    "encryption_details",
    "enable_file_events",
    "file_event_queue",
)


def _touched(record: Record, created: bool = False) -> Record:
    stamp = {"updated_at": now_ms(), "updated_by": identity.USER_NAME}
    if created:
        stamp |= {"created_at": stamp["updated_at"], "created_by": identity.USER_NAME}
    return record | stamp


def _find(store: str, name: str, label: str) -> Record:
    record = _state[store].get(name.lower())
    if record is None:
        raise not_found(f"{label} '{name}' does not exist.")
    return record


def _claim_name(store: str, name: Optional[str], label: str) -> str:
    if not name:
        raise invalid("name is required")
    if not _NAME.fullmatch(name):
        raise invalid(f"'{name}' is not a valid name: no spaces, periods or slashes, and 255 characters at most")
    if name.lower() in _state[store]:
        raise conflict(f"{label} '{name}' already exists", code=f"{label.upper().replace(' ', '_')}_ALREADY_EXISTS")
    return name


def _rename(store: str, record: Record, new_name: Optional[str], label: str, securable: str) -> Record:
    if not new_name or new_name == record["name"]:
        return record
    if new_name.lower() != record["name"].lower():
        _claim_name(store, new_name, label)
    del _state[store][record["name"].lower()]
    grants.rename_grants(securable, record["name"], new_name)
    return record | {"name": new_name}


# ------------------------------------------------------------------------------ credentials


def _credential_type(body: Record, current: Record) -> Record:
    given = [kind for kind in _TYPES if body.get(kind) is not None]
    if not given:
        if current:
            return {}
        raise invalid(f"A credential needs one of {', '.join(_TYPES)}")
    if len(given) > 1:
        raise invalid(f"A credential has one type, but the request has {' and '.join(given)}")
    kind = given[0]
    fields = clean(body[kind])
    required, secret = _TYPES[kind]
    if missing := [field for field in required if not fields.get(field)]:
        raise invalid(f"{kind}.{missing[0]} is required")
    fields.pop(secret, None)
    before = current.get(kind, {})
    if kind == "aws_iam_role":
        fields = {"role_arn": fields["role_arn"], "unity_catalog_iam_arn": _UNITY_CATALOG_ROLE}
        fields["external_id"] = before.get("external_id") or METASTORE_ID
    elif kind in ("azure_managed_identity", "databricks_gcp_service_account"):
        fields["credential_id"] = before.get("credential_id") or new_id()
        if kind == "databricks_gcp_service_account":
            fields["email"] = f"uc-{fields['credential_id'][:8]}@minilake.example"
    return {**dict.fromkeys(_TYPES), kind: fields}


def _create_credential(body: Record, purpose: str) -> Record:
    name = _claim_name("credentials", body.get("name"), "Storage credential")
    record = {
        "owner": identity.USER_NAME,
        "read_only": False,
        "isolation_mode": "ISOLATION_MODE_OPEN",
        **clean({field: body.get(field) for field in _COMMON}),
        **_credential_type(body, {}),
        "id": new_id(),
        "metastore_id": METASTORE_ID,
        "purpose": purpose,
        "used_for_managed_storage": False,
    }
    return _store_credential(_touched(record, created=True), name)


def _store_credential(record: Record, name: str) -> Record:
    record = clean(record) | {"name": name, "full_name": name}
    _state["credentials"][name.lower()] = record
    return record


def _credential(name: str, purpose: Optional[str] = None) -> Record:
    record = _find("credentials", name, "Storage credential" if purpose == "STORAGE" else "Credential")
    if purpose and record["purpose"] != purpose:
        raise not_found(f"Storage credential '{name}' does not exist.")
    return record


def _locations_of(credential: Record) -> List[Record]:
    return [
        x for x in _state["external_locations"].values() if x["credential_name"].lower() == credential["name"].lower()
    ]


def _update_credential(name: str, body: Record, purpose: Optional[str] = None) -> Record:
    current = _credential(name, purpose)
    changes = clean({field: body.get(field) for field in _COMMON if field != "name"}) | _credential_type(body, current)
    locations = _locations_of(current)
    renamed = _rename("credentials", current, body.get("new_name"), "Storage credential", "STORAGE_CREDENTIAL")
    for location in locations:
        location["credential_name"] = renamed["name"]
    return _store_credential(_touched(renamed | changes), renamed["name"])


def _delete_credential(name: str, force: bool, purpose: Optional[str] = None) -> Record:
    record = _credential(name, purpose)
    used = _locations_of(record)
    if used and not force:
        raise invalid(f"Storage credential '{name}' has {len(used)} dependent external location(s). Use force.")
    del _state["credentials"][record["name"].lower()]
    unity_catalog._delete_grants(record["name"], "STORAGE_CREDENTIAL")
    return {}


def _storage_view(record: Record) -> Record:
    return {key: value for key, value in record.items() if key != "purpose"}


@router.post("/storage-credentials")
async def create_storage_credential(body: Record = Body(...)) -> Record:
    return _storage_view(_create_credential(body, "STORAGE"))


@router.get("/storage-credentials")
async def list_storage_credentials() -> Record:
    found = [_storage_view(c) for c in _state["credentials"].values() if c["purpose"] == "STORAGE"]
    return {"storage_credentials": found}


@router.get("/storage-credentials/{name}")
async def get_storage_credential(name: str) -> Record:
    return _storage_view(_credential(name, "STORAGE"))


@router.patch("/storage-credentials/{name}")
async def update_storage_credential(name: str, body: Record = Body(...)) -> Record:
    return _storage_view(_update_credential(name, body, "STORAGE"))


@router.delete("/storage-credentials/{name}")
async def delete_storage_credential(name: str, force: bool = False) -> Record:
    return _delete_credential(name, force, "STORAGE")


@router.post("/credentials")
async def create_credential(body: Record = Body(...)) -> Record:
    purpose = body.get("purpose") or "SERVICE"
    if purpose not in ("SERVICE", "STORAGE"):
        raise invalid(f"purpose is SERVICE or STORAGE, not '{purpose}'")
    return _create_credential(body, purpose)


@router.get("/credentials")
async def list_credentials(purpose: Optional[str] = None) -> Record:
    return {"credentials": [c for c in _state["credentials"].values() if purpose in (None, c["purpose"])]}


@router.get("/credentials/{name}")
async def get_credential(name: str) -> Record:
    return _credential(name)


@router.patch("/credentials/{name}")
async def update_credential(name: str, body: Record = Body(...)) -> Record:
    return _update_credential(name, body)


@router.delete("/credentials/{name}")
async def delete_credential(name: str, force: bool = False) -> Record:
    return _delete_credential(name, force)


@router.post("/validate-storage-credentials")
async def validate_storage_credential(body: Record = Body(...)) -> Record:
    if name := body.get("external_location_name"):
        _find("external_locations", name, "External location")
    elif not body.get("url"):
        raise invalid("url or external_location_name is required")
    elif name := body.get("storage_credential_name"):
        _credential(name, "STORAGE")
    else:
        _credential_type(body, {})
    message = "minilake does not connect to cloud storage, so it did not check this"
    operations = ("READ", "LIST") if body.get("read_only") else ("READ", "LIST", "WRITE", "DELETE")
    return {
        "isDir": True,
        "results": [{"operation": name, "result": "SKIP", "message": message} for name in operations],
    }


@router.post("/validate-credentials")
async def validate_credential(body: Record = Body(...)) -> Record:
    """The newer route, for both kinds of credential. It answers SKIP for the same reason."""
    if name := body.get("credential_name"):
        _credential(name)
    elif name := body.get("external_location_name"):
        _find("external_locations", name, "External location")
    else:
        _credential_type(body, {})
    message = "minilake does not connect to a cloud account, so it did not check this"
    return {"isDir": False, "results": [{"result": "SKIP", "message": message}]}


@router.post("/temporary-service-credentials")
async def generate_temporary_service_credential(body: Record = Body(...)) -> TemporaryCredentials:
    """There is no cloud account, so the answer has no key. An unknown credential is an error."""
    record = _credential(body.get("credential_name"))
    if record["purpose"] != "SERVICE":
        raise invalid(f"Credential '{record['name']}' is for storage, not for a service.")
    return TemporaryCredentials()


# ----------------------------------------------------------------------- external locations


def _inside(path: str, folder: str) -> bool:
    def plain(url: str) -> str:  # a local folder can be a path or a file:// URL
        return str(external_tables.local_path(url) or url).rstrip("/") + "/"

    return plain(path).startswith(plain(folder))


def _checked_url(url: Optional[str], own_name: str) -> str:
    if not url or not _URL.fullmatch(url):
        raise invalid(f"'{url or ''}' is not a storage URL, such as s3://bucket/folder")
    for other in _state["external_locations"].values():
        if other["name"].lower() != own_name.lower() and (_inside(url, other["url"]) or _inside(other["url"], url)):
            raise invalid(
                f"LOCATION_OVERLAP: Input path url '{url}' overlaps with the external location '{other['name']}'"
            )
    return url


def _store_location(record: Record) -> Record:
    credential = _credential(record.get("credential_name") or "", "STORAGE")
    record = clean(record) | {
        "url": _checked_url(record.get("url"), record["name"]),
        "credential_name": credential["name"],
        "credential_id": credential["id"],
    }
    _state["external_locations"][record["name"].lower()] = record
    return record


@router.post("/external-locations")
async def create_external_location(body: Record = Body(...)) -> Record:
    _claim_name("external_locations", body.get("name"), "External location")
    if not body.get("credential_name"):
        raise invalid("credential_name is required")
    record = {
        "owner": identity.USER_NAME,
        "read_only": False,
        "fallback": False,
        "isolation_mode": "ISOLATION_MODE_OPEN",
        **clean({field: body.get(field) for field in _LOCATION}),
        "metastore_id": METASTORE_ID,
    }
    return _store_location(_touched(record, created=True))


@router.get("/external-locations")
async def list_external_locations() -> Record:
    return {"external_locations": list(_state["external_locations"].values())}


@router.get("/external-locations/{name}")
async def get_external_location(name: str) -> Record:
    return _find("external_locations", name, "External location")


@router.patch("/external-locations/{name}")
async def update_external_location(name: str, body: Record = Body(...)) -> Record:
    current = _find("external_locations", name, "External location")
    changed = current | clean({field: body.get(field) for field in _LOCATION if field != "name"})
    # Everything is checked before the rename, so an error leaves the record as it was.
    _credential(changed["credential_name"], "STORAGE")
    _checked_url(changed["url"], current["name"])
    _rename("external_locations", current, body.get("new_name"), "External location", "EXTERNAL_LOCATION")
    return _store_location(_touched(changed | {"name": body.get("new_name") or current["name"]}))


@router.delete("/external-locations/{name}")
async def delete_external_location(name: str, force: bool = False) -> Record:
    record = _find("external_locations", name, "External location")
    used = [
        full_name
        for store in ("tables", "volumes")
        for full_name, item in unity_catalog._state[store].items()
        if "EXTERNAL" in (item.get("table_type"), item.get("volume_type"))
        and _inside(item.get("storage_location") or "", record["url"])
    ]
    if used and not force:
        raise invalid(f"External location '{name}' is used by {', '.join(sorted(used)[:5])}. Use force to delete it.")
    del _state["external_locations"][record["name"].lower()]
    unity_catalog._delete_grants(record["name"], "EXTERNAL_LOCATION")
    return {}


# -------------------------------------------------------------------------------------- SQL

_N = r"(`[^`]+`|[\w-]+)"
_KIND = r"(EXTERNAL\s+LOCATION|STORAGE\s+CREDENTIAL)"
_TEXT = r"'((?:[^'\\]|\\.|'')*)'"


def _statement(pattern: str) -> "re.Pattern":
    return re.compile(rf"\s*{pattern}\s*;?\s*".replace(" ", r"\s+"), re.IGNORECASE | re.DOTALL)


_CREATE = _statement(
    rf"CREATE EXTERNAL LOCATION(\s+IF NOT EXISTS)? {_N} URL\s*{_TEXT}"
    rf"\s*WITH\s*\(\s*(?:STORAGE )?CREDENTIAL {_N}\s*\)(?:\s*COMMENT\s*{_TEXT})?"
)
_SHOW = _statement(rf"SHOW {_KIND}S")
_DESCRIBE = _statement(rf"(?:DESCRIBE|DESC) {_KIND}(?:\s+EXTENDED)? {_N}")
_DROP = _statement(rf"DROP {_KIND}(\s+IF EXISTS)? {_N}(\s+FORCE)?")
_ALTER = _statement(
    rf"ALTER {_KIND} {_N} (?:(RENAME TO|OWNER TO|SET OWNER TO|SET STORAGE CREDENTIAL) {_N}|SET URL\s*{_TEXT}(?:\s+FORCE)?)"
)
_FIELDS = {"EXTERNAL LOCATION": ("name", "url", "comment"), "STORAGE CREDENTIAL": ("name", "comment")}
_DETAILS = ("name", "url", "credential_name", "owner", "created_by", "created_at", "read_only", "comment")


def _is_location(kind: str) -> bool:
    return kind.upper().startswith("EXTERNAL")


async def run_sql(sql: str) -> Optional[Tuple[List[str], List[List[Any]]]]:
    """Run a statement about external locations or storage credentials. None: it is another statement."""

    def name(identifier: str) -> str:
        return identifier.strip("`")

    def text(literal: Optional[str]) -> Optional[str]:
        return literal and re.sub(r"\\(.)|'(')", lambda m: m[1] or m[2], literal)

    if match := _CREATE.fullmatch(sql):
        exists, location, url, credential, comment = match.groups()
        if not (exists and name(location).lower() in _state["external_locations"]):
            await create_external_location(
                {
                    "name": name(location),
                    "url": text(url),
                    "credential_name": name(credential),
                    "comment": text(comment),
                }
            )
        return [], []
    if match := _SHOW.fullmatch(sql):
        location = _is_location(match[1])
        fields = _FIELDS["EXTERNAL LOCATION" if location else "STORAGE CREDENTIAL"]
        records = _state["external_locations" if location else "credentials"].values()
        shown = [r for r in records if r.get("purpose") != "SERVICE"]
        return list(fields), [[r.get(field) for field in fields] for r in sorted(shown, key=lambda r: r["name"])]
    if match := _DESCRIBE.fullmatch(sql):
        get = get_external_location if _is_location(match[1]) else get_storage_credential
        record = await get(name(match[2]))
        fields = [field for field in _DETAILS if field in record]
        return fields, [[record[field] for field in fields]]
    if match := _DROP.fullmatch(sql):
        kind, exists, target, force = match.groups()
        store = "external_locations" if _is_location(kind) else "credentials"
        if not (exists and name(target).lower() not in _state[store]):
            delete = delete_external_location if _is_location(kind) else delete_storage_credential
            await delete(name(target), bool(force))
        return [], []
    if match := _ALTER.fullmatch(sql):
        kind, target, action, value, url = match.groups()
        action = " ".join((action or "").upper().split())
        field = {"RENAME TO": "new_name", "SET STORAGE CREDENTIAL": "credential_name", "": "url"}.get(action, "owner")
        if not _is_location(kind) and field in ("credential_name", "url"):
            return None
        update = update_external_location if _is_location(kind) else update_storage_credential
        await update(name(target), {field: text(url) if value is None else name(value)})
        return [], []
    return None


# ------------------------------------------------------------------------------------ state


async def reset() -> None:
    """Forget every credential and location."""
    for store in _state.values():
        store.clear()
