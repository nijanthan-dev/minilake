"""Account settings, the preferences of a user, and account IP access lists.

Databricks has two settings APIs. The first has one route for each setting, with an etag.
The second takes any setting by name. A setting is stored and changes nothing in minilake.
"""

import base64
import ipaddress
from typing import Any, Dict, List, Optional

from fastapi import APIRouter

from minilake.models.accounts import IpAccessListRequest, ReplaceIpAccessListRequest, UpdateSettingRequest
from minilake.services import scim
from minilake.services.accounts.store import (
    ACCOUNT,
    ACCOUNT_V21,
    Account,
    Kind,
    Record,
    account,
    add_read_routes,
    clean,
    conflict,
    get_record,
    invalid,
    masked,
    new_id,
    not_found,
    now_ms,
    put_record,
)

router = APIRouter()

# ------------------------------------------------------------------ settings with an etag

# Route name -> the field that holds the value, and the value before anybody sets it.
_SETTINGS: Dict[str, Any] = {
    "shield_csp_enablement_ac": ("csp_enablement_account", {"is_enforced": False}),
    "shield_esm_enablement_ac": ("esm_enablement_account", {"is_enforced": False}),
    "disable_legacy_features": ("disable_legacy_features", {"value": False}),
    "acct_ip_acl_enable": ("acct_ip_acl_enable", {"value": True}),
    "dcp_acct_enable": ("personal_compute", {"value": "ON"}),
    "llm_proxy_partner_powered": ("boolean_val", {"value": True}),
    "llm_proxy_partner_powered_enforce": ("boolean_val", {"value": False}),
}
_SETTING = ACCOUNT + "/settings/types/{setting}/names/default"


def _setting(acct: Account, setting: str) -> Record:
    if setting not in _SETTINGS:
        raise not_found(f"Setting {setting} does not exist.")
    field, default = _SETTINGS[setting]
    return acct["settings"].setdefault(setting, {"version": 0, field: default})


def _etag(setting: str, stored: Record) -> str:
    return base64.b64encode(f"{setting}:{stored['version']}".encode()).decode()


def _setting_view(setting: str, stored: Record) -> Record:
    field = _SETTINGS[setting][0]
    return {field: stored[field], "etag": _etag(setting, stored), "setting_name": "default"}


def _require_etag(setting: str, stored: Record, etag: Optional[str]) -> None:
    current = _etag(setting, stored)
    if etag != current:
        raise conflict(f"The etag of setting {setting} is not the current one. Read it again.", etag=current)


@router.get(_SETTING, response_model=None)
async def get_setting(account_id: str, setting: str) -> Record:
    return _setting_view(setting, _setting(account(account_id), setting))


@router.patch(_SETTING, response_model=None)
async def update_setting(account_id: str, setting: str, req: UpdateSettingRequest) -> Record:
    """Change a setting. The body needs the current etag, and a 409 tells which one that is."""
    stored = _setting(account(account_id), setting)
    _require_etag(setting, stored, req.setting.get("etag"))
    field = _SETTINGS[setting][0]
    value = masked({field: stored[field]}, req.setting, req.field_mask, {field}).get(field)
    if not value:
        raise invalid(f"{field} is required")
    # A client leaves out a value that is false.
    default = {k: False for k in ("value", "is_enforced") if isinstance(_SETTINGS[setting][1].get(k), bool)}
    stored.update({"version": stored["version"] + 1, field: default | value})
    return _setting_view(setting, stored)


@router.delete(_SETTING, response_model=None)
async def delete_setting(account_id: str, setting: str, etag: Optional[str] = None) -> Record:
    """Go back to the default value."""
    stored = _setting(account(account_id), setting)
    if etag:
        _require_etag(setting, stored, etag)
    field, default = _SETTINGS[setting]
    stored.update({"version": stored["version"] + 1, field: default})
    return {"etag": _etag(setting, stored)}


# ----------------------------------------------------------------------- settings by name


def _values(body: Record) -> Record:
    """The value of a setting: one field such as `boolean_val`, the name of which is its type."""
    values = {k: v for k, v in body.items() if v is not None and k not in ("name", "user_id")}
    values = {k: v for k, v in values.items() if not k.startswith("effective_")}
    if len(values) != 1:
        raise invalid("Give exactly one value, for example boolean_val.")
    return values


def _named_view(name: str, values: Record) -> Record:
    return {"name": name, **values, **{f"effective_{k}": v for k, v in values.items()}}


def _metadata(stored: Dict[str, Record]) -> Dict[str, List[Record]]:
    """The settings that somebody set. minilake does not have the list that Databricks has."""
    return {"settings_metadata": [{"name": n, "type": next(iter(v))} for n, v in stored.items()]}


def _named(stored: Dict[str, Record], name: str) -> Record:
    if name not in stored:
        raise not_found(f"Setting {name} is not set.")
    return _named_view(name, stored[name])


@router.get(ACCOUNT_V21 + "/settings-metadata", response_model=None)
async def list_settings_metadata(account_id: str) -> Dict[str, List[Record]]:
    return _metadata(account(account_id)["settings_v2"])


@router.get(ACCOUNT_V21 + "/settings/{name}", response_model=None)
async def get_named_setting(account_id: str, name: str) -> Record:
    return _named(account(account_id)["settings_v2"], name)


@router.patch(ACCOUNT_V21 + "/settings/{name}", response_model=None)
async def set_named_setting(account_id: str, name: str, body: Dict[str, Any]) -> Record:
    account(account_id)["settings_v2"][name] = _values(body)
    return await get_named_setting(account_id, name)


def _preferences(account_id: str, user_id: str) -> Dict[str, Record]:
    acct = account(account_id)
    scim._get_or_404(acct["scim"], "Users", user_id)
    return acct["user_preferences"].setdefault(user_id, {})


@router.get(ACCOUNT_V21 + "/users/{user_id}/settings-metadata", response_model=None)
async def list_preferences_metadata(account_id: str, user_id: str) -> Dict[str, List[Record]]:
    return _metadata(_preferences(account_id, user_id))


@router.get(ACCOUNT_V21 + "/users/{user_id}/settings/{name}", response_model=None)
async def get_preference(account_id: str, user_id: str, name: str) -> Record:
    return _named(_preferences(account_id, user_id), name) | {"user_id": user_id}


@router.patch(ACCOUNT_V21 + "/users/{user_id}/settings/{name}", response_model=None)
async def set_preference(account_id: str, user_id: str, name: str, body: Dict[str, Any]) -> Record:
    _preferences(account_id, user_id)[name] = _values(body)
    return await get_preference(account_id, user_id, name)


# ----------------------------------------------------------------------- IP access lists

_IP_LISTS = Kind("ip_access_lists", "list_id", "IP access list")
_IP_PATH = ACCOUNT + "/ip-access-lists"


def _store_ip_list(acct: Account, fields: Record) -> Record:
    addresses = fields.get("ip_addresses") or []
    for address in addresses:
        try:
            ipaddress.ip_network(address, strict=False)
        except ValueError:
            raise invalid(f"{address!r} is not an IP address or a CIDR range") from None
    fields |= {"ip_addresses": addresses, "address_count": len(addresses), "updated_at": now_ms()}
    return put_record(acct, _IP_LISTS, fields["list_id"], fields)


@router.post(_IP_PATH, response_model=None)
async def create_ip_list(account_id: str, req: IpAccessListRequest) -> Dict[str, Record]:
    fields = {**clean(req), "list_id": new_id(), "enabled": True, "created_at": now_ms()}
    return {"ip_access_list": _store_ip_list(account(account_id), fields)}


@router.put(_IP_PATH + "/{record_id}")
async def replace_ip_list(account_id: str, record_id: str, req: ReplaceIpAccessListRequest) -> dict:
    acct = account(account_id)
    current = get_record(acct, _IP_LISTS, record_id)
    _store_ip_list(acct, {**clean(req), "list_id": record_id, "created_at": current["created_at"]})
    return {}


@router.patch(_IP_PATH + "/{record_id}")
async def update_ip_list(account_id: str, record_id: str, body: Dict[str, Any]) -> dict:
    acct = account(account_id)
    fields = ("label", "list_type", "ip_addresses", "enabled")
    _store_ip_list(acct, masked(get_record(acct, _IP_LISTS, record_id), body, None, fields))
    return {}


add_read_routes(router, _IP_PATH, _IP_LISTS, list_key="ip_access_lists", item_key="ip_access_list")
