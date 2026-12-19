"""Account settings, the preferences of a user, and account IP access lists.

Databricks has two settings APIs. The first has one route for each setting, with an etag.
The second takes any setting by name. A setting is stored and changes nothing in minilake.
"""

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
    get_record,
    masked,
    new_id,
    now_ms,
    put_record,
)
from minilake.services.setting_types import SettingTypes, named_metadata, named_setting, named_value
from minilake.services.workspace_admin import check_ip_addresses

router = APIRouter()

# ------------------------------------------------------------------ settings with an etag

_SETTINGS = SettingTypes(
    {
        "shield_csp_enablement_ac": ("csp_enablement_account", {"is_enforced": False}),
        "shield_esm_enablement_ac": ("esm_enablement_account", {"is_enforced": False}),
        "disable_legacy_features": ("disable_legacy_features", {"value": False}),
        "acct_ip_acl_enable": ("acct_ip_acl_enable", {"value": True}),
        "dcp_acct_enable": ("personal_compute", {"value": "ON"}),
        "llm_proxy_partner_powered": ("boolean_val", {"value": True}),
        "llm_proxy_partner_powered_enforce": ("boolean_val", {"value": False}),
    }
)
_SETTING = ACCOUNT + "/settings/types/{setting}/names/default"


@router.get(_SETTING, response_model=None)
async def get_setting(account_id: str, setting: str) -> Record:
    return _SETTINGS.view(account(account_id)["settings"], setting)


@router.patch(_SETTING, response_model=None)
async def update_setting(account_id: str, setting: str, req: UpdateSettingRequest) -> Record:
    """Change a setting. The body needs the current etag, and a 409 tells which one that is."""
    return _SETTINGS.update(account(account_id)["settings"], setting, req.setting, req.field_mask)


@router.delete(_SETTING, response_model=None)
async def delete_setting(account_id: str, setting: str, etag: Optional[str] = None) -> Record:
    """Go back to the default value."""
    return _SETTINGS.delete(account(account_id)["settings"], setting, etag)


# ----------------------------------------------------------------------- settings by name


@router.get(ACCOUNT_V21 + "/settings-metadata", response_model=None)
async def list_settingsnamed_metadata(account_id: str) -> Dict[str, List[Record]]:
    return named_metadata(account(account_id)["settings_v2"])


@router.get(ACCOUNT_V21 + "/settings/{name}", response_model=None)
async def get_named_setting(account_id: str, name: str) -> Record:
    return named_setting(account(account_id)["settings_v2"], name)


@router.patch(ACCOUNT_V21 + "/settings/{name}", response_model=None)
async def set_named_setting(account_id: str, name: str, body: Dict[str, Any]) -> Record:
    account(account_id)["settings_v2"][name] = named_value(body)
    return await get_named_setting(account_id, name)


def _preferences(account_id: str, user_id: str) -> Dict[str, Record]:
    acct = account(account_id)
    scim.get_principal(acct["scim"], "Users", user_id)
    return acct["user_preferences"].setdefault(user_id, {})


@router.get(ACCOUNT_V21 + "/users/{user_id}/settings-metadata", response_model=None)
async def list_preferencesnamed_metadata(account_id: str, user_id: str) -> Dict[str, List[Record]]:
    return named_metadata(_preferences(account_id, user_id))


@router.get(ACCOUNT_V21 + "/users/{user_id}/settings/{name}", response_model=None)
async def get_preference(account_id: str, user_id: str, name: str) -> Record:
    return named_setting(_preferences(account_id, user_id), name) | {"user_id": user_id}


@router.patch(ACCOUNT_V21 + "/users/{user_id}/settings/{name}", response_model=None)
async def set_preference(account_id: str, user_id: str, name: str, body: Dict[str, Any]) -> Record:
    _preferences(account_id, user_id)[name] = named_value(body)
    return await get_preference(account_id, user_id, name)


# ----------------------------------------------------------------------- IP access lists

_IP_LISTS = Kind("ip_access_lists", "list_id", "IP access list")
_IP_PATH = ACCOUNT + "/ip-access-lists"


def _store_ip_list(acct: Account, fields: Record) -> Record:
    addresses = check_ip_addresses(fields.get("ip_addresses"))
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
    changed = masked(get_record(acct, _IP_LISTS, record_id), body, None, fields)
    scim.validated(ReplaceIpAccessListRequest, changed)
    _store_ip_list(acct, changed)
    return {}


add_read_routes(router, _IP_PATH, _IP_LISTS, list_key="ip_access_lists", item_key="ip_access_list")
