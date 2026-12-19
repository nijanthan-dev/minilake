"""The settings of the workspace, for `w.settings` and `w.workspace_settings_v2`.

A setting is stored and changes nothing in minilake. The older settings without a type are in
`workspace_admin.py` (`workspace-conf`).
"""

from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body

from minilake.models.accounts import UpdateSettingRequest
from minilake.services.accounts.store import Record
from minilake.services.setting_types import SettingTypes, named_metadata, named_setting, named_value

router = APIRouter(tags=["workspace_settings"])

_state: Dict[str, Dict[str, Record]] = {"types": {}, "named": {}}

_NOTEBOOK = ("enable-export-notebook", "enable-notebook-table-clipboard", "enable-results-downloading")
_SETTINGS = SettingTypes(
    {
        "aibi_dash_embed_ws_acc_policy": (
            "aibi_dashboard_embedding_access_policy",
            {"access_policy_type": "ALLOW_APPROVED_DOMAINS"},
        ),
        "aibi_dash_embed_ws_apprvd_domains": ("aibi_dashboard_embedding_approved_domains", {"approved_domains": []}),
        "automatic_cluster_update": (
            "automatic_cluster_update_workspace",
            {"enabled": False, "can_toggle": True, "restart_even_if_no_updates_available": False},
        ),
        "dashboard_email_subscriptions": ("boolean_val", {"value": True}),
        "default_namespace_ws": ("namespace", None),
        "default_warehouse_id": ("string_val", None),
        "disable_legacy_access": ("disable_legacy_access", {"value": False}),
        "disable_legacy_dbfs": ("disable_legacy_dbfs", {"value": False}),
        "llm_proxy_partner_powered": ("boolean_val", {"value": True}),
        "restrict_workspace_admins": ("restrict_workspace_admins", {"status": "ALLOW_ALL"}),
        "shield_csp_enablement_ws_db": (
            "compliance_security_profile_workspace",
            {"is_enabled": False, "compliance_standards": []},
        ),
        "shield_esm_enablement_ws_db": ("enhanced_security_monitoring_workspace", {"is_enabled": False}),
        "sql_results_download": ("boolean_val", {"value": True}),
        **{name: ("boolean_val", {"value": True}) for name in _NOTEBOOK},
    },
    without_etag=_NOTEBOOK,
)
_SETTING = "/api/2.0/settings/types/{setting}/names/default"


@router.get(_SETTING, summary="Get a workspace setting")
async def get_setting(setting: str) -> Record:
    return _SETTINGS.view(_state["types"], setting)


@router.patch(_SETTING, summary="Change a workspace setting")
async def update_setting(setting: str, req: UpdateSettingRequest) -> Record:
    return _SETTINGS.update(_state["types"], setting, req.setting, req.field_mask)


@router.delete(_SETTING, summary="Set a workspace setting back to its first value")
async def delete_setting(setting: str, etag: Optional[str] = None) -> Record:
    return _SETTINGS.delete(_state["types"], setting, etag)


@router.get("/api/2.1/settings-metadata", summary="List the named workspace settings that have a value")
async def list_settings_metadata() -> Dict[str, List[Record]]:
    return named_metadata(_state["named"])


@router.get("/api/2.1/settings/{name}", summary="Get a named workspace setting")
async def get_named_setting(name: str) -> Record:
    return named_setting(_state["named"], name)


@router.patch("/api/2.1/settings/{name}", summary="Change a named workspace setting")
async def set_named_setting(name: str, body: Dict[str, Any] = Body(...)) -> Record:
    _state["named"][name] = named_value(body)
    return named_setting(_state["named"], name)
