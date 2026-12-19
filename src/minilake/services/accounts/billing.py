"""Budgets, budget policies, log delivery, usage download and usage dashboards.

minilake costs nothing and bills nothing: the spend of a budget is always 0, the usage
file has only its header line, and a log delivery configuration delivers no logs.
"""

import re
from datetime import datetime, timezone
from typing import Dict, List, Optional

from fastapi import APIRouter, Query, Request
from fastapi.responses import PlainTextResponse

from minilake.models.accounts import (
    BudgetPolicyRequest,
    BudgetRequest,
    CreateBudgetPolicyRequest,
    CreateLogDeliveryRequest,
    LogDeliveryStatusRequest,
    UsageDashboardRequest,
)
from minilake.services.accounts.host import workspace_url
from minilake.services.accounts.provisioning import CREDENTIALS, STORAGE
from minilake.services.accounts.store import (
    ACCOUNT,
    ACCOUNT_V21,
    WORKSPACES,
    Account,
    Kind,
    Record,
    account,
    add_read_routes,
    already_exists,
    clean,
    create_record,
    get_record,
    invalid,
    new_id,
    not_found,
    now_ms,
    put_record,
)

router = APIRouter()

# ------------------------------------------------------------------------------- budgets

_BUDGETS = Kind("budgets", "budget_configuration_id", "Budget")


def _store_budget(acct: Account, budget_id: str, req: BudgetRequest, created: int, account_id: str) -> Record:
    budget = clean(req.budget)
    alerts = []
    for alert in budget.get("alert_configurations") or []:
        actions = [{"action_configuration_id": new_id(), **clean(a)} for a in alert.get("action_configurations") or []]
        alerts.append(
            {
                "alert_configuration_id": new_id(),
                "scope_type": "ALERT_CONFIGURATION_SCOPE_TYPE_SHARED",
                **clean(alert),
                "action_configurations": actions,
            }
        )
    record = {
        "resource_type": "BUDGET_RESOURCE_TYPE_ALL_RESOURCES",
        **budget,
        "alert_configurations": alerts,
        "account_id": account_id,
        "budget_configuration_id": budget_id,
        "create_time": created,
        "update_time": now_ms(),
    }
    return put_record(acct, _BUDGETS, budget_id, record)


@router.post(ACCOUNT_V21 + "/budgets", response_model=None)
async def create_budget(account_id: str, req: BudgetRequest) -> Dict[str, Record]:
    return {"budget": _store_budget(account(account_id), new_id(), req, now_ms(), account_id)}


@router.put(ACCOUNT_V21 + "/budgets/{record_id}", response_model=None)
async def replace_budget(account_id: str, record_id: str, req: BudgetRequest) -> Dict[str, Record]:
    acct = account(account_id)
    created = get_record(acct, _BUDGETS, record_id)["create_time"]
    return {"budget": _store_budget(acct, record_id, req, created, account_id)}


add_read_routes(router, ACCOUNT_V21 + "/budgets", _BUDGETS, list_key="budgets", item_key="budget")


def _spend(budget: Record) -> Optional[Record]:
    """The spend against the thresholds that block usage. None if the budget has none."""
    alerts = [
        {
            "scope_type": a["scope_type"],
            "time_period": a.get("time_period", "MONTH"),
            "threshold": a.get("quantity_threshold"),
            "spend": "0",
            "percent_consumed": "0",
        }
        for a in budget["alert_configurations"]
        if any(c.get("action_type") == "BLOCK_USAGE" for c in a["action_configurations"])
    ]
    name = f"accounts/{budget['account_id']}/budget-spend-statuses/{budget['budget_configuration_id']}"
    return {"name": name, "alert_spend_statuses": alerts} if alerts else None


@router.get(ACCOUNT_V21 + "/budget-spend-statuses", response_model=None)
async def list_budget_spend(account_id: str) -> Dict[str, List[Record]]:
    spends = [_spend(b) for b in account(account_id)[_BUDGETS.store].values()]
    return {"budget_spend_statuses": [s for s in spends if s]}


@router.get(ACCOUNT_V21 + "/budget-spend-statuses/{budget_id}", response_model=None)
async def get_budget_spend(account_id: str, budget_id: str) -> Record:
    spend = _spend(get_record(account(account_id), _BUDGETS, budget_id))
    if spend is None:
        raise not_found(f"Budget {budget_id} has no threshold that blocks usage.")
    return spend


# ----------------------------------------------------------------------- budget policies

_BUDGET_POLICIES = Kind("budget_policies", "policy_id", "Budget policy")


def _store_budget_policy(account_id: str, policy_id: str, req: BudgetPolicyRequest) -> Record:
    acct = account(account_id)
    name = req.policy_name
    if not name:
        raise invalid("policy_name is required")
    if any(p["policy_name"] == name and i != policy_id for i, p in acct[_BUDGET_POLICIES.store].items()):
        raise already_exists(_BUDGET_POLICIES, name)
    return put_record(acct, _BUDGET_POLICIES, policy_id, clean(req) | {"policy_id": policy_id})


@router.post(ACCOUNT_V21 + "/budget-policies", response_model=None)
async def create_budget_policy(account_id: str, req: CreateBudgetPolicyRequest) -> Record:
    return _store_budget_policy(account_id, new_id(), req.policy)


@router.patch(ACCOUNT_V21 + "/budget-policies/{record_id}", response_model=None)
async def replace_budget_policy(account_id: str, record_id: str, req: BudgetPolicyRequest) -> Record:
    """Replace every field. The API has no mask and asks for all of them."""
    get_record(account(account_id), _BUDGET_POLICIES, record_id)
    return _store_budget_policy(account_id, record_id, req)


@router.get(ACCOUNT_V21 + "/budget-policies", response_model=None)
async def list_budget_policies(
    account_id: str,
    name: str = Query("", alias="filter_by.policy_name"),
    descending: bool = Query(False, alias="sort_spec.descending"),
) -> Dict[str, List[Record]]:
    """List the policies by name, which is the only field that the API can sort by."""
    policies = account(account_id)[_BUDGET_POLICIES.store].values()
    found = [p for p in policies if name.lower() in p["policy_name"].lower()]
    return {"policies": sorted(found, key=lambda p: p["policy_name"].lower(), reverse=descending)}


add_read_routes(router, ACCOUNT_V21 + "/budget-policies", _BUDGET_POLICIES, list_all=False)


# -------------------------------------------------------------------------- log delivery

_LOG_DELIVERY = Kind("log_delivery", "config_id", "Log delivery configuration")
_LOG_PATH = ACCOUNT + "/log-delivery"


@router.post(_LOG_PATH, response_model=None)
async def create_log_delivery(account_id: str, req: CreateLogDeliveryRequest) -> Dict[str, Record]:
    acct = account(account_id)
    config = clean(req.log_delivery_configuration)
    if config["output_format"] != {"AUDIT_LOGS": "JSON", "BILLABLE_USAGE": "CSV"}[config["log_type"]]:
        raise invalid("AUDIT_LOGS needs output_format JSON, and BILLABLE_USAGE needs CSV.")
    for kind in (CREDENTIALS, STORAGE):
        if config[kind.id_field] not in acct[kind.store]:
            raise invalid(f"{kind.label} {config[kind.id_field]} does not exist in this account.")
    now = now_ms()
    record = create_record(
        account_id,
        _LOG_DELIVERY,
        {"delivery_start_time": datetime.now(timezone.utc).strftime("%Y-%m"), **config},
        creation_time=now,
        update_time=now,
        log_delivery_status={
            "status": "CREATED",
            "message": "Log Delivery Configuration is successfully created. minilake delivers no logs.",
        },
    )
    return {"log_delivery_configuration": record}


@router.get(_LOG_PATH, response_model=None)
async def list_log_delivery(
    account_id: str,
    status: Optional[str] = None,
    credentials_id: Optional[str] = None,
    storage_configuration_id: Optional[str] = None,
) -> Dict[str, List[Record]]:
    wanted = clean(
        {
            "status": status,
            "credentials_id": credentials_id,
            "storage_configuration_id": storage_configuration_id,
        }
    )
    configs = account(account_id)[_LOG_DELIVERY.store].values()
    return {"log_delivery_configurations": [c for c in configs if all(c[k] == v for k, v in wanted.items())]}


@router.get(_LOG_PATH + "/{config_id}", response_model=None)
async def get_log_delivery(account_id: str, config_id: str) -> Dict[str, Record]:
    return {"log_delivery_configuration": get_record(account(account_id), _LOG_DELIVERY, config_id)}


@router.patch(_LOG_PATH + "/{config_id}")
async def set_log_delivery_status(account_id: str, config_id: str, req: LogDeliveryStatusRequest) -> dict:
    """Turn a configuration on or off. Databricks has no way to delete one."""
    get_record(account(account_id), _LOG_DELIVERY, config_id).update(status=req.status, update_time=now_ms())
    return {}


# --------------------------------------------------------------------------------- usage

_USAGE_COLUMNS = (
    "workspaceId,timestamp,clusterId,clusterName,clusterNodeType,clusterOwnerUserId,clusterCustomTags,"
    "sku,dbus,machineHours,clusterOwnerUserName,tags"
)


@router.get(ACCOUNT + "/usage/download", response_class=PlainTextResponse)
async def download_usage(account_id: str, start_month: str, end_month: str) -> str:
    for month in (start_month, end_month):
        if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
            raise invalid(f"{month!r} must have the form YYYY-MM")
    return _USAGE_COLUMNS + "\n"


def _dashboard_key(acct: Account, workspace_id: Optional[int], dashboard_type: Optional[str]) -> str:
    if dashboard_type == "USAGE_DASHBOARD_TYPE_GLOBAL" or workspace_id is None:
        return "USAGE_DASHBOARD_TYPE_GLOBAL"
    get_record(acct, WORKSPACES, workspace_id)
    return str(workspace_id)


@router.post(ACCOUNT + "/dashboard", response_model=None)
async def create_usage_dashboard(account_id: str, req: UsageDashboardRequest) -> Record:
    acct = account(account_id)
    key = _dashboard_key(acct, req.workspace_id, req.dashboard_type)
    return {"dashboard_id": acct["usage_dashboards"].setdefault(key, new_id().replace("-", ""))}


@router.get(ACCOUNT + "/dashboard", response_model=None)
async def get_usage_dashboard(
    account_id: str, request: Request, workspace_id: Optional[int] = None, dashboard_type: Optional[str] = None
) -> Record:
    acct = account(account_id)
    dashboard_id = acct["usage_dashboards"].get(_dashboard_key(acct, workspace_id, dashboard_type))
    if dashboard_id is None:
        raise not_found("This usage dashboard does not exist.")
    return {
        "dashboard_id": dashboard_id,
        "dashboard_url": f"{workspace_url(request)}/dashboardsv3/{dashboard_id}/published",
    }
