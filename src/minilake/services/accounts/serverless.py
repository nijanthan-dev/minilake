"""Records for the network of serverless compute.

Network connectivity configurations with their private endpoint rules and gateways,
network policies, the policy of each workspace, and account-level endpoints. minilake has
no serverless compute and makes no network, so a rule stays PENDING: nobody approves it.
"""

from typing import Any, Dict, List, Optional

from fastapi import APIRouter

from minilake.models.accounts import (
    CreateEndpointRequest,
    CreateNetworkConnectivityRequest,
    CreatePrivateEndpointRuleRequest,
    CreatePrivateNetworkGatewayRequest,
    NetworkPolicyRequest,
    WorkspaceNetworkOptionRequest,
)
from minilake.services.accounts.provisioning import NETWORK_CONFIGS
from minilake.services.accounts.store import (
    ACCOUNT,
    WORKSPACES,
    Account,
    Kind,
    Record,
    account,
    add_read_routes,
    aws_only,
    clean,
    conflict,
    delete_record,
    get_record,
    invalid,
    masked,
    new_id,
    not_found,
    now_iso,
    now_ms,
    put_record,
)

router = APIRouter()

_CONFIGS = ACCOUNT + "/network-connectivity-configs"
_RULES = Kind("private_endpoint_rules", "rule_id", "Private endpoint rule")
_GATEWAYS = Kind("private_network_gateways", "name", "Private network gateway")
_POLICIES = Kind("network_policies", "network_policy_id", "Network policy")
_ENDPOINTS = Kind("endpoints", "endpoint_id", "Endpoint")

# ---------------------------------------------------------- network connectivity configs


def _children(acct: Account, kind: Kind, config_id: str) -> List[Record]:
    get_record(acct, NETWORK_CONFIGS, config_id)
    return [r for r in acct[kind.store].values() if r["network_connectivity_config_id"] == config_id]


def _config_view(acct: Account, config: Record) -> Record:
    """Add the rules, which the real API also shows inside the configuration."""
    rules = _children(acct, _RULES, config["network_connectivity_config_id"])
    egress: Record = {"default_rules": {"aws_stable_ip_rule": {"cidr_blocks": []}}}
    if rules:
        egress["target_rules"] = {"aws_private_endpoint_rules": rules}
    return {**config, "egress_config": egress}


@router.post(_CONFIGS, response_model=None)
async def create_network_config(account_id: str, req: CreateNetworkConnectivityRequest) -> Record:
    acct = account(account_id)
    if any(c["name"] == req.name for c in acct[NETWORK_CONFIGS.store].values()):
        raise conflict(f"Network connectivity configuration {req.name} already exists.", code="RESOURCE_ALREADY_EXISTS")
    config_id, now = new_id(), now_ms()
    record = {
        **clean(req),
        "account_id": account_id,
        "network_connectivity_config_id": config_id,
        "creation_time": now,
        "updated_time": now,
    }
    return _config_view(acct, put_record(acct, NETWORK_CONFIGS, config_id, record))


@router.delete(_CONFIGS + "/{record_id}")
async def delete_network_config(account_id: str, record_id: str) -> dict:
    """Delete a configuration, and take it off the workspaces that are bound to it.

    No API unbinds a workspace. `terraform destroy` leaves the binding in place and deletes
    the configuration, so a refusal here would make that impossible.
    """
    acct = account(account_id)
    get_record(acct, NETWORK_CONFIGS, record_id)
    for workspace in acct["workspaces"].values():
        if workspace.get("network_connectivity_config_id") == record_id:
            del workspace["network_connectivity_config_id"]
    for kind in (_RULES, _GATEWAYS):
        for key in [k for k, r in acct[kind.store].items() if r["network_connectivity_config_id"] == record_id]:
            del acct[kind.store][key]
    delete_record(acct, NETWORK_CONFIGS, record_id)
    return {}


add_read_routes(router, _CONFIGS, NETWORK_CONFIGS, view=_config_view, list_key="items", delete=False)

_CONFIG_RULES = _CONFIGS + "/{config_id}/private-endpoint-rules"


def _rule(acct: Account, config_id: str, rule_id: str) -> Record:
    rule = next((r for r in _children(acct, _RULES, config_id) if r["rule_id"] == rule_id), None)
    if rule is None:
        raise not_found(f"Private endpoint rule {rule_id} does not exist.")
    return rule


@router.post(_CONFIG_RULES, response_model=None)
async def create_rule(account_id: str, config_id: str, req: CreatePrivateEndpointRuleRequest) -> Record:
    acct = account(account_id)
    get_record(acct, NETWORK_CONFIGS, config_id)
    body = clean(req)
    aws_only(body, "group_id", "resource_id", "gcp_endpoint")
    if bool(body.get("domain_names")) == bool(body.get("resource_names")):
        raise invalid("Give domain_names for an endpoint service, or resource_names for S3 buckets.")
    if body.get("domain_names") and not body.get("endpoint_service"):
        raise invalid("endpoint_service is required with domain_names")
    rule_id, now = new_id(), now_ms()
    record = {
        **body,
        "account_id": account_id,
        "network_connectivity_config_id": config_id,
        "rule_id": rule_id,
        "connection_state": "PENDING",
        "deactivated": False,
        "enabled": True,
        "creation_time": now,
        "updated_time": now,
    }
    return put_record(acct, _RULES, rule_id, record)


@router.get(_CONFIG_RULES, response_model=None)
async def list_rules(account_id: str, config_id: str) -> Dict[str, List[Record]]:
    return {"items": _children(account(account_id), _RULES, config_id)}


@router.get(_CONFIG_RULES + "/{rule_id}", response_model=None)
async def get_rule(account_id: str, config_id: str, rule_id: str) -> Record:
    return _rule(account(account_id), config_id, rule_id)


@router.patch(_CONFIG_RULES + "/{rule_id}", response_model=None)
async def update_rule(
    account_id: str, config_id: str, rule_id: str, body: Dict[str, Any], update_mask: Optional[str] = None
) -> Record:
    acct = account(account_id)
    current = _rule(acct, config_id, rule_id)
    if not update_mask:
        raise invalid("Update mask must be specified.")
    rule = masked(current, body, update_mask, {"domain_names", "resource_names", "enabled"})
    # A client leaves out `enabled` when it is false.
    rule.setdefault("enabled", False)
    return put_record(acct, _RULES, rule_id, rule | {"updated_time": now_ms()})


@router.delete(_CONFIG_RULES + "/{rule_id}", response_model=None)
async def delete_rule(account_id: str, config_id: str, rule_id: str) -> Record:
    acct = account(account_id)
    _rule(acct, config_id, rule_id)
    return delete_record(acct, _RULES, rule_id)


# ---------------------------------------------------------------- private network gateways

_NETWORKING = "/api/networking/v1/accounts/{account_id}"
_CONFIG_GATEWAYS = _NETWORKING + "/network-connectivity-configs/{config_id}/private-network-gateways"


def _gateway_view(gateway: Record) -> Record:
    return {k: v for k, v in gateway.items() if k != "network_connectivity_config_id"}


def _gateway(acct: Account, account_id: str, config_id: str, gateway_id: str) -> Record:
    get_record(acct, NETWORK_CONFIGS, config_id)
    name = f"accounts/{account_id}/network-connectivity-configs/{config_id}/private-network-gateways/{gateway_id}"
    return get_record(acct, _GATEWAYS, name)


def _operation(gateway: Record) -> Record:
    """The operation that made a gateway. It is done at once, because nothing is built."""
    view = _gateway_view(gateway)
    return {"name": f"{gateway['name']}/operations/create", "done": True, "response": view}


@router.post(_CONFIG_GATEWAYS, response_model=None)
async def create_gateway(account_id: str, config_id: str, req: CreatePrivateNetworkGatewayRequest) -> Record:
    acct = account(account_id)
    get_record(acct, NETWORK_CONFIGS, config_id)
    body = clean(req)
    aws_only(body, "azure_cloud_connection")
    if "aws_cloud_connection" not in body:
        raise invalid("aws_cloud_connection is required")
    if body["traffic_mode"] == "SPECIFIC_DESTINATIONS" and not body.get("destinations"):
        raise invalid("destinations is required with traffic_mode SPECIFIC_DESTINATIONS")
    parent = f"accounts/{account_id}/network-connectivity-configs/{config_id}"
    name, now = f"{parent}/private-network-gateways/{new_id()}", now_iso()
    record = {
        **body,
        "name": name,
        "network_connectivity_config_id": config_id,
        "state": "ESTABLISHED",
        "create_time": now,
        "update_time": now,
    }
    return _operation(put_record(acct, _GATEWAYS, name, record))


@router.get(_CONFIG_GATEWAYS, response_model=None)
async def list_gateways(account_id: str, config_id: str) -> Dict[str, List[Record]]:
    gateways = _children(account(account_id), _GATEWAYS, config_id)
    return {"private_network_gateways": [_gateway_view(g) for g in gateways]}


@router.get(_CONFIG_GATEWAYS + "/{gateway_id}", response_model=None)
async def get_gateway(account_id: str, config_id: str, gateway_id: str) -> Record:
    return _gateway_view(_gateway(account(account_id), account_id, config_id, gateway_id))


@router.get(_CONFIG_GATEWAYS + "/{gateway_id}/operations/create", response_model=None)
async def get_gateway_operation(account_id: str, config_id: str, gateway_id: str) -> Record:
    return _operation(_gateway(account(account_id), account_id, config_id, gateway_id))


@router.patch(_CONFIG_GATEWAYS + "/{gateway_id}", response_model=None)
async def update_gateway(
    account_id: str, config_id: str, gateway_id: str, body: Dict[str, Any], update_mask: Optional[str] = None
) -> Record:
    acct = account(account_id)
    current = _gateway(acct, account_id, config_id, gateway_id)
    allowed = {
        "display_name",
        "destinations",
        "private_dns_resolvers",
        "traffic_mode",
        "bandwidth_tier_gigabits_per_second",
    }
    if not update_mask:
        body = {k: v for k, v in body.items() if k in allowed}
    gateway = masked(current, body, update_mask, allowed) | {"update_time": now_iso()}
    return _gateway_view(put_record(acct, _GATEWAYS, current["name"], gateway))


@router.delete(_CONFIG_GATEWAYS + "/{gateway_id}")
async def delete_gateway(account_id: str, config_id: str, gateway_id: str) -> dict:
    acct = account(account_id)
    delete_record(acct, _GATEWAYS, _gateway(acct, account_id, config_id, gateway_id)["name"])
    return {}


# ------------------------------------------------------------------------------ endpoints


@router.post(_NETWORKING + "/endpoints", response_model=None)
async def create_endpoint(account_id: str, req: CreateEndpointRequest) -> Record:
    body = clean(req)
    aws_only(body, "azure_private_endpoint_info", "gcp_psc_endpoint_info")
    if "aws_vpc_endpoint_info" not in body:
        raise invalid("aws_vpc_endpoint_info is required")
    endpoint_id = new_id()
    record = {
        **body,
        "account_id": account_id,
        "endpoint_id": endpoint_id,
        "name": f"accounts/{account_id}/endpoints/{endpoint_id}",
        "state": "APPROVED",
        "use_case": "SERVICE_DIRECT",
        "create_time": now_iso(),
    }
    return put_record(account(account_id), _ENDPOINTS, endpoint_id, record)


add_read_routes(router, _NETWORKING + "/endpoints", _ENDPOINTS, list_key="items")


# ----------------------------------------------------------------------- network policies

_DEFAULT_POLICY = "default-policy"


def _policies(account_id: str) -> Account:
    """The account with its default policy, which always exists."""
    acct = account(account_id)
    acct[_POLICIES.store].setdefault(
        _DEFAULT_POLICY,
        {
            "account_id": account_id,
            "network_policy_id": _DEFAULT_POLICY,
            "egress": {"network_access": {"restriction_mode": "FULL_ACCESS"}},
        },
    )
    return acct


@router.post(ACCOUNT + "/network-policies", response_model=None)
async def create_network_policy(account_id: str, req: NetworkPolicyRequest) -> Record:
    acct = _policies(account_id)
    policy_id = req.network_policy_id
    if not policy_id:
        raise invalid("network_policy_id is required")
    if policy_id in acct[_POLICIES.store]:
        raise conflict(f"Network policy {policy_id} already exists.", code="RESOURCE_ALREADY_EXISTS")
    return put_record(acct, _POLICIES, policy_id, clean(req) | {"account_id": account_id})


@router.get(ACCOUNT + "/network-policies", response_model=None)
async def list_network_policies(account_id: str) -> Dict[str, List[Record]]:
    return {"items": list(_policies(account_id)[_POLICIES.store].values())}


@router.get(ACCOUNT + "/network-policies/{policy_id}", response_model=None)
async def get_network_policy(account_id: str, policy_id: str) -> Record:
    return get_record(_policies(account_id), _POLICIES, policy_id)


@router.put(ACCOUNT + "/network-policies/{policy_id}", response_model=None)
async def replace_network_policy(account_id: str, policy_id: str, req: NetworkPolicyRequest) -> Record:
    acct = _policies(account_id)
    get_record(acct, _POLICIES, policy_id)
    record = clean(req) | {"account_id": account_id, "network_policy_id": policy_id}
    return put_record(acct, _POLICIES, policy_id, record)


@router.delete(ACCOUNT + "/network-policies/{policy_id}")
async def delete_network_policy(account_id: str, policy_id: str) -> dict:
    """Delete a policy. The workspaces that have it go back to the default policy."""
    acct = _policies(account_id)
    if policy_id == _DEFAULT_POLICY:
        raise invalid("The default policy cannot be deleted.")
    delete_record(acct, _POLICIES, policy_id)
    for workspace_id in [w for w, p in acct["workspace_networks"].items() if p == policy_id]:
        del acct["workspace_networks"][workspace_id]
    return {}


@router.get(ACCOUNT + "/workspaces/{workspace_id}/network", response_model=None)
async def get_workspace_network(account_id: str, workspace_id: str) -> Record:
    acct = account(account_id)
    workspace = get_record(acct, WORKSPACES, workspace_id)
    policy_id = acct["workspace_networks"].get(workspace_id, _DEFAULT_POLICY)
    return {"workspace_id": workspace["workspace_id"], "network_policy_id": policy_id}


@router.put(ACCOUNT + "/workspaces/{workspace_id}/network", response_model=None)
async def set_workspace_network(account_id: str, workspace_id: str, req: WorkspaceNetworkOptionRequest) -> Record:
    acct = _policies(account_id)
    get_record(acct, WORKSPACES, workspace_id)
    policy_id = req.network_policy_id or _DEFAULT_POLICY
    get_record(acct, _POLICIES, policy_id)
    acct["workspace_networks"][workspace_id] = policy_id
    return await get_workspace_network(account_id, workspace_id)
