"""Every REST call that the SDK's `AccountClient` can make has a route in minilake.

The calls come from the source of the installed SDK, so a new SDK version that adds an
account API makes this test fail, and the message names the call.
"""

import inspect
import re
import sys
import urllib.error
import urllib.request

import databricks.sdk
import pytest
from databricks.sdk import AccountClient

pytestmark = pytest.mark.crud

# Some calls take a resource name in place of an account ID and a record ID. The first key
# that is in the name of the call gives it.
_NAMES = {
    "get_budget_spend_status": "accounts/a/budget-spend-statuses/x",
    "external_group": "accounts/a/external-groups/x",
    "external_user": "accounts/a/external-users/x",
    "external_service_principal": "accounts/a/external-service-principals/x",
    "visibility_filter": "accounts/a/identity-visibility-filters/x",
    "failover_group": "accounts/a/failover-groups/x",
    "asset_replication_config": "accounts/a/failover-groups/x",
    "stable_url": "accounts/a/stable-urls/x",
    "gateway_operation": "accounts/a/network-connectivity-configs/x/private-network-gateways/x/operations/create",
    "private_network_gateway": "accounts/a/network-connectivity-configs/x/private-network-gateways/x",
    "endpoint": "accounts/a/endpoints/x",
    "me_transitive_parent_group": "accounts/a/me/transitive-parent-groups/x",
    "get_me": "accounts/a/me",
    "direct_group_member": "accounts/a/groups/x/direct-members/x",
    "workspace_access_detail": "accounts/a/workspaces/x/workspace-access-details/x",
    "workspace_assignment": "accounts/a/workspaces/x/workspace-assignments/x",
    "service_principal": "accounts/a/service-principals/x",
    "group": "accounts/a/groups/x",
    "user": "accounts/a/users/x",
}
_PARENTS = {
    "gateway": "accounts/a/network-connectivity-configs/x",
    "me_transitive_parent_group": "accounts/a/me",
    "transitive_parent_group": "accounts/a/principals/x",
    "direct_group_member": "accounts/a/groups/x",
    "workspace_assignment": "accounts/a/workspaces/x",
    "": "accounts/a",
}


def _first(names: dict, call: str) -> str:
    return next(value for key, value in names.items() if key in call)


def _annotated(prop: property, module) -> type:
    result = prop.fget.__annotations__["return"]
    return eval(result, vars(module)) if isinstance(result, str) else result


def _walk(api: type):
    """(method name, HTTP verb, path) of each call of an API, and of the APIs inside it."""
    for base in api.__mro__[:-1]:
        for name, member in vars(base).items():
            if name.startswith("_"):
                continue
            if inspect.isfunction(member):
                for verb, path in re.findall(r'_api\.do\(\s*"(\w+)",\s*f?"([^"]+)"', inspect.getsource(member)):
                    yield name, verb, path
            elif isinstance(member, property):
                yield from _walk(_annotated(member, sys.modules[base.__module__]))


def _calls() -> set:
    found = set()
    for attribute, prop in vars(AccountClient).items():
        if not isinstance(prop, property) or attribute in ("config", "api_client"):
            continue
        for name, verb, path in _walk(_annotated(prop, databricks.sdk)):
            if "{name}" in path and "{self._api.account_id}" not in path:
                path = path.replace("{name}", _first(_NAMES, name))
            path = path.replace("{parent}", _first(_PARENTS, name)).replace("{self._api.account_id}", "a")
            found.add((f"{attribute}.{name}", verb, re.sub(r"\{[^}]+\}", "x", path)))
    return found


def test_every_account_call_has_a_route(minilake_server: str):
    calls = _calls()
    assert len(calls) > 200  # The walk still understands the SDK.
    missing = []
    for name, verb, path in sorted(calls):
        request = urllib.request.Request(minilake_server + path, method=verb, data=b"{}" if verb != "GET" else None)
        request.add_header("Content-Type", "application/json")
        try:
            urllib.request.urlopen(request, timeout=5).read()
        except urllib.error.HTTPError as error:
            # 501 comes from the catch-all, and 405 from a path that has only other verbs.
            if error.code in (405, 500, 501):
                missing.append(f"{error.code} {name}: {verb} {path}")
    assert not missing, "\n".join(missing)
