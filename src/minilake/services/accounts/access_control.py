"""Rule sets: who has which role on an account, a group, a service principal or a policy.

A rule set always exists and starts empty. Its etag changes with each update, and an
update needs the current one, so two clients cannot overwrite each other.

The workspace host has the same routes without an account ID. The account is in the name of
the rule set then.
"""

import re
from typing import Dict, List, Optional

from fastapi import APIRouter

from minilake.models.accounts import UpdateRuleSetRequest
from minilake.services.accounts.store import Record, account, clean, invalid, require_version_etag, version_etag

router = APIRouter()

_RESOURCE = re.compile(r"accounts/(?P<account>[^/]+)(/(?P<type>[^/]+)/[^/]+)?")
_SUFFIX = "/ruleSets/default"

_ROLES = {
    None: ["marketplace.admin", "billing.admin", "tagPolicy.creator", "tagPolicy.manager", "tagPolicy.assigner"],
    "servicePrincipals": ["servicePrincipal.manager", "servicePrincipal.user"],
    "groups": ["group.manager", "group.assumer"],
    "budgetPolicies": ["budgetPolicy.manager", "budgetPolicy.user"],
    "tagPolicies": ["tagPolicy.manager", "tagPolicy.assigner"],
}


def _parse(name: str, account_id: Optional[str]) -> "re.Match[str]":
    match = _RESOURCE.fullmatch(name)
    if not match or match["type"] not in _ROLES:
        raise invalid(f"{name!r} does not name an account, a service principal, a group, or a policy in an account.")
    if account_id and match["account"] != account_id:
        raise invalid(f"{name!r} is not in account {account_id}.")
    return match


def _stored(name: str, account_id: Optional[str]) -> Record:
    if not name.endswith(_SUFFIX):
        raise invalid(f"{name!r} must end with {_SUFFIX}.")
    match = _parse(name.removesuffix(_SUFFIX), account_id)
    return account(match["account"])["rule_sets"].setdefault(name, {"version": 0, "grant_rules": []})


def _view(name: str, stored: Record) -> Record:
    return {"name": name, "etag": version_etag(name, stored), "grant_rules": stored["grant_rules"]}


async def _assignable_roles(resource: str, account_id: Optional[str] = None) -> Dict[str, List[Record]]:
    return {"roles": [{"name": f"roles/{role}"} for role in _ROLES[_parse(resource, account_id)["type"]]]}


async def _get_rule_set(name: str, etag: str = "", account_id: Optional[str] = None) -> Record:
    # The answer is always the newest version, which is at least as fresh as `etag` asks for.
    return _view(name, _stored(name, account_id))


async def _update_rule_set(req: UpdateRuleSetRequest, account_id: Optional[str] = None) -> Record:
    stored = _stored(req.name, account_id)
    require_version_etag("rule set", req.name, stored, req.rule_set.etag)
    rules: List[Record] = [clean(r) for r in req.rule_set.grant_rules or []]
    for principal in (p for r in rules for p in r["principals"]):
        if not re.fullmatch(r"(users|groups|servicePrincipals)/.+", principal):
            raise invalid(f"{principal!r} must start with users/, groups/ or servicePrincipals/.")
    stored.update(version=stored["version"] + 1, grant_rules=rules)
    return _view(req.name, stored)


for _prefix in ("/api/2.0/preview/accounts/{account_id}/access-control", "/api/2.0/preview/accounts/access-control"):
    router.add_api_route(_prefix + "/assignable-roles", _assignable_roles, methods=["GET"], response_model=None)
    router.add_api_route(_prefix + "/rule-sets", _get_rule_set, methods=["GET"], response_model=None)
    router.add_api_route(_prefix + "/rule-sets", _update_rule_set, methods=["PUT"], response_model=None)
