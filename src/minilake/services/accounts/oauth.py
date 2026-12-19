"""OAuth records: federation policies, app integrations and service principal secrets.

None of them can sign anybody in. minilake accepts any token, so a secret is a value with
the right shape, and a federation policy is never evaluated.
"""

import hashlib
import re
import secrets
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Request

from minilake.models.accounts import (
    CreateCustomAppRequest,
    CreatePublishedAppRequest,
    CreateSecretRequest,
    FederationPolicyRequest,
    UpdateAppRequest,
)
from minilake.services import identity, scim
from minilake.services.accounts.store import (
    ACCOUNT,
    Account,
    Kind,
    Record,
    account,
    add_read_routes,
    already_exists,
    as_int,
    clean,
    conflict,
    delete_record,
    get_record,
    invalid,
    masked,
    new_id,
    not_found,
    now_iso,
    put_record,
    workspace_directory,
)

router = APIRouter()

# --------------------------------------------------------------------- federation policies

_POLICIES = Kind("federation_policies", "name", "Federation policy")


def _parent(account_id: str, service_principal_id: Optional[str]) -> str:
    if service_principal_id is None:
        return f"accounts/{account_id}"
    scim.get_principal(account(account_id)["scim"], "ServicePrincipals", service_principal_id)
    return f"accounts/{account_id}/servicePrincipals/{service_principal_id}"


def _check_policy(policy: Record, service_principal_id: Optional[str]) -> None:
    oidc = policy.get("oidc_policy") or {}
    if not oidc.get("issuer"):
        raise invalid("oidc_policy.issuer is required")
    if service_principal_id and not oidc.get("subject"):
        raise invalid("oidc_policy.subject is required for a service principal")
    if not service_principal_id and oidc.get("subject"):
        raise invalid("oidc_policy.subject is only for a service principal")


async def _create_policy(
    account_id: str,
    req: FederationPolicyRequest,
    policy_id: Optional[str] = None,
    service_principal_id: Optional[str] = None,
) -> Record:
    acct = account(account_id)
    policy = clean(req)
    _check_policy(policy, service_principal_id)
    uid = new_id()
    policy_id = policy_id or uid
    name = f"{_parent(account_id, service_principal_id)}/federationPolicies/{policy_id}"
    if name in acct[_POLICIES.store]:
        raise already_exists(_POLICIES, policy_id)
    now = now_iso()
    policy |= {"name": name, "policy_id": policy_id, "uid": uid, "create_time": now, "update_time": now}
    if service_principal_id:
        policy["service_principal_id"] = as_int(service_principal_id)
    return put_record(acct, _POLICIES, name, policy)


async def _list_policies(account_id: str, service_principal_id: Optional[str] = None) -> Dict[str, List[Record]]:
    prefix = _parent(account_id, service_principal_id) + "/federationPolicies/"
    policies = account(account_id)[_POLICIES.store]
    return {"policies": [p for name, p in policies.items() if name.startswith(prefix)]}


async def _get_policy(account_id: str, policy_id: str, service_principal_id: Optional[str] = None) -> Record:
    name = f"{_parent(account_id, service_principal_id)}/federationPolicies/{policy_id}"
    return get_record(account(account_id), _POLICIES, name)


async def _update_policy(
    account_id: str,
    policy_id: str,
    body: Dict[str, Any],
    update_mask: Optional[str] = None,
    service_principal_id: Optional[str] = None,
) -> Record:
    current = await _get_policy(account_id, policy_id, service_principal_id)
    policy = masked(current, body, update_mask, {"description", "oidc_policy"}, whole_record=True)
    _check_policy(policy, service_principal_id)
    return put_record(account(account_id), _POLICIES, current["name"], policy | {"update_time": now_iso()})


async def _delete_policy(account_id: str, policy_id: str, service_principal_id: Optional[str] = None) -> dict:
    policy = await _get_policy(account_id, policy_id, service_principal_id)
    delete_record(account(account_id), _POLICIES, policy["name"])
    return {}


for _path in (
    ACCOUNT + "/federationPolicies",
    ACCOUNT + "/servicePrincipals/{service_principal_id}/federationPolicies",
):
    router.add_api_route(_path, _create_policy, methods=["POST"], response_model=None)
    router.add_api_route(_path, _list_policies, methods=["GET"], response_model=None)
    router.add_api_route(_path + "/{policy_id}", _get_policy, methods=["GET"], response_model=None)
    router.add_api_route(_path + "/{policy_id}", _update_policy, methods=["PATCH"], response_model=None)
    router.add_api_route(_path + "/{policy_id}", _delete_policy, methods=["DELETE"])


# ----------------------------------------------------------------------- app integrations

_CUSTOM_APPS = Kind("custom_app_integrations", "integration_id", "Custom app integration")
_PUBLISHED_APPS = Kind("published_app_integrations", "integration_id", "Published app integration")

# A few of the apps that Databricks publishes. An integration can name any other app too.
_APPS = {
    "databricks-cli": "Databricks CLI",
    "power-bi": "Power BI",
    "tableau-desktop": "Tableau Desktop",
}


def _created(**fields: Any) -> Record:
    return {
        "integration_id": new_id(),
        **fields,
        "create_time": now_iso(),
        "creator_username": identity.USER_NAME,
    }


@router.post(ACCOUNT + "/oauth2/custom-app-integrations", response_model=None)
async def create_custom_app(account_id: str, req: CreateCustomAppRequest) -> Record:
    """Create an app. Only this answer has the client secret, as on Databricks."""
    app = _created(client_id=new_id(), **clean(req))
    put_record(account(account_id), _CUSTOM_APPS, app["integration_id"], app)
    secret = {"client_secret": f"dose{secrets.token_hex(16)}"} if req.confidential else {}
    return {"integration_id": app["integration_id"], "client_id": app["client_id"], **secret}


@router.post(ACCOUNT + "/oauth2/published-app-integrations", response_model=None)
async def create_published_app(account_id: str, req: CreatePublishedAppRequest) -> Record:
    acct = account(account_id)
    if any(a["app_id"] == req.app_id for a in acct[_PUBLISHED_APPS.store].values()):
        raise conflict(f"App {req.app_id} already has an integration.", code="RESOURCE_ALREADY_EXISTS")
    app = _created(name=_APPS.get(req.app_id, req.app_id), **clean(req))
    del app["creator_username"]
    put_record(acct, _PUBLISHED_APPS, app["integration_id"], app)
    return {"integration_id": app["integration_id"]}


def _add_app_update(path: str, kind: Kind, fields: List[str]) -> None:
    async def update(account_id: str, record_id: str, req: UpdateAppRequest) -> dict:
        acct = account(account_id)
        changes = {k: v for k, v in clean(req).items() if k in fields}
        put_record(acct, kind, record_id, get_record(acct, kind, record_id) | changes)
        return {}

    router.add_api_route(path + "/{record_id}", update, methods=["PATCH"])
    add_read_routes(router, path, kind, list_key="apps")


_add_app_update(
    ACCOUNT + "/oauth2/custom-app-integrations",
    _CUSTOM_APPS,
    ["redirect_urls", "scopes", "user_authorized_scopes", "token_access_policy"],
)
_add_app_update(ACCOUNT + "/oauth2/published-app-integrations", _PUBLISHED_APPS, ["token_access_policy"])


@router.get(ACCOUNT + "/oauth2/published-apps", response_model=None)
async def list_published_apps(account_id: str) -> Dict[str, List[Record]]:
    apps = [{"app_id": i, "client_id": i, "name": n, "is_confidential_client": False} for i, n in _APPS.items()]
    return {"apps": apps}


# --------------------------------------------------------------- service principal secrets

_SECRETS = Kind("service_principal_secrets", "id", "Secret")
_DEFAULT_LIFETIME = 730 * 24 * 3600


def _scope(request: Request) -> Account:
    """The account that the path names, or the workspace for a path without an account ID."""
    account_id = request.path_params.get("account_id")
    return account(account_id) if account_id else workspace_directory()


def _secrets_of(acct: Account, service_principal_id: str) -> List[Record]:
    scim.get_principal(acct["scim"], "ServicePrincipals", service_principal_id)
    return [s for s in acct[_SECRETS.store].values() if s["service_principal_id"] == service_principal_id]


def _secret_view(stored: Record) -> Record:
    return {k: v for k, v in stored.items() if k != "service_principal_id"}


async def _create_secret(service_principal_id: str, req: CreateSecretRequest, request: Request) -> Record:
    """Create a secret. Only this answer has its value, as on Databricks."""
    acct = _scope(request)
    _secrets_of(acct, service_principal_id)
    match = re.fullmatch(r"(\d+)(\.\d+)?s", req.lifetime or f"{_DEFAULT_LIFETIME}s")
    if not match or not 0 < int(match[1]) <= _DEFAULT_LIFETIME:
        raise invalid("lifetime must be a number of seconds such as 3600s, at most 730 days")
    value = f"dose{secrets.token_hex(16)}"
    now = now_iso()
    stored = {
        "id": new_id(),
        "service_principal_id": service_principal_id,
        "status": "ACTIVE",
        "secret_hash": hashlib.sha256(value.encode()).hexdigest(),
        "create_time": now,
        "update_time": now,
        "expire_time": now_iso(int(match[1])),
        "scopes": req.scopes,
    }
    return _secret_view(put_record(acct, _SECRETS, stored["id"], stored)) | {"secret": value}


async def _list_secrets(service_principal_id: str, request: Request) -> Dict[str, List[Record]]:
    return {"secrets": [_secret_view(s) for s in _secrets_of(_scope(request), service_principal_id)]}


async def _delete_secret(service_principal_id: str, secret_id: str, request: Request) -> dict:
    acct = _scope(request)
    if secret_id not in [s["id"] for s in _secrets_of(acct, service_principal_id)]:
        raise not_found(f"Secret {secret_id} does not exist.")
    delete_record(acct, _SECRETS, secret_id)
    return {}


# The workspace host has the same routes without an account ID.
for _path in (
    ACCOUNT + "/servicePrincipals/{service_principal_id}/credentials/secrets",
    "/api/2.0/accounts/servicePrincipals/{service_principal_id}/credentials/secrets",
):
    router.add_api_route(_path, _create_secret, methods=["POST"], response_model=None)
    router.add_api_route(_path, _list_secrets, methods=["GET"], response_model=None)
    router.add_api_route(_path + "/{secret_id}", _delete_secret, methods=["DELETE"])
