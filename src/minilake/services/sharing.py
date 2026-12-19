"""Delta Sharing: shares, recipients and providers.

These are records. MiniLake has no Delta Sharing server, so a recipient cannot read a share. An
activation link gives a credential file with a local address, and nothing answers there.
"""

import json
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body, Depends

from minilake.services import identity
from minilake.services.records import (
    Page,
    Record,
    Records,
    add_routes,
    conflict,
    invalid,
    new_id,
    not_found,
    now_ms,
    picked,
    stamped,
    stamped_iso,
)
from minilake.services.uc_governance import securable
from minilake.services.unity_catalog import METASTORE_ID

router = APIRouter(prefix="/api/2.1/unity-catalog", tags=["sharing"])
router_other = APIRouter(prefix="/api", tags=["sharing"])
routers = [router, router_other]

_state: Dict[str, Dict[str, Any]] = {}
_SHARES = Records(_state, "shares", "Share")
_RECIPIENTS = Records(_state, "recipients", "Recipient")
_PROVIDERS = Records(_state, "providers", "Provider")
_POLICIES = Records(_state, "federation_policies", "Federation policy", "key")
_YEAR_MS = 365 * 24 * 3600 * 1000

# ------------------------------------------------------------------------------------ shares

_OBJECT_TYPES = {"TABLE", "SCHEMA", "VOLUME", "FUNCTION"}


def _shared_name(item: Record) -> str:
    return item.get("shared_as") or item.get("string_shared_as") or ".".join(item["name"].split(".")[-2:])


def _change_objects(objects: List[Record], updates: List[Record]) -> List[Record]:
    """The objects of a share after the changes ADD, UPDATE and REMOVE."""
    kept = {item["name"]: item for item in objects}
    for change in updates:
        item, action = change.get("data_object") or {}, change.get("action")
        if not item.get("name"):
            raise invalid("data_object.name is required")
        kind = item.get("data_object_type") or "TABLE"
        if action == "ADD":
            name = securable(kind, item["name"]) if kind in _OBJECT_TYPES else item["name"]
            if name in kept:
                raise conflict(f"'{name}' is already in the share.", code="RESOURCE_ALREADY_EXISTS")
            added = {"added_at": now_ms(), "added_by": identity.USER_NAME, "status": "ACTIVE"}
            kept[name] = {**item, "name": name, "data_object_type": kind, **added}
            if kind in ("TABLE", "VIEW"):
                kept[name]["shared_as"] = _shared_name(kept[name])
        elif item["name"] not in kept:
            raise not_found(f"'{item['name']}' is not in the share.")
        elif action == "REMOVE":
            del kept[item["name"]]
        elif action == "UPDATE":
            kept[item["name"]] |= item
        else:
            raise invalid(f"action is ADD, REMOVE or UPDATE, not '{action}'")
    return list(kept.values())


@router.post("/shares", summary="Create a share")
async def create_share(body: Record = Body(...)) -> Record:
    if not body.get("name"):
        raise invalid("name is required")
    record = picked(body, ("name", "comment", "storage_root"))
    return _share_view(_SHARES.add(stamped({"owner": identity.USER_NAME, **record, "objects": []}, created=True)))


def _share_view(share: Record, with_objects: bool = True) -> Record:
    hidden = {"permissions"} | (set() if with_objects and share["objects"] else {"objects"})
    return {key: value for key, value in share.items() if key not in hidden}


@router.get("/shares", summary="List the shares")
async def list_shares(page: Page = Depends()) -> Record:
    return page.of("shares", [_share_view(s, with_objects=False) for s in _SHARES.all()])


@router.get("/shares/{name}", summary="Get a share")
async def get_share(name: str, include_shared_data: bool = False) -> Record:
    return _share_view(_SHARES.get(name), include_shared_data)


@router.patch("/shares/{name}", summary="Update a share, and the objects in it")
async def update_share(name: str, body: Record = Body(...)) -> Record:
    share = _SHARES.get(name)
    objects = _change_objects(share["objects"], body.get("updates") or [])
    _SHARES.rename(name, body.get("new_name"))
    changes = {"name": body.get("new_name") or share["name"], "objects": objects}
    return _share_view(_SHARES.put(stamped(share | picked(body, ("comment", "owner", "storage_root")) | changes)))


@router.delete("/shares/{name}", summary="Delete a share")
async def delete_share(name: str) -> Record:
    _SHARES.remove(name)
    return {}


def _assignments(share: Record) -> List[Record]:
    return [{"principal": p, "privileges": sorted(v)} for p, v in (share.get("permissions") or {}).items() if v]


@router.get("/shares/{name}/permissions", summary="Get who can read a share")
async def get_share_permissions(name: str, page: Page = Depends()) -> Record:
    return page.of("privilege_assignments", _assignments(_SHARES.get(name)))


@router.patch("/shares/{name}/permissions", summary="Change who can read a share")
async def update_share_permissions(name: str, body: Record = Body(...)) -> Record:
    share = _SHARES.get(name)
    permissions = {principal: list(held) for principal, held in (share.get("permissions") or {}).items()}
    for change in body.get("changes") or []:
        principal = change.get("principal")
        if not _RECIPIENTS.has(principal):
            raise not_found(f"Recipient '{principal}' does not exist.")
        held = set(permissions.get(principal, [])) | set(change.get("add") or [])
        permissions[principal] = sorted(held - set(change.get("remove") or []))
    share = _SHARES.put(share | {"permissions": permissions})
    return {} if body.get("omit_permissions_list") else {"privilege_assignments": _assignments(share)}


# -------------------------------------------------------------------------------- recipients


def _token(expires_at: Optional[int] = None) -> Record:
    token_id = new_id()
    stamp = stamped({}, created=True)
    url = f"http://localhost/api/2.1/unity-catalog/public/data_sharing_activation/{token_id}"
    return {"id": token_id, "activation_url": url, "expiration_time": expires_at or now_ms() + _YEAR_MS, **stamp}


def _recipient_view(record: Record) -> Record:
    return {key: value for key, value in record.items() if key != "activated_tokens"}


def _new_recipient(body: Record) -> Record:
    kind = body.get("authentication_type")
    record = {
        "owner": identity.USER_NAME,
        "id": new_id(),
        "metastore_id": METASTORE_ID,
        "activated": kind == "DATABRICKS",
        "cloud": "aws",
        "region": "us-east-1",
    }
    if kind == "DATABRICKS" and not body.get("data_recipient_global_metastore_id"):
        raise invalid("A recipient with the authentication type DATABRICKS needs data_recipient_global_metastore_id")
    if kind == "TOKEN":
        token = _token(body.get("expiration_time"))
        record |= {"tokens": [token], "activation_url": token["activation_url"]}
    return record


def _recipient_renamed(old: str, new: str) -> None:
    for share in _SHARES.all():
        held = share.get("permissions") or {}
        if old in held:
            _SHARES.put(share | {"permissions": {new if p == old else p: v for p, v in held.items()}})
    for policy in _POLICIES.all(recipient=old):
        _POLICIES.remove(policy["key"])
        _POLICIES.put(policy | {"recipient": new, "key": f"{new}/{policy['name']}"})


def _recipient_removed(record: Record) -> None:
    for share in _SHARES.all():
        held = share.get("permissions") or {}
        _SHARES.put(share | {"permissions": {p: v for p, v in held.items() if p != record["name"]}})
    _POLICIES.remove_where(lambda p: p["recipient"] == record["name"])


# These paths come before `/recipients/{name}`.
@router.post("/recipients/{name}/rotate-token", summary="Give a recipient a new token")
async def rotate_token(name: str, body: Record = Body(...)) -> Record:
    recipient = _RECIPIENTS.get(name)
    if recipient.get("authentication_type") != "TOKEN":
        raise invalid("Only a recipient with the authentication type TOKEN has a token")
    seconds = int(body.get("existing_token_expire_in_seconds") or 0)
    # Databricks keeps two tokens at most: the new one, and the one that ends.
    old = recipient["tokens"][-1] | {"expiration_time": now_ms() + seconds * 1000}
    token = _token()
    tokens = [*([old] if seconds else []), token]
    changes = {"tokens": tokens, "activation_url": token["activation_url"], "activated": False}
    return _recipient_view(_RECIPIENTS.put(stamped(recipient | changes)))


@router.get("/recipients/{name}/share-permissions", summary="List the shares of a recipient")
async def get_recipient_shares(name: str, page: Page = Depends()) -> Record:
    recipient = _RECIPIENTS.get(name)["name"]
    found = []
    for share in _SHARES.all():
        if held := (share.get("permissions") or {}).get(recipient):
            assignments = [{"principal": recipient, "privileges": held}]
            found.append({"share_name": share["name"], "privilege_assignments": assignments})
    return page.of("permissions_out", found)


add_routes(
    router,
    "/recipients",
    _RECIPIENTS,
    "recipients",
    (
        "allowed_acceptance_types",
        "allowed_data_recipient_global_metastore_ids",
        "authentication_type",
        "comment",
        "data_recipient_global_metastore_id",
        "email",
        "expiration_time",
        "ip_access_list",
        "owner",
        "properties_kvpairs",
        "secure_connect_enablement",
    ),
    item="/{name}",
    required=("authentication_type",),
    defaults=_new_recipient,
    view=_recipient_view,
    renamed=_recipient_renamed,
    removed=_recipient_removed,
)


def _recipient_of_token(activation_url: str) -> Record:
    token_id = activation_url.rstrip("/").rsplit("/", 1)[-1]
    for recipient in _RECIPIENTS.all():
        for token in recipient.get("tokens") or []:
            if token["id"] == token_id:
                return recipient | {"token": token}
    raise not_found("This activation link does not exist.")


@router.get("/public/data_sharing_activation_info/{activation_url:path}", summary="Check an activation link")
async def get_activation_url_info(activation_url: str) -> Record:
    _recipient_of_token(activation_url)
    return {}


@router.get("/public/data_sharing_activation/{activation_url:path}", summary="Get the credential file of a recipient")
async def retrieve_token(activation_url: str) -> Record:
    """A link works once, as on Databricks."""
    recipient = _recipient_of_token(activation_url)
    token = recipient.pop("token")
    if token["id"] in recipient.get("activated_tokens", []):
        raise not_found("This activation link was already used.")
    used = [*recipient.get("activated_tokens", []), token["id"]]
    _RECIPIENTS.put(recipient | {"activated": True, "activated_tokens": used})
    return {
        "shareCredentialsVersion": 1,
        "bearerToken": f"minilake-share-{token['id']}",
        "endpoint": f"http://localhost/api/2.0/delta-sharing/metastores/{METASTORE_ID}",
        "expirationTime": str(token["expiration_time"]),
    }


_FEDERATION = "/2.0/data-sharing/recipients/{recipient_name}/federation-policies"


def _policy_view(record: Record) -> Record:
    return {key: value for key, value in record.items() if key not in ("key", "recipient")}


@router_other.post(_FEDERATION, summary="Create a federation policy for a recipient")
async def create_federation_policy(recipient_name: str, body: Record = Body(...)) -> Record:
    recipient = _RECIPIENTS.get(recipient_name)
    if recipient.get("authentication_type") != "OIDC_FEDERATION":
        raise invalid("Only a recipient with the authentication type OIDC_FEDERATION has federation policies")
    policy = picked(body, ("comment", "name", "oidc_policy"))
    missing = [f for f in ("issuer", "subject_claim", "subject") if not (policy.get("oidc_policy") or {}).get(f)]
    if missing:
        raise invalid(f"oidc_policy.{missing[0]} is required")
    policy = {"id": new_id(), **policy}
    policy.setdefault("name", policy["id"])
    policy |= {"key": f"{recipient['name']}/{policy['name']}", "recipient": recipient["name"]}
    return _policy_view(_POLICIES.add(stamped_iso(policy, created=True)))


@router_other.get(_FEDERATION, summary="List the federation policies of a recipient")
async def list_federation_policies(recipient_name: str, page: Page = Depends()) -> Record:
    found = _POLICIES.all(recipient=_RECIPIENTS.get(recipient_name)["name"])
    return page.of("policies", [_policy_view(p) for p in found])


@router_other.get(_FEDERATION + "/{name}", summary="Get a federation policy of a recipient")
async def get_federation_policy(recipient_name: str, name: str) -> Record:
    return _policy_view(_POLICIES.get(f"{recipient_name}/{name}"))


@router_other.delete(_FEDERATION + "/{name}", summary="Delete a federation policy of a recipient")
async def delete_federation_policy(recipient_name: str, name: str) -> Record:
    _POLICIES.remove(f"{recipient_name}/{name}")
    return {}


# ---------------------------------------------------------------------------------- providers


@router.get("/providers/{name}/shares", summary="List the shares of a provider")
async def list_provider_shares(name: str, page: Page = Depends()) -> Record:
    """Always empty: MiniLake does not connect to a Delta Sharing server."""
    _PROVIDERS.get(name)
    return page.of("shares", [])


def _checked_provider(record: Record, before: Optional[Record]) -> Record:
    profile = record.get("recipient_profile_str")
    if not profile:
        return record
    try:
        fields = json.loads(profile)
        shown = {"share_credentials_version": int(fields["shareCredentialsVersion"]), "endpoint": fields["endpoint"]}
    except (ValueError, KeyError, TypeError):
        message = "recipient_profile_str must be the JSON text of a credential file, with shareCredentialsVersion"
        raise invalid(f"{message} and endpoint") from None
    return record | {"recipient_profile": shown}


def _new_provider(body: Record) -> Record:
    if body.get("authentication_type") == "TOKEN" and not body.get("recipient_profile_str"):
        raise invalid("A provider with the authentication type TOKEN needs recipient_profile_str")
    return {"owner": identity.USER_NAME, "metastore_id": METASTORE_ID}


add_routes(
    router,
    "/providers",
    _PROVIDERS,
    "providers",
    ("authentication_type", "comment", "owner", "recipient_profile_str"),
    item="/{name}",
    required=("authentication_type",),
    defaults=_new_provider,
    check=_checked_provider,
    # The profile holds a token, so it is not given back.
    view=lambda record: {key: value for key, value in record.items() if key != "recipient_profile_str"},
)
