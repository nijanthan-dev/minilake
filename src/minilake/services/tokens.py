"""Personal access token endpoints (Databricks Token API 2.0).

`w.tokens.create/list/delete` and `databricks tokens create` talk to these routes.

These tokens authenticate nothing. minilake accepts any bearer token by design (see
"No Fake Auth/Verification" in the project guidelines), so a token minted here is a
record with an id and a comment, not a credential: revoking one does not lock
anybody out. The endpoints exist because tooling creates a token as a setup step and
stops if that step fails, not because the value means anything.

The value is returned exactly once, from create, as the real API does: a client that
expects to have to store it then behaves the same way here.
"""

import logging
import secrets as secrets_module
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body

from minilake.services import identity, scim
from minilake.services.records import Record, Records, invalid, masked, new_id, not_found, now_ms, picked
from minilake.services.unity_catalog import WORKSPACE_ID

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.0/token", tags=["tokens"])
# The same tokens, as an administrator of the workspace sees them.
management_router = APIRouter(prefix="/api/2.0/token-management", tags=["tokens"])
routers = [router, management_router]

# token_id -> stored metadata. The value itself is deliberately not kept: nothing
# here verifies it, so storing it would only be a way to leak it later.
_state: Dict[str, Any] = {"tokens": {}}
_tokens = Records(_state, "tokens", "Token", key="token_id")

# A lifetime_seconds of -1 means "no expiry" in the real API.
_NO_EXPIRY = -1
_FIELDS = ("comment", "scopes", "autoscope_enabled", "disable_autoscoping")


def _create(body: Record, user_id: str, user_name: str) -> Record:
    lifetime = body.get("lifetime_seconds")
    if lifetime is not None and not (isinstance(lifetime, int) and (lifetime == _NO_EXPIRY or lifetime > 0)):
        raise invalid("lifetime_seconds must be positive, or -1 for no expiry")
    now = now_ms()
    record = _tokens.add(
        picked(body, _FIELDS)
        | {
            "token_id": new_id(),
            "creation_time": now,
            "expiry_time": _NO_EXPIRY if lifetime in (None, _NO_EXPIRY) else now + lifetime * 1000,
            "last_accessed_time": now,
            "created_by_id": user_id,
            "created_by_username": user_name,
        }
    )
    logger.info(f"Created token: {record['token_id']}")
    # `dapi` prefix so a value pasted into a client looks like what it expects.
    return {"token_value": f"dapi{secrets_module.token_hex(16)}", "token_info": record}


def _update(token_id: str, body: Record) -> Record:
    changes = dict(body.get("token") or {}) | picked(body, ("disable_autoscoping",))
    mask = body.get("update_mask")
    return _tokens.put(masked(_tokens.get(token_id), changes, mask, _FIELDS, whole_record=True))


@router.post("/create", response_model=None)
async def create_token(body: Record = Body(...)) -> Record:
    """Create a personal access token."""
    answer = _create(body, identity.USER_ID, identity.USER_NAME)
    return answer | {"token_info": _public(answer["token_info"])}


def _public(record: Record) -> Record:
    """What the owner of a token sees. Never the value."""
    return {k: v for k, v in record.items() if not k.startswith("created_by")}


@router.get("/list", response_model=None)
async def list_tokens() -> Dict[str, List[Record]]:
    """List token metadata (never values)."""
    return {"token_infos": [_public(t) for t in _tokens.all()]}


@router.post("/delete")
async def revoke_token(body: Record = Body(...)) -> dict:
    """Revoke a token."""
    _tokens.remove(body.get("token_id"))
    return {}


@router.patch("/{token_id}")
async def update_token(token_id: str, body: Record = Body(...)) -> dict:
    """Change the comment or the scopes of a token."""
    _update(token_id, body)
    return {}


def _managed(record: Record) -> Record:
    owner = record.get("created_by_id") or identity.USER_ID
    shown = {"workspace_id": WORKSPACE_ID, "created_by_username": identity.USER_NAME} | record
    # The real API has a number here. The current user of minilake has a name as its ID.
    for field in ("created_by_id", "owner_id"):
        shown[field] = int(owner) if owner.isdecimal() else 0
    return shown


@management_router.post("/on-behalf-of/tokens", response_model=None)
async def create_obo_token(body: Record = Body(...)) -> Record:
    """Create a token of a service principal."""
    application_id = body.get("application_id")
    principals = scim._state["ServicePrincipals"].values()
    principal = next((p for p in principals if p.get("applicationId") == application_id), None)
    if principal is None:
        raise not_found(f"Service principal '{application_id}' does not exist.")
    answer = _create(body, principal["id"], application_id)
    return answer | {"token_info": _managed(answer["token_info"])}


@management_router.get("/tokens", response_model=None)
async def list_managed_tokens(
    created_by_id: Optional[int] = None, created_by_username: Optional[str] = None
) -> Dict[str, List[Record]]:
    """List the tokens of every user."""
    tokens = map(_managed, _tokens.all())
    return {
        "token_infos": [
            t
            for t in tokens
            if created_by_id in (None, t["created_by_id"]) and created_by_username in (None, t["created_by_username"])
        ]
    }


@management_router.get("/tokens/{token_id}", response_model=None)
async def get_managed_token(token_id: str) -> Record:
    """Get the metadata of a token."""
    return {"token_info": _managed(_tokens.get(token_id))}


@management_router.patch("/tokens/{token_id}", response_model=None)
async def update_managed_token(token_id: str, body: Record = Body(...)) -> Record:
    """Change the comment or the scopes of a token."""
    return _managed(_update(token_id, body))


@management_router.delete("/tokens/{token_id}")
async def delete_managed_token(token_id: str) -> dict:
    """Revoke a token."""
    _tokens.remove(token_id)
    return {}
