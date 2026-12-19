"""Identity / SCIM API endpoints."""

from typing import Any, Dict

from fastapi import APIRouter, Response

router = APIRouter(prefix="/api/2.0", tags=["identity"])

# Fake organization ID returned in response headers
FAKE_ORG_ID = "12345678901234567"

# The single identity every request is attributed to. Exported because other services
# (query history, saved queries) have to name an owner, and they must name the same one
# the SCIM endpoint reports or clients see two different users on one workspace.
USER_ID = "minilake-user-1"
USER_NAME = "minilake-user"
DISPLAY_NAME = "MiniLake Test User"


@router.get("/preview/scim/v2/Me", response_model=None)
async def get_current_user(response: Response) -> Dict[str, Any]:
    """Get the current user, as the SCIM Users store has it.

    The SDK may call this to fetch workspace/org info. The x-databricks-org-id header is
    for some internal SDK flows.
    """
    from minilake.services import scim  # scim imports this module

    response.headers["x-databricks-org-id"] = FAKE_ORG_ID
    return scim.get_state()["Users"][USER_ID]


# State management (identity has no mutable state)
def get_state() -> dict:
    return {}


def restore_state(data: dict) -> None:
    pass


def reset() -> None:
    pass
