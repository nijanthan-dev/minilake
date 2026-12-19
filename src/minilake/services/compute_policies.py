"""Policies for serverless compute (`/api/2.0/policies/compute`), for `w.serverless_compute_service`.

A policy is a record. It limits nothing here, because MiniLake has no billing and one user.
"""

from typing import Optional

from fastapi import APIRouter, Depends

from minilake.services.records import Page, Record, Records, State, add_routes, conflict, new_id, stamped_iso

router = APIRouter(prefix="/api/2.0", tags=["compute_policies"])

_state: State = {}
_POLICIES = Records(_state, "compute_policies", "Compute policy", key="compute_policy_id")


def _checked(record: Record, before: Optional[Record]) -> Record:
    for other in _POLICIES.all(display_name=record.get("display_name")):
        if other is not before:
            raise conflict(f"Compute policy '{record['display_name']}' already exists.", code="RESOURCE_ALREADY_EXISTS")
    return record


add_routes(
    router,
    "/policies/compute",
    _POLICIES,
    "compute_policies",
    ("display_name", "allowed_compute_products", "is_default", "tags"),
    item="/{name}",
    required=("display_name",),
    new_key=new_id,
    check=_checked,
    view=lambda record: record | {"can_manage": True, "can_use": True},
    stamp=stamped_iso,
)


@router.get("/serverless-compute", summary="List the named serverless computes")
async def list_serverless_computes(page: Page = Depends()) -> Record:
    """Always empty. The serverless engines of MiniLake are at `/_minilake/serverless`."""
    return page.of("serverless_computes", [])
