"""Account-level API: everything that `AccountClient` and the `databricks_mws_*` resources call.

Databricks has two kinds of host. A workspace host serves `/api/2.0/...` for one
workspace. The account console serves `/api/2.0/accounts/{account_id}/...` for
everything above the workspaces. This package is the second one:

- `host`: which hosts are account consoles, and the address of a workspace.
- `provisioning`: workspaces and what they need (credentials, storage, networks, keys).
- `metastores`: metastores, their workspaces and their storage credentials.
- `identity`: users, groups and service principals (the v2 API), and workspace access.
- `access_control`: rule sets and assignable roles.
- `oauth`: federation policies, app integrations and service principal secrets.
- `serverless`: serverless network configurations, rules, policies and gateways.
- `account_settings`: account settings, user preferences and IP access lists.
- `billing`: budgets, budget policies, log delivery, usage.
- `recovery`: failover groups and stable URLs.

The SCIM routes are the workspace's own (`scim.build_router`), on a directory of their own
for each account.

Everything here is a record. Nothing is built in a cloud, no AWS ID is checked, and nothing
is enforced. What is checked is that a record names other records that exist in the same
account, and that a record in use cannot be deleted, as in the real API.
"""

from fastapi import APIRouter

from minilake.services import scim
from minilake.services.accounts import (
    access_control,
    account_settings,
    billing,
    host,
    identity,
    metastores,
    oauth,
    provisioning,
    recovery,
    serverless,
)
from minilake.services.accounts.store import ACCOUNT, account, get_state, reset, restore_state

__all__ = ["get_state", "reset", "restore_state", "router"]

router = APIRouter(tags=["accounts"])
router.include_router(
    scim.build_router(
        ACCOUNT + "/scim/v2", lambda request: account(request.path_params["account_id"])["scim"], "accounts"
    )
)
for _module in (
    host,
    provisioning,
    metastores,
    identity,
    access_control,
    oauth,
    serverless,
    account_settings,
    billing,
    recovery,
):
    router.include_router(_module.router)
